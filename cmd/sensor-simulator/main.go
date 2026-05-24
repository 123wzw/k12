package main

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"google.golang.org/protobuf/proto"
	"k12/proto"
)

const (
	defaultPublishWorkers = 50
	defaultBatchSize      = 100
)

type Sensor struct {
	ID         string
	BaseTemp   float64
	BaseHum    float64
	BasePress  float64
	BaseVib    float64
	Battery    int32
	LastUpdate time.Time
	FirmwareVer string
}

func NewSensor(id string) *Sensor {
	return &Sensor{
		ID:          id,
		BaseTemp:    20.0 + rand.Float64()*20.0,
		BaseHum:     40.0 + rand.Float64()*30.0,
		BasePress:   1000.0 + rand.Float64()*30.0,
		BaseVib:     rand.Float64() * 2.0,
		Battery:     100,
		LastUpdate:  time.Now(),
		FirmwareVer: "v1.0.0",
	}
}

func (s *Sensor) GenerateReading() *telemetry.SensorReading {
	now := time.Now()

	tempVariation := (rand.Float64() - 0.5) * 2.0
	humVariation := (rand.Float64() - 0.5) * 5.0
	pressVariation := (rand.Float64() - 0.5) * 2.0
	vibVariation := (rand.Float64() - 0.5) * 0.5

	if s.Battery > 0 {
		s.Battery -= int32(rand.Float64() * 0.01)
		if s.Battery < 0 {
			s.Battery = 0
		}
	}

	s.LastUpdate = now

	return &telemetry.SensorReading{
		SensorId:     s.ID,
		Timestamp:    now.UnixNano(),
		Temperature:  s.BaseTemp + tempVariation,
		Humidity:     s.BaseHum + humVariation,
		Pressure:     s.BasePress + pressVariation,
		Vibration:    s.BaseVib + vibVariation,
		BatteryLevel: s.Battery,
	}
}

type Simulator struct {
	client           mqtt.Client
	sensors          map[string]*Sensor
	sensorsMutex     sync.RWMutex
	publishChan      chan *publishJob
	publishedCount   uint64
	workerCount      int
	batchSize        int
	publishInterval  time.Duration
	gatewayHTTPAddr  string
	firmwareQueue    chan *firmwareJob
	firmwareWorkers  int
}

type publishJob struct {
	topic   string
	payload []byte
}

type firmwareJob struct {
	sensorID   string
	firmwareID string
	version    string
	expectedMD5 string
	size       int64
}

func NewSimulator(broker, gatewayAddr string, numSensors, workerCount, batchSize, firmwareWorkers int, publishInterval time.Duration) (*Simulator, error) {
	opts := mqtt.NewClientOptions().
		AddBroker(broker).
		SetClientID(fmt.Sprintf("sensor-simulator-%d", os.Getpid())).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetKeepAlive(60 * time.Second).
		SetPingTimeout(10 * time.Second).
		SetConnectTimeout(30 * time.Second).
		SetMaxReconnectInterval(10 * time.Second).
		SetOrderMatters(false).
		SetCleanSession(true).
		SetProtocolVersion(4)

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return nil, fmt.Errorf("failed to connect to MQTT broker: %w", token.Error())
	}

	sensors := make(map[string]*Sensor, numSensors)
	for i := 0; i < numSensors; i++ {
		id := fmt.Sprintf("sensor-%05d", i+1)
		sensors[id] = NewSensor(id)
	}

	return &Simulator{
		client:          client,
		sensors:         sensors,
		publishChan:     make(chan *publishJob, numSensors*2),
		workerCount:     workerCount,
		batchSize:       batchSize,
		publishInterval: publishInterval,
		gatewayHTTPAddr: gatewayAddr,
		firmwareQueue:   make(chan *firmwareJob, 100),
		firmwareWorkers: firmwareWorkers,
	}, nil
}

func (s *Simulator) startPublishWorkers(ctx context.Context, wg *sync.WaitGroup) {
	for i := 0; i < s.workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			batch := make([]mqtt.Token, 0, s.batchSize)
			flushTimer := time.NewTimer(100 * time.Millisecond)
			defer flushTimer.Stop()

			for {
				select {
				case job, ok := <-s.publishChan:
					if !ok {
						for _, token := range batch {
							token.Wait()
						}
						return
					}

					token := s.client.Publish(job.topic, 1, false, job.payload)
					batch = append(batch, token)

					if len(batch) >= s.batchSize {
						for _, t := range batch {
							t.Wait()
						}
						batch = batch[:0]
					}

				case <-flushTimer.C:
					if len(batch) > 0 {
						for _, t := range batch {
							t.Wait()
						}
						batch = batch[:0]
					}
					flushTimer.Reset(100 * time.Millisecond)

				case <-ctx.Done():
					for _, t := range batch {
						t.Wait()
					}
					return
				}
			}
		}(i)
	}
	fmt.Printf("Started %d publish workers\n", s.workerCount)
}

func (s *Simulator) downloadFirmwareChunked(sensorID, firmwareID string, expectedSize int64) ([]byte, error) {
	url := fmt.Sprintf("http://%s/firmware/%s?sensor_id=%s", s.gatewayHTTPAddr, firmwareID, sensorID)

	client := &http.Client{
		Timeout: 300 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        100,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
		},
	}

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("create request failed: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP status: %d", resp.StatusCode)
	}

	var firmwareData []byte
	buf := make([]byte, 4096)
	totalRead := int64(0)

	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			firmwareData = append(firmwareData, buf[:n]...)
			totalRead += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read error: %w", err)
		}
	}

	if totalRead != expectedSize {
		return nil, fmt.Errorf("size mismatch: expected %d, got %d", expectedSize, totalRead)
	}

	return firmwareData, nil
}

func (s *Simulator) calculateMD5(data []byte) string {
	hash := md5.Sum(data)
	return hex.EncodeToString(hash[:])
}

func (s *Simulator) sendFirmwareResponse(sensorID, firmwareID, md5Sum string, success bool, errMsg string) {
	response := &telemetry.FirmwareUpdateResponse{
		SensorId:           sensorID,
		FirmwareId:         firmwareID,
		Md5Checksum:        md5Sum,
		Success:            success,
		ErrorMessage:       errMsg,
		CompletedTimestamp: time.Now().UnixNano(),
	}

	data, err := proto.Marshal(response)
	if err != nil {
		fmt.Printf("[%s] Failed to marshal firmware response: %v\n", sensorID, err)
		return
	}

	topic := fmt.Sprintf("sensors/%s/firmware/response", sensorID)
	token := s.client.Publish(topic, 1, false, data)
	token.Wait()
}

func (s *Simulator) startFirmwareWorkers(ctx context.Context, wg *sync.WaitGroup) {
	for i := 0; i < s.firmwareWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			for {
				select {
				case job, ok := <-s.firmwareQueue:
					if !ok {
						return
					}

					fmt.Printf("[Worker %d] Processing firmware update for %s\n", workerID, job.sensorID)

					data, err := s.downloadFirmwareChunked(job.sensorID, job.firmwareID, job.size)
					if err != nil {
						fmt.Printf("[%s] Firmware download failed: %v\n", job.sensorID, err)
						s.sendFirmwareResponse(job.sensorID, job.firmwareID, "", false, err.Error())
						continue
					}

					actualMD5 := s.calculateMD5(data)
					success := actualMD5 == job.expectedMD5

					if success {
						s.sensorsMutex.Lock()
						if sensor, exists := s.sensors[job.sensorID]; exists {
							sensor.FirmwareVer = job.version
						}
						s.sensorsMutex.Unlock()
						fmt.Printf("[%s] Firmware update successful: version %s, MD5: %s\n", job.sensorID, job.version, actualMD5)
					} else {
						fmt.Printf("[%s] MD5 mismatch: expected %s, got %s\n", job.sensorID, job.expectedMD5, actualMD5)
					}

					s.sendFirmwareResponse(job.sensorID, job.firmwareID, actualMD5, success, "")

				case <-ctx.Done():
					return
				}
			}
		}(i)
	}
	fmt.Printf("Started %d firmware workers\n", s.firmwareWorkers)
}

func (s *Simulator) handleFirmwareNotification(client mqtt.Client, msg mqtt.Message) {
	var request telemetry.FirmwareUpdateRequest
	if err := proto.Unmarshal(msg.Payload(), &request); err != nil {
		fmt.Printf("Failed to unmarshal firmware notification: %v\n", err)
		return
	}

	topicParts := strings.Split(msg.Topic(), "/")
	if len(topicParts) < 2 {
		return
	}
	sensorID := topicParts[1]

	fmt.Printf("[%s] Received firmware notification: ID=%s, Version=%s, Size=%d\n",
		sensorID, request.FirmwareId, request.Version, request.Size)

	select {
	case s.firmwareQueue <- &firmwareJob{
		sensorID:   sensorID,
		firmwareID: request.FirmwareId,
		version:    request.Version,
		expectedMD5: request.Md5Checksum,
		size:       request.Size,
	}:
	default:
		fmt.Printf("[%s] Firmware queue full, skipping update\n", sensorID)
	}
}

func (s *Simulator) Start(ctx context.Context) error {
	topic := "sensors/+/firmware/notify"
	token := s.client.Subscribe(topic, 1, s.handleFirmwareNotification)
	if token.Wait() && token.Error() != nil {
		return fmt.Errorf("failed to subscribe to firmware notifications: %w", token.Error())
	}
	fmt.Printf("Subscribed to firmware notification topic: %s\n", topic)

	var wg sync.WaitGroup
	s.startPublishWorkers(ctx, &wg)
	s.startFirmwareWorkers(ctx, &wg)

	ticker := time.NewTicker(s.publishInterval)
	defer ticker.Stop()

	s.sensorsMutex.RLock()
	sensorCount := len(s.sensors)
	s.sensorsMutex.RUnlock()

	fmt.Printf("Started %d sensors, publishing every %v\n", sensorCount, s.publishInterval)
	fmt.Println("Press Ctrl+C to stop...")

	for {
		select {
		case <-ctx.Done():
			close(s.publishChan)
			close(s.firmwareQueue)
			wg.Wait()
			return nil
		case <-ticker.C:
			s.publishBatch()
		}
	}
}

func (s *Simulator) publishBatch() {
	var localCount uint64

	s.sensorsMutex.RLock()
	sensors := make([]*Sensor, 0, len(s.sensors))
	for _, s := range s.sensors {
		sensors = append(sensors, s)
	}
	s.sensorsMutex.RUnlock()

	for _, sensor := range sensors {
		reading := sensor.GenerateReading()
		data, err := proto.Marshal(reading)
		if err != nil {
			fmt.Printf("Failed to marshal reading: %v\n", err)
			continue
		}

		topic := fmt.Sprintf("sensors/%s/telemetry", sensor.ID)
		select {
		case s.publishChan <- &publishJob{topic: topic, payload: data}:
			localCount++
		default:
		}
	}

	s.publishedCount += localCount
	if s.publishedCount%50000 == 0 {
		fmt.Printf("Published %d messages total\n", s.publishedCount)
	}
}

func (s *Simulator) Close() {
	if s.client != nil && s.client.IsConnected() {
		s.client.Disconnect(1000)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if v, err := strconv.Atoi(value); err == nil {
			return v
		}
	}
	return defaultValue
}

func main() {
	runtime.GOMAXPROCS(runtime.NumCPU())

	broker := getEnv("MQTT_BROKER", "tcp://localhost:1883")
	gatewayAddr := getEnv("GATEWAY_HTTP_ADDR", "gateway:8080")
	numSensors := getEnvInt("NUM_SENSORS", 1000)
	workerCount := getEnvInt("PUBLISH_WORKERS", defaultPublishWorkers)
	batchSize := getEnvInt("PUBLISH_BATCH_SIZE", defaultBatchSize)
	firmwareWorkers := getEnvInt("FIRMWARE_WORKERS", 20)
	publishInterval := time.Duration(getEnvInt("PUBLISH_INTERVAL_SEC", 5)) * time.Second

	fmt.Println("=== Sensor Simulator with Firmware Update Support ===")
	fmt.Printf("MQTT Broker: %s\n", broker)
	fmt.Printf("Gateway HTTP: %s\n", gatewayAddr)
	fmt.Printf("Number of Sensors: %d\n", numSensors)
	fmt.Printf("Publish Workers: %d\n", workerCount)
	fmt.Printf("Firmware Workers: %d\n", firmwareWorkers)
	fmt.Printf("Batch Size: %d\n", batchSize)
	fmt.Printf("Publish Interval: %v\n", publishInterval)
	fmt.Println()

	simulator, err := NewSimulator(broker, gatewayAddr, numSensors, workerCount, batchSize, firmwareWorkers, publishInterval)
	if err != nil {
		fmt.Printf("Failed to create simulator: %v\n", err)
		os.Exit(1)
	}
	defer simulator.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if err := simulator.Start(ctx); err != nil {
			fmt.Printf("Simulator error: %v\n", err)
			cancel()
		}
	}()

	<-sigChan
	fmt.Println("\nShutting down...")
	cancel()
	fmt.Printf("Total messages published: %d\n", simulator.publishedCount)
}
