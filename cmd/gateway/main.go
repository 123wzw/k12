package main

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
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
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
	"google.golang.org/protobuf/proto"
	"k12/proto"
)

const (
	defaultMQTTBufferSize    = 10000
	defaultInfluxBatchSize   = 5000
	defaultWorkerCount       = 8
	defaultAggregateInterval = 60
	defaultHTTPPort          = 8080
	firmwareChunkSize        = 4096
)

type Aggregator struct {
	mu            sync.RWMutex
	readings      map[string][]*telemetry.SensorReading
	lastAggregate time.Time
	interval      time.Duration
}

func NewAggregator(interval time.Duration) *Aggregator {
	return &Aggregator{
		readings:      make(map[string][]*telemetry.SensorReading, 5000),
		lastAggregate: time.Now(),
		interval:      interval,
	}
}

func (a *Aggregator) AddReading(reading *telemetry.SensorReading) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.readings[reading.SensorId] = append(a.readings[reading.SensorId], reading)
}

func (a *Aggregator) ShouldAggregate() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return time.Since(a.lastAggregate) >= a.interval
}

func (a *Aggregator) Aggregate() map[string]map[string]float64 {
	a.mu.Lock()
	defer a.mu.Unlock()

	result := make(map[string]map[string]float64, len(a.readings))

	for sensorID, readings := range a.readings {
		if len(readings) == 0 {
			continue
		}

		var (
			tempSum, humSum, pressSum, vibSum float64
			batSum                            int32
		)

		for _, r := range readings {
			tempSum += r.Temperature
			humSum += r.Humidity
			pressSum += r.Pressure
			vibSum += r.Vibration
			batSum += r.BatteryLevel
		}

		count := float64(len(readings))
		result[sensorID] = map[string]float64{
			"temperature":  tempSum / count,
			"humidity":     humSum / count,
			"pressure":     pressSum / count,
			"vibration":    vibSum / count,
			"batteryLevel": float64(batSum) / count,
			"count":        count,
		}
	}

	a.readings = make(map[string][]*telemetry.SensorReading, 5000)
	a.lastAggregate = time.Now()

	return result
}

type FirmwareInfo struct {
	ID        string
	Version   string
	Data      []byte
	MD5       string
	Size      int64
	Timestamp int64
}

type FirmwareManager struct {
	mu        sync.RWMutex
	firmwares map[string]*FirmwareInfo
}

func NewFirmwareManager() *FirmwareManager {
	return &FirmwareManager{
		firmwares: make(map[string]*FirmwareInfo),
	}
}

func (fm *FirmwareManager) Store(fw *FirmwareInfo) {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	fm.firmwares[fw.ID] = fw
}

func (fm *FirmwareManager) Get(firmwareID string) (*FirmwareInfo, bool) {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	fw, exists := fm.firmwares[firmwareID]
	return fw, exists
}

type Gateway struct {
	mqttClient      mqtt.Client
	influxClient    influxdb2.Client
	writeAPI        api.WriteAPI
	aggregator      *Aggregator
	firmwareManager *FirmwareManager
	messageCount    uint64
	mu              sync.Mutex
	msgChan         chan *telemetry.SensorReading
	workerCount     int
	wg              sync.WaitGroup
	httpServer      *http.Server
	httpPort        int
}

func setFileLimit() error {
	var rLimit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rLimit); err != nil {
		return fmt.Errorf("failed to get rlimit: %w", err)
	}

	rLimit.Cur = 65536
	if rLimit.Max < 65536 {
		rLimit.Max = 65536
	}

	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rLimit); err != nil {
		return fmt.Errorf("failed to set rlimit: %w", err)
	}

	var newLimit syscall.Rlimit
	_ = syscall.Getrlimit(syscall.RLIMIT_NOFILE, &newLimit)
	fmt.Printf("File descriptor limit set to: soft=%d, hard=%d\n", newLimit.Cur, newLimit.Max)
	return nil
}

func NewGateway(mqttBroker, influxURL, influxToken, influxOrg, influxBucket string, workerCount, httpPort int) (*Gateway, error) {
	if err := setFileLimit(); err != nil {
		fmt.Printf("Warning: could not set file limit: %v\n", err)
	}

	opts := mqtt.NewClientOptions().
		AddBroker(mqttBroker).
		SetClientID("gateway-service").
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetKeepAlive(30 * time.Second).
		SetPingTimeout(10 * time.Second).
		SetConnectTimeout(30 * time.Second).
		SetMaxReconnectInterval(10 * time.Second).
		SetOrderMatters(false).
		SetCleanSession(true).
		SetProtocolVersion(4)

	mqttClient := mqtt.NewClient(opts)
	if token := mqttClient.Connect(); token.Wait() && token.Error() != nil {
		return nil, fmt.Errorf("failed to connect to MQTT broker: %w", token.Error())
	}

	influxOptions := influxdb2.DefaultOptions().
		SetBatchSize(defaultInfluxBatchSize).
		SetFlushInterval(1000).
		SetUseGZip(true).
		SetRetryInterval(1000).
		SetMaxRetries(5).
		SetMaxRetryInterval(30000).
		SetConnectionTimeout(30)

	influxClient := influxdb2.NewClientWithOptions(influxURL, influxToken, influxOptions)
	writeAPI := influxClient.WriteAPI(influxOrg, influxBucket)

	errorsCh := writeAPI.Errors()
	go func() {
		for err := range errorsCh {
			fmt.Printf("InfluxDB write error: %v\n", err)
		}
	}()

	gw := &Gateway{
		mqttClient:      mqttClient,
		influxClient:    influxClient,
		writeAPI:        writeAPI,
		aggregator:      NewAggregator(time.Second * time.Duration(defaultAggregateInterval)),
		firmwareManager: NewFirmwareManager(),
		msgChan:         make(chan *telemetry.SensorReading, defaultMQTTBufferSize),
		workerCount:     workerCount,
		httpPort:        httpPort,
	}

	gw.startWorkers()

	return gw, nil
}

func (g *Gateway) startWorkers() {
	for i := 0; i < g.workerCount; i++ {
		g.wg.Add(1)
		go func(workerID int) {
			defer g.wg.Done()
			for reading := range g.msgChan {
				g.aggregator.AddReading(reading)
				g.mu.Lock()
				g.messageCount++
				if g.messageCount%50000 == 0 {
					fmt.Printf("Received %d messages total (worker %d)\n", g.messageCount, workerID)
				}
				g.mu.Unlock()
			}
		}(i)
	}
	fmt.Printf("Started %d message processing workers\n", g.workerCount)
}

func (g *Gateway) handleTelemetryMessage(client mqtt.Client, msg mqtt.Message) {
	var reading telemetry.SensorReading
	if err := proto.Unmarshal(msg.Payload(), &reading); err != nil {
		fmt.Printf("Failed to unmarshal telemetry message: %v\n", err)
		return
	}

	select {
	case g.msgChan <- &reading:
	default:
		g.mu.Lock()
		g.messageCount++
		if g.messageCount%10000 == 0 {
			fmt.Printf("Warning: message buffer full, dropping message\n")
		}
		g.mu.Unlock()
	}
}

func (g *Gateway) handleFirmwareResponse(client mqtt.Client, msg mqtt.Message) {
	var response telemetry.FirmwareUpdateResponse
	if err := proto.Unmarshal(msg.Payload(), &response); err != nil {
		fmt.Printf("Failed to unmarshal firmware response: %v\n", err)
		return
	}

	status := "SUCCESS"
	if !response.Success {
		status = fmt.Sprintf("FAILED: %s", response.ErrorMessage)
	}
	fmt.Printf("[Firmware Response] Sensor: %s, Firmware: %s, MD5: %s, Status: %s\n",
		response.SensorId, response.FirmwareId, response.Md5Checksum, status)
}

func (g *Gateway) handleFirmwareUpload(client mqtt.Client, msg mqtt.Message) {
	fmt.Println("Received firmware upload request on control topic")

	topicParts := strings.Split(msg.Topic(), "/")
	if len(topicParts) < 3 {
		fmt.Printf("Invalid firmware upload topic: %s\n", msg.Topic())
		return
	}

	firmwareID := topicParts[2]

	hash := md5.Sum(msg.Payload())
	md5Sum := hex.EncodeToString(hash[:])

	fw := &FirmwareInfo{
		ID:        firmwareID,
		Version:   "v1.0.0",
		Data:      msg.Payload(),
		MD5:       md5Sum,
		Size:      int64(len(msg.Payload())),
		Timestamp: time.Now().UnixNano(),
	}

	g.firmwareManager.Store(fw)
	fmt.Printf("[Firmware Uploaded] ID: %s, Size: %d bytes, MD5: %s\n", fw.ID, fw.Size, fw.MD5)
}

func (g *Gateway) handleFirmwareRequest(client mqtt.Client, msg mqtt.Message) {
	var request telemetry.FirmwareUpdateRequest
	if err := proto.Unmarshal(msg.Payload(), &request); err != nil {
		fmt.Printf("Failed to unmarshal firmware request: %v\n", err)
		return
	}

	fmt.Printf("[Firmware Update Request] ID: %s, Targets: %d sensors\n",
		request.FirmwareId, len(request.TargetSensors))

	if _, exists := g.firmwareManager.Get(request.FirmwareId); !exists {
		fmt.Printf("Firmware %s not found, cannot proceed with update\n", request.FirmwareId)
		return
	}

	for _, sensorID := range request.TargetSensors {
		notification := &telemetry.FirmwareUpdateRequest{
			FirmwareId:  request.FirmwareId,
			Version:     request.Version,
			Size:        request.Size,
			Md5Checksum: request.Md5Checksum,
			Timestamp:   time.Now().UnixNano(),
		}
		data, err := proto.Marshal(notification)
		if err != nil {
			fmt.Printf("Failed to marshal firmware notification: %v\n", err)
			continue
		}
		topic := fmt.Sprintf("sensors/%s/firmware/notify", sensorID)
		g.mqttClient.Publish(topic, 1, false, data)
	}
	fmt.Printf("Sent firmware update notifications to %d sensors\n", len(request.TargetSensors))
}

func (g *Gateway) serveFirmwareChunked(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	pathParts := strings.Split(r.URL.Path, "/")
	if len(pathParts) < 3 {
		http.Error(w, "Invalid path", http.StatusBadRequest)
		return
	}
	firmwareID := pathParts[2]

	fw, exists := g.firmwareManager.Get(firmwareID)
	if !exists {
		http.Error(w, "Firmware not found", http.StatusNotFound)
		return
	}

	sensorID := r.URL.Query().Get("sensor_id")
	if sensorID == "" {
		http.Error(w, "sensor_id parameter required", http.StatusBadRequest)
		return
	}

	fmt.Printf("[HTTP Firmware Download] Sensor: %s, Firmware: %s, Size: %d bytes\n",
		sensorID, firmwareID, fw.Size)

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Transfer-Encoding", "chunked")
	w.Header().Set("X-Firmware-ID", fw.ID)
	w.Header().Set("X-Firmware-MD5", fw.MD5)
	w.Header().Set("X-Firmware-Size", fmt.Sprintf("%d", fw.Size))

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	totalSent := 0
	for i := 0; i < len(fw.Data); i += firmwareChunkSize {
		end := i + firmwareChunkSize
		if end > len(fw.Data) {
			end = len(fw.Data)
		}

		chunk := fw.Data[i:end]
		n, err := w.Write(chunk)
		if err != nil {
			fmt.Printf("[Firmware Stream] Error sending to %s: %v\n", sensorID, err)
			return
		}
		totalSent += n

		flusher.Flush()
		time.Sleep(1 * time.Millisecond)
	}

	fmt.Printf("[Firmware Stream Complete] Sensor: %s, Sent: %d bytes\n", sensorID, totalSent)
}

func (g *Gateway) handleHealthCheck(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Gateway OK\n")
}

func (g *Gateway) StartHTTPServer(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/firmware/", g.serveFirmwareChunked)
	mux.HandleFunc("/health", g.handleHealthCheck)

	g.httpServer = &http.Server{
		Addr:    fmt.Sprintf(":%d", g.httpPort),
		Handler: mux,
	}

	errChan := make(chan error, 1)
	go func() {
		fmt.Printf("HTTP server listening on port %d\n", g.httpPort)
		if err := g.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errChan <- err
		}
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return g.httpServer.Shutdown(shutdownCtx)
	case err := <-errChan:
		return err
	}
}

func (g *Gateway) Start(ctx context.Context) error {
	topics := map[string]byte{
		"sensors/+/telemetry":       1,
		"sensors/+/firmware/response": 1,
		"control/firmware/upload/+": 1,
		"control/firmware/request":  1,
	}

	for topic := range topics {
		switch {
		case strings.HasSuffix(topic, "/telemetry"):
			token := g.mqttClient.Subscribe(topic, 1, g.handleTelemetryMessage)
			if token.Wait() && token.Error() != nil {
				return fmt.Errorf("failed to subscribe to %s: %w", topic, token.Error())
			}
		case strings.HasSuffix(topic, "/firmware/response"):
			token := g.mqttClient.Subscribe(topic, 1, g.handleFirmwareResponse)
			if token.Wait() && token.Error() != nil {
				return fmt.Errorf("failed to subscribe to %s: %w", topic, token.Error())
			}
		case strings.Contains(topic, "control/firmware/upload"):
			token := g.mqttClient.Subscribe(topic, 2, g.handleFirmwareUpload)
			if token.Wait() && token.Error() != nil {
				return fmt.Errorf("failed to subscribe to %s: %w", topic, token.Error())
			}
		case topic == "control/firmware/request":
			token := g.mqttClient.Subscribe(topic, 2, g.handleFirmwareRequest)
			if token.Wait() && token.Error() != nil {
				return fmt.Errorf("failed to subscribe to %s: %w", topic, token.Error())
			}
		}
	}

	fmt.Println("Subscribed to MQTT topics:")
	for topic := range topics {
		fmt.Printf("  - %s\n", topic)
	}

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if g.aggregator.ShouldAggregate() {
				g.aggregateAndWrite()
			}
		}
	}
}

func (g *Gateway) aggregateAndWrite() {
	aggregates := g.aggregator.Aggregate()
	if len(aggregates) == 0 {
		return
	}

	now := time.Now()
	fmt.Printf("Aggregating %d sensors at %v\n", len(aggregates), now)

	for sensorID, data := range aggregates {
		p := influxdb2.NewPointWithMeasurement("sensor_telemetry").
			AddTag("sensor_id", sensorID).
			AddField("temperature", data["temperature"]).
			AddField("humidity", data["humidity"]).
			AddField("pressure", data["pressure"]).
			AddField("vibration", data["vibration"]).
			AddField("battery_level", data["batteryLevel"]).
			AddField("reading_count", data["count"]).
			SetTime(now)

		g.writeAPI.WritePoint(p)
	}

	g.writeAPI.Flush()
	fmt.Printf("Queued %d aggregated points to InfluxDB\n", len(aggregates))
}

func (g *Gateway) Close() {
	close(g.msgChan)
	g.wg.Wait()

	if g.mqttClient != nil && g.mqttClient.IsConnected() {
		g.mqttClient.Disconnect(1000)
	}

	if g.writeAPI != nil {
		g.writeAPI.Flush()
	}

	if g.influxClient != nil {
		g.influxClient.Close()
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
	fmt.Printf("GOMAXPROCS set to: %d\n", runtime.GOMAXPROCS(-1))

	mqttBroker := getEnv("MQTT_BROKER", "tcp://mosquitto:1883")
	influxURL := getEnv("INFLUXDB_URL", "http://influxdb:8086")
	influxToken := getEnv("INFLUXDB_TOKEN", "my-super-secret-auth-token")
	influxOrg := getEnv("INFLUXDB_ORG", "k12")
	influxBucket := getEnv("INFLUXDB_BUCKET", "sensor_data")
	workerCount := getEnvInt("WORKER_COUNT", defaultWorkerCount)
	httpPort := getEnvInt("HTTP_PORT", defaultHTTPPort)

	fmt.Println("=== Gateway Service with Firmware Distribution ===")
	fmt.Printf("MQTT Broker: %s\n", mqttBroker)
	fmt.Printf("InfluxDB URL: %s\n", influxURL)
	fmt.Printf("InfluxDB Org: %s\n", influxOrg)
	fmt.Printf("InfluxDB Bucket: %s\n", influxBucket)
	fmt.Printf("Worker Count: %d\n", workerCount)
	fmt.Printf("HTTP Port: %d\n", httpPort)
	fmt.Println()

	gateway, err := NewGateway(mqttBroker, influxURL, influxToken, influxOrg, influxBucket, workerCount, httpPort)
	if err != nil {
		fmt.Printf("Failed to create gateway: %v\n", err)
		os.Exit(1)
	}
	defer gateway.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if err := gateway.Start(ctx); err != nil {
			fmt.Printf("Gateway MQTT error: %v\n", err)
			cancel()
		}
	}()

	go func() {
		if err := gateway.StartHTTPServer(ctx); err != nil {
			fmt.Printf("Gateway HTTP error: %v\n", err)
			cancel()
		}
	}()

	fmt.Println("Gateway service started. Press Ctrl+C to stop...")
	<-sigChan
	fmt.Println("\nShutting down gateway...")
}
