.PHONY: all build build-simulator build-gateway proto clean docker-up docker-down docker-build test

all: build

build: build-simulator build-gateway

build-simulator:
	go build -o bin/sensor-simulator ./cmd/sensor-simulator

build-gateway:
	go build -o bin/gateway ./cmd/gateway

proto:
	protoc --go_out=. --go_opt=paths=source_relative proto/telemetry.proto

clean:
	rm -rf bin/
	rm -f proto/*.pb.go

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

docker-build:
	docker-compose build

test:
	go test ./...

run-simulator: build-simulator
	./bin/sensor-simulator

run-gateway: build-gateway
	./bin/gateway
