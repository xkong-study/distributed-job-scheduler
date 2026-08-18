.PHONY: build test lint run clean docker

APP_NAME := job-scheduler
BUILD_DIR := ./build

build:
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/scheduler ./cmd/scheduler
	go build -o $(BUILD_DIR)/worker ./cmd/worker

test:
	go test -v -race -coverprofile=coverage.out ./...

lint:
	golangci-lint run ./...

run-scheduler:
	go run ./cmd/scheduler

run-worker:
	go run ./cmd/worker

docker:
	docker build -t $(APP_NAME):latest .
	docker-compose up -d

clean:
	rm -rf $(BUILD_DIR) coverage.out

proto:
	protoc --go_out=. --go-grpc_out=. api/proto/scheduler.proto
