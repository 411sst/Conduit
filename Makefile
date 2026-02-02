APP_NAME=conduit

.PHONY: build run test fmt tidy

build:
	go build -o bin/$(APP_NAME) ./cmd/server

run:
	go run ./cmd/server

test:
	go test ./...

fmt:
	go fmt ./...

tidy:
	go mod tidy
