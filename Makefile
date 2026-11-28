.DEFAULT_GOAL := help
.PHONY: help tidy fmt vet lint test cover build run-api run-worker up down logs scale

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

tidy: ## Resolve dependencies and generate go.sum
	go mod tidy

fmt: ## Format the code
	gofmt -w .

vet: ## Run go vet
	go vet ./...

lint: ## Run golangci-lint
	golangci-lint run

test: ## Run unit tests with the race detector
	go test -race ./...

cover: ## Run tests and print coverage
	go test -race -coverprofile=coverage.out ./... && go tool cover -func=coverage.out | tail -n 1

build: ## Build both binaries into ./bin
	go build -o bin/api ./cmd/api && go build -o bin/worker ./cmd/worker

run-api: ## Run the API locally
	go run ./cmd/api

run-worker: ## Run a worker locally
	go run ./cmd/worker

up: ## Start the full stack with Docker Compose
	docker compose up --build -d

down: ## Stop the stack and remove volumes
	docker compose down -v

logs: ## Tail API and worker logs
	docker compose logs -f api worker

scale: ## Scale workers: make scale N=5
	docker compose up -d --scale worker=$(N)
