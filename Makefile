.PHONY: build test test-quick lint run clean fmt vet docker help install-hooks dev bench-compare

.DEFAULT_GOAL := help

APP_NAME := lattice
BUILD_DIR := ./bin
VERSION := 0.1.0
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
BUILD_DATE := $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
LDFLAGS := -ldflags "-X main.version=$(VERSION) -X main.gitCommit=$(GIT_COMMIT) -X main.buildDate=$(BUILD_DATE)"

## Build the binary
build:
	@echo "Building $(APP_NAME)..."
	@mkdir -p $(BUILD_DIR)
	go build $(LDFLAGS) -o $(BUILD_DIR)/$(APP_NAME) ./cmd/$(APP_NAME)

## Build for multiple platforms
build-all:
	@echo "Building for multiple platforms..."
	@mkdir -p $(BUILD_DIR)
	GOOS=linux GOARCH=amd64 go build $(LDFLAGS) -o $(BUILD_DIR)/$(APP_NAME)-linux-amd64 ./cmd/$(APP_NAME)
	GOOS=linux GOARCH=arm64 go build $(LDFLAGS) -o $(BUILD_DIR)/$(APP_NAME)-linux-arm64 ./cmd/$(APP_NAME)
	GOOS=darwin GOARCH=amd64 go build $(LDFLAGS) -o $(BUILD_DIR)/$(APP_NAME)-darwin-amd64 ./cmd/$(APP_NAME)
	GOOS=darwin GOARCH=arm64 go build $(LDFLAGS) -o $(BUILD_DIR)/$(APP_NAME)-darwin-arm64 ./cmd/$(APP_NAME)

## Run tests (use PKG=./internal/router for specific package)
test:
ifdef PKG
	go test -v -race -cover $(PKG)
else
	go test -v -race -cover ./...
endif

## Run quick tests (no race detector)
test-quick:
ifdef PKG
	go test -cover $(PKG)
else
	go test -cover ./...
endif

## Run tests with coverage report
test-coverage:
	go test -v -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

## Run benchmarks
bench:
	go test -bench=. -benchmem ./...

## Compare benchmarks against baseline (run 'make bench > old.txt' first, then change code and run 'make bench-compare')
bench-compare:
	@command -v benchstat >/dev/null 2>&1 || (echo "Installing benchstat..." && go install golang.org/x/perf/cmd/benchstat@latest)
	go test -bench=. -benchmem -count=6 ./... > new.txt
	@test -f old.txt || (echo "No old.txt baseline found. Run: make bench-baseline"; exit 1)
	benchstat old.txt new.txt

## Save benchmark baseline for comparison
bench-baseline:
	go test -bench=. -benchmem -count=6 ./... > old.txt
	@echo "Baseline saved to old.txt. Make changes, then run: make bench-compare"

## Run linter
lint:
	golangci-lint run ./...

## Format code
fmt:
	go fmt ./...
	goimports -w .

## Run go vet
vet:
	go vet ./...

## Run the application
run:
	go run ./cmd/$(APP_NAME)

## Run with example config
run-example:
	go run ./cmd/$(APP_NAME) -c configs/example.yaml

## Clean build artifacts
clean:
	rm -rf $(BUILD_DIR)
	rm -f coverage.out coverage.html

## Tidy dependencies
tidy:
	go mod tidy

## Download dependencies
deps:
	go mod download

## Generate code
generate:
	go generate ./...

## Docker build
docker:
	docker build -t $(APP_NAME):$(VERSION) .

## Docker run
docker-run:
	docker run -p 8080:8080 -p 15000:15000 $(APP_NAME):$(VERSION)

## Install development tools
tools:
	go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	go install golang.org/x/tools/cmd/goimports@latest

## Run with auto-rebuild on file changes (requires air: go install github.com/air-verse/air@latest)
dev:
	@command -v air >/dev/null 2>&1 && air -c /dev/stdin <<< '{"root":".","build":{"cmd":"go build $(LDFLAGS) -o $(BUILD_DIR)/$(APP_NAME) ./cmd/$(APP_NAME)","bin":"$(BUILD_DIR)/$(APP_NAME)","include_ext":["go","yaml"],"exclude_dir":["bin","vendor",".git"]}}' \
	|| (echo "air not found. Install it with: go install github.com/air-verse/air@latest"; \
	    echo "Falling back to watchexec..."; \
	    command -v watchexec >/dev/null 2>&1 && watchexec -e go,yaml -- make run \
	    || (echo "Neither air nor watchexec found."; \
	        echo "Install one of:"; \
	        echo "  go install github.com/air-verse/air@latest"; \
	        echo "  brew install watchexec  OR  cargo install watchexec-cli"; \
	        exit 1))

## Run all checks before commit
check: fmt vet lint test

## Install git pre-commit hook
install-hooks:
	@echo "Installing pre-commit hook..."
	@mkdir -p .git/hooks
	@printf '#!/bin/sh\nmake fmt && make vet\n' > .git/hooks/pre-commit
	@chmod +x .git/hooks/pre-commit
	@echo "Pre-commit hook installed."

## Show available targets
help:
	@echo "Available targets:"
	@awk '/^## /{desc=substr($$0,4)} /^[a-zA-Z_-]+:/{if(desc){printf "  %-15s %s\n", $$1, desc; desc=""}}' $(MAKEFILE_LIST)
