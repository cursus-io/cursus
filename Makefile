APP_NAME := cursus
CLI_NAME := cursus-cli
OPERATOR_CLI_NAME := cursusctl
STORAGE_NAME := cursus-storage

GO := go
GOLINT := golangci-lint
GOLINT_VERSION := v2.14.0
TEST_FLAGS := -v -race
VERSION := $(shell cat VERSION)
REVISION := $(shell git rev-parse --verify HEAD 2>/dev/null || echo unknown)
BUILD_FLAGS := -ldflags="-s -w -X github.com/cursus-io/cursus/pkg/buildinfo.Version=$(VERSION) -X github.com/cursus-io/cursus/pkg/buildinfo.Revision=$(REVISION)"

E2E_COMPOSE_FILE := test/e2e/docker-compose.yml
COMPOSE_PROJECT := e2e
BROKER_CONTAINER := broker

ifeq (, $(shell docker compose version 2>/dev/null))
	DOCKER_COMPOSE := docker-compose
else
	DOCKER_COMPOSE := docker compose
endif

.PHONY: all
all: build

.PHONY: lint
lint: tools
	@echo "Running linter..."
	$(GOLINT) run ./...

.PHONY: test
test:
	@echo "Running unit tests..."
	$(GO) test $(TEST_FLAGS) $(shell go list ./... | grep -v /test/e2e)

.PHONY: e2e
e2e: e2e-build e2e-up
	@echo "Running E2E tests..."
	$(call run_e2e_test,CURSUS_INTEGRATION_ADDRS=localhost:10000 $(GO) test -v -race -timeout 10m ./sdk -run '^TestTransactionalProducerAgainstBroker$$' -count=1 && $(GO) test -v -race -timeout 10m ./test/e2e/...)

.PHONY: e2e-verbose
e2e-verbose: e2e-build e2e-up
	@echo "Running E2E tests (verbose)..."
	$(call run_e2e_test,CURSUS_INTEGRATION_ADDRS=localhost:10000 $(GO) test -v -race -timeout 10m ./sdk -run '^TestTransactionalProducerAgainstBroker$$' -count=1 && $(GO) test -v -race -timeout 10m ./test/e2e/...)

.PHONY: e2e-coverage
e2e-coverage: e2e-build e2e-up
	@echo "Running E2E tests with coverage..."
	$(call run_e2e_test,$(GO) test -v -timeout 10m -coverprofile=e2e-coverage.out ./test/e2e/...)
	@echo "E2E coverage report saved to e2e-coverage.out"

define run_e2e_test
	@bash -c '\
	set -e; \
	$1 || EXIT=$$?; \
	if [ -n "$$EXIT" ]; then \
		echo "Tests failed with exit code $$EXIT, showing logs..."; \
		$(MAKE) e2e-logs; \
		$(MAKE) e2e-clean; \
		exit $$EXIT; \
	fi; \
	$(MAKE) e2e-clean; \
	'
endef

.PHONY: e2e-build
e2e-build:
	@echo "Building E2E test images..."
	$(DOCKER_COMPOSE) -p $(COMPOSE_PROJECT) -f $(E2E_COMPOSE_FILE) build

.PHONY: e2e-up
e2e-up:
	@echo "Starting E2E test containers..."
	$(DOCKER_COMPOSE) -p $(COMPOSE_PROJECT) -f $(E2E_COMPOSE_FILE) up -d
	@echo "Waiting for broker container to become healthy..."
	@bash -c '\
	for i in $$(seq 1 60); do \
		STATUS=$$(docker inspect --format="{{.State.Health.Status}}" $(BROKER_CONTAINER) 2>/dev/null || echo "starting"); \
		if [ "$$STATUS" = "healthy" ]; then \
			echo "Broker is healthy"; \
			exit 0; \
		fi; \
		echo "Broker status=$$STATUS (retry $$i)"; \
		sleep 2; \
	done; \
	echo "Broker failed to become healthy"; \
	$(MAKE) e2e-logs; \
	exit 1 \
	'

.PHONY: e2e-clean
e2e-clean:
	@echo "Cleaning E2E test environment..."
	$(DOCKER_COMPOSE) -p $(COMPOSE_PROJECT) -f $(E2E_COMPOSE_FILE) down -v
	-docker run --rm -v $(PWD)/test/logs:/logs alpine:3.20 rm -rf /logs/* || true

.PHONY: e2e-logs
e2e-logs:
	@echo "Showing E2E test logs..."
	@echo "=== Broker logs ==="
	-docker logs $(BROKER_CONTAINER) 2>&1 || echo "Broker container not found"

.PHONY: bench
bench:
	@bash -c '\
	set -euo pipefail; \
	compose="docker compose -f test/docker-compose.yml"; \
	status=0; \
	log_file=$$(mktemp); \
	echo "[MAKE] Running benchmark with docker-compose..."; \
	$$compose down -v --remove-orphans >/dev/null 2>&1 || true; \
	$$compose up -d --build --remove-orphans || status=$$?; \
	if [ "$$status" -eq 0 ]; then \
		deadline=$$((SECONDS + 180)); \
		while true; do \
			publisher_status=$$(docker inspect -f "{{.State.Status}}" bench-publisher 2>/dev/null || echo missing); \
			consumer_status=$$(docker inspect -f "{{.State.Status}}" bench-consumer 2>/dev/null || echo missing); \
			if [ "$$publisher_status" = "exited" ] && [ "$$consumer_status" = "exited" ]; then \
				break; \
			fi; \
			if [ "$$SECONDS" -ge "$$deadline" ]; then \
				echo "[MAKE] Benchmark timed out: publisher=$$publisher_status consumer=$$consumer_status"; \
				status=124; \
				break; \
			fi; \
			sleep 2; \
		done; \
	fi; \
	if [ "$$status" -eq 0 ]; then \
		publisher_code=$$(docker inspect -f "{{.State.ExitCode}}" bench-publisher 2>/dev/null || echo 127); \
		consumer_code=$$(docker inspect -f "{{.State.ExitCode}}" bench-consumer 2>/dev/null || echo 127); \
		if [ "$$publisher_code" != "0" ] || [ "$$consumer_code" != "0" ]; then \
			echo "[MAKE] Benchmark container failure: publisher=$$publisher_code consumer=$$consumer_code"; \
			status=1; \
		fi; \
	fi; \
	echo "[MAKE] Benchmark logs:"; \
	$$compose logs | tee "$$log_file" || true; \
	if grep -Eiq "benchmark incomplete|verify failed|Failed messages[[:space:]]*: [1-9][0-9]*|Message missing[[:space:]]*: [1-9][0-9]*|Duplicate \\(MessageID\\)[[:space:]]*: [1-9][0-9]*|Duplicate \\(Offset\\)[[:space:]]*: [1-9][0-9]*|(^|[[:space:]])(panic:|\\[FATAL\\]|FATAL:|fatal error:|level=fatal)([[:space:]]|$$)" "$$log_file"; then \
		echo "[MAKE] Benchmark failure marker found in logs"; \
		status=1; \
	fi; \
	rm -f "$$log_file"; \
	cleanup_status=0; \
	$$compose down -v --remove-orphans || cleanup_status=$$?; \
	if [ "$$cleanup_status" -ne 0 ]; then \
		echo "[MAKE] Benchmark cleanup failed: status=$$cleanup_status"; \
		if [ "$$status" -eq 0 ]; then \
			status=$$cleanup_status; \
		fi; \
	fi; \
	exit "$$status"; \
	'
.PHONY: bench-disk
bench-disk:
	@echo "Running disk I/O benchmarks..."
	$(GO) test ./pkg/disk/ -bench=. -benchmem -count=3 -timeout=120s

.PHONY: bench-serialize
bench-serialize:
	@echo "Running serialization benchmarks..."
	$(GO) test ./pkg/disk/ -bench=BenchmarkSerializeDiskMessage -benchmem -count=5 -timeout=60s

.PHONY: build
build: build-api build-cli build-cursusctl build-storage

.PHONY: build-api
build-api:
	@echo "Building API server..."
	CGO_ENABLED=0 $(GO) build $(BUILD_FLAGS) -o bin/$(APP_NAME) ./cmd/broker

.PHONY: build-cli
build-cli:
	@echo "Building local storage shell..."
	CGO_ENABLED=0 $(GO) build $(BUILD_FLAGS) -o bin/$(CLI_NAME) ./cmd/cli

.PHONY: build-cursusctl
build-cursusctl:
	@echo "Building Wire v2 operator CLI..."
	CGO_ENABLED=0 $(GO) build $(BUILD_FLAGS) -o bin/$(OPERATOR_CLI_NAME) ./cmd/cursusctl

.PHONY: build-storage
build-storage:
	@echo "Building storage maintenance CLI..."
	CGO_ENABLED=0 $(GO) build $(BUILD_FLAGS) -o bin/$(STORAGE_NAME) ./cmd/storage

.PHONY: build-linux
build-linux:
	@echo "Building for Linux..."
	CGO_ENABLED=0 GOOS=linux $(GO) build $(BUILD_FLAGS) -o bin/$(APP_NAME)-linux ./cmd/broker
	CGO_ENABLED=0 GOOS=linux $(GO) build $(BUILD_FLAGS) -o bin/$(CLI_NAME)-linux ./cmd/cli
	CGO_ENABLED=0 GOOS=linux $(GO) build $(BUILD_FLAGS) -o bin/$(OPERATOR_CLI_NAME)-linux ./cmd/cursusctl
	CGO_ENABLED=0 GOOS=linux $(GO) build $(BUILD_FLAGS) -o bin/$(STORAGE_NAME)-linux ./cmd/storage

.PHONY: clean
clean:
	@echo "Cleaning build artifacts..."
	rm -rf bin/*
	rm -f coverage.out e2e-coverage.out

.PHONY: run
run:
	@echo "Running broker..."
	$(GO) run ./cmd/broker

.PHONY: cli
cli:
	@echo "Running local storage shell..."
	$(GO) run ./cmd/cli

.PHONY: tools
tools:
	@echo "Installing/updating tools..."
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLINT_VERSION)
  
.PHONY: fmt  
fmt:  
	@echo "Formatting code..."  
	$(GO) fmt ./...  
  
.PHONY: coverage
coverage:
	@echo "Running tests with coverage..."
	$(GO) test $(TEST_FLAGS) -coverprofile=coverage.out $(shell go list ./... | grep -v -E '/test/|/examples/|/cmd/|/bench$$')
	@echo "Coverage report saved to coverage.out"
  
.PHONY: help  
help:  
	@echo "Makefile commands:"  
	@echo "  make lint            Run linter"  
	@echo "  make test            Run unit tests"  
	@echo "  make e2e             Run E2E tests (builds images first)"  
	@echo "  make e2e-verbose     Run E2E tests with race detection" 
	@echo "  make e2e-logs        Show E2E test container logs" 
	@echo "  make bench           Run end-to-end benchmarks (Docker)"
	@echo "  make bench-disk      Run disk I/O benchmarks (Go test)"
	@echo "  make bench-serialize Run serialization benchmarks"
	@echo "  make build           Build all binaries for current OS"
	@echo "  make build-cursusctl Build the Wire v2 operator CLI"
	@echo "  make build-storage   Build the storage maintenance CLI"
	@echo "  make build-linux     Cross-compile for Linux amd64"
	@echo "  make clean           Remove build artifacts"
	@echo "  make run             Run broker in dev mode"
	@echo "  make cli             Run the local storage shell"
	@echo "  make tools           Install or update development tools"
	@echo "  make fmt             Format code according to Go standards"
	@echo "  make coverage        Run tests with coverage report"
