GO        ?= go
BINARY    := metricstream
PKG       := ./...
GOLANGCI  := golangci-lint

.PHONY: all build test race vet fmt fmt-check lint tidy run up down docker clean

all: build

## build: compile the binary into ./bin
build:
	$(GO) build -trimpath -o bin/$(BINARY) ./cmd/metricstream

## test: run the unit test suite (no external services required)
test:
	$(GO) test $(PKG)

## race: run tests under the race detector
race:
	$(GO) test -race $(PKG)

## vet: run go vet
vet:
	$(GO) vet $(PKG)

## fmt: format all Go files in place
fmt:
	gofmt -w .

## fmt-check: fail if any Go file is not gofmt-clean
fmt-check:
	@out="$$(gofmt -l .)"; \
	if [ -n "$$out" ]; then \
		echo "gofmt needed on:"; echo "$$out"; exit 1; \
	fi

## lint: run golangci-lint
lint:
	$(GOLANGCI) run

## tidy: tidy go.mod / go.sum
tidy:
	$(GO) mod tidy

## run: run the service locally (expects env configured)
run:
	$(GO) run ./cmd/metricstream

## up: start NATS + TimescaleDB + service via docker-compose
up:
	docker compose up --build

## down: stop docker-compose and remove volumes
down:
	docker compose down -v

## docker: build the container image
docker:
	docker build -t $(BINARY):latest .

## clean: remove build artifacts
clean:
	rm -rf bin
