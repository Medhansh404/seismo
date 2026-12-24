MODULE := github.com/Medhansh404/seismo
BINARY := bin/seismo
ENTRYPOINT := ./cmd/seismo

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "0.1.0-dev")
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo "none")
BUILD_DATE ?= $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")

LDFLAGS := -s -w \
	-X $(MODULE)/internal/version.Version=$(VERSION) \
	-X $(MODULE)/internal/version.Commit=$(COMMIT) \
	-X $(MODULE)/internal/version.BuildDate=$(BUILD_DATE)

.PHONY: build test test-race bench vet fmt-check check docker clean

build:
	@mkdir -p bin
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) $(ENTRYPOINT)

test:
	go test ./...

test-race:
	go test -race -cover ./...

bench:
	go test -bench=. -benchmem ./internal/profiler ./internal/ingest

vet:
	go vet ./...

fmt-check:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted Go files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

check: fmt-check vet test build

docker:
	docker build -t seismo:dev .

clean:
	rm -rf bin
