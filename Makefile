PREFIX ?= $(HOME)/.local
BIN := bin/agentbus
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)

.PHONY: build test vet install clean

build:
	@mkdir -p bin
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/agentbus

test:
	go test -race -count=1 -v ./...

vet:
	go vet ./...

install: build
	install -Dm755 $(BIN) $(PREFIX)/bin/agentbus

clean:
	rm -rf bin dist
