PREFIX ?= $(HOME)/.local
BIN := bin/agentbus

.PHONY: build test vet install clean

build:
	@mkdir -p bin
	go build -o $(BIN) ./cmd/agentbus

test:
	go test -race -v ./...

vet:
	go vet ./...

install: build
	install -Dm755 $(BIN) $(PREFIX)/bin/agentbus

clean:
	rm -rf bin
