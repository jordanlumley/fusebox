.PHONY: test bench build verify run demo clean

BIN_DIR := bin
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

test:
	go vet ./...
	go test -v -race -count=1 ./...

bench:
	go test -bench=BenchmarkProxyOverhead -benchmem ./internal/proxy

build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/fusebox-proxy ./cmd/fusebox-proxy
	CGO_ENABLED=0 go build -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/fusebox-chaos ./cmd/fusebox-chaos

verify: test build bench

run: build
	./$(BIN_DIR)/fusebox-proxy

demo: build
	@echo "Running standalone zero-cost Fusebox demo (mock upstream :4300 -> fusebox-proxy :4100)..."
	@trap 'kill 0' INT TERM EXIT; \
	./$(BIN_DIR)/fusebox-chaos -serve-mock -mock-port=4300 & \
	sleep 0.4; \
	UPSTREAM_URL=http://127.0.0.1:4300 POLICY_FILE=./fusebox.yaml ./$(BIN_DIR)/fusebox-proxy & \
	sleep 0.4; \
	./$(BIN_DIR)/fusebox-chaos -proxy=http://127.0.0.1:4100 -scenario=all

clean:
	rm -rf $(BIN_DIR)
