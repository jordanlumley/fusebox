.PHONY: test bench build dev proxy cloud demo verify clean

BIN_DIR := bin

test:
	go vet ./...
	go test -v -race -count=1 ./...

bench:
	go test -bench=BenchmarkProxyOverhead -benchmem ./internal/proxy

build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -o $(BIN_DIR)/fusebox-proxy ./cmd/fusebox-proxy
	CGO_ENABLED=0 go build -o $(BIN_DIR)/fusebox-cloud ./cmd/fusebox-cloud
	CGO_ENABLED=0 go build -o $(BIN_DIR)/fusebox-chaos ./cmd/fusebox-chaos

proxy:
	go run ./cmd/fusebox-proxy

cloud:
	START_MOCK_UPSTREAM=true SEED_DEMO=true go run ./cmd/fusebox-cloud

dev: build
	@echo "Starting Fusebox Cloud (:4200 + mock upstream :4300) and Proxy (:4100)..."
	@trap 'kill 0' INT TERM EXIT; \
	START_MOCK_UPSTREAM=true SEED_DEMO=true ./$(BIN_DIR)/fusebox-cloud & \
	sleep 0.5; \
	UPSTREAM_URL=http://127.0.0.1:4300 CLOUD_URL=http://127.0.0.1:4200 ./$(BIN_DIR)/fusebox-proxy & \
	wait

demo:
	go run ./cmd/fusebox-chaos -scenario=all

verify:
	@curl -sf http://127.0.0.1:4200/api/v1/audit/verify && echo ""

clean:
	rm -rf $(BIN_DIR)
