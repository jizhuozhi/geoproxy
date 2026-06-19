.PHONY: all build test test-race test-e2e bench clean run-beijing run-singapore proto fmt vet lint

all: vet test build

build:
	go build -o bin/geoproxy ./cmd/geoproxy

# Standard test pass: -race + -count=1 across the whole tree.
test:
	go test -race -count=1 ./...

# Verbose, single-pass tests for development.
test-v:
	go test -v -race -count=1 ./...

# Stress: re-run the entire suite multiple times to flush flakes.
test-race:
	go test -race -count=10 -timeout=300s ./...

# E2E only — useful when iterating on cross-region behavior.
test-e2e:
	go test -race -count=1 -timeout=120s ./e2e/...

# Per-package focused runs.
test-crdt:
	go test -race -count=1 ./internal/crdt/...

test-wal:
	go test -race -count=1 ./internal/wal/...

test-snapshot:
	go test -race -count=1 ./internal/snapshot/...

run-beijing: build
	./bin/geoproxy --config config/geoproxy-beijing.yaml

run-singapore: build
	./bin/geoproxy --config config/geoproxy-singapore.yaml

# Regenerate proto Go bindings (proto3, paths=source_relative).
# Requires:
#   protoc                     v3.21+
#   protoc-gen-go              latest
#   protoc-gen-go-grpc         v1.4.0  (newer needs Go 1.25)
proto:
	protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/geoproxy.proto

clean:
	rm -rf bin/

fmt:
	go fmt ./...

vet:
	go vet ./...
