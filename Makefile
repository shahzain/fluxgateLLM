.PHONY: all fmt vet test test-chaos test-redis bench bench-micro bench-live chaos loadgen build verify mock up down tidy clean

GO ?= go

# bench-live / chaos parameters (override: make bench-live STREAMS=10000 DURATION=45s)
STREAMS  ?= 2000
DURATION ?= 30s
REPORT   ?= docs/latest_bench.md

all: verify

fmt:
	gofmt -s -w .

vet:
	$(GO) vet ./...

test:
	$(GO) test -race -count=1 ./...

# Longer in-process chaos run than the default `go test` (which already runs a
# smaller one): 1,000 mixed streams for 5s over h2c and HTTP/1.1.
test-chaos:
	FLUXGATE_CHAOS_STREAMS=1000 FLUXGATE_CHAOS_DURATION=5 $(GO) test -race -count=1 -timeout 300s -run 'TestChaos' -v ./internal/loadgen

# Needs `make up` (Redis on :6379).
test-redis:
	FLUXGATE_REDIS_ADDR=localhost:6379 $(GO) test -race -count=1 -tags redis ./internal/ratelimit

# Microbenchmarks (SSE scanner, estimator, limiter, ring buffer).
bench-micro:
	$(GO) test -run='^$$
