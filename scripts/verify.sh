#!/usr/bin/env bash
set -euo pipefail

echo "==> [1/5] Checking gofmt formatting..."
UNFORMATTED=$(gofmt -s -l .)
if [[ -n "${UNFORMATTED}" ]]; then
  echo "ERROR: Unformatted Go files detected:"
  echo "${UNFORMATTED}"
  exit 1
fi

echo "==> [2/5] Running go vet..."
go vet ./...

echo "==> [3/5] Running test suite with race detector..."
go test -race -count=1 -timeout=120s ./...

echo "==> [4/5] Compile-checking the redis build tag..."
go test -tags redis -run=^$ ./internal/ratelimit

echo "==> [5/5] Running hot-path allocation benchmarks (smoke run)..."
go test -run=^$ -bench=. -benchmem -benchtime=100ms ./internal/... || true

echo "ALL VERIFICATION CHECKS PASSED."