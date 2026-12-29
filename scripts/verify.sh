#!/usr/bin/env bash
set -euo pipefail

echo "==> [1/4] Checking gofmt formatting..."
UNFORMATTED=$(gofmt -s -l .)
if [[ -n "${UNFORMATTED}" ]]; then
  echo "ERROR: Unformatted Go files detected:"
  echo "${UNFORMATTED}"
  exit 1
fi

echo "==> [2/4] Running go vet..."
go vet ./...

echo "==> [3/4] Running test suite with race detector..."
go test -race -count=1 -timeout=120s ./...

echo "==> [4/4] Running hot-path allocation benchmarks (smoke run)..."
go test -run=^$ -bench=. -benchmem -benchtime=100ms ./internal/... || true

echo "ALL VERIFICATION CHECKS PASSED."