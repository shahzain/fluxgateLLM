#!/usr/bin/env bash
# Thin wrapper around the cross-platform Go orchestrator:
#   ./scripts/bench-live.sh [loadgen flags...]
# Defaults: 2000 streams for 30s over h2c; extra flags are appended and win.
set -euo pipefail
cd "$(dirname "$0")/.."
exec go run ./cmd/loadgen --spawn --concurrency 2000 --duration 30s --report-out docs/latest_bench.md "$@"
