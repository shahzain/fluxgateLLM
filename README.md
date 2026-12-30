# fluxgate-llm

A high-concurrency gateway for LLM token streams, written in Go. It sits between thousands of SSE clients and upstream inference providers and solves four problems that generic reverse proxies don't:

1. **Slow-consumer OOM.** Unread tokens pile up in unbounded buffers until the process dies. fluxgate gives every stream a fixed-size pooled ring buffer that *coalesces* token deltas under pressure, evicts clients that stall, and cancels the upstream request so no GPU time is wasted.
2. **Blind rate limiting.** LLM capacity is tokens/minute, and output length is unknown up front. fluxgate runs dual RPM+TPM token buckets, *reserves* `prompt + max_tokens` at admission, and *refunds* the unused part when the stream ends, errors or is cancelled.
3. **Brownouts before the first token.** It fails over between providers (OpenAI, Anthropic and Gemini wire formats, normalised to one client contract) on 429/5xx/dial errors/TTFT timeouts, *only before the first content byte*. After that, errors are surfaced, never retried mid-sentence. A rolling circuit breaker keeps failing upstreams out of rotation.
4. **Blind observability.** It exports TTFT, TPOT, proxy overhead, coalesced/evicted counts, token refunds and breaker state (Prometheus), plus OpenTelemetry traces.

```text
 clients (h1 / h2c SSE) ─► [ auth ► token estimate ► RPM+TPM lease ► router + breaker ] ─► OpenAI / Anthropic / Gemini
                                                                          │
                                       ring buffer (bounded, pooled, coalescing) ─► write-deadline pump ─► client
```

More detail: [docs/architecture.md](docs/architecture.md) (state machines, memory bound, trade-offs). Measurements: [docs/benchmarks.md](docs/benchmarks.md).

## Measured results

Measured on a Windows 11 laptop (i7-1355U, 12 logical CPUs, 64 GB) with the load generator, gateway and both mock upstreams all on the same machine. Full method and caveats are in [docs/benchmarks.md](docs/benchmarks.md).

| Concurrent streams (70% fast / 20% slow / 10% abort) | 2,000 | 5,000 | 10,000 |
|---|---|---|---|
| Fast streams completed / failed | 10,772 / 0 | 12,274 / 0 | 20,534 / 0 |
| Client TTFT p50 / p99 | 141 / 580 ms | 553 / 1,964 ms | 857 / 3,704 ms |
| Peak gateway heap in use | 241 MiB | 633 MiB | 1,230 MiB |
| Goroutines: peak → after drain (baseline 10) | 6,022 → 13 | 15,049 → 13 | 30,042 → 13 |
| Live heap after drain | 34 MiB | 42 MiB | 53 MiB |
| Streams left active anywhere after drain | 0 | 0 | 0 |
| Health assertions | PASS | PASS | PASS |

Latency at 5k–10k is dominated by one laptop CPU running all four processes, so read it as a floor on hardware needs, not as gateway capacity. The same 2,000 streams over HTTP/1.1 on Windows fail 83–99% of the time (connection refusals and port exhaustion), which is why the gateway, the mocks and the load generator speak cleartext HTTP/2 (h2c) by default.

Hot-path microbenchmarks (same host): token estimator 38–672 ns with **0 allocs**, ring push+pop 38 ns with 0 allocs, coalescing push 30 ns, limiter acquire+commit 135 ns across 1,000 tenants.

## 60-second quickstart

Requirements: Go 1.26+ (developed on 1.26.4). Docker is optional.

```bash
# 1. Build and verify (gofmt, vet, race tests, redis-tag compile check, benchmarks smoke run)
./scripts/verify.sh

# 2. Self-contained end-to-end benchmark: builds + starts 2 mock upstreams and the gateway,
#    runs 2,000 mixed streams over h2c, captures CPU/heap pprof, prints a Markdown report.
make bench-live                     # = go run ./cmd/loadgen --spawn --concurrency 2000 --duration 30s ...
make bench-live STREAMS=10000 DURATION=45s

# 3. Or run the pieces by hand (three terminals):
go run ./cmd/mock-upstream --addr 127.0.0.1:9001 --provider openai --unpaced-at-tokens 1000
go run ./cmd/mock-upstream --addr 127.0.0.1:9002 --provider anthropic --unpaced-at-tokens 1000
go run ./cmd/fluxgate --config deploy/config.chaos.yaml

curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Authorization: Bearer fg_chaos_demo' -H 'Content-Type: application/json' \
  -d '{"model":"gpt-x","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"hi"}]}'

curl -s http://127.0.0.1:9090/metrics | grep fluxgate_      # golden signals
```

Observability and Redis stack (needs Docker):

```bash
make up                  # Prometheus :9091, Grafana :3000 (dashboard "Fluxgate LLM Golden Signals"), Jaeger :16686, Redis :6379
make test-redis          # FLUXGATE_REDIS_ADDR=localhost:6379 go test -tags redis ./internal/ratelimit
make down
```

> Verified on the benchmark machine: all four containers start, the Redis-backed limiter tests pass against the live container, Grafana is healthy with the dashboard provisioned, and the Jaeger UI responds. Not yet verified: Prometheus scraping a live gateway (the target was `down` because no gateway was running) and trace export from a live gateway to Jaeger. See "Not measured" in `docs/benchmarks.md`.

## Make targets

| Target | What it does |
|---|---|
| `make verify` | The full gate: `./scripts/verify.sh` |
| `make test` | `go test -race -count=1 ./...` (includes a ~4 s in-process chaos test; smaller under `-short`) |
| `make test-chaos` | Larger in-process chaos run: 1,000 mixed streams for 5 s over h2c and HTTP/1.1 |
| `make bench-micro` | Microbenchmarks with `-benchmem` |
| `make bench-live` / `make chaos` | Spawned end-to-end chaos benchmark (`STREAMS=`, `DURATION=`, `REPORT=`) |
| `make bench` | `bench-micro` then `bench-live` |
| `make loadgen` | loadgen against an already-running gateway |
| `make up` / `make down` / `make test-redis` | Compose stack and Redis-backed limiter test |

## Layout

```text
cmd/fluxgate        gateway binary (public :8080, admin :9090 with /metrics and /debug/pprof)
cmd/mock-upstream   fault-injecting synthetic LLM server (OpenAI, Anthropic and Gemini SSE; /stats)
cmd/loadgen         chaos load generator (+ --spawn orchestration and pprof capture)
internal/protocol   canonical event model, low-alloc SSE scanner, provider codecs
internal/buffer     pooled ring buffer, coalescing, backpressure pump
internal/ratelimit  zero-alloc estimator, 64-shard RPM+TPM limiter with refunds, optional Redis/Lua
internal/router     circuit breaker and pre-first-token failover
internal/proxy      HTTP handler and middleware
internal/telemetry  Prometheus metrics, OpenTelemetry tracing
internal/httpx      h1 + h2c protocol helpers
internal/loadgen    load-generation engine, health assertions, report
deploy/             Prometheus, Grafana (provisioned dashboard), example chaos config
docs/               architecture, benchmarks, raw reports and pprof captures
```

## Configuration

See [`config.example.yaml`](config.example.yaml); every key is optional and defaults to the values in `internal/config`. Environment overrides include `FLUXGATE_LISTEN_ADDR`, `FLUXGATE_ADMIN_ADDR`, `FLUXGATE_MAX_CLIENT_STALL`, `FLUXGATE_WRITE_FLUSH_TIMEOUT`, `FLUXGATE_H2C` and `FLUXGATE_OTLP_ENDPOINT`. Clients authenticate as a tenant with `Authorization: Bearer fg_<tenant>_<secret>` (or `X-Fluxgate-Tenant`); the tenant selects a rate-limit tier. The secret part is not verified in this version, so put real authentication in front of the gateway.

## Limitations

- The in-process limiter is per gateway instance. A Redis/Lua backend exists (`-tags redis`) and is compile-checked in CI, but it is not wired into the gateway config yet.
- All benchmarks use synthetic mock upstreams on a single host; no real-provider latency numbers are claimed.
- Gemini is implemented as a codec, but the end-to-end failover tests and benchmarks use the OpenAI and Anthropic paths.
