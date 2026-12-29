# SPEC.md — fluxgate-llm: High-Throughput LLM Streaming & Backpressure Gateway

## 1. Mission & Strategic Goal (What We Are Trying to Achieve)

### 1.1 Engineering Purpose
`fluxgate-llm` is a production-grade, high-concurrency L7 inference streaming gateway written in Go 1.26+ (developed on `go1.26.4`). It sits between thousands of concurrent AI clients/agents (over HTTP/1.1 & HTTP/2 Server-Sent Events) and upstream LLM inference clusters (OpenAI, Anthropic, Gemini, vLLM, SGLang, or synthetic fault-injecting upstreams).

### 1.2 The Four Production Failures We Are Solving
Standard reverse proxies (NGINX, Envoy, basic Go `httputil.ReverseProxy`) are designed for short-lived HTTP request/response cycles or static byte streams—not 30-to-180-second stateful LLM token streams where every generated token costs expensive GPU HBM/compute time. Under heavy load, naive LLM gateways fail in four specific ways:

1. **Slow-Consumer OOM (Out-of-Memory) Cascades:**
   An upstream vLLM/API server streams tokens at 80–200 tokens/sec, while thousands of mobile, browser, or overloaded agent clients read over stalled TCP connections (1 KB/s or frozen sockets). Naive proxies buffer unread SSE frames in unbounded Go channels or growing heap slices until RSS memory explodes and the Linux OOM-killer terminates the entire gateway.
   *Our solution:* Per-stream fixed-capacity ring buffers allocated from `sync.Pool`, coupled with a 3-stage watermark state machine (`NORMAL` -> `COALESCE` -> `EVICT`) that merges adjacent token deltas under pressure and cleanly evicts stalled clients while immediately cancelling the upstream `context.Context` to stop burning GPU tokens.

2. **Blind Token Rate-Limiting (Streaming Accounting Gap):**
   Standard gateways enforce Requests Per Minute (RPM), yet LLM capacity is governed by **Tokens Per Minute (TPM)**. You do not know how many output tokens an LLM will emit when the request arrives, and streams frequently abort mid-generation.
   *Our solution:* Dual atomic RPM + TPM token buckets featuring **pre-flight reservation** (`estimated_prompt_tokens + max_tokens_cap`) and **post-stream reconciliation** that refunds unused reserved tokens (`reserved_output - actual_emitted_output`) upon stream completion, error, or client cancellation.

3. **Upstream Brownouts & Tail-Latency Spikes Before First Token (TTFT):**
   Inference providers frequently stall in the prefill queue or return HTTP `429` / `503` / `529` under burst traffic. Once a proxy flushes the first content token to a client, failing over mid-sentence produces incoherent text; **before** the first content token is flushed (`StatePreFirstToken`), failover across providers can be completely transparent.
   *Our solution:* Strict stream-lifecycle state tracking (`PRE_FIRST_TOKEN` vs `STREAMING`) paired with a lock-free/atomic sliding-window circuit breaker and cross-provider SSE protocol normalizer that fails over seamlessly when Primary breaches `ttft_timeout_ms` or returns retryable 429/5xx statuses.

4. **Observability Blindness on Streaming Golden Signals:**
   HTTP duration histograms are useless for LLM streaming because a healthy 2,000-token response and a hung 20-token response can both take 25 seconds.
   *Our solution:* Native Prometheus & OpenTelemetry instrumentation separating **TTFT** (Time to First Token), **TPOT / ITL** (Time Per Output Token / Inter-Token Latency), proxy-induced overhead, coalesced frame ratios, refunded token counts, and slow-consumer evictions.

### 1.3 Portfolio & Architectural Target
This system is engineered to frontier AI lab infrastructure standards (OpenAI, Anthropic, Google DeepMind). Every subsystem prioritizes:
- **Deterministic concurrency:** Zero goroutine leaks (`runtime.NumGoroutine()` verified in teardown tests) and clean `go test -race ./...` passes across all packages.
- **Mechanical sympathy & bounded memory:** Zero unbounded channels on the data path, `sync.Pool` reuse for ring buffers and byte slices, and `-benchmem` verification on hot-path SSE frame scanning.
- **Self-contained reproducibility:** Ships with both a synthetic fault-injecting LLM server (`cmd/mock-upstream`) and a 10,000-stream chaos load generator (`cmd/loadgen`) so any engineer reviewing the repo can reproduce every benchmark locally in 90 seconds without external API keys.

---

## 2. Repository Directory Structure

```text
fluxgate-llm/
├── CLAUDE.md
├── SPEC.md
├── Makefile
├── config.example.yaml
├── docker-compose.yml                # Prometheus, Grafana, Jaeger, optional Redis
├── scripts/
│   └── verify.sh                     # Deterministic gate: fmt check, vet, race tests, leak check
├── cmd/
│   ├── fluxgate/
│   │   └── main.go                   # Gateway binary: graceful shutdown, admin/pprof/metrics server
│   ├── mock-upstream/
│   │   └── main.go                   # Configurable synthetic LLM server (OpenAI & Anthropic SSE)
│   └── loadgen/
│       └── main.go                   # High-concurrency chaos client (fast, slow-reader, disconnect)
├── internal/
│   ├── config/
│   │   └── config.go                 # Typed YAML/env config + validation + sensible defaults
│   ├── protocol/
│   │   ├── types.go                  # Canonical ChatRequest, CanonicalDelta, Usage, FinishReason
│   │   ├── sse_scanner.go            # Low-alloc streaming `data: ...` / `event: ...` frame parser
│   │   ├── openai.go                 # OpenAI Chat Completions SSE codec
│   │   ├── anthropic.go              # Anthropic Messages (`message_start`, `content_block_delta`) codec
│   │   └── gemini.go                 # Gemini `streamGenerateContent?alt=sse` adapter
│   ├── buffer/
│   │   ├── ring.go                   # Fixed-size pooled ring buffer + token delta coalescing
│   │   └── pump.go                   # Producer/consumer stream pump & watermark eviction controller
│   ├── ratelimit/
│   │   ├── estimator.go              # Fast zero-alloc UTF-8/ASCII heuristic token estimator
│   │   ├── sharded_memory.go         # 64-shard FNV-1a in-memory dual RPM/TPM limiter + reservation lease
│   │   └── redis_lua.go              # Optional distributed atomic Lua reserve + refund backend
│   ├── router/
│   │   ├── breaker.go                # Rolling ring-window circuit breaker (Closed / Open / Half-Open)
│   │   └── router.go                 # Pre-TTFT attempt loop, timeout budget, fallback selection
│   ├── proxy/
│   │   ├── handler.go                # Ingress HTTP handler, auth/tenant extraction, SSE headers
│   │   └── middleware.go             # Request ID, panic recovery, OTel span creation, access logs
│   └── telemetry/
│       ├── metrics.go                # Prometheus histograms/counters/gauges (custom LLM buckets)
│       └── tracing.go                # OpenTelemetry W3C traceparent setup & span attributes
└── docs/
    ├── architecture.md               # Diagrams, trade-offs, memory bounds calculation
    └── benchmarks.md                 # Recorded p50/p95/p99 TTFT, pprof heap results, chaos run tables
```

---

## 3. Deep Component Specifications

### 3.1 Canonical Streaming Wire Model (`internal/protocol`)
Clients connect to `POST /v1/chat/completions` (OpenAI-compatible ingress format) with `"stream": true` (and optional non-streaming `"stream": false` pass-through support).

#### Canonical Internal Structs
```go
type StreamEventKind uint8

const (
    EventRoleStart StreamEventKind = iota + 1
    EventContentDelta
    EventToolCallDelta
    EventUsage
    EventDone
    EventError
)

type CanonicalEvent struct {
    Kind         StreamEventKind
    ID           string
    Model        string
    Provider     string
    Role         string
    TextDelta    string // Coalescable when adjacent events share Kind == EventContentDelta
    FinishReason string
    PromptTokens int
    OutputTokens int
    ErrCode      string
    ErrMessage   string
}
```

#### Hot-Path SSE Frame Scanner (`sse_scanner.go`)
- Do **not** read the entire upstream response into memory, and avoid `bufio.Scanner` with default 64 KB limits (large tool-call arguments can exceed 64 KB) unless configured with a pooled buffer and explicit max frame cap (e.g., 1 MB).
- Implement an allocation-conscious line/event reader using pooled `[]byte` buffers (`sync.Pool`) that parses SSE `event:`, `data:`, and blank-line event boundaries (`\n\n` or `\r\n\r\n`).
- Properly ignore SSE comment heartbeats (`: keep-alive` or `: ping`).
- Translate upstream provider chunks into `CanonicalEvent` values on the fly:
  - **OpenAI upstream:** `data: {"id":...,"choices":[{"delta":{"content":"..."}}]}` and `data: [DONE]`.
  - **Anthropic upstream:** translates `CanonicalRequest` to Anthropic `/v1/messages` JSON (`max_tokens`, `system`, `messages`, `stream: true`) and maps `event: message_start`, `event: content_block_delta` (`text_delta`), `event: message_delta` (usage/stop_reason), and `event: message_stop` back into OpenAI-compatible client SSE chunks so the caller sees one unified wire contract even after failover!
  - **Gemini upstream:** translates to `streamGenerateContent?alt=sse` (`contents`, `generationConfig`) and maps `candidates[0].content.parts[0].text` + `usageMetadata` back to `CanonicalEvent`.

---

### 3.2 Bounded Ring Buffer & Backpressure State Machine (`internal/buffer`)
This is the core systems centerpiece of `fluxgate-llm`.

#### Why Standard Go Channels Are Not Enough
A naive `ch := make(chan CanonicalEvent, 256)` cannot inspect or **coalesce** queued items in place when a reader slows down: once 256 1-token events fill the channel, item 257 blocks or drops immediately. By implementing a custom mutex+cond (or lock-protected ring with `chan struct{}` wake signal), the producer can **merge** an incoming `EventContentDelta` (`" world"`) directly onto the tail slot inside the ring if the tail slot is also an unconsumed `EventContentDelta` (`"Hello"` -> `"Hello world"`), multiplying effective token capacity without growing slot count!

#### Ring Buffer Rules (`ring.go`)
- Fixed slot capacity `C` (default `C = 128` events) plus a hard byte cap per stream `MaxBufferedBytes` (default `256 KiB`) so coalescing strings cannot grow infinitely either.
- Struct memory is recycled via `sync.Pool` on stream teardown (zero lingering references; zero out strings/slices before returning to pool).
- Watermark thresholds based on `max(slotOccupancyRatio, byteOccupancyRatio)`:
  1. **`StateNormal` (`< 0.70`):** Producer appends discrete `CanonicalEvent` items; consumer wakes immediately and flushes each SSE frame via `http.ResponseController.Flush()`.
  2. **`StateCoalesce` (`0.70` to `< 1.00`):** When a new `EventContentDelta` arrives and the newest unconsumed tail item in the ring is also an `EventContentDelta` (with identical `Model`/`Choice`), concatenate `tail.TextDelta += incoming.TextDelta` (using a pooled byte scratchpad/builder up to `MaxCoalescedChunkBytes = 4096`) instead of consuming a new ring slot. Increment `fluxgate_coalesced_tokens_total`. Non-coalescable events (`EventRoleStart`, `EventToolCallDelta`, `EventUsage`, `EventDone`, `EventError`) always occupy distinct slots.
  3. **`StateSaturated` (`1.00` / slot or byte cap reached):**
     - Producer does **not** block forever waiting on the client socket.
     - Start (or check) a monotonic `stallTimer` (`MaxClientStall = 3s`, configurable).
     - Wait up to remaining `MaxClientStall` for the consumer to drain below `0.85` (hysteresis recovery back to `StateCoalesce`).
     - If still saturated when `MaxClientStall` expires: transition stream to **`StateEvicted`**, abort the producer loop, cancel the upstream HTTP `context.Context` immediately, send a final best-effort non-blocking SSE error frame with a short write deadline (`SetWriteDeadline(now + 250ms)`) reading `data: {"error":{"code":"slow_consumer_evicted","message":"Client read rate too slow; stream terminated by backpressure controller"}}`, and close the connection.

#### Critical HTTP Write Deadline Protection (`pump.go`)
Even when popping from the ring buffer, `http.ResponseWriter.Write()` + `Flush()` can block inside the kernel if the client's TCP receive window (`SO_RCVBUF` / zero-window probe) freezes mid-write!
- Wrap writes using `rc := http.NewResponseController(w)`.
- Before every `Write` + `rc.Flush()`, set `rc.SetWriteDeadline(time.Now().Add(cfg.WriteFlushTimeout))` (default `3s`). If `Write` or `Flush` returns `os.ErrDeadlineExceeded` (or broken pipe / connection reset), immediately mark client evicted/disconnected and cancel upstream `ctx`.

---

### 3.3 Dual RPM + TPM Token-Bucket Rate Limiter With Refunds (`internal/ratelimit`)

#### Tenant Identification
- Extract tenant key from `Authorization: Bearer fg_<tenant>_<secret>` or `X-Fluxgate-Tenant` header, mapped to a configured tier (`free`, `pro`, `enterprise` with distinct `RPM`, `BurstRPM`, `TPM`, `BurstTPM`).

#### Fast Token Estimator (`estimator.go`)
- Pre-flight input estimation must run in `< 50 microseconds` with **zero heap allocations**: count UTF-8 bytes across `messages[].content` and tool schemas (`estimatedPromptTokens = (asciiBytes + 3) / 4 + nonAsciiRunes * 2` + `4 * numMessages` framing overhead).
- Output reservation: `reservedOutput = req.MaxTokens` when `0 < req.MaxTokens <= MaxOutputReserveCap` (so `max_tokens=100` reserves `100`); `MaxOutputReserveCap=4096` when `req.MaxTokens > 4096`; `DefaultOutputReserve=512` when `req.MaxTokens <= 0` (omitted).
- Total pre-flight token charge = `estimatedPromptTokens + reservedOutput`.

#### Reservation Lease & Atomic Refund (`sharded_memory.go`)
- Partition tenant buckets across 64 cache-line-padded shards (`[64]shard`, selected via FNV-1a 64-bit hash of `tenantID`) so concurrent streams across thousands of tenants minimize mutex contention.
- Lazy continuous token replenishment on access (`elapsedSeconds * ratePerSecond`, capped at `burstCapacity`)—no background ticker goroutine per tenant!
- `Acquire(now, tenantID, promptEst, outputReserve) -> (*Lease, RetryInfo, bool)`:
  - Checks both `rpmBucket >= 1` and `tpmBucket >= (promptEst + outputReserve)`.
  - If either fails, deducts from **neither** bucket and returns `allowed = false` plus exact `RetryAfterDuration`, `RemainingRequests`, and `RemainingTokens` for HTTP `429` headers.
- `Lease.Commit(now, actualPromptTokens, actualOutputTokens)` (idempotent via `atomic.Bool` so double-calls on `defer` are safe):
  - If upstream reported authoritative `actualPromptTokens > 0`, compute `actualTotal = actualPromptTokens + actualOutputTokens`; otherwise `actualTotal = promptEst + actualOutputTokens`.
  - Compute `delta = reservedTotal - actualTotal`.
  - If `delta > 0`, refund `delta` back into `tpmBucket` (capped at `burstTPM`) and increment `fluxgate_tokens_refunded_total`.
  - If `delta < 0` (model generated more than default reserve when `max_tokens` was omitted), debit `abs(delta)` from `tpmBucket` (allowing temporary negative balance down to `-burstTPM` so subsequent bursts throttle accurately).

---

### 3.4 Pre-TTFT Failover Router & Circuit Breaker (`internal/router`)

#### Strict Failover State Boundary
```text
[Ingress Request]
       │
       ▼
StatePreFirstToken  ───(429 / 5xx / Dial Err / TTFT Timeout)──► Trip Breaker + Failover to Next Healthy Upstream
       │
 (First content/tool delta received from upstream)
       │
       ▼
StateStreamingCommitted ───(Mid-stream drop / error)──────────► Emit SSE Error Frame + Close (NEVER retry mid-sentence!)
```

#### Circuit Breaker (`breaker.go`)
- Per-upstream rolling window (e.g., 10-second ring of 10 1-second buckets) tracking `successes`, `failures` (5xx, 429, network timeouts, TTFT timeout breaches).
- Trips `CLOSED -> OPEN` when `totalRequests >= MinSamples (e.g., 10)` and `failureRate >= FailureThreshold (e.g., 0.40)`, or on `ConsecutiveFailures >= 5`.
- Stays `OPEN` for `OpenCooldown` (default `15s`), rejecting fast to fallback upstream.
- Transitions `OPEN -> HALF_OPEN` after cooldown, permitting `HalfOpenMaxProbes` (e.g., `2` concurrent probe requests). Probe TTFT success closes the breaker; probe failure re-opens immediately.

#### Upstream HTTP Transport Tuning
Configure dedicated `*http.Transport` per upstream with production settings (never `http.DefaultTransport`):
- `MaxIdleConns: 4096`, `MaxIdleConnsPerHost: 2048`
- `IdleConnTimeout: 90s`, `TLSHandshakeTimeout: 3s`, `ResponseHeaderTimeout: cfg.TTFTTimeout`
- `ForceAttemptHTTP2: true`, `DisableCompression: true` (SSE frames should stream unbuffered without gzip proxy buffering delay).

---

### 3.5 Synthetic Fault-Injecting Upstream (`cmd/mock-upstream`)
Must support CLI flags and per-request HTTP header overrides (`X-Mock-TTFT-Ms`, `X-Mock-TPS`, `X-Mock-Status`, `X-Mock-Drop-After-Tokens`, `X-Mock-Format`) so automated integration tests can deterministically trigger every failure path:
- `--addr :9001`
- `--provider openai|anthropic|gemini`
- `--ttft-ms 120` (mean prefill delay) + `--ttft-jitter-ms 40`
- `--tps 100` (tokens emitted per second)
- `--tokens 128` (default output length if not overridden by request `max_tokens`)
- `--error-rate 0.0` (random 503/429 injection probability)
- `--stall-rate 0.0` (hangs before first token for 10s to test TTFT failover)

---

### 3.6 Chaos Load Generator (`cmd/loadgen`)
A dedicated Go benchmark runner that drives configurable concurrency (`--concurrency 5000 --duration 45s`) across three mixed client personas:
1. **Fast Healthy Agents (default 70%):** Drain SSE frames immediately, verifying valid JSON deltas, `[DONE]` termination, monotonic token counts, and recording client-observed TTFT & TPOT histograms.
2. **Throttled Slow Consumers (default 20%):** Read only `256 bytes` every `500ms` (or freeze reading completely for `5s`) to force `fluxgate` into `StateCoalesce` and `StateEvicted`. Verifies the gateway stays within bounded RSS memory and emits `slow_consumer_evicted` cleanly.
3. **Abrupt Disconnectors (default 10%):** Cancel their TCP connection after receiving 5–15 tokens. Verifies `fluxgate` cancels the upstream request within `< 50ms` and refunds unused reserved tokens to the tenant's TPM bucket.

Outputs a clean Markdown summary table to stdout and `--report-out docs/latest_bench.md` showing:
- Total streams, completed, failed-over, rate-limited, slow-evicted, client-aborted
- Client TTFT (`p50`, `p95`, `p99`) and Proxy-added TTFT overhead
- Client TPOT (`p50`, `p95`, `p99`)
- Peak RSS / Go Heap (`Alloc`, `Sys`, `HeapInuse` queried from `/debug/pprof` or `expvar`/`/metrics`) and pre/post goroutine count proving **zero leaked goroutines**.

---

## 4. Ordered Implementation Milestones

Build and verify **strictly one milestone at a time**. Do not advance to Milestone N+1 until `./scripts/verify.sh` exits `0` on Milestone N.

### Milestone 1: Canonical Protocol, Low-Alloc SSE Scanner & `cmd/mock-upstream`
- Implement `internal/config`, `internal/protocol/types.go`, `internal/protocol/sse_scanner.go`, `internal/protocol/openai.go`, and `internal/protocol/anthropic.go` (plus `gemini.go` stub or implementation).
- Build `cmd/mock-upstream/main.go` capable of serving both OpenAI (`/v1/chat/completions`) and Anthropic (`/v1/messages`) streaming formats with header-controlled fault injection (`X-Mock-*`) and active upstream cancellation tracking (`/stats` endpoint exposing `active_streams` and `cancelled_streams` counters so tests can *prove* upstream cancellation happened!).
- **Acceptance Criteria:**
  - Table-driven unit tests for SSE frame scanning (CRLF vs LF, multi-line `data:`, `: keep-alive` comments, 256 KB oversized tool-call delta, malformed JSON handling).
  - `go test -bench=BenchmarkSSEScanner -benchmem ./internal/protocol/...` demonstrates minimal allocations per event.
  - Integration test starts `mock-upstream` on an ephemeral port and parses 100 streamed tokens in both OpenAI and Anthropic formats.

### Milestone 2: Pooled Ring Buffer, Coalescing & Backpressure Stream Pump (`internal/buffer`)
- Implement `internal/buffer/ring.go` (`sync.Pool` backing, watermarks `0.70` coalesce / `1.00` saturate, byte cap, hysteresis drain) and `internal/buffer/pump.go` (`http.ResponseController` write deadlines, upstream context cancellation on slow-reader timeout or client disconnect).
- **Acceptance Criteria:**
  - Unit tests deterministically prove:
    1. Fast consumer receives 100 discrete deltas with zero coalescing.
    2. Paused consumer filling buffer past 70% receives coalesced combined text deltas whose concatenated text equals the exact original text lossless-ly (`joinedOut == joinedIn`).
    3. Frozen consumer exceeding `MaxClientStall` (`100ms` in test config) triggers `StateEvicted`, receives error frame (when socket writable), and cancels producer `ctx` within `< 30ms` of timeout.
  - Goroutine leak test runs 500 concurrent pumps (mixed fast, slow, cancelled) and asserts goroutine count returns to baseline.

### Milestone 3: Sharded Dual RPM/TPM Rate Limiter With Token Refunds (`internal/ratelimit`)
- Implement `estimator.go` (zero-alloc prompt token estimator), `sharded_memory.go` (64-shard dual bucket + idempotent `Lease.Commit` refund/adjustment), and optional `redis_lua.go` interface behind a `Limiter` interface.
- **Acceptance Criteria:**
  - `go test -bench=BenchmarkEstimator -benchmem ./internal/ratelimit/...` shows `0 allocs/op`.
  - Table tests verify RPM exhaustion, TPM exhaustion, `Retry-After` math, unused output token refund when a request reserves 1,000 tokens and stops at 50 tokens, and overdraft debit when actual tokens exceed reservation.
  - High-contention race test (`go test -race`) hammers 32 goroutines x 10,000 reserve/commit cycles across 10 tenants with exact conservation assertions.

### Milestone 4: Circuit Breaker, Pre-TTFT Failover Router & Gateway Server (`internal/router`, `internal/proxy`, `cmd/fluxgate`)
- Implement `breaker.go`, `router.go`, `telemetry/metrics.go`, `telemetry/tracing.go`, `proxy/handler.go`, and `cmd/fluxgate/main.go` (separate public proxy listener `:8080` and admin/metrics/pprof listener `:9090`, graceful `SIGINT`/`SIGTERM` drain).
- **Acceptance Criteria:**
  - End-to-end integration tests with Primary (OpenAI `mock-upstream`) + Secondary (Anthropic `mock-upstream`):
    1. Primary returns `503` -> seamlessly fails over to Secondary Anthropic upstream, translates protocol on the fly, client receives valid OpenAI SSE stream with `X-Fluxgate-Upstream: secondary-anthropic` (or metadata/metric increment).
    2. Primary hangs pre-TTFT (`300ms` delay vs `100ms` `ttft_timeout`) -> cancels Primary, fails over to Secondary cleanly.
    3. Primary emits 5 tokens *then* drops mid-stream -> gateway does **not** retry Secondary; emits clean SSE error event and refunds remaining 995 reserved tokens!
    4. Repeated Primary failures trip circuit breaker to `OPEN`, bypassing Primary immediately until `OpenCooldown` elapses and `HALF_OPEN` probe succeeds.
    5. Client aborts TCP connection at token 10 -> `mock-upstream` `/stats` confirms `active_streams == 0` and `cancelled_streams == 1` within `50ms`.

### Milestone 5: 10K-Stream Chaos Load Generator & Observability Stack (`cmd/loadgen`, `docker-compose.yml`)
- Build `cmd/loadgen/main.go` with fast, slow-reader, and mid-stream-disconnect personas, histogram reporter, and automated post-run leak/memory assertions against `:9090/metrics` and `/debug/pprof`.
- Add `docker-compose.yml` + Prometheus scrape config + Grafana provisioned dashboard JSON (`TTFT p50/p95/p99`, `Active Streams`, `Ring Buffer Pool Bytes`, `Coalesced vs Evicted`, `TPM Refunds`, `Circuit Breaker State`).
- **Acceptance Criteria:**
  - Automated CI chaos test (`2,000` concurrent streams for `10s` in `go test -short`, configurable up to `10,000` via `make bench`) finishes with zero panics, zero data races, bounded heap memory, and zero leaked goroutines after drain.

### Milestone 6: `pprof` Profiling, Architecture Deep-Dive & Portfolio Polish
- Run `make bench`, capture real CPU/Heap `pprof` summaries and latency tables into `docs/benchmarks.md`, write `docs/architecture.md` with ASCII sequence/state diagrams, and write a crisp, Staff-Engineer-grade `README.md` leading with the problem statement, architecture diagram, benchmark results table, and one-command quickstart.