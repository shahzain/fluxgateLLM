# Architecture

fluxgate-llm is an L7 gateway for LLM token streams. It terminates OpenAI-compatible SSE clients (HTTP/1.1 or cleartext HTTP/2), admits them against a token-aware rate limiter, picks an upstream (OpenAI, Anthropic or Gemini wire formats), and pumps tokens to the client through a bounded ring buffer with backpressure.

## The four failures it exists to prevent

| # | Failure with a naive proxy | What fluxgate does | Where |
|---|---|---|---|
| 1 | **Slow-consumer OOM.** Upstream emits 80–200 tok/s; thousands of clients read at 1 KB/s or not at all; unbounded channels/slices grow until the OOM killer fires. | Fixed-capacity pooled ring per stream, coalescing adjacent token deltas under pressure, and a stall timer that evicts frozen clients and cancels the upstream request. Every flush carries a write deadline. | `internal/buffer` |
| 2 | **Blind rate limiting.** RPM limits ignore that capacity is tokens/minute, and the output length is unknown at admission. | Dual RPM+TPM buckets. Reserve `prompt_estimate + max_tokens` up front; on stream end (complete, error, or cancel) refund the unused part, or debit an overdraft. | `internal/ratelimit` |
| 3 | **Brownouts before the first token.** Providers stall in prefill or return 429/503/529. | Fail over to the next upstream *only before the first content byte*, behind a per-upstream rolling circuit breaker and a TTFT timeout. Protocols are normalised, so a failover to Anthropic still yields an OpenAI-shaped stream. | `internal/router` |
| 4 | **Wrong golden signals.** Request duration cannot tell a healthy 2,000-token stream from a hung 20-token one. | TTFT, TPOT, proxy overhead, coalesced-delta, eviction, refund and breaker-state metrics, plus OTel spans. | `internal/telemetry` |

## System diagram

```text
                      ┌────────────────────────── fluxgate process ───────────────────────────┐
 client ─ HTTP/1.1 ─┐ │  :8080 public listener (h1 + h2c)          :9090 admin listener         │
 client ─ h2c ──────┼─►  ┌──────────┐   ┌─────────────┐             /metrics /healthz /readyz   │
 client ─ h2c ──────┘ │  │middleware│──►│ proxy.Handler│             /debug/pprof/*              │
                      │  │reqid,    │   │ tenant auth  │                                        │
                      │  │recover,  │   │ decode req   │                                        │
                      │  │trace,log │   └──────┬───────┘                                        │
                      │  └──────────┘          │ estimate tokens (0 alloc)                      │
                      │                ┌───────▼────────┐  reject ► 429 + Retry-After + headers  │
                      │                │ ratelimit      │                                        │
                      │                │ 64 shards,     │  Lease (reserved tokens)               │
                      │                │ RPM + TPM      │                                        │
                      │                └───────┬────────┘                                        │
                      │                ┌───────▼────────┐  per-upstream breaker + http.Transport  │
                      │                │ router         │───► upstream A (OpenAI SSE)  ┐          │
                      │                │ pre-TTFT loop  │───► upstream B (Anthropic)   ├ h2c/h1  │
                      │                └───────┬────────┘───► upstream C (Gemini)      ┘          │
                      │       CanonicalEvent   │ (protocol codecs normalise to one model)        │
                      │                ┌───────▼────────┐                                        │
                      │                │ ring buffer    │ producer: upstream reader goroutine    │
                      │                │ + pump         │ consumer: writer → Write+Flush with    │
                      │                └───────┬────────┘           SetWriteDeadline             │
                      │                        ▼                                                │
                      │                 client SSE frames        defer lease.Commit(actual)     │
                      └────────────────────────────────────────────────────────────────────────┘
```

Each request owns exactly one producer goroutine (reads upstream), one consumer (the handler goroutine, writing to the client), one pooled ring between them, and one lease. Cancelling the request context tears all of it down.

## Stream lifecycle and the failover boundary

```text
 request ──► admitted? ──no──► 429
                 │yes (lease reserved)
                 ▼
        ┌─────────────────────┐   429 / 5xx / dial error / TTFT timeout
        │  StatePreFirstToken │ ───────────────────────────────────────► record failure in breaker,
        └─────────┬───────────┘                                          cancel attempt, try next
                  │ first content/tool delta received                    upstream (X-Fluxgate-Failovers++)
                  ▼                                                      all exhausted ► 502/503
        ┌───────────────────────────┐
        │ StateStreamingCommitted   │ upstream error / drop ──► in-band SSE error frame, close.
        └───────────────────────────┘                           NEVER retry: text would be incoherent.
```

The invariant is enforced structurally: the router returns an upstream stream to the handler only once the first content or tool delta has arrived, and after that point there is no retry path in the code. Either way the lease commit is deferred, so unused reservation is always refunded.

## Ring buffer and backpressure state machine

```text
  occupancy = max(slots_used / Slots, bytes_used / MaxBufferedBytes)

   ┌────────┐ ≥ 0.70  ┌──────────┐  ring full (slots or bytes)   ┌───────────┐
   │ NORMAL │────────►│ COALESCE │──────────────────────────────►│ SATURATED │
   │        │◄────────│          │◄──────────────────────────────│           │
   └────────┘ < 0.70  └──────────┘   drained below 0.85          └─────┬─────┘
                                      (hysteresis)                     │ stall timer: MaxClientStall
   NORMAL:   each delta is its own slot, flushed immediately           │ expires with no drain
   COALESCE: a new content delta is appended to the unconsumed         ▼
             tail slot's text (≤ MaxCoalescedChunkBytes) instead of ┌─────────┐
             taking a slot; other event kinds keep their own slots  │ EVICTED │ cancel upstream ctx,
   SATURATED: producer waits, bounded by the stall timer            └─────────┘ best-effort error frame
                                                                    (250 ms deadline), close
```

Independently of the ring, the consumer wraps every `Write` and `Flush` in `rc.SetWriteDeadline(now + WriteFlushTimeout)`. A client whose TCP window is frozen mid-write therefore fails the write within the deadline, is marked evicted, and cancels the upstream request. Both paths are visible: `fluxgate_slow_consumer_evictions_total` (stall timer) and `fluxgate_write_timeouts_total` (write deadline).

## Circuit breaker

```text
            ≥ MinSamples and failure rate ≥ threshold,
            or ConsecutiveFailures ≥ 5
   CLOSED ───────────────────────────────────────────────► OPEN (reject fast, fail over)
      ▲                                                       │ after OpenCooldown (15 s)
      │ probe reaches first token                             ▼
      └──────────────────────────────────────────────── HALF_OPEN (≤ 2 concurrent probes)
                                  probe fails ──────────────► back to OPEN immediately
```

The breaker is a ring of one-second buckets reset lazily on access, with no background goroutine. One short mutex guards the state machine and the current state is mirrored in an atomic for lock-free reads.

## Sequence: primary stalls, secondary serves

```text
client        fluxgate                    primary (OpenAI)         secondary (Anthropic)
  │ POST /v1/chat/completions                  │                         │
  ├───────────►│ Acquire lease (RPM+TPM)       │                         │
  │            ├──────── POST ────────────────►│                         │
  │            │   (no byte for ttft_timeout)  │                         │
  │            │ cancel attempt, breaker.fail  │                         │
  │            ├────────────── POST /v1/messages (translated) ──────────►│
  │            │◄──────────────── event: content_block_delta ────────────┤
  │◄───────────┤ data: {...chat.completion.chunk...}   X-Fluxgate-Upstream: secondary-anthropic
  │   ...      │                                       X-Fluxgate-Failovers: 1
  │◄───────────┤ data: [DONE]                  │                         │
  │            │ lease.Commit(actual) → refund unused reservation        │
```

## Per-stream memory bound

Everything on the hot path is fixed-size or capped. For one stream with the default config:

```text
  M_stream  ≤  Slots × sizeof(CanonicalEvent)            128 × 152 B   =  19,456 B   (slot array, allocated once, pooled)
            +  MaxBufferedBytes                                          = 262,144 B   (delta text held across all slots)
            +  tail scratch  ≤ 2 × MaxCoalescedChunkBytes  2 × 4,096     =   8,192 B   (pooled; dropped if it grows larger)
            +  SSE scan buffer (initial)                                 =  16,384 B   (pooled; oversized frames grow it up to
                                                                                         MaxFrameBytes = 1 MiB and are then not re-pooled)
            ─────────────────────────────────────────────────────────────────────
            ≈  306 KB worst case (299 KiB);  ≈ 36 KB when the ring is nearly empty
```

Plus transport buffers, which are bounded by configuration rather than by the ring: the upstream HTTP/2 stream window (128 KiB, set in `internal/router`) and the client-side HTTP/2 or socket buffers.

Gateway-level bound: `streams × M_stream`. At the 10,000 stream test point that is ≤ 2.9 GiB of ring state; measured peak heap in use was 1.2 GiB because most streams were far from saturating their rings. At 2,000 streams, `buffer.NewRing` held 38.2 MB in use, which is 19 KiB per stream and matches the slot array. The live gauge `fluxgate_ring_buffer_pool_bytes` reports this worst-case bound per checked-out ring (`slots × 152 + MaxBufferedBytes`), and `fluxgate_ring_buffers_in_use` reports the count. The stall timer and the write deadline are what guarantee a stalled stream is released instead of holding its share forever.

## Design trade-offs

**Mutex-protected ring instead of a channel.** A `chan CanonicalEvent` of capacity 256 cannot be inspected: when it fills, the producer must block or drop. A ring under a mutex lets the producer merge `" world"` into an unconsumed `"Hello"` tail slot, so under pressure capacity is measured in bytes rather than events, and lossless coalescing replaces blocking or dropping. The cost is a lock per push/pop (about 38 ns for an uncontended push+pop, 30 ns for a coalescing push). That is small next to a network write, and the lock is single-producer/single-consumer so it is effectively uncontended. A `chan struct{}` wake signal avoids busy waiting.

**Sharded limiter state instead of one global lock or global atomics.** Tenants hash (FNV-1a) into 64 cache-line-padded shards, each with its own mutex, tenant map, *and* its own counters. Counters are plain fields incremented under the shard lock and summed only at scrape time (`Stats()`), so a hot path never writes a shared cache line. The benchmark shows the effect: parallel acquire+commit costs 386 ns on one hot tenant but 135 ns across 1,000 tenants. By contrast the process-wide ring counters (`buffer.Counters`) are global atomics: they are touched once per stream or per coalesce/eviction rather than per token, and the simplicity was judged worth the shared cache line. If profiling ever shows contention there, they are the first thing to shard.

**Failover only before the first token.** Failing over mid-stream would splice two models' prose into one response, which is worse than an honest error. The boundary also bounds the blast radius of retries: a retry can only happen while no client byte has been written, and the breaker plus TTFT timeout keep that window short.

**Fixed-point micro-tokens.** Bucket balances are `int64` micro-tokens (10⁻⁶ token), with refill computed as integer `elapsed × rate` and the sub-micro remainder carried by advancing `last` only by the time actually consumed. This avoids float drift, so the conservation property tested under 32 goroutines × 10,000 reserve/commit cycles holds exactly, and refunds and overdrafts are exact. The cost is explicit overflow bounds on burst and rate (`maxBurstTokens = 10⁸`, `maxRatePerMin = 10⁹`), enforced at config validation.

**Lazy refill, no timers.** Buckets refill on access, so there is no per-tenant goroutine or ticker, and idle tenants cost only their map entry.

**h2c between every hop.** Two TCP hops per stream on HTTP/1.1 exhaust ephemeral ports and the accept backlog on Windows at ~2,000 concurrent streams (see `benchmarks.md`: 83–99% failures). Cleartext HTTP/2 multiplexes thousands of streams over a handful of connections. Known costs: connection-level head-of-line blocking through shared flow-control windows (mitigated by a bounded 128 KiB per-stream upstream window and a large connection window, plus loadgen striping across a fixed connection pool), and a larger frame-writer cost visible in the CPU profile (`http2writeQueue`). HTTP/1.1 remains fully supported, and h2c is on by default but configurable (`server.h2c`, per-upstream `h2c`).

**Best-effort eviction frame.** When a client is evicted because its window is full, the explanatory SSE error frame cannot be delivered: it gets a 250 ms deadline and is dropped if it times out. Server-side counters, not the client-visible frame, are the source of truth.

## Test and verification strategy

`scripts/verify.sh` is the gate: gofmt, `go vet`, `go test -race ./...`, a compile check of the `redis` build tag, and a benchmark smoke run. Every streaming and router test asserts goroutine counts return to baseline (`internal/testutil`) and mock upstream `active_streams` return to 0. `internal/loadgen/chaos_test.go` runs mixed fast/slow/abort personas against an in-process gateway over both h2c and HTTP/1.1 and asserts the same drain properties after the load, plus coalescing, refunds and failovers. `cmd/loadgen --spawn` runs the same engine against real processes.
