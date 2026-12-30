# Benchmarks

Every number on this page was measured on the machine below by the commands shown. Nothing is extrapolated or taken from another host. Full per-run reports are in `docs/bench-*.md`, and the raw profiles with their `go tool pprof -top` summaries are in `docs/pprof/`.

## Host

| | |
|---|---|
| CPU | 13th Gen Intel Core i7-1355U (10 cores, 12 logical processors; laptop part, 2P + 8E) |
| RAM | 64 GB (65,168 MB reported) |
| OS | Windows 11 Pro 10.0.22631 (build 22631) |
| Go | go1.26.4 windows/amd64 |
| Docker | Docker 29.6.2. The daemon was off during the benchmark runs; the compose stack and Redis tests were run afterwards (see "Not measured") |

**Important caveat:** loadgen, fluxgate and both mock upstreams all run on this single laptop CPU. Past a few thousand streams the box is saturated, and the latencies below measure CPU contention across four processes as much as the gateway. The pass/fail resource assertions (leaks, bounded heap, drain) are unaffected.

## Topology and method

```text
loadgen (h2c, striped over a fixed pool of TCP conns) ──► fluxgate :8080 ──► primary   mock-upstream (OpenAI format, ~1% 503/429 + ~1% pre-TTFT stalls)
                                                     └──► secondary mock-upstream (Anthropic format, healthy)
```

- One command does everything (builds the binaries, starts the 3 child processes, waits for health, runs load, captures pprof, tears down):
  `go run ./cmd/loadgen --spawn --concurrency N --duration D --slow-max-tokens 60000 --pprof-dir docs/pprof/h2c-N --report-out docs/bench-h2c-N.md`
- Persona mix 70% fast / 20% slow / 10% abort. Closed loop: each of the `N` workers starts a new stream as soon as its previous one ends, so `N` is the number of concurrent streams.
- Fast streams are 128 tokens. Slow streams are 60,000 tokens (about 480 KB of text, enough to saturate the 256 KiB ring). Slow clients read 256 B every 500 ms and freeze for 4 s every ~6–12 reads, then recover and drain.
- Mock: 200 tokens/s, ~60 ms mean TTFT (±20 ms), streams of ≥1000 tokens are unpaced. Primary fault injection: 1% 503/429 and 1% hang-before-first-token. Gateway `ttft_timeout` for the primary is 500 ms, so injected stalls and, under overload, slow prefill fail over to the secondary.
- Gateway: defaults except `max_client_stall: 1s` and a very large `chaos` tenant tier (the rate limiter is exercised for reservation/refund, not for rejection).
- Client TTFT/TPOT are measured by loadgen on fast streams. "Gateway overhead" is the gateway's own `fluxgate_proxy_overhead_seconds` histogram (upper bucket bounds).

## Results: h2c, 2,000 / 5,000 / 10,000 concurrent streams

| | 2,000 streams (30 s) | 5,000 streams (30 s) | 10,000 streams (45 s) |
|---|---|---|---|
| Streams attempted | 15,298 | 17,507 | 29,285 |
| Fast completed / failed | 10,772 / 0 | 12,274 / 0 | 20,534 / 0 |
| Failed over before first token (all personas) | 340 | 2,825 | 2,301 |
| Client-aborted (abort persona + slow max-life) | 1,480 | 4,066 | 7,834 |
| Client TTFT p50 / p95 / p99 | 141 / 230 / 580 ms | 553 / 1,396 / 1,964 ms | 857 / 3,360 / 3,704 ms |
| Client TPOT p50 / p95 / p99 | 26.8 / 32.6 / 34.2 ms | 67.8 / 90.8 / 95.4 ms | 163 / 186 / 186 ms |
| Gateway-added overhead p50 / p95 / p99 | ≤0.1 / ≤2.5 / ≤5 ms | ≤0.1 / ≤10 / ≤50 ms | ≤0.1 / ≤25 / ≤100 ms |
| Peak active streams | 1,973 | 4,993 | 9,989 |
| Peak goroutines (gateway) | 6,022 | 15,049 | 30,042 |
| Peak heap in use (gateway) | 241 MiB | 633 MiB | 1,230 MiB |
| Peak RSS (gateway) | 363 MiB | 894 MiB | 1,694 MiB |
| Post-drain goroutines (baseline 10) | 13 | 13 | 13 |
| Post-drain heap in use | 34 MiB | 42 MiB | 53 MiB (after forced GC) |
| Post-drain active streams, ring buffers, mock active streams | 0 | 0 | 0 |
| Coalesced token deltas | 2.74 M | 0.40 M | 0.82 M |
| Stall-timer evictions / write-deadline evictions | 5 / 3,041 | 1 / 1,166 | 0 / 917 |
| Tokens reserved / refunded | 14.2 M / 0.55 M | 16.4 M / 1.18 M | 27.1 M / 2.12 M |
| **All assertions** | PASS | PASS | PASS |

Run commands: `--concurrency 2000 --duration 30s`, `5000 / 30s`, `10000 / 45s`, each with `--slow-max-tokens 60000`.

Reading the numbers honestly:

- **Resource behaviour is the result that matters, and it held at every size.** Goroutines return from ~30,000 to 13 (baseline 10), every ring buffer goes back to the pool, every mock upstream reports `active_streams == 0`, and live heap after the drain is tens of MiB. There were zero protocol violations and zero failed fast streams in all three runs.
- **Latency degrades with host saturation, not with a gateway bottleneck we can prove.** At 2,000 streams the TTFT p50 of 141 ms is the ~60 ms mock TTFT plus queueing on a loaded laptop. At 5,000 and 10,000 the CPU is saturated by four processes, so TTFT and TPOT stretch (the 10,000 TPOT of ~160 ms against a 5 ms mock interval is mostly scheduler delay). The jump in failovers (340 → 2,825) is the 500 ms `ttft_timeout` tripping on slow-to-start primary requests under that saturation, which is the intended failover behaviour. We did not run loadgen on a separate host, so we cannot split gateway cost from contention.
- **Slow-consumer handling, as observed:** a client reading 256 B every 500 ms (512 B/s) cannot drain a 4 KiB coalesced chunk within the 3 s default write deadline, so almost all slow clients are ended by the *write-deadline* path (`fluxgate_write_timeouts_total`), not by the stall timer. The stall-timer path (`slow_consumer_evictions_total`, with its best-effort error frame) triggers for clients that stop reading entirely. When the client's receive window is full the eviction frame cannot be delivered, which is why loadgen's "Slow-evicted" column (frames actually seen) stays 0 while the server counters are non-zero; the in-process chaos test asserts on the server counters for this reason.
- Peak heap grows roughly linearly with concurrent streams (~120 KiB per concurrent stream at 10,000), versus the ~19 KiB fixed ring slot array each stream pins (see `architecture.md` for the bound).
- Process RSS after drain stayed high (1.29 GiB at 10,000) while live heap was 53 MiB: the Go runtime had not yet returned freed pages to the OS (`go_memstats_sys_bytes` was 1.7 GiB). Heap in use is the bounded-memory signal; RSS reflects runtime retention.
- The 2,000 and 5,000 runs were taken before loadgen started forcing a GC before the final scrape (`/debug/pprof/heap?gc=1`); they passed regardless. The first 10,000 run, taken without the forced GC, reported 1,147 MiB of heap in use immediately after the drain and failed the 1 GiB assertion. That was uncollected garbage, not retained memory, and is why the assertion now measures post-GC live heap. Rerun: 53 MiB.

## Why h2c: the same 2,000 streams over HTTP/1.1 on Windows

| Run (2,000 streams, 30 s, same mix and mock settings) | Fast streams completed | Fast failure rate | Notes |
|---|---|---|---|
| **h2c client, h2c upstream** (`docs/bench-h2c-2000.md`) | 10,772 / 10,772 | 0.00% | 12 fast-persona + 6 slow-persona client TCP connections |
| HTTP/1.1 client, h2c upstream (`docs/bench-h1client-2000.md`) | 4,506 / 27,128 | 83.4% | 33,370 client dial errors: `connectex: No connection could be made…` against the gateway |
| HTTP/1.1 on both hops (`docs/bench-h1-2000.md`) | 85 / 29,850 | 99.7% | 6,461 refused dials plus 35,982 HTTP 503 (gateway could not reach upstreams) |

With one TCP connection per concurrent stream (plus per-stream reconnects after aborts and evictions), Windows loopback accept backlog and ephemeral port range cannot keep up, so HTTP/1.1 collapses at a concurrency that h2c handles with a few connections. These two HTTP/1.1 runs are failing benchmark runs, included deliberately; they motivate the h2c work and are not a statement about HTTP/1.1 on Linux. We did not run HTTP/1.1 at 10,000 because it already fails at 2,000 here.

## Microbenchmarks

`go test -run='^$' -bench=. -benchmem ./internal/...` (full output in `docs/microbench.txt`, same host):

| Benchmark | ns/op | B/op | allocs/op |
|---|---|---|---|
| Ring push+pop | 38.1 | 0 | 0 |
| Ring coalesce (merge into tail slot) | 30.1 | 8 | 0 |
| SSE scanner, 10,001 events (LF) | 1,227,121 (~123 ns/event, 800 MB/s) | 3,591 | 30 (per 10,001 events) |
| SSE scanner, 10,001 events (CRLF) | 1,375,988 (728 MB/s) | 2,878 | 33 |
| OpenAI chunk decode | 1,426 | 448 | 12 |
| Anthropic chunk decode | 1,155 | 312 | 9 |
| Encode client SSE chunk | 74.4 | 0 | 0 |
| Token estimator (small) | 37.9 | 0 | **0** |
| Token estimator (20 msgs, tools, non-ASCII) | 672 | 0 | **0** |
| Limiter acquire+commit (1 tenant, serial) | 130.8 | 80 | 1 (the lease) |
| Limiter acquire+commit, parallel, 1 tenant | 386.4 | 80 | 1 |
| Limiter acquire+commit, parallel, 1,000 tenants | 135.0 | 80 | 1 |
| Limiter acquire+commit, parallel, 10,000 tenants | 171.0 | 80 | 1 |
| Limiter reject path | 73.7 | 0 | 0 |

The contended single-tenant case (386 ns) versus 1,000 tenants (135 ns) is the effect of the 64-way sharding.

## pprof captures

Captured from `:9090/debug/pprof` on the running gateway during steady state (CPU: 15 s window centred in the run; heap/allocs right after). Text summaries: `docs/pprof/h2c-{2000,5000,10000}/{cpu.top.txt,heap_inuse_space.top.txt,heap_alloc_space.top.txt}`. Open the raw profiles with `go tool pprof -http=: docs/pprof/h2c-2000/cpu.pprof`.

At 2,000 streams:

- **CPU (61.9 s of samples over 15 s):** 27.6% `runtime.cgocall` (on Windows, this is the syscall path into the network stack), 12.5% scheduler spinning (`runqgrab` `osyield`), 9.4% `semasleep`, ~3% h2 write-queue bookkeeping, and JSON decode of upstream chunks (`encoding/json` `checkValid`/`object`, ~3–8%). The gateway is dominated by I/O and scheduling cost, not by application code.
- **Heap in use (`inuse_space`, 112 MB total, ~1,970 active streams):** `buffer.NewRing` 38.2 MB (34%, ~19 KiB per stream, the `128 × 152 B` slot array), `protocol.init.func1` (the pooled 16 KiB SSE scan buffers) 20.8 MB (18.5%), `bufio.NewWriterSize` 7.5 MB.
- **Allocations (`alloc_space`, 1.83 GB total):** `encoding/json.Unmarshal` accounts for 60.9% cumulative. Decoding each upstream chunk with `encoding/json` is the dominant allocator, followed by h2 frame/cache structures. This is the clear optimization target and has not been optimized here (outside this milestone's scope).
- At 10,000 streams the same two allocators dominate in-use memory (`NewRing` 198 MB = 36%, SSE scan buffers 144 MB = 26%), so memory scales with concurrent streams exactly as the per-stream bound predicts.

## Not measured

- Compose stack, checked after the benchmark runs: Prometheus, Grafana, Jaeger and Redis start, Grafana reports healthy with the "Fluxgate LLM Golden Signals" dashboard provisioned, and the Jaeger UI answers. `FLUXGATE_REDIS_ADDR=localhost:6379 go test -race -tags redis ./internal/ratelimit` passes, including the two Redis-backed tests (`TestRedisReserveRefundAndRejection`, `TestRedisAdmissionBoundAcrossClients`).
- Still unchecked: Prometheus scraping a running gateway at `host.docker.internal:9090` (the target was `down` with no gateway running), whether the dashboard panels show data under load, and OTLP trace export from a live gateway to Jaeger.
- Linux numbers, a separate load-generator host, and runs longer than 45 s.
- TTFT/TPOT against real providers (everything here is the synthetic mock).
