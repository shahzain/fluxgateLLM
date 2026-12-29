## Loadgen report — 2026-12-29T16:54:38+05:00

| Setting | Value |
|---|---|
| Host | windows/amd64, 12 logical CPUs, Intel64 Family 6 Model 186 Stepping 3, GenuineIntel |
| Go (loadgen) | go1.26.4 |
| Concurrency / duration | 2000 workers / 30s (ran 38.96s, drained in 16ms) |
| Mix (fast/slow/abort) | 70% / 20% / 10% |
| Client protocol | h2c (12 striped client connections) |
| Tokens per stream | fast/abort 128, slow 60000 |
| Slow persona | 256 B / 500ms, freeze 4s every ~6 reads, max life 20s |

### Streams by persona

| Persona | Total | Completed | Failed-over | Rate-limited | Slow-evicted | Client-aborted | Reset | HTTP err | Violations | Stream err |
|---|---|---|---|---|---|---|---|---|---|---|
| fast | 10772 | 10772 | 245 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| slow | 3046 | 0 | 60 | 0 | 0 | 0 | 3046 | 0 | 0 | 0 |
| abort | 1480 | 0 | 35 | 0 | 0 | 1480 | 0 | 0 | 0 | 0 |
| **all** | 15298 | 10772 | 340 | 0 | 0 | 1480 | 3046 | 0 | 0 | 0 |

### Latency (fast persona, client-observed)

| Metric | n | p50 | p95 | p99 | mean |
|---|---|---|---|---|---|
| TTFT (request sent → first content delta) | 10772 | 140.9 ms | 229.6 ms | 580.1 ms | 147.7 ms |
| TPOT (mean inter-delta gap per stream) | 10772 | 26.8 ms | 32.6 ms | 34.2 ms | 26.2 ms |

Gateway-added overhead (server-side `fluxgate_proxy_overhead_seconds`, histogram-bucket upper bounds; includes warm-up): p50 ≤ 0.10 ms, p95 ≤ 2.50 ms, p99 ≤ 5.00 ms.

### Gateway health (from `/metrics`)

| Signal | Pre | Peak (sampled 2 Hz) | Post-drain |
|---|---|---|---|
| Goroutines | 10 | 6022 | 13 |
| Heap in use | 2.2 MiB | 241.3 MiB | 34.3 MiB |
| Heap alloc / sys (post) | 0.4 MiB / 11.6 MiB | | 12.2 MiB / 357.6 MiB |
| RSS | 12.1 MiB | 362.9 MiB | 74.2 MiB |
| Active streams | 0 | 1973 | 0 |
| Ring buffers in use | 0 | | 0 |

Counter deltas over the run:

| Counter | Δ |
|---|---|
| coalesced token deltas | 2738820 |
| slow-consumer evictions | 5 |
| write timeouts | 3041 |
| tokens reserved | 14243546 |
| tokens refunded | 549627 |
| pre-first-token failovers | 340 |
| rate-limit rejections | 0 |

### Mock upstreams (`/stats` deltas)

| Upstream | Requests | Completed | Cancelled | Dropped | Errors injected | Active after drain |
|---|---|---|---|---|---|---|
| http://127.0.0.1:9001 | 15298 | 10527 | 4606 | 0 | 165 | 0 |
| http://127.0.0.1:9002 | 340 | 245 | 95 | 0 | 0 | 0 |

### Assertions

| Check | Result | Detail |
|---|---|---|
| gateway active_streams == 0 | PASS | 0 |
| ring buffers returned to pool | PASS | in_use=0 bound_bytes=0 |
| mock active_streams == 0 (http://127.0.0.1:9001) | PASS | 0 |
| mock active_streams == 0 (http://127.0.0.1:9002) | PASS | 0 |
| goroutines back near baseline | PASS | pre=10 peak=6022 post=13 slack=50 |
| heap in use bounded after drain | PASS | post=34.3 MiB limit=1024 MiB (peak 241.3 MiB) |
| no fast-persona protocol violations | PASS | violations=0 |
| fast-persona failure rate | PASS | 0.00% (0/10772) limit 1.0% |
| load actually ran | PASS | 15298 streams attempted |

**Overall: PASS**
