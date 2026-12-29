## Loadgen report — 2026-12-29T16:57:41+05:00

| Setting | Value |
|---|---|
| Host | windows/amd64, 12 logical CPUs, Intel64 Family 6 Model 186 Stepping 3, GenuineIntel |
| Go (loadgen) | go1.26.4 |
| Concurrency / duration | 10000 workers / 45s (ran 1m5.206s, drained in 322ms) |
| Mix (fast/slow/abort) | 70% / 20% / 10% |
| Client protocol | h2c (12 striped client connections) |
| Tokens per stream | fast/abort 128, slow 60000 |
| Slow persona | 256 B / 500ms, freeze 4s every ~6 reads, max life 20s |

### Streams by persona

| Persona | Total | Completed | Failed-over | Rate-limited | Slow-evicted | Client-aborted | Reset | HTTP err | Violations | Stream err |
|---|---|---|---|---|---|---|---|---|---|---|
| fast | 20534 | 20534 | 1645 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| slow | 5800 | 0 | 438 | 0 | 0 | 4883 | 917 | 0 | 0 | 0 |
| abort | 2951 | 0 | 218 | 0 | 0 | 2951 | 0 | 0 | 0 | 0 |
| **all** | 29285 | 20534 | 2301 | 0 | 0 | 7834 | 917 | 0 | 0 | 0 |

### Latency (fast persona, client-observed)

| Metric | n | p50 | p95 | p99 | mean |
|---|---|---|---|---|---|
| TTFT (request sent → first content delta) | 20534 | 857.0 ms | 3359.7 ms | 3704.1 ms | 1125.7 ms |
| TPOT (mean inter-delta gap per stream) | 20534 | 163.1 ms | 185.6 ms | 185.6 ms | 131.4 ms |

Gateway-added overhead (server-side `fluxgate_proxy_overhead_seconds`, histogram-bucket upper bounds; includes warm-up): p50 ≤ 0.10 ms, p95 ≤ 25.00 ms, p99 ≤ 100.00 ms.

### Gateway health (from `/metrics`)

| Signal | Pre | Peak (sampled 2 Hz) | Post-drain |
|---|---|---|---|
| Goroutines | 10 | 30042 | 13 |
| Heap in use | 2.2 MiB | 1229.7 MiB | 52.7 MiB |
| Heap alloc / sys (post) | 0.4 MiB / 11.6 MiB | | 21.4 MiB / 1698.2 MiB |
| RSS | 12.0 MiB | 1694.3 MiB | 1290.7 MiB |
| Active streams | 0 | 9989 | 0 |
| Ring buffers in use | 0 | | 0 |

Counter deltas over the run:

| Counter | Δ |
|---|---|
| coalesced token deltas | 824356 |
| slow-consumer evictions | 0 |
| write timeouts | 917 |
| tokens reserved | 27143585 |
| tokens refunded | 2118599 |
| pre-first-token failovers | 21471 |
| rate-limit rejections | 0 |

### Mock upstreams (`/stats` deltas)

| Upstream | Requests | Completed | Cancelled | Dropped | Errors injected | Active after drain |
|---|---|---|---|---|---|---|
| http://127.0.0.1:9001 | 10105 | 5451 | 4550 | 0 | 104 | 0 |
| http://127.0.0.1:9002 | 21471 | 15083 | 6388 | 0 | 0 | 0 |

### Assertions

| Check | Result | Detail |
|---|---|---|
| gateway active_streams == 0 | PASS | 0 |
| ring buffers returned to pool | PASS | in_use=0 bound_bytes=0 |
| mock active_streams == 0 (http://127.0.0.1:9001) | PASS | 0 |
| mock active_streams == 0 (http://127.0.0.1:9002) | PASS | 0 |
| goroutines back near baseline | PASS | pre=10 peak=30042 post=13 slack=50 |
| heap in use bounded after drain | PASS | post=52.7 MiB limit=1024 MiB (peak 1229.7 MiB) |
| no fast-persona protocol violations | PASS | violations=0 |
| fast-persona failure rate | PASS | 0.00% (0/20534) limit 1.0% |
| load actually ran | PASS | 29285 streams attempted |

**Overall: PASS**
