## Loadgen report — 2026-12-29T16:58:53+05:00

| Setting | Value |
|---|---|
| Host | windows/amd64, 12 logical CPUs, Intel64 Family 6 Model 186 Stepping 3, GenuineIntel |
| Go (loadgen) | go1.26.4 |
| Concurrency / duration | 2000 workers / 30s (ran 30.775s, drained in 981ms) |
| Mix (fast/slow/abort) | 70% / 20% / 10% |
| Client protocol | HTTP/1.1 |
| Tokens per stream | fast/abort 128, slow 60000 |
| Slow persona | 256 B / 500ms, freeze 4s every ~6 reads, max life 20s |

### Streams by persona

| Persona | Total | Completed | Failed-over | Rate-limited | Slow-evicted | Client-aborted | Reset | HTTP err | Violations | Stream err |
|---|---|---|---|---|---|---|---|---|---|---|
| fast | 29850 | 85 | 8 | 0 | 0 | 0 | 0 | 29765 | 0 | 0 |
| slow | 8545 | 0 | 1 | 0 | 0 | 35 | 23 | 8487 | 0 | 0 |
| abort | 4205 | 0 | 1 | 0 | 0 | 14 | 0 | 4191 | 0 | 0 |
| **all** | 42600 | 85 | 10 | 0 | 0 | 49 | 23 | 42443 | 0 | 0 |

### Latency (fast persona, client-observed)

| Metric | n | p50 | p95 | p99 | mean |
|---|---|---|---|---|---|
| TTFT (request sent → first content delta) | 85 | 356.1 ms | 4727.5 ms | 6450.3 ms | 998.1 ms |
| TPOT (mean inter-delta gap per stream) | 85 | 39.6 ms | 45.9 ms | 46.3 ms | 27.7 ms |

Gateway-added overhead (server-side `fluxgate_proxy_overhead_seconds`, histogram-bucket upper bounds; includes warm-up): p50 ≤ 0.10 ms, p95 ≤ 2.50 ms, p99 ≤ 2.50 ms.

### Gateway health (from `/metrics`)

| Signal | Pre | Peak (sampled 2 Hz) | Post-drain |
|---|---|---|---|
| Goroutines | 10 | 896 | 32 |
| Heap in use | 2.2 MiB | 51.4 MiB | 13.9 MiB |
| Heap alloc / sys (post) | 0.4 MiB / 11.9 MiB | | 8.3 MiB / 76.1 MiB |
| RSS | 12.2 MiB | 78.9 MiB | 43.5 MiB |
| Active streams | 0 | 73 | 0 |
| Ring buffers in use | 0 | | 0 |

Counter deltas over the run:

| Counter | Δ |
|---|---|
| coalesced token deltas | 416899 |
| slow-consumer evictions | 6 |
| write timeouts | 17 |
| tokens reserved | 31629615 |
| tokens refunded | 30391858 |
| pre-first-token failovers | 72044 |
| rate-limit rejections | 0 |

### Mock upstreams (`/stats` deltas)

| Upstream | Requests | Completed | Cancelled | Dropped | Errors injected | Active after drain |
|---|---|---|---|---|---|---|
| http://127.0.0.1:9001 | 374 | 74 | 298 | 0 | 2 | 0 |
| http://127.0.0.1:9002 | 205 | 11 | 194 | 0 | 0 | 0 |

### Client HTTP/transport errors by kind

| Kind | Count |
|---|---|
| transport: Post "http://127.0.0.1:8080/v1/chat/completions": dial tcp 127.0.0.1:8080: connectex: No connection could be  | 6461 |
| status 503 | 35982 |

### Assertions

| Check | Result | Detail |
|---|---|---|
| gateway active_streams == 0 | PASS | 0 |
| ring buffers returned to pool | PASS | in_use=0 bound_bytes=0 |
| mock active_streams == 0 (http://127.0.0.1:9001) | PASS | 0 |
| mock active_streams == 0 (http://127.0.0.1:9002) | PASS | 0 |
| goroutines back near baseline | PASS | pre=10 peak=896 post=32 slack=50 |
| heap in use bounded after drain | PASS | post=13.9 MiB limit=1024 MiB (peak 51.4 MiB) |
| no fast-persona protocol violations | PASS | violations=0 |
| fast-persona failure rate | **FAIL** | 99.72% (29765/29850) limit 1.0% |
| load actually ran | PASS | 42600 streams attempted |

**Overall: FAIL**
