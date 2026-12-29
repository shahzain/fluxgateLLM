## Loadgen report — 2026-12-29T16:55:31+05:00

| Setting | Value |
|---|---|
| Host | windows/amd64, 12 logical CPUs, Intel64 Family 6 Model 186 Stepping 3, GenuineIntel |
| Go (loadgen) | go1.26.4 |
| Concurrency / duration | 5000 workers / 30s (ran 49.999s, drained in 21ms) |
| Mix (fast/slow/abort) | 70% / 20% / 10% |
| Client protocol | h2c (12 striped client connections) |
| Tokens per stream | fast/abort 128, slow 60000 |
| Slow persona | 256 B / 500ms, freeze 4s every ~6 reads, max life 20s |

### Streams by persona

| Persona | Total | Completed | Failed-over | Rate-limited | Slow-evicted | Client-aborted | Reset | HTTP err | Violations | Stream err |
|---|---|---|---|---|---|---|---|---|---|---|
| fast | 12274 | 12274 | 1949 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| slow | 3505 | 0 | 583 | 0 | 0 | 2338 | 1167 | 0 | 0 | 0 |
| abort | 1728 | 0 | 293 | 0 | 0 | 1728 | 0 | 0 | 0 | 0 |
| **all** | 17507 | 12274 | 2825 | 0 | 0 | 4066 | 1167 | 0 | 0 | 0 |

### Latency (fast persona, client-observed)

| Metric | n | p50 | p95 | p99 | mean |
|---|---|---|---|---|---|
| TTFT (request sent → first content delta) | 12274 | 552.5 ms | 1396.0 ms | 1964.4 ms | 621.1 ms |
| TPOT (mean inter-delta gap per stream) | 12274 | 67.8 ms | 90.8 ms | 95.4 ms | 65.0 ms |

Gateway-added overhead (server-side `fluxgate_proxy_overhead_seconds`, histogram-bucket upper bounds; includes warm-up): p50 ≤ 0.10 ms, p95 ≤ 10.00 ms, p99 ≤ 50.00 ms.

### Gateway health (from `/metrics`)

| Signal | Pre | Peak (sampled 2 Hz) | Post-drain |
|---|---|---|---|
| Goroutines | 10 | 15049 | 13 |
| Heap in use | 2.6 MiB | 633.3 MiB | 41.9 MiB |
| Heap alloc / sys (post) | 0.4 MiB / 7.9 MiB | | 12.3 MiB / 901.1 MiB |
| RSS | 12.4 MiB | 893.8 MiB | 416.2 MiB |
| Active streams | 0 | 4993 | 0 |
| Ring buffers in use | 0 | | 0 |

Counter deltas over the run:

| Counter | Δ |
|---|---|
| coalesced token deltas | 401599 |
| slow-consumer evictions | 1 |
| write timeouts | 1166 |
| tokens reserved | 16376327 |
| tokens refunded | 1182620 |
| pre-first-token failovers | 12600 |
| rate-limit rejections | 0 |

### Mock upstreams (`/stats` deltas)

| Upstream | Requests | Completed | Cancelled | Dropped | Errors injected | Active after drain |
|---|---|---|---|---|---|---|
| http://127.0.0.1:9001 | 7731 | 3415 | 4237 | 0 | 79 | 0 |
| http://127.0.0.1:9002 | 12600 | 8859 | 3741 | 0 | 0 | 0 |

### Assertions

| Check | Result | Detail |
|---|---|---|
| gateway active_streams == 0 | PASS | 0 |
| ring buffers returned to pool | PASS | in_use=0 bound_bytes=0 |
| mock active_streams == 0 (http://127.0.0.1:9001) | PASS | 0 |
| mock active_streams == 0 (http://127.0.0.1:9002) | PASS | 0 |
| goroutines back near baseline | PASS | pre=10 peak=15049 post=13 slack=50 |
| heap in use bounded after drain | PASS | post=41.9 MiB limit=1024 MiB (peak 633.3 MiB) |
| no fast-persona protocol violations | PASS | violations=0 |
| fast-persona failure rate | PASS | 0.00% (0/12274) limit 1.0% |
| load actually ran | PASS | 17507 streams attempted |

**Overall: PASS**
