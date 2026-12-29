## Loadgen report — 2026-12-29T16:59:31+05:00

| Setting | Value |
|---|---|
| Host | windows/amd64, 12 logical CPUs, Intel64 Family 6 Model 186 Stepping 3, GenuineIntel |
| Go (loadgen) | go1.26.4 |
| Concurrency / duration | 2000 workers / 30s (ran 39.712s, drained in 700ms) |
| Mix (fast/slow/abort) | 70% / 20% / 10% |
| Client protocol | HTTP/1.1 |
| Tokens per stream | fast/abort 128, slow 60000 |
| Slow persona | 256 B / 500ms, freeze 4s every ~6 reads, max life 20s |

### Streams by persona

| Persona | Total | Completed | Failed-over | Rate-limited | Slow-evicted | Client-aborted | Reset | HTTP err | Violations | Stream err |
|---|---|---|---|---|---|---|---|---|---|---|
| fast | 27128 | 4506 | 86 | 0 | 0 | 0 | 0 | 22622 | 0 | 0 |
| slow | 7766 | 0 | 5 | 0 | 0 | 31 | 199 | 7536 | 0 | 0 |
| abort | 3816 | 0 | 15 | 0 | 0 | 604 | 0 | 3212 | 0 | 0 |
| **all** | 38710 | 4506 | 106 | 0 | 0 | 635 | 199 | 33370 | 0 | 0 |

### Latency (fast persona, client-observed)

| Metric | n | p50 | p95 | p99 | mean |
|---|---|---|---|---|---|
| TTFT (request sent → first content delta) | 4506 | 1465.8 ms | 8085.6 ms | 17649.8 ms | 2175.2 ms |
| TPOT (mean inter-delta gap per stream) | 4506 | 8.7 ms | 16.5 ms | 37.7 ms | 9.5 ms |

Gateway-added overhead (server-side `fluxgate_proxy_overhead_seconds`, histogram-bucket upper bounds; includes warm-up): p50 ≤ 0.10 ms, p95 ≤ 1.00 ms, p99 ≤ 2.50 ms.

### Gateway health (from `/metrics`)

| Signal | Pre | Peak (sampled 2 Hz) | Post-drain |
|---|---|---|---|
| Goroutines | 11 | 1761 | 12 |
| Heap in use | 2.4 MiB | 68.3 MiB | 17.3 MiB |
| Heap alloc / sys (post) | 0.5 MiB / 11.9 MiB | | 10.5 MiB / 112.6 MiB |
| RSS | 12.3 MiB | 109.0 MiB | 53.9 MiB |
| Active streams | 0 | 384 | 0 |
| Ring buffers in use | 0 | | 0 |

Counter deltas over the run:

| Counter | Δ |
|---|---|
| coalesced token deltas | 1314315 |
| slow-consumer evictions | 8 |
| write timeouts | 192 |
| tokens reserved | 1665580 |
| tokens refunded | 19475 |
| pre-first-token failovers | 106 |
| rate-limit rejections | 0 |

### Mock upstreams (`/stats` deltas)

| Upstream | Requests | Completed | Cancelled | Dropped | Errors injected | Active after drain |
|---|---|---|---|---|---|---|
| http://127.0.0.1:9001 | 5336 | 4420 | 865 | 0 | 51 | 0 |
| http://127.0.0.1:9002 | 106 | 86 | 20 | 0 | 0 | 0 |

### Client HTTP/transport errors by kind

| Kind | Count |
|---|---|
| transport: Post "http://127.0.0.1:8080/v1/chat/completions": dial tcp 127.0.0.1:8080: connectex: No connection could be  | 33370 |

### Assertions

| Check | Result | Detail |
|---|---|---|
| gateway active_streams == 0 | PASS | 0 |
| ring buffers returned to pool | PASS | in_use=0 bound_bytes=0 |
| mock active_streams == 0 (http://127.0.0.1:9001) | PASS | 0 |
| mock active_streams == 0 (http://127.0.0.1:9002) | PASS | 0 |
| goroutines back near baseline | PASS | pre=11 peak=1761 post=12 slack=50 |
| heap in use bounded after drain | PASS | post=17.3 MiB limit=1024 MiB (peak 68.3 MiB) |
| no fast-persona protocol violations | PASS | violations=0 |
| fast-persona failure rate | **FAIL** | 83.39% (22622/27128) limit 1.0% |
| load actually ran | PASS | 38710 streams attempted |

**Overall: FAIL**
