# fluxgate-llm — Claude Code Operating Rules

Read `@SPEC.md` for full system architecture, data structures, edge cases, and the 6 ordered milestones.

## Build & Verification Commands
- Format & vet: `gofmt -s -w . && go vet ./...`
- Unit & integration tests (race detector mandatory): `go test -race -count=1 ./...`
- Allocation & throughput microbenchmarks: `go test -bench=. -benchmem ./internal/...`
- Full verification gate (run before completing any milestone): `./scripts/verify.sh`

## Non-Negotiable Systems Invariants
1. **One Milestone at a Time:** Implement strictly the currently requested milestone from `@SPEC.md`. Never stub out fake passing tests or silently skip edge cases.
2. **Strict Failover Boundary:** Upstream failover/retry is ONLY allowed in `StatePreFirstToken`. Once a single content or tool token byte is flushed to the client (`StateStreamingCommitted`), never retry another upstream on error.
3. **Bounded Memory on Hot Path:** Never use unbounded channels or growable slices per client without `MaxBufferedBytes` caps. Recycle `RingBuffer` and SSE scan buffers via `sync.Pool`, zeroing references before `Put`.
4. **Immediate Upstream Cancellation:** Client TCP disconnect, write-deadline timeout, or slow-consumer eviction MUST cancel the upstream `http.Request` context immediately and commit the rate-limit token refund via `defer lease.Commit(...)`.
5. **Write Deadlines on Flushes:** Every `ResponseWriter.Write` + `http.ResponseController.Flush` must set a write deadline (`SetWriteDeadline`) so a zero-window frozen TCP client cannot park a consumer goroutine indefinitely.
6. **Zero Goroutine Leaks:** Every streaming and router test must assert that background goroutines shut down cleanly and `mock-upstream` active stream counts return to `0`.
7. **Minimal Dependencies:** Prefer the Go 1.26+ standard library (`net/http`, `log/slog`, `sync/atomic`, `context`, `errors`). External dependencies should be restricted to `prometheus/client_golang`, `opentelemetry-go`, `gopkg.in/yaml.v3`, and `go-redis/v9` (optional Redis backend).