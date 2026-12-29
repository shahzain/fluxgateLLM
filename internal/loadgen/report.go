package loadgen

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Snapshot is one scrape of the gateway's health series.
type Snapshot struct {
	Goroutines    float64
	HeapInuse     float64
	HeapAlloc     float64
	HeapSys       float64
	RSS           float64
	ActiveStreams float64
	RingsInUse    float64
	RingBytes     float64
	Coalesced     float64
	Evictions     float64
	WriteTimeouts float64
	Refunded      float64
	Reserved      float64
	Failovers     float64
	Rejected      float64
	OverheadP50   float64
	OverheadP95   float64
	OverheadP99   float64
	OK            bool
}

func snapshot(s Series) Snapshot {
	return Snapshot{
		Goroutines:    s.Sum("go_goroutines"),
		HeapInuse:     s.Sum("go_memstats_heap_inuse_bytes"),
		HeapAlloc:     s.Sum("go_memstats_alloc_bytes"),
		HeapSys:       s.Sum("go_memstats_sys_bytes"),
		RSS:           s.Sum("process_resident_memory_bytes"),
		ActiveStreams: s.Sum("fluxgate_active_streams"),
		RingsInUse:    s.Sum("fluxgate_ring_buffers_in_use"),
		RingBytes:     s.Sum("fluxgate_ring_buffer_pool_bytes"),
		Coalesced:     s.Sum("fluxgate_coalesced_tokens_total"),
		Evictions:     s.Sum("fluxgate_slow_consumer_evictions_total"),
		WriteTimeouts: s.Sum("fluxgate_write_timeouts_total"),
		Refunded:      s.Sum("fluxgate_tokens_refunded_total"),
		Reserved:      s.Sum("fluxgate_tokens_reserved_total"),
		Failovers:     s.Sum("fluxgate_failover_total"),
		Rejected:      s.Sum("fluxgate_ratelimit_rejected_total"),
		OverheadP50:   s.HistQuantile("fluxgate_proxy_overhead_seconds", 0.50),
		OverheadP95:   s.HistQuantile("fluxgate_proxy_overhead_seconds", 0.95),
		OverheadP99:   s.HistQuantile("fluxgate_proxy_overhead_seconds", 0.99),
		OK:            true,
	}
}

// Assertion is one PASS/FAIL health check.
type Assertion struct {
	Name   string
	OK     bool
	Detail string
}

// MockDelta is the change in one mock upstream's counters over the run.
type MockDelta struct {
	URL                         string
	ActiveAfter                 int64
	Total, Completed, Cancelled int64
	Dropped, ErrorsInjected     int64
	Scraped                     bool
}

// Report is the result of Run.
type Report struct {
	Config     Config
	Started    time.Time
	Elapsed    time.Duration
	Stats      [numPersonas]PersonaSnapshot
	TTFT, TPOT *Hist
	Pre, Post  Snapshot
	PeakRSS    float64
	PeakHeap   float64
	PeakGor    float64
	PeakActive float64
	Mocks      []MockDelta
	Asserts    []Assertion
	Settled    time.Duration
	ErrKinds   map[string]int64
}

// PersonaSnapshot is a plain-value copy of PersonaStats.
type PersonaSnapshot struct {
	Total, Completed, Evicted, Aborted, Reset, RateLimited, HTTPErrors int64
	FailedOver, Violations, StreamError, Tokens                        int64
}

func snap(p *PersonaStats) PersonaSnapshot {
	return PersonaSnapshot{p.Total.Load(), p.Completed.Load(), p.Evicted.Load(), p.Aborted.Load(), p.Reset.Load(),
		p.RateLimited.Load(), p.HTTPErrors.Load(), p.FailedOver.Load(), p.Violations.Load(), p.StreamError.Load(), p.Tokens.Load()}
}

// Passed reports whether every assertion passed.
func (r *Report) Passed() bool {
	for _, a := range r.Asserts {
		if !a.OK {
			return false
		}
	}
	return true
}

// Run executes the load, drains, and evaluates the health assertions. It
// returns a Report even when assertions fail; the error is non-nil only if the
// run could not be performed (bad config, gateway unreachable).
func Run(ctx context.Context, cfg Config) (*Report, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.Target = strings.TrimRight(cfg.Target, "/")
	cfg.Admin = strings.TrimRight(cfg.Admin, "/")
	s := &state{cfg: cfg}
	cl := newClients(cfg)
	defer cl.closeIdle()

	ctl := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer ctl.CloseIdleConnections()

	pre, err := Scrape(ctx, ctl, cfg.Admin+"/metrics")
	if err != nil {
		return nil, fmtErr("pre-run scrape of gateway metrics failed: %v", err)
	}
	rep := &Report{Config: cfg, Started: time.Now(), TTFT: &s.ttft, TPOT: &s.tpot, Pre: snapshot(pre)}
	mockPre := make([]MockStats, len(cfg.UpstreamStats))
	for i, u := range cfg.UpstreamStats {
		if mockPre[i], err = ScrapeMock(ctx, ctl, strings.TrimRight(u, "/")+"/stats"); err != nil {
			return nil, fmtErr("pre-run mock stats failed: %v", err)
		}
	}

	// Peak sampler.
	var mu sync.Mutex
	sampCtx, stopSamp := context.WithCancel(ctx)
	var sampWG sync.WaitGroup
	sampWG.Add(1)
	go func() {
		defer sampWG.Done()
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-sampCtx.Done():
				return
			case <-t.C:
				m, err := Scrape(sampCtx, ctl, cfg.Admin+"/metrics")
				if err != nil {
					continue
				}
				sn := snapshot(m)
				mu.Lock()
				rep.PeakRSS = max(rep.PeakRSS, sn.RSS)
				rep.PeakHeap = max(rep.PeakHeap, sn.HeapInuse)
				rep.PeakGor = max(rep.PeakGor, sn.Goroutines)
				rep.PeakActive = max(rep.PeakActive, sn.ActiveStreams)
				mu.Unlock()
			}
		}
	}()

	// Load. Workers stop starting streams at runCtx's deadline; in-flight
	// streams are cut at hardCtx (Duration + drain grace).
	runCtx, cancelRun := context.WithTimeout(ctx, cfg.Duration)
	defer cancelRun()
	hardCtx, cancelHard := context.WithTimeout(ctx, cfg.Duration+cfg.SlowMaxLife+10*time.Second)
	defer cancelHard()
	var wg sync.WaitGroup
	for i := range cfg.Concurrency {
		wg.Add(1)
		go s.loop(runCtx, hardCtx, i, cl, &wg)
	}
	wg.Wait()
	stopSamp()
	sampWG.Wait()
	rep.Elapsed = time.Since(rep.Started)

	// Drain: close client connections, then wait for the system to go idle.
	cl.closeIdle()
	drainStart := time.Now()
	baseGor := rep.Pre.Goroutines
	idle := func() (Snapshot, []MockStats, bool) {
		m, err := Scrape(ctx, ctl, cfg.Admin+"/metrics")
		if err != nil {
			return Snapshot{}, nil, false
		}
		sn := snapshot(m)
		ms := make([]MockStats, len(cfg.UpstreamStats))
		ok := sn.ActiveStreams == 0 && sn.RingsInUse == 0 && sn.Goroutines <= baseGor+float64(cfg.GoroutineSlack)
		for i, u := range cfg.UpstreamStats {
			if ms[i], err = ScrapeMock(ctx, ctl, strings.TrimRight(u, "/")+"/stats"); err != nil {
				return sn, ms, false
			}
			if ms[i]["active_streams"] != 0 {
				ok = false
			}
		}
		return sn, ms, ok
	}
	var post Snapshot
	var mockPost []MockStats
	for {
		sn, ms, ok := idle()
		post, mockPost = sn, ms
		if ok || time.Since(drainStart) >= cfg.Settle || ctx.Err() != nil {
			break
		}
		select {
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	// heap_inuse still counts garbage that no GC cycle has swept yet, so force
	// one (best effort; the admin listener exposes pprof) before the final
	// scrape: the assertion is about live heap retained after the drain.
	if _, err := httpGet(ctx, ctl, cfg.Admin+"/debug/pprof/heap?gc=1"); err == nil {
		if m, err := Scrape(ctx, ctl, cfg.Admin+"/metrics"); err == nil {
			post = snapshot(m)
		}
	}
	rep.Settled = time.Since(drainStart)
	rep.Post = post
	if !post.OK {
		return rep, fmtErr("post-run scrape of gateway metrics failed")
	}
	for p := range numPersonas {
		rep.Stats[p] = snap(&s.stats[p])
	}
	for i, u := range cfg.UpstreamStats {
		d := MockDelta{URL: u}
		if mockPost[i] != nil {
			d.Scraped = true
			d.ActiveAfter = mockPost[i]["active_streams"]
			d.Total = mockPost[i]["total_requests"] - mockPre[i]["total_requests"]
			d.Completed = mockPost[i]["completed_streams"] - mockPre[i]["completed_streams"]
			d.Cancelled = mockPost[i]["cancelled_streams"] - mockPre[i]["cancelled_streams"]
			d.Dropped = mockPost[i]["dropped_streams"] - mockPre[i]["dropped_streams"]
			d.ErrorsInjected = mockPost[i]["errors_injected"] - mockPre[i]["errors_injected"]
		}
		rep.Mocks = append(rep.Mocks, d)
	}
	s.errMu.Lock()
	rep.ErrKinds = s.errKinds
	s.errMu.Unlock()
	rep.assert()
	return rep, nil
}

func (r *Report) assert() {
	c := r.Config
	add := func(name string, ok bool, f string, a ...any) {
		r.Asserts = append(r.Asserts, Assertion{name, ok, fmt.Sprintf(f, a...)})
	}
	add("gateway active_streams == 0", r.Post.ActiveStreams == 0, "%.0f", r.Post.ActiveStreams)
	add("ring buffers returned to pool", r.Post.RingsInUse == 0 && r.Post.RingBytes == 0,
		"in_use=%.0f bound_bytes=%.0f", r.Post.RingsInUse, r.Post.RingBytes)
	for _, m := range r.Mocks {
		add("mock active_streams == 0 ("+m.URL+")", m.Scraped && m.ActiveAfter == 0, "%d", m.ActiveAfter)
	}
	add("goroutines back near baseline", r.Post.Goroutines <= r.Pre.Goroutines+float64(c.GoroutineSlack),
		"pre=%.0f peak=%.0f post=%.0f slack=%d", r.Pre.Goroutines, r.PeakGor, r.Post.Goroutines, c.GoroutineSlack)
	add("heap in use bounded after drain", r.Post.HeapInuse <= float64(c.MaxHeapMB)*(1<<20),
		"post=%.1f MiB limit=%d MiB (peak %.1f MiB)", r.Post.HeapInuse/(1<<20), c.MaxHeapMB, r.PeakHeap/(1<<20))
	f := r.Stats[Fast]
	attempts := f.Total - f.RateLimited
	bad := f.HTTPErrors + f.Reset + f.StreamError + f.Violations
	pct := 0.0
	if attempts > 0 {
		pct = 100 * float64(bad) / float64(attempts)
	}
	add("no fast-persona protocol violations", f.Violations == 0, "violations=%d", f.Violations)
	add("fast-persona failure rate", pct <= c.MaxFastFailPct, "%.2f%% (%d/%d) limit %.1f%%", pct, bad, attempts, c.MaxFastFailPct)
	var total int64
	for _, p := range r.Stats {
		total += p.Total
	}
	add("load actually ran", total > 0, "%d streams attempted", total)
}

// ---- Markdown ---------------------------------------------------------------

func cpuModel() string {
	if v := os.Getenv("PROCESSOR_IDENTIFIER"); v != "" {
		return v
	}
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(l, "model name") {
				if _, v, ok := strings.Cut(l, ":"); ok {
					return strings.TrimSpace(v)
				}
			}
		}
	}
	return "unknown"
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1f ms", float64(d)/float64(time.Millisecond)) }
func mib(b float64) string      { return fmt.Sprintf("%.1f MiB", b/(1<<20)) }

// Markdown renders the report.
func (r *Report) Markdown() string {
	var b strings.Builder
	c := r.Config
	proto := "HTTP/1.1"
	if c.H2C {
		proto = fmt.Sprintf("h2c (%d striped client connections)", c.H2Conns)
	}
	fmt.Fprintf(&b, "## Loadgen report — %s\n\n", r.Started.Format(time.RFC3339))
	fmt.Fprintf(&b, "| Setting | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Host | %s/%s, %d logical CPUs, %s |\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), cpuModel())
	fmt.Fprintf(&b, "| Go (loadgen) | %s |\n", runtime.Version())
	fmt.Fprintf(&b, "| Concurrency / duration | %d workers / %s (ran %s, drained in %s) |\n", c.Concurrency, c.Duration, r.Elapsed.Round(time.Millisecond), r.Settled.Round(time.Millisecond))
	fmt.Fprintf(&b, "| Mix (fast/slow/abort) | %d%% / %d%% / %d%% |\n", c.FastPct, c.SlowPct, c.AbortPct)
	fmt.Fprintf(&b, "| Client protocol | %s |\n", proto)
	fmt.Fprintf(&b, "| Tokens per stream | fast/abort %d, slow %d |\n", c.MaxTokens, c.SlowMaxTokens)
	fmt.Fprintf(&b, "| Slow persona | %d B / %s, freeze %s every ~%d reads, max life %s |\n\n", c.SlowReadBytes, c.SlowReadEvery, c.SlowFreeze, c.SlowFreezeEvery, c.SlowMaxLife)

	b.WriteString("### Streams by persona\n\n| Persona | Total | Completed | Failed-over | Rate-limited | Slow-evicted | Client-aborted | Reset | HTTP err | Violations | Stream err |\n|---|---|---|---|---|---|---|---|---|---|---|\n")
	var sum PersonaSnapshot
	for p := range numPersonas {
		x := r.Stats[p]
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d |\n", p, x.Total, x.Completed, x.FailedOver, x.RateLimited, x.Evicted, x.Aborted, x.Reset, x.HTTPErrors, x.Violations, x.StreamError)
		sum.Total += x.Total
		sum.Completed += x.Completed
		sum.FailedOver += x.FailedOver
		sum.RateLimited += x.RateLimited
		sum.Evicted += x.Evicted
		sum.Aborted += x.Aborted
		sum.Reset += x.Reset
		sum.HTTPErrors += x.HTTPErrors
		sum.Violations += x.Violations
		sum.StreamError += x.StreamError
	}
	fmt.Fprintf(&b, "| **all** | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d |\n\n", sum.Total, sum.Completed, sum.FailedOver, sum.RateLimited, sum.Evicted, sum.Aborted, sum.Reset, sum.HTTPErrors, sum.Violations, sum.StreamError)

	b.WriteString("### Latency (fast persona, client-observed)\n\n| Metric | n | p50 | p95 | p99 | mean |\n|---|---|---|---|---|---|\n")
	fmt.Fprintf(&b, "| TTFT (request sent → first content delta) | %d | %s | %s | %s | %s |\n", r.TTFT.Count(), ms(r.TTFT.Quantile(.5)), ms(r.TTFT.Quantile(.95)), ms(r.TTFT.Quantile(.99)), ms(r.TTFT.Mean()))
	fmt.Fprintf(&b, "| TPOT (mean inter-delta gap per stream) | %d | %s | %s | %s | %s |\n", r.TPOT.Count(), ms(r.TPOT.Quantile(.5)), ms(r.TPOT.Quantile(.95)), ms(r.TPOT.Quantile(.99)), ms(r.TPOT.Mean()))
	fmt.Fprintf(&b, "\nGateway-added overhead (server-side `fluxgate_proxy_overhead_seconds`, histogram-bucket upper bounds; includes warm-up): p50 ≤ %.2f ms, p95 ≤ %.2f ms, p99 ≤ %.2f ms.\n\n",
		r.Post.OverheadP50*1000, r.Post.OverheadP95*1000, r.Post.OverheadP99*1000)

	b.WriteString("### Gateway health (from `/metrics`)\n\n| Signal | Pre | Peak (sampled 2 Hz) | Post-drain |\n|---|---|---|---|\n")
	fmt.Fprintf(&b, "| Goroutines | %.0f | %.0f | %.0f |\n", r.Pre.Goroutines, r.PeakGor, r.Post.Goroutines)
	fmt.Fprintf(&b, "| Heap in use | %s | %s | %s |\n", mib(r.Pre.HeapInuse), mib(r.PeakHeap), mib(r.Post.HeapInuse))
	fmt.Fprintf(&b, "| Heap alloc / sys (post) | %s / %s | | %s / %s |\n", mib(r.Pre.HeapAlloc), mib(r.Pre.HeapSys), mib(r.Post.HeapAlloc), mib(r.Post.HeapSys))
	fmt.Fprintf(&b, "| RSS | %s | %s | %s |\n", mib(r.Pre.RSS), mib(r.PeakRSS), mib(r.Post.RSS))
	fmt.Fprintf(&b, "| Active streams | %.0f | %.0f | %.0f |\n", r.Pre.ActiveStreams, r.PeakActive, r.Post.ActiveStreams)
	fmt.Fprintf(&b, "| Ring buffers in use | %.0f | | %.0f |\n\n", r.Pre.RingsInUse, r.Post.RingsInUse)

	b.WriteString("Counter deltas over the run:\n\n| Counter | Δ |\n|---|---|\n")
	fmt.Fprintf(&b, "| coalesced token deltas | %.0f |\n| slow-consumer evictions | %.0f |\n| write timeouts | %.0f |\n| tokens reserved | %.0f |\n| tokens refunded | %.0f |\n| pre-first-token failovers | %.0f |\n| rate-limit rejections | %.0f |\n\n",
		r.Post.Coalesced-r.Pre.Coalesced, r.Post.Evictions-r.Pre.Evictions, r.Post.WriteTimeouts-r.Pre.WriteTimeouts,
		r.Post.Reserved-r.Pre.Reserved, r.Post.Refunded-r.Pre.Refunded, r.Post.Failovers-r.Pre.Failovers, r.Post.Rejected-r.Pre.Rejected)

	if len(r.Mocks) > 0 {
		b.WriteString("### Mock upstreams (`/stats` deltas)\n\n| Upstream | Requests | Completed | Cancelled | Dropped | Errors injected | Active after drain |\n|---|---|---|---|---|---|---|\n")
		for _, m := range r.Mocks {
			fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %d | %d |\n", m.URL, m.Total, m.Completed, m.Cancelled, m.Dropped, m.ErrorsInjected, m.ActiveAfter)
		}
		b.WriteString("\n")
	}

	if len(r.ErrKinds) > 0 {
		b.WriteString("### Client HTTP/transport errors by kind\n\n| Kind | Count |\n|---|---|\n")
		for k, n := range r.ErrKinds {
			fmt.Fprintf(&b, "| %s | %d |\n", k, n)
		}
		b.WriteString("\n")
	}

	b.WriteString("### Assertions\n\n| Check | Result | Detail |\n|---|---|---|\n")
	for _, a := range r.Asserts {
		res := "PASS"
		if !a.OK {
			res = "**FAIL**"
		}
		fmt.Fprintf(&b, "| %s | %s | %s |\n", a.Name, res, a.Detail)
	}
	if r.Passed() {
		b.WriteString("\n**Overall: PASS**\n")
	} else {
		b.WriteString("\n**Overall: FAIL**\n")
	}
	return b.String()
}
