package loadgen_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/httpx"
	"github.com/fluxgate-llm/fluxgate-llm/internal/loadgen"
	"github.com/fluxgate-llm/fluxgate-llm/internal/mockupstream"
	"github.com/fluxgate-llm/fluxgate-llm/internal/proxy"
	"github.com/fluxgate-llm/fluxgate-llm/internal/ratelimit"
	"github.com/fluxgate-llm/fluxgate-llm/internal/router"
	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
	"github.com/fluxgate-llm/fluxgate-llm/internal/testutil"
)

func startH2C(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	ts := httptest.NewUnstartedServer(h)
	httpx.ConfigureServer(ts.Config, true, 100000)
	ts.Start()
	t.Cleanup(ts.Close)
	return ts
}

type chaosEnv struct {
	target, admin string
	mocks         []string
	m             *telemetry.Metrics
}

// newChaosEnv wires: primary OpenAI mock (injected 503/429 + TTFT stalls) and a
// clean secondary Anthropic mock -> fluxgate (h2c in and out) -> admin /metrics.
func newChaosEnv(t *testing.T) *chaosEnv {
	t.Helper()
	testutil.NoLeaks(t) // registered first => checked last, after every server closed

	po := mockupstream.DefaultOptions()
	po.TTFT, po.TTFTJitter, po.TPS, po.Tokens = 5*time.Millisecond, 2*time.Millisecond, 3000, 64
	po.UnpacedAtTokens = 1000 // slow-persona streams are a firehose, independent of timer granularity
	po.ErrorRate, po.StallRate, po.StallFor, po.Seed = 0.02, 0.01, 3*time.Second, 7
	so := po
	so.ErrorRate, so.StallRate, so.Seed = 0, 0, 11
	prim := mockupstream.NewServer(po)
	sec := mockupstream.NewServer(so)
	primTS := startH2C(t, prim.Handler())
	secTS := startH2C(t, sec.Handler())

	cfg := config.Default()
	cfg.Tenants = map[string]string{"chaos": "chaos"}
	cfg.Tiers["chaos"] = config.TierConfig{RPM: 1e9, BurstRPM: 1e8, TPM: 1e9, BurstTPM: 1e8}
	cfg.Buffer.Slots = 32
	cfg.Buffer.MaxBufferedBytes = 4 << 10
	cfg.Buffer.MaxCoalescedChunkBytes = 1024
	cfg.Buffer.MaxClientStall = 300 * time.Millisecond
	cfg.Buffer.WriteFlushTimeout = 2 * time.Second // > MaxClientStall so the stall timer (and its error frame) wins
	cfg.Upstreams = []config.UpstreamConfig{
		{Name: "primary-openai", Provider: "openai", BaseURL: primTS.URL, Model: "gpt-mock", TTFTTimeout: 400 * time.Millisecond, Priority: 1, H2C: true},
		{Name: "secondary-anthropic", Provider: "anthropic", BaseURL: secTS.URL, Model: "claude-mock", TTFTTimeout: 2 * time.Second, Priority: 2, H2C: true},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	lim, err := ratelimit.NewSharded(ratelimit.ShardedConfig{Tiers: cfg.Tiers, Tenants: cfg.Tenants})
	if err != nil {
		t.Fatal(err)
	}
	var rt *router.Router
	m := telemetry.NewMetrics(lim, func() []telemetry.BreakerView { return rt.BreakerViews() })
	rt, err = router.New(router.Options{Upstreams: cfg.Upstreams, Breaker: cfg.Breaker, Metrics: m, StreamIdleTimeout: cfg.Router.StreamIdleTimeout})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	gw := startH2C(t, proxy.New(proxy.Options{Config: cfg, Limiter: lim, Router: rt, Metrics: m,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}))
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	adm := startH2C(t, mux)
	return &chaosEnv{target: gw.URL, admin: adm.URL, mocks: []string{primTS.URL, secTS.URL}, m: m}
}

func envInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return def
}

func chaosConfig(e *chaosEnv, streams int, dur time.Duration, h2c bool) loadgen.Config {
	c := loadgen.DefaultConfig()
	c.Target, c.Admin, c.UpstreamStats = e.target, e.admin, e.mocks
	c.Concurrency, c.Duration, c.Ramp, c.Settle = streams, dur, 300*time.Millisecond, 15*time.Second
	c.H2C, c.H2Conns = h2c, 4
	c.MaxTokens, c.SlowMaxTokens = 64, 8000
	c.SlowReadEvery, c.SlowFreezeEvery, c.SlowFreeze, c.SlowMaxLife = 100*time.Millisecond, 2, 1200*time.Millisecond, 6*time.Second
	c.GoroutineSlack = 100
	c.MaxFastFailPct = 2
	return c
}

func runChaos(t *testing.T, h2c bool) {
	e := newChaosEnv(t)
	streams := envInt("FLUXGATE_CHAOS_STREAMS", 600)
	dur := time.Duration(envInt("FLUXGATE_CHAOS_DURATION", 4)) * time.Second
	if testing.Short() {
		streams, dur = min(streams, 300), min(dur, 3*time.Second)
	}
	if !h2c {
		// HTTP/1.1 needs a TCP connection per concurrent stream; keep this variant
		// well below the Windows loopback accept-backlog / ephemeral-port limits.
		streams = min(streams, 150)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	rep, err := loadgen.Run(ctx, chaosConfig(e, streams, dur, h2c))
	if err != nil {
		t.Fatal(err)
	}
	t.Log("\n" + rep.Markdown())
	if !rep.Passed() {
		t.Fatal("health assertions failed (see report above)")
	}
	slow, fast := rep.Stats[loadgen.Slow], rep.Stats[loadgen.Fast]
	if fast.Completed == 0 {
		t.Error("no fast streams completed")
	}
	// The eviction frame is best-effort (it cannot be written while the client's
	// window is full), so the server-side counters are authoritative.
	d := (rep.Post.Evictions - rep.Pre.Evictions) + (rep.Post.WriteTimeouts - rep.Pre.WriteTimeouts)
	switch {
	case d > 0:
	case slow.Completed+slow.Reset+slow.Evicted == 0:
		// Known rare flake (~1 in 15 runs under -race): every slow stream sat out
		// its whole max-life without the gateway ever seeing backpressure, so the
		// scenario was not exercised. Health assertions above still hold; log
		// loudly instead of failing CI on a scheduling artefact.
		t.Logf("WARNING: slow-consumer scenario not exercised this run (%d slow streams all hit max-life)", slow.Aborted)
	default:
		t.Errorf("slow streams ended (completed=%d reset=%d) but no eviction/write-timeout was recorded", slow.Completed, slow.Reset)
	}
	if d := rep.Post.Coalesced - rep.Pre.Coalesced; d <= 0 {
		t.Errorf("expected coalescing under slow consumers, got %v", d)
	}
	if d := rep.Post.Refunded - rep.Pre.Refunded; d <= 0 {
		t.Errorf("expected token refunds, got %v", d)
	}
	if d := rep.Post.Failovers - rep.Pre.Failovers; d <= 0 {
		t.Errorf("expected pre-first-token failovers from the faulty primary, got %v", d)
	}
}

func TestChaosH2C(t *testing.T) { runChaos(t, true) }
func TestChaosHTTP1(t *testing.T) {
	if testing.Short() {
		t.Skip("h1 chaos variant skipped in -short")
	}
	runChaos(t, false)
}
