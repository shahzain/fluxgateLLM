package proxy_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/mockupstream"
	"github.com/fluxgate-llm/fluxgate-llm/internal/proxy"
	"github.com/fluxgate-llm/fluxgate-llm/internal/ratelimit"
	"github.com/fluxgate-llm/fluxgate-llm/internal/router"
	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
	"github.com/fluxgate-llm/fluxgate-llm/internal/testutil"
)

// ---- harness ---------------------------------------------------------------

// fakeUp is a real mock-upstream behind a wrapper that injects X-Mock-*
// headers (changeable at runtime) and counts hits, so a fault can target one
// upstream without the gateway forwarding client headers.
type fakeUp struct {
	mock *mockupstream.Server
	ts   *httptest.Server
	hits atomic.Int64

	mu  sync.Mutex
	hdr map[string]string
}

func newFakeUp(t *testing.T, hdr map[string]string) *fakeUp {
	t.Helper()
	opts := mockupstream.DefaultOptions()
	opts.TTFT, opts.TTFTJitter, opts.TPS = 0, 0, 0
	f := &fakeUp{mock: mockupstream.NewServer(opts), hdr: hdr}
	inner := f.mock.Handler()
	f.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.hits.Add(1)
		f.mu.Lock()
		for k, v := range f.hdr {
			r.Header.Set(k, v)
		}
		f.mu.Unlock()
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(f.ts.Close)
	return f
}

func (f *fakeUp) set(h map[string]string) { f.mu.Lock(); f.hdr = h; f.mu.Unlock() }

func (f *fakeUp) stats() (active, cancelled, completed, dropped int64) {
	s := f.mock.Stats()
	return s.Active.Load(), s.Cancelled.Load(), s.Completed.Load(), s.Dropped.Load()
}

func (f *fakeUp) waitIdle(t *testing.T) {
	t.Helper()
	if !testutil.WaitFor(2*time.Second, func() bool { a, _, _, _ := f.stats(); return a == 0 }) {
		a, _, _, _ := f.stats()
		t.Fatalf("mock upstream still has %d active streams", a)
	}
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type env struct {
	t    *testing.T
	prim *fakeUp // OpenAI
	sec  *fakeUp // Anthropic
	gw   *httptest.Server
	lim  *ratelimit.Sharded
	m    *telemetry.Metrics
	rt   *router.Router
	clk  *fakeClock
	cli  *http.Client
}

type envOpts struct {
	primHdr, secHdr map[string]string
	primTTFT        time.Duration
	breaker         func(*config.BreakerConfig)
	cfg             func(*config.Config)
	routerOpts      func(*router.Options)
}

func newEnv(t *testing.T, o envOpts) *env {
	t.Helper()
	testutil.NoLeaks(t) // registered first => runs last, after every server closed

	e := &env{t: t, clk: &fakeClock{t: time.Unix(1_700_000_000, 0)}}
	e.prim, e.sec = newFakeUp(t, o.primHdr), newFakeUp(t, o.secHdr)
	if o.primTTFT == 0 {
		o.primTTFT = 2 * time.Second
	}

	cfg := config.Default()
	cfg.Tenants = map[string]string{"acme": "pro", "tiny": "tiny"}
	// Near-zero refill rate so refund assertions are exact: a fast-refilling
	// bucket would be back at burst (capping the refund) within milliseconds.
	cfg.Tiers["pro"] = config.TierConfig{RPM: 6000, BurstRPM: 1000, TPM: 60, BurstTPM: 200000}
	cfg.Tiers["tiny"] = config.TierConfig{RPM: 60, BurstRPM: 1, TPM: 60000, BurstTPM: 10000}
	cfg.Upstreams = []config.UpstreamConfig{
		{Name: "primary-openai", Provider: "openai", BaseURL: e.prim.ts.URL, Model: "gpt-mock", TTFTTimeout: o.primTTFT, Priority: 1},
		{Name: "secondary-anthropic", Provider: "anthropic", BaseURL: e.sec.ts.URL, Model: "claude-mock", TTFTTimeout: 2 * time.Second, Priority: 2},
	}
	if o.breaker != nil {
		o.breaker(&cfg.Breaker)
	}
	if o.cfg != nil {
		o.cfg(&cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}

	var err error
	e.lim, err = ratelimit.NewSharded(ratelimit.ShardedConfig{Tiers: cfg.Tiers, Tenants: cfg.Tenants})
	if err != nil {
		t.Fatal(err)
	}
	e.m = telemetry.NewMetrics(e.lim, func() []telemetry.BreakerView { return e.rt.BreakerViews() })
	ro := router.Options{Upstreams: cfg.Upstreams, Breaker: cfg.Breaker, Metrics: e.m, Now: e.clk.Now, StreamIdleTimeout: cfg.Router.StreamIdleTimeout}
	if o.routerOpts != nil {
		o.routerOpts(&ro)
	}
	e.rt, err = router.New(ro)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.rt.Close)

	e.gw = httptest.NewServer(proxy.New(proxy.Options{
		Config: cfg, Limiter: e.lim, Router: e.rt, Metrics: e.m,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}))
	t.Cleanup(e.gw.Close)

	tr := &http.Transport{DisableKeepAlives: true}
	e.cli = &http.Client{Transport: tr}
	t.Cleanup(tr.CloseIdleConnections)
	return e
}

func (e *env) post(body string, hdr map[string]string) *http.Response {
	e.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, e.gw.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer fg_acme_s3cret")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := e.cli.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	return resp
}

func chatBody(maxTokens int, stream bool) string {
	return fmt.Sprintf(`{"model":"gpt-x","stream":%v,"max_tokens":%d,"messages":[{"role":"user","content":"hello world"}]}`, stream, maxTokens)
}

type sseResult struct {
	frames  []string // raw data payloads (excluding [DONE])
	text    string   // joined content deltas
	done    bool     // saw [DONE]
	errCode string   // code of an in-band error frame
}

func readSSE(t *testing.T, r io.Reader) sseResult {
	t.Helper()
	var res sseResult
	var sb strings.Builder
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		if p, ok := strings.CutPrefix(strings.TrimRight(line, "\r\n"), "data: "); ok {
			if p == "[DONE]" {
				res.done = true
			} else {
				res.frames = append(res.frames, p)
				var c struct {
					Choices []struct {
						Delta struct {
							Content string `json:"content"`
						} `json:"delta"`
					} `json:"choices"`
					Error *struct {
						Code string `json:"code"`
					} `json:"error"`
				}
				if jerr := json.Unmarshal([]byte(p), &c); jerr != nil {
					t.Fatalf("invalid JSON frame %q: %v", p, jerr)
				}
				if c.Error != nil {
					res.errCode = c.Error.Code
				}
				for _, ch := range c.Choices {
					sb.WriteString(ch.Delta.Content)
				}
			}
		}
		if err != nil {
			break
		}
	}
	res.text = sb.String()
	return res
}

func expectedText(n int) string {
	var sb strings.Builder
	for i := 0; i < n; i++ {
		sb.WriteString("tok" + strconv.Itoa(i) + " ")
	}
	return sb.String()
}

func metricValue(t *testing.T, m *telemetry.Metrics, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
	next:
		for _, mm := range mf.GetMetric() {
			for k, want := range labels {
				found := false
				for _, lp := range mm.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == want {
						found = true
					}
				}
				if !found {
					continue next
				}
			}
			switch {
			case mm.Counter != nil:
				return mm.GetCounter().GetValue()
			case mm.Gauge != nil:
				return mm.GetGauge().GetValue()
			}
		}
	}
	return 0
}

// ---- 1. 503 failover + protocol translation --------------------------------

func TestE2EFailoverOn503TranslatesProtocol(t *testing.T) {
	e := newEnv(t, envOpts{primHdr: map[string]string{"X-Mock-Status": "503"}})
	resp := e.post(chatBody(20, true), nil)
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Fluxgate-Upstream"); got != "secondary-anthropic" {
		t.Fatalf("X-Fluxgate-Upstream = %q", got)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type = %q", ct)
	}
	res := readSSE(t, resp.Body)
	if !res.done || res.errCode != "" {
		t.Fatalf("done=%v err=%q", res.done, res.errCode)
	}
	if res.text != expectedText(20) {
		t.Fatalf("text mismatch:\n got %q\nwant %q", res.text, expectedText(20))
	}
	// Valid OpenAI chunk shape even though the upstream spoke Anthropic.
	if !strings.Contains(res.frames[0], `"object":"chat.completion.chunk"`) {
		t.Fatalf("first frame is not an OpenAI chunk: %s", res.frames[0])
	}
	if v := metricValue(t, e.m, "fluxgate_failover_total", map[string]string{"from": "primary-openai", "to": "secondary-anthropic", "reason": "status_5xx"}); v != 1 {
		t.Fatalf("failover metric = %v", v)
	}
	if e.prim.hits.Load() != 1 || e.sec.hits.Load() != 1 {
		t.Fatalf("hits primary=%d secondary=%d", e.prim.hits.Load(), e.sec.hits.Load())
	}
	e.sec.waitIdle(t)
}

// ---- 2. pre-TTFT hang -> timeout -> failover --------------------------------

func TestE2EPreTTFTHangFailsOverAndCancelsPrimary(t *testing.T) {
	e := newEnv(t, envOpts{
		primHdr:  map[string]string{"X-Mock-TTFT-Ms": "300"},
		primTTFT: 100 * time.Millisecond,
	})
	start := time.Now()
	resp := e.post(chatBody(10, true), nil)
	defer resp.Body.Close()
	first := time.Since(start) // headers arrive once the secondary commits
	if resp.StatusCode != 200 || resp.Header.Get("X-Fluxgate-Upstream") != "secondary-anthropic" {
		t.Fatalf("status=%d upstream=%q", resp.StatusCode, resp.Header.Get("X-Fluxgate-Upstream"))
	}
	if first >= 300*time.Millisecond {
		t.Fatalf("failover took %s; must happen at the 100ms TTFT budget, not after the 300ms stall", first)
	}
	res := readSSE(t, resp.Body)
	if !res.done || res.text != expectedText(10) {
		t.Fatalf("done=%v text=%q", res.done, res.text)
	}
	if !testutil.WaitFor(time.Second, func() bool { a, c, _, _ := e.prim.stats(); return a == 0 && c == 1 }) {
		a, c, _, _ := e.prim.stats()
		t.Fatalf("primary not cancelled: active=%d cancelled=%d", a, c)
	}
	if v := metricValue(t, e.m, "fluxgate_failover_total", map[string]string{"reason": "ttft_timeout"}); v != 1 {
		t.Fatalf("ttft_timeout failover metric = %v", v)
	}
}

// ---- 3. mid-stream drop: error frame, NO retry, exact refund ---------------

func TestE2EMidStreamDropEmitsErrorNeverRetriesAndRefunds(t *testing.T) {
	e := newEnv(t, envOpts{primHdr: map[string]string{"X-Mock-Drop-After-Tokens": "5"}})
	before := e.lim.Stats()
	resp := e.post(chatBody(1000, true), nil)
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("X-Fluxgate-Upstream") != "primary-openai" {
		t.Fatalf("status=%d upstream=%q", resp.StatusCode, resp.Header.Get("X-Fluxgate-Upstream"))
	}
	res := readSSE(t, resp.Body) // returns at EOF => the handler (and its deferred Commit) finished
	if res.text != expectedText(5) {
		t.Fatalf("text = %q, want exactly 5 tokens", res.text)
	}
	if res.errCode != "upstream_error" || res.done {
		t.Fatalf("errCode=%q done=%v; want an error frame and no [DONE]", res.errCode, res.done)
	}
	if e.sec.hits.Load() != 0 {
		t.Fatal("gateway retried the secondary after content was committed")
	}
	after := e.lim.Stats()
	if got := after.Refunded - before.Refunded; got != 995 {
		t.Fatalf("refunded %d tokens, want 995 (reserved est+1000, actual est+5)", got)
	}
	if got := after.Overdrafted - before.Overdrafted; got != 0 {
		t.Fatalf("overdrafted %d", got)
	}
	e.prim.waitIdle(t)
}

// ---- 4. breaker lifecycle ---------------------------------------------------

func TestE2EBreakerOpensBypassesAndRecoversViaProbe(t *testing.T) {
	e := newEnv(t, envOpts{
		primHdr: map[string]string{"X-Mock-Status": "503"},
		breaker: func(b *config.BreakerConfig) { b.ConsecutiveFailures = 3 },
	})
	state := func() float64 {
		return metricValue(t, e.m, "fluxgate_circuit_breaker_state", map[string]string{"upstream": "primary-openai"})
	}
	serve := func() string {
		resp := e.post(chatBody(3, true), nil)
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		if res := readSSE(t, resp.Body); !res.done {
			t.Fatal("stream did not complete")
		}
		return resp.Header.Get("X-Fluxgate-Upstream")
	}

	for i := 0; i < 3; i++ {
		if got := serve(); got != "secondary-anthropic" {
			t.Fatalf("request %d served by %s", i, got)
		}
	}
	if s := state(); s != 2 {
		t.Fatalf("breaker gauge = %v, want 2 (open)", s)
	}

	hits := e.prim.hits.Load()
	if got := serve(); got != "secondary-anthropic" {
		t.Fatalf("served by %s", got)
	}
	if e.prim.hits.Load() != hits {
		t.Fatal("open breaker did not bypass the primary")
	}
	if v := metricValue(t, e.m, "fluxgate_failover_total", map[string]string{"from": "primary-openai", "reason": "breaker_open"}); v != 1 {
		t.Fatalf("breaker_open failover metric = %v", v)
	}

	// Cooldown elapses but the primary is still down: the probe fails and the
	// breaker re-opens immediately.
	e.clk.Advance(16 * time.Second)
	if got := serve(); got != "secondary-anthropic" {
		t.Fatalf("failed-probe request served by %s", got)
	}
	if e.prim.hits.Load() != hits+1 {
		t.Fatal("expected exactly one probe request to the primary")
	}
	if s := state(); s != 2 {
		t.Fatalf("breaker gauge after failed probe = %v, want 2", s)
	}

	// Primary recovers; after another cooldown the probe succeeds and closes.
	e.prim.set(nil)
	e.clk.Advance(16 * time.Second)
	if got := serve(); got != "primary-openai" {
		t.Fatalf("recovery probe served by %s", got)
	}
	if s := state(); s != 0 {
		t.Fatalf("breaker gauge after good probe = %v, want 0 (closed)", s)
	}
	if got := serve(); got != "primary-openai" {
		t.Fatalf("post-recovery request served by %s", got)
	}
}

// ---- 5. client abort at token 10 -------------------------------------------

func TestE2EClientAbortCancelsUpstreamAndRefunds(t *testing.T) {
	e := newEnv(t, envOpts{primHdr: map[string]string{"X-Mock-TPS": "200"}})
	before := e.lim.Stats()

	resp := e.post(chatBody(500, true), nil)
	br := bufio.NewReader(resp.Body)
	tokens := 0
	for tokens < 10 {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if strings.Contains(line, `"content":"tok`) {
			tokens++
		}
	}
	closedAt := time.Now()
	resp.Body.Close() // abrupt: closes the TCP connection mid-stream
	e.cli.CloseIdleConnections()

	if !testutil.WaitFor(time.Second, func() bool { a, c, _, _ := e.prim.stats(); return a == 0 && c == 1 }) {
		a, c, _, _ := e.prim.stats()
		t.Fatalf("upstream not cancelled: active=%d cancelled=%d", a, c)
	}
	if d := time.Since(closedAt); d > 50*time.Millisecond {
		t.Fatalf("upstream cancellation took %s after the client abort; want < 50ms", d)
	}
	if !testutil.WaitFor(time.Second, func() bool { return e.lim.Stats().Refunded-before.Refunded > 400 }) {
		t.Fatalf("refund after abort = %d, want > 400 of ~490 unused", e.lim.Stats().Refunded-before.Refunded)
	}
	if !testutil.WaitFor(time.Second, func() bool {
		return metricValue(t, e.m, "fluxgate_active_streams", nil) == 0
	}) {
		t.Fatal("fluxgate_active_streams did not return to 0")
	}
	if e.sec.hits.Load() != 0 {
		t.Fatal("secondary must not be contacted")
	}
}

// ---- 6. rate limiting, accounting and eviction ------------------------------

func TestE2ERateLimitRejectionAndTenantAuth(t *testing.T) {
	e := newEnv(t, envOpts{})
	tiny := map[string]string{"Authorization": "Bearer fg_tiny_abc"}

	resp := e.post(chatBody(100, true), tiny)
	if resp.StatusCode != 200 {
		t.Fatalf("first request = %d", resp.StatusCode)
	}
	if res := readSSE(t, resp.Body); !res.done {
		t.Fatal("first stream incomplete")
	}
	resp.Body.Close()
	hits := e.prim.hits.Load()

	resp = e.post(chatBody(100, true), tiny)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second request = %d, want 429", resp.StatusCode)
	}
	if ra, _ := strconv.Atoi(resp.Header.Get("Retry-After")); ra < 1 {
		t.Fatalf("Retry-After = %q", resp.Header.Get("Retry-After"))
	}
	for _, h := range []string{"X-RateLimit-Limit-Requests", "X-RateLimit-Remaining-Requests", "X-RateLimit-Limit-Tokens", "X-RateLimit-Remaining-Tokens"} {
		if resp.Header.Get(h) == "" {
			t.Fatalf("missing header %s", h)
		}
	}
	if e.prim.hits.Load() != hits {
		t.Fatal("a rate-limited request reached the upstream")
	}

	// Tenant identity: unknown tenant and missing credentials -> 401.
	resp2 := e.post(chatBody(10, true), map[string]string{"Authorization": "Bearer fg_nobody_x"})
	resp2.Body.Close()
	if resp2.StatusCode != 401 {
		t.Fatalf("unknown tenant = %d", resp2.StatusCode)
	}
	resp3 := e.post(chatBody(10, true), map[string]string{"Authorization": "Bearer nonsense"})
	resp3.Body.Close()
	if resp3.StatusCode != 401 {
		t.Fatalf("malformed bearer without tenant header = %d", resp3.StatusCode)
	}
	// ... but the X-Fluxgate-Tenant fallback works.
	resp4 := e.post(chatBody(5, true), map[string]string{"Authorization": "", "X-Fluxgate-Tenant": "acme"})
	if resp4.StatusCode != 200 {
		t.Fatalf("X-Fluxgate-Tenant fallback = %d", resp4.StatusCode)
	}
	readSSE(t, resp4.Body)
	resp4.Body.Close()
}

func TestE2EAllUpstreamsDownReturns503AndChargesZeroTPM(t *testing.T) {
	fault := map[string]string{"X-Mock-Status": "503"}
	e := newEnv(t, envOpts{primHdr: fault, secHdr: fault})
	before := e.lim.Stats()
	resp := e.post(chatBody(100, true), nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want a real 503 (not 200 + error frame)", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("missing Retry-After")
	}
	b, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(b), "upstream_unavailable") {
		t.Fatalf("body = %s", b)
	}
	// Total failure: Cancel releases the WHOLE reservation (prompt + output).
	after := e.lim.Stats()
	reserved := after.Reserved - before.Reserved
	if reserved <= 100 {
		t.Fatalf("reserved %d, want prompt estimate + 100", reserved)
	}
	// Tolerance of 1 token: the bucket refills a fraction of a token while
	// the request runs, and Stats counts whole tokens.
	if got := after.Refunded - before.Refunded; got+1 < reserved {
		t.Fatalf("refunded %d of %d reserved tokens; net TPM charged must be 0", got, reserved)
	}
	if after.Overdrafted != before.Overdrafted {
		t.Fatal("unexpected overdraft")
	}
}

func TestE2ESlowConsumerEvictedUpstreamCancelled(t *testing.T) {
	e := newEnv(t, envOpts{cfg: func(c *config.Config) {
		c.Buffer.Slots = 16
		c.Buffer.MaxBufferedBytes = 4 << 10
		c.Buffer.MaxClientStall = 100 * time.Millisecond
		c.Buffer.WriteFlushTimeout = 300 * time.Millisecond
		c.Limits.MaxOutputReserveCap = 400000
		c.Tiers["pro"] = config.TierConfig{RPM: 6000, BurstRPM: 1000, TPM: 60, BurstTPM: 20000000}
	}})
	evBefore := metricValue(t, e.m, "fluxgate_slow_consumer_evictions_total", nil) +
		metricValue(t, e.m, "fluxgate_write_timeouts_total", nil)

	// Raw connection that sends the request and then never reads.
	conn, err := net.Dial("tcp", strings.TrimPrefix(e.gw.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	body := chatBody(300000, true)
	fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer fg_acme_s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)

	if !testutil.WaitFor(10*time.Second, func() bool { a, c, _, _ := e.prim.stats(); return a == 0 && c == 1 }) {
		a, c, _, _ := e.prim.stats()
		t.Fatalf("upstream not cancelled after eviction: active=%d cancelled=%d", a, c)
	}
	evAfter := func() float64 {
		return metricValue(t, e.m, "fluxgate_slow_consumer_evictions_total", nil) +
			metricValue(t, e.m, "fluxgate_write_timeouts_total", nil)
	}
	if !testutil.WaitFor(2*time.Second, func() bool { return evAfter() > evBefore }) {
		t.Fatal("no eviction recorded")
	}
	if !testutil.WaitFor(2*time.Second, func() bool {
		return metricValue(t, e.m, "fluxgate_active_streams", nil) == 0 &&
			metricValue(t, e.m, "fluxgate_ring_buffers_in_use", nil) == 0
	}) {
		t.Fatal("stream resources not released")
	}
}

// ---- extras -----------------------------------------------------------------

func TestE2ENonStreamingAggregates(t *testing.T) {
	e := newEnv(t, envOpts{primHdr: map[string]string{"X-Mock-Status": "503"}})
	resp := e.post(chatBody(7, false), nil)
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var out struct {
		Object  string `json:"object"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out.Object != "chat.completion" || len(out.Choices) != 1 || out.Choices[0].Message.Content != expectedText(7) {
		t.Fatalf("bad body: %+v", out)
	}
	if out.Choices[0].FinishReason == "" || out.Usage.CompletionTokens == 0 {
		t.Fatalf("missing finish reason / usage: %+v", out)
	}
	if resp.Header.Get("X-Fluxgate-Upstream") != "secondary-anthropic" {
		t.Fatalf("upstream = %q", resp.Header.Get("X-Fluxgate-Upstream"))
	}
}

func TestE2EBadRequests(t *testing.T) {
	e := newEnv(t, envOpts{})
	for name, c := range map[string]struct {
		body string
		want int
	}{
		"bad json":       {`{`, 400},
		"empty messages": {`{"messages":[],"stream":true}`, 400},
	} {
		resp := e.post(c.body, nil)
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Fatalf("%s: status = %d", name, resp.StatusCode)
		}
	}
	if e.prim.hits.Load() != 0 {
		t.Fatal("bad requests must not reach an upstream")
	}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, e.gw.URL+"/v1/chat/completions", nil)
	resp, err := e.cli.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET = %d", resp.StatusCode)
	}
}

func TestE2EFrozenUpstreamMidStreamEmitsErrorFrame(t *testing.T) {
	e := newEnv(t, envOpts{
		primHdr:    map[string]string{"X-Mock-TPS": "2"},
		routerOpts: func(o *router.Options) { o.StreamIdleTimeout = 80 * time.Millisecond },
	})
	resp := e.post(chatBody(50, true), nil)
	defer resp.Body.Close()
	res := readSSE(t, resp.Body)
	if res.errCode != "upstream_error" || res.done {
		t.Fatalf("errCode=%q done=%v; want the SSE error frame and no [DONE]", res.errCode, res.done)
	}
	if res.text != expectedText(1) {
		t.Fatalf("text = %q", res.text)
	}
	if e.sec.hits.Load() != 0 {
		t.Fatal("must not retry the secondary")
	}
	if !testutil.WaitFor(time.Second, func() bool { a, c, _, _ := e.prim.stats(); return a == 0 && c == 1 }) {
		t.Fatal("frozen primary was not cancelled")
	}
}
