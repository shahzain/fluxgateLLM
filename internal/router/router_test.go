package router

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/mockupstream"
	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
	"github.com/fluxgate-llm/fluxgate-llm/internal/testutil"
)

// fakeUp is a mock-upstream behind a wrapper that injects X-Mock-* headers
// (changeable at runtime) and counts hits.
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

func (f *fakeUp) set(hdr map[string]string) {
	f.mu.Lock()
	f.hdr = hdr
	f.mu.Unlock()
}

func upCfg(name, provider string, f *fakeUp, prio int, ttft time.Duration) config.UpstreamConfig {
	return config.UpstreamConfig{Name: name, Provider: provider, BaseURL: f.ts.URL, TTFTTimeout: ttft, Priority: prio}
}

func chatReq(maxTokens int) *protocol.ChatRequest {
	return &protocol.ChatRequest{
		Model:     "m",
		Messages:  []protocol.Message{{Role: "user", Content: "hi"}},
		MaxTokens: maxTokens,
		Stream:    true,
	}
}

func newRouter(t *testing.T, o Options) *Router {
	t.Helper()
	if o.Breaker.Window == 0 {
		o.Breaker = testBreakerCfg()
	}
	r, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

// drain pumps the stream with a collecting push and returns the joined text.
func drain(t *testing.T, ctx context.Context, s *Stream) (text string, err error) {
	t.Helper()
	var sb strings.Builder
	err = s.Producer()(ctx, func(ev *protocol.CanonicalEvent) error {
		if ev.Kind == protocol.EventContentDelta {
			sb.WriteString(ev.TextDelta)
		}
		return nil
	})
	return sb.String(), err
}

func stats(f *fakeUp) (active, cancelled, completed, dropped int64) {
	s := f.mock.Stats()
	return s.Active.Load(), s.Cancelled.Load(), s.Completed.Load(), s.Dropped.Load()
}

func waitIdle(t *testing.T, f *fakeUp) {
	t.Helper()
	if !testutil.WaitFor(2*time.Second, func() bool { a, _, _, _ := stats(f); return a == 0 }) {
		t.Fatal("mock upstream still has active streams")
	}
}

func TestOpenCommitsOnPrimaryAndStreamsAll(t *testing.T) {
	testutil.NoLeaks(t)
	p := newFakeUp(t, nil)
	s2 := newFakeUp(t, nil)
	r := newRouter(t, Options{Upstreams: []config.UpstreamConfig{
		upCfg("primary", "openai", p, 1, time.Second),
		upCfg("secondary", "anthropic", s2, 2, time.Second),
	}})
	s, err := r.Open(context.Background(), chatReq(20))
	if err != nil {
		t.Fatal(err)
	}
	if s.Upstream != "primary" || s.Failovers != 0 {
		t.Fatalf("upstream=%s failovers=%d", s.Upstream, s.Failovers)
	}
	text, err := drain(t, context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(text, "tok"); n != 20 {
		t.Fatalf("got %d tokens (%q)", n, text)
	}
	if _, out := s.Usage(); out != 20 {
		t.Fatalf("usage output = %d", out)
	}
	if s2.hits.Load() != 0 {
		t.Fatal("secondary must not be hit")
	}
	waitIdle(t, p)
	if _, c, comp, _ := stats(p); c != 0 || comp != 1 {
		t.Fatalf("cancelled=%d completed=%d", c, comp)
	}
}

func TestOpenFailsOverOn5xxAnd429Translating(t *testing.T) {
	for _, status := range []string{"503", "429", "500", "529"} {
		t.Run(status, func(t *testing.T) {
			testutil.NoLeaks(t)
			p := newFakeUp(t, map[string]string{"X-Mock-Status": status})
			s2 := newFakeUp(t, nil)
			m := telemetry.NewMetrics(nil, nil)
			r := newRouter(t, Options{Metrics: m, Upstreams: []config.UpstreamConfig{
				upCfg("primary", "openai", p, 1, time.Second),
				upCfg("secondary", "anthropic", s2, 2, time.Second),
			}})
			s, err := r.Open(context.Background(), chatReq(10))
			if err != nil {
				t.Fatal(err)
			}
			if s.Upstream != "secondary" || s.Provider != "anthropic" || s.Failovers != 1 {
				t.Fatalf("upstream=%s provider=%s failovers=%d", s.Upstream, s.Provider, s.Failovers)
			}
			text, err := drain(t, context.Background(), s)
			if err != nil || strings.Count(text, "tok") != 10 {
				t.Fatalf("text=%q err=%v", text, err)
			}
			want := "status_5xx"
			if status == "429" {
				want = "status_429"
			}
			if got := counterValue(t, m, "fluxgate_failover_total", map[string]string{"from": "primary", "to": "secondary", "reason": want}); got != 1 {
				t.Fatalf("failover metric = %v", got)
			}
			waitIdle(t, s2)
		})
	}
}

func TestOpenTTFTTimeoutFailsOverAndCancelsPrimary(t *testing.T) {
	testutil.NoLeaks(t)
	p := newFakeUp(t, map[string]string{"X-Mock-TTFT-Ms": "300"})
	s2 := newFakeUp(t, nil)
	r := newRouter(t, Options{Upstreams: []config.UpstreamConfig{
		upCfg("primary", "openai", p, 1, 100*time.Millisecond),
		upCfg("secondary", "anthropic", s2, 2, time.Second),
	}})
	start := time.Now()
	s, err := r.Open(context.Background(), chatReq(5))
	if err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el >= 300*time.Millisecond {
		t.Fatalf("failover took %s, should happen at ~100ms", el)
	}
	if s.Upstream != "secondary" {
		t.Fatalf("upstream = %s", s.Upstream)
	}
	if _, err := drain(t, context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if !testutil.WaitFor(time.Second, func() bool { a, c, _, _ := stats(p); return a == 0 && c == 1 }) {
		a, c, _, _ := stats(p)
		t.Fatalf("primary active=%d cancelled=%d, want 0/1", a, c)
	}
}

func TestOpenSkipsOpenBreakerThenRecoversViaProbe(t *testing.T) {
	testutil.NoLeaks(t)
	clk := newClock()
	p := newFakeUp(t, map[string]string{"X-Mock-Status": "503"})
	s2 := newFakeUp(t, nil)
	bc := testBreakerCfg()
	bc.ConsecutiveFailures = 3
	r := newRouter(t, Options{Now: clk.Now, Breaker: bc, Upstreams: []config.UpstreamConfig{
		upCfg("primary", "openai", p, 1, time.Second),
		upCfg("secondary", "anthropic", s2, 2, time.Second),
	}})
	open := func() *Stream {
		s, err := r.Open(context.Background(), chatReq(3))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := drain(t, context.Background(), s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	for i := 0; i < 3; i++ {
		open()
	}
	if st := r.Breaker("primary").State(); st != StateOpen {
		t.Fatalf("primary breaker = %s", st)
	}
	hits := p.hits.Load()
	if s := open(); s.Upstream != "secondary" {
		t.Fatalf("upstream = %s", s.Upstream)
	}
	if p.hits.Load() != hits {
		t.Fatal("open breaker must bypass the primary entirely")
	}
	clk.Advance(20 * time.Second)
	p.set(nil)
	if s := open(); s.Upstream != "primary" {
		t.Fatalf("probe should be served by primary, got %s", s.Upstream)
	}
	if st := r.Breaker("primary").State(); st != StateClosed {
		t.Fatalf("breaker after successful probe = %s", st)
	}
}

func TestOpenRejectedRequestDoesNotFailOver(t *testing.T) {
	testutil.NoLeaks(t)
	p := newFakeUp(t, map[string]string{"X-Mock-Status": "400"})
	s2 := newFakeUp(t, nil)
	r := newRouter(t, Options{Upstreams: []config.UpstreamConfig{
		upCfg("primary", "openai", p, 1, time.Second),
		upCfg("secondary", "anthropic", s2, 2, time.Second),
	}})
	_, err := r.Open(context.Background(), chatReq(3))
	if !errors.Is(err, ErrUpstreamRejected) {
		t.Fatalf("err = %v", err)
	}
	if s2.hits.Load() != 0 {
		t.Fatal("a 400 must not be retried elsewhere")
	}
	if r.Breaker("primary").State() != StateClosed {
		t.Fatal("a 400 must not count against the breaker")
	}
}

func TestOpenAllFailedAndAllBreakersOpen(t *testing.T) {
	testutil.NoLeaks(t)
	clk := newClock()
	fault := map[string]string{"X-Mock-Status": "503"}
	p, s2 := newFakeUp(t, fault), newFakeUp(t, fault)
	bc := testBreakerCfg()
	bc.ConsecutiveFailures = 1
	r := newRouter(t, Options{Now: clk.Now, Breaker: bc, Upstreams: []config.UpstreamConfig{
		upCfg("primary", "openai", p, 1, time.Second),
		upCfg("secondary", "anthropic", s2, 2, time.Second),
	}})
	_, err := r.Open(context.Background(), chatReq(3))
	var all *ErrAllUpstreamsFailed
	if !errors.As(err, &all) || len(all.Attempts) != 2 {
		t.Fatalf("err = %v", err)
	}
	if _, err := r.Open(context.Background(), chatReq(3)); !errors.Is(err, ErrNoHealthyUpstream) {
		t.Fatalf("err = %v", err)
	}
}

func TestOpenClientCancelIsNeutral(t *testing.T) {
	testutil.NoLeaks(t)
	p := newFakeUp(t, map[string]string{"X-Mock-TTFT-Ms": "500"})
	r := newRouter(t, Options{Upstreams: []config.UpstreamConfig{upCfg("primary", "openai", p, 1, 2*time.Second)}})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := r.Open(ctx, chatReq(3)); !errors.Is(err, ErrClientGone) {
		t.Fatalf("err = %v", err)
	}
	if r.Breaker("primary").State() != StateClosed {
		t.Fatal("client cancellation must not trip the breaker")
	}
	if !testutil.WaitFor(time.Second, func() bool { a, c, _, _ := stats(p); return a == 0 && c == 1 }) {
		t.Fatal("upstream request was not cancelled")
	}
}

func TestProducerCancelStopsUpstreamImmediately(t *testing.T) {
	testutil.NoLeaks(t)
	p := newFakeUp(t, map[string]string{"X-Mock-TPS": "200"})
	r := newRouter(t, Options{Upstreams: []config.UpstreamConfig{upCfg("primary", "openai", p, 1, time.Second)}})
	s, err := r.Open(context.Background(), chatReq(500))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithCancel(context.Background())
	var n atomic.Int64
	done := make(chan error, 1)
	go func() {
		done <- s.Producer()(ctx, func(ev *protocol.CanonicalEvent) error {
			if ev.Kind == protocol.EventContentDelta && n.Add(1) == 5 {
				cancel() // what buffer.Run does on eviction / disconnect
			}
			return nil
		})
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("producer must report the cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("producer did not stop")
	}
	if !testutil.WaitFor(50*time.Millisecond, func() bool { a, c, _, _ := stats(p); return a == 0 && c == 1 }) {
		a, c, _, _ := stats(p)
		t.Fatalf("upstream not cancelled within 50ms: active=%d cancelled=%d", a, c)
	}
	if r.Breaker("primary").State() != StateClosed {
		t.Fatal("client-side cancel must be breaker-neutral")
	}
}

func TestMidStreamDropEndsStreamWithoutRetry(t *testing.T) {
	testutil.NoLeaks(t)
	p := newFakeUp(t, map[string]string{"X-Mock-Drop-After-Tokens": "5"})
	s2 := newFakeUp(t, nil)
	r := newRouter(t, Options{Upstreams: []config.UpstreamConfig{
		upCfg("primary", "openai", p, 1, time.Second),
		upCfg("secondary", "anthropic", s2, 2, time.Second),
	}})
	s, err := r.Open(context.Background(), chatReq(1000))
	if err != nil {
		t.Fatal(err)
	}
	text, err := drain(t, context.Background(), s)
	if err == nil {
		t.Fatal("expected a stream error after the drop")
	}
	if n := strings.Count(text, "tok"); n != 5 {
		t.Fatalf("got %d tokens before the drop: %q", n, text)
	}
	if _, out := s.Usage(); out != 5 {
		t.Fatalf("usage output = %d, want 5", out)
	}
	if s2.hits.Load() != 0 {
		t.Fatal("post-commit failure must never fail over")
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	if _, err := New(Options{}); err == nil {
		t.Fatal("expected error with no upstreams")
	}
	if _, err := New(Options{Upstreams: []config.UpstreamConfig{{Name: "x", Provider: "nope", BaseURL: "http://x", TTFTTimeout: time.Second}}}); err == nil {
		t.Fatal("expected error for unknown provider")
	}
}

// counterValue reads one labelled counter from the dedicated registry.
func counterValue(t *testing.T, m *telemetry.Metrics, name string, labels map[string]string) float64 {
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
			for _, lp := range mm.GetLabel() {
				if want, ok := labels[lp.GetName()]; ok && want != lp.GetValue() {
					continue next
				}
			}
			return mm.GetCounter().GetValue()
		}
	}
	return 0
}

func TestIdleWatchdogAbortsFrozenCommittedStream(t *testing.T) {
	testutil.NoLeaks(t)
	// 2 tokens/s: the first token is immediate, the second is 500ms away.
	p := newFakeUp(t, map[string]string{"X-Mock-TPS": "2"})
	s2 := newFakeUp(t, nil)
	r := newRouter(t, Options{StreamIdleTimeout: 80 * time.Millisecond, Upstreams: []config.UpstreamConfig{
		upCfg("primary", "openai", p, 1, time.Second),
		upCfg("secondary", "anthropic", s2, 2, time.Second),
	}})
	s, err := r.Open(context.Background(), chatReq(50))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	text, err := drain(t, context.Background(), s)
	if err == nil || !strings.Contains(err.Error(), "idle") {
		t.Fatalf("err = %v, want an idle-timeout error", err)
	}
	if el := time.Since(start); el > 400*time.Millisecond {
		t.Fatalf("watchdog took %s, want ~80ms", el)
	}
	if n := strings.Count(text, "tok"); n != 1 {
		t.Fatalf("got %d tokens before the freeze: %q", n, text)
	}
	if s2.hits.Load() != 0 {
		t.Fatal("a stalled committed stream must never fail over")
	}
	if !testutil.WaitFor(time.Second, func() bool { a, c, _, _ := stats(p); return a == 0 && c == 1 }) {
		a, c, _, _ := stats(p)
		t.Fatalf("frozen upstream not cancelled: active=%d cancelled=%d", a, c)
	}
}
