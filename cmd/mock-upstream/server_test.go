package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
)

// fastOptions returns an unpaced, zero-latency configuration.
func fastOptions() Options {
	o := DefaultOptions()
	o.TTFT, o.TTFTJitter, o.TPS = 0, 0, 0
	return o
}

type harness struct {
	t      *testing.T
	srv    *Server
	ts     *httptest.Server
	client *http.Client
}

func newHarness(t *testing.T, opts Options) *harness {
	t.Helper()
	srv := NewServer(opts)
	ts := httptest.NewServer(srv.Handler())
	tr := &http.Transport{DisableKeepAlives: true}
	return &harness{t: t, srv: srv, ts: ts, client: &http.Client{Transport: tr}}
}

func (h *harness) close() {
	h.client.CloseIdleConnections()
	h.ts.Close()
}

func (h *harness) post(ctx context.Context, path, body string, hdr map[string]string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.ts.URL+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	return h.client.Do(req)
}

// waitFor polls cond until it holds or timeout elapses.
func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return cond()
}

// stream reads an SSE response to the end, returning every decoded event.
func stream(t *testing.T, provider string, r io.Reader) (evs []protocol.CanonicalEvent, err error) {
	t.Helper()
	codec, _ := protocol.NewCodec(provider)
	sc := protocol.NewScanner(r, 0)
	defer sc.Close()
	for {
		fr, serr := sc.Next()
		if serr == io.EOF {
			return evs, nil
		}
		if serr != nil {
			return evs, serr
		}
		var ev protocol.CanonicalEvent
		ok, derr := codec.Decode(fr, &ev)
		if derr != nil {
			t.Fatalf("decode %q: %v", fr.Data, derr)
		}
		for ok {
			evs = append(evs, ev)
			ev = protocol.CanonicalEvent{}
			ok = codec.Pending(&ev)
		}
	}
}

func expectedText(n int) string {
	var sb strings.Builder
	for i := 0; i < n; i++ {
		sb.WriteString(tokenText(i))
	}
	return sb.String()
}

func countKind(evs []protocol.CanonicalEvent, k protocol.StreamEventKind) int {
	n := 0
	for _, e := range evs {
		if e.Kind == k {
			n++
		}
	}
	return n
}

// checkNoLeaks fails the test if goroutines do not return to the baseline.
func checkNoLeaks(t *testing.T, baseline int) {
	t.Helper()
	if !waitFor(2*time.Second, func() bool { return runtime.NumGoroutine() <= baseline }) {
		buf := make([]byte, 1<<16)
		buf = buf[:runtime.Stack(buf, true)]
		t.Fatalf("goroutine leak: baseline=%d now=%d\n%s", baseline, runtime.NumGoroutine(), buf)
	}
}

func TestStreams100Tokens(t *testing.T) {
	cases := []struct {
		name, provider, path, body string
	}{
		{"openai", "openai", "/v1/chat/completions", `{"model":"m","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`},
		{"anthropic", "anthropic", "/v1/messages", `{"model":"m","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`},
		{"gemini", "gemini", "/v1beta/models/gem:streamGenerateContent?alt=sse", `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"maxOutputTokens":100}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseline := runtime.NumGoroutine()
			h := newHarness(t, fastOptions())
			resp, err := h.post(context.Background(), tc.path, tc.body, nil)
			if err != nil {
				t.Fatal(err)
			}
			if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
				t.Fatalf("content-type %q", ct)
			}
			evs, err := stream(t, tc.provider, resp.Body)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if n := countKind(evs, protocol.EventContentDelta); n != 100 {
				t.Fatalf("content deltas = %d, want 100", n)
			}
			var got strings.Builder
			for _, e := range evs {
				got.WriteString(e.TextDelta)
			}
			if got.String() != expectedText(100) {
				t.Fatal("token text mismatch / out of order")
			}
			if countKind(evs, protocol.EventDone) != 1 || evs[len(evs)-1].Kind != protocol.EventDone {
				t.Fatalf("stream must end with exactly one Done: %v", evs[len(evs)-1].Kind)
			}
			var outTokens int
			var finish string
			for _, e := range evs {
				if e.Kind == protocol.EventUsage {
					outTokens = max(outTokens, e.OutputTokens)
					if e.FinishReason != "" {
						finish = e.FinishReason
					}
				}
			}
			if outTokens != 100 || finish != "stop" {
				t.Fatalf("usage tokens=%d finish=%q", outTokens, finish)
			}
			if !waitFor(time.Second, func() bool { return h.srv.Stats().Completed.Load() == 1 }) {
				t.Fatalf("completed_streams = %d", h.srv.Stats().Completed.Load())
			}
			if h.srv.Stats().Active.Load() != 0 {
				t.Fatalf("active_streams = %d", h.srv.Stats().Active.Load())
			}
			h.close()
			checkNoLeaks(t, baseline)
		})
	}
}

func TestFormatHeaderOverride(t *testing.T) {
	h := newHarness(t, fastOptions())
	defer h.close()
	resp, err := h.post(context.Background(), "/v1/chat/completions", `{"max_tokens":5}`, map[string]string{"X-Mock-Format": "anthropic"})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	evs, err := stream(t, "anthropic", resp.Body)
	if err != nil || countKind(evs, protocol.EventContentDelta) != 5 {
		t.Fatalf("err=%v evs=%d", err, len(evs))
	}

	resp2, _ := h.post(context.Background(), "/v1/chat/completions", `{}`, map[string]string{"X-Mock-Format": "bogus"})
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d", resp2.StatusCode)
	}
}

func TestInjectedStatus(t *testing.T) {
	h := newHarness(t, fastOptions())
	defer h.close()
	for _, code := range []int{503, 429, 529} {
		resp, err := h.post(context.Background(), "/v1/chat/completions", `{}`, map[string]string{"X-Mock-Status": fmt.Sprint(code)})
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != code {
			t.Fatalf("status %d want %d", resp.StatusCode, code)
		}
		if code == 429 && resp.Header.Get("Retry-After") == "" {
			t.Fatal("429 must carry Retry-After")
		}
		if !json.Valid(body) {
			t.Fatalf("body %q", body)
		}
	}
	st := h.srv.Stats()
	if st.Errors.Load() != 3 || st.Total.Load() != 3 || st.Active.Load() != 0 {
		t.Fatalf("stats errors=%d total=%d active=%d", st.Errors.Load(), st.Total.Load(), st.Active.Load())
	}
}

func TestErrorRateAlwaysFails(t *testing.T) {
	o := fastOptions()
	o.ErrorRate = 1
	h := newHarness(t, o)
	defer h.close()
	resp, err := h.post(context.Background(), "/v1/chat/completions", `{}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 && resp.StatusCode != 429 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestDropAfterTokens(t *testing.T) {
	baseline := runtime.NumGoroutine()
	h := newHarness(t, fastOptions())
	resp, err := h.post(context.Background(), "/v1/chat/completions", `{"max_tokens":100}`, map[string]string{"X-Mock-Drop-After-Tokens": "5"})
	if err != nil {
		t.Fatal(err)
	}
	evs, serr := stream(t, "openai", resp.Body)
	resp.Body.Close()
	if serr == nil || !errors.Is(serr, io.ErrUnexpectedEOF) {
		t.Fatalf("want unexpected EOF from abrupt close, got %v", serr)
	}
	if n := countKind(evs, protocol.EventContentDelta); n != 5 {
		t.Fatalf("got %d tokens before drop, want exactly 5", n)
	}
	if countKind(evs, protocol.EventDone) != 0 {
		t.Fatal("dropped stream must not send [DONE]")
	}
	if !waitFor(time.Second, func() bool { return h.srv.Stats().Dropped.Load() == 1 && h.srv.Stats().Active.Load() == 0 }) {
		t.Fatalf("dropped=%d active=%d", h.srv.Stats().Dropped.Load(), h.srv.Stats().Active.Load())
	}
	h.close()
	checkNoLeaks(t, baseline)
}

func TestClientCancelAtToken10(t *testing.T) {
	baseline := runtime.NumGoroutine()
	o := DefaultOptions()
	o.TTFT, o.TTFTJitter, o.TPS = 0, 0, 500 // 2ms per token: slow enough to be mid-stream
	h := newHarness(t, o)

	ctx, cancel := context.WithCancel(context.Background())
	resp, err := h.post(ctx, "/v1/chat/completions", `{"max_tokens":1000}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	codec, _ := protocol.NewCodec("openai")
	sc := protocol.NewScanner(resp.Body, 0)
	tokens := 0
	for tokens < 10 {
		fr, err := sc.Next()
		if err != nil {
			t.Fatal(err)
		}
		var ev protocol.CanonicalEvent
		if ok, _ := codec.Decode(fr, &ev); ok && ev.Kind == protocol.EventContentDelta {
			tokens++
		}
	}
	if h.srv.Stats().Active.Load() != 1 {
		t.Fatalf("active_streams = %d mid-stream", h.srv.Stats().Active.Load())
	}
	start := time.Now()
	cancel() // abort the TCP connection at token 10
	sc.Close()
	resp.Body.Close()

	if !waitFor(time.Second, func() bool {
		st := h.srv.Stats()
		return st.Active.Load() == 0 && st.Cancelled.Load() == 1
	}) {
		t.Fatalf("active=%d cancelled=%d", h.srv.Stats().Active.Load(), h.srv.Stats().Cancelled.Load())
	}
	t.Logf("upstream observed cancellation after %v", time.Since(start))
	if h.srv.Stats().Completed.Load() != 0 {
		t.Fatal("cancelled stream must not count as completed")
	}
	h.close()
	checkNoLeaks(t, baseline)
}

func TestCancelDuringPrefillIsObserved(t *testing.T) {
	baseline := runtime.NumGoroutine()
	o := fastOptions()
	h := newHarness(t, o)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	_, err := h.post(ctx, "/v1/chat/completions", `{}`, map[string]string{"X-Mock-TTFT-Ms": "5000"})
	if err == nil {
		t.Fatal("expected client timeout")
	}
	if !waitFor(time.Second, func() bool {
		st := h.srv.Stats()
		return st.Active.Load() == 0 && st.Cancelled.Load() == 1
	}) {
		t.Fatalf("prefill cancel not observed: active=%d cancelled=%d", h.srv.Stats().Active.Load(), h.srv.Stats().Cancelled.Load())
	}
	h.close()
	checkNoLeaks(t, baseline)
}

func TestTTFTAndStallDelayFirstByte(t *testing.T) {
	h := newHarness(t, fastOptions())
	defer h.close()
	for name, hdr := range map[string]map[string]string{
		"ttft":  {"X-Mock-TTFT-Ms": "150"},
		"stall": {"X-Mock-Stall-Ms": "150"},
	} {
		start := time.Now()
		resp, err := h.post(context.Background(), "/v1/chat/completions", `{"max_tokens":3}`, hdr)
		if err != nil {
			t.Fatal(err)
		}
		// Headers themselves must wait for prefill (ResponseHeaderTimeout == TTFT timeout upstream).
		if d := time.Since(start); d < 140*time.Millisecond {
			t.Fatalf("%s: response headers after %v, want >= 150ms", name, d)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func TestTPSPacing(t *testing.T) {
	o := fastOptions()
	h := newHarness(t, o)
	defer h.close()
	start := time.Now()
	resp, err := h.post(context.Background(), "/v1/chat/completions", `{"max_tokens":11}`, map[string]string{"X-Mock-TPS": "100"})
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	// 10 inter-token gaps of 10ms.
	if d := time.Since(start); d < 90*time.Millisecond {
		t.Fatalf("stream finished in %v; pacing not applied", d)
	}
}

func TestKeepAliveCommentsAreSkippedByScanner(t *testing.T) {
	o := fastOptions()
	o.KeepAliveEvery = 10
	h := newHarness(t, o)
	defer h.close()
	resp, err := h.post(context.Background(), "/v1/chat/completions", `{"max_tokens":50}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Contains(raw, []byte(": keep-alive")) {
		t.Fatal("expected keep-alive comments on the wire")
	}
	evs, err := stream(t, "openai", bytes.NewReader(raw))
	if err != nil || countKind(evs, protocol.EventContentDelta) != 50 {
		t.Fatalf("err=%v deltas=%d", err, countKind(evs, protocol.EventContentDelta))
	}
}

func TestStatsEndpoint(t *testing.T) {
	h := newHarness(t, fastOptions())
	defer h.close()
	resp, err := h.post(context.Background(), "/v1/chat/completions", `{"max_tokens":3}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	waitFor(time.Second, func() bool { return h.srv.Stats().Completed.Load() == 1 })

	r, err := h.client.Get(h.ts.URL + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	var st map[string]int64
	if err := json.NewDecoder(r.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"active_streams", "completed_streams", "cancelled_streams", "dropped_streams", "total_requests", "errors_injected"} {
		if _, ok := st[k]; !ok {
			t.Errorf("stats missing %s", k)
		}
	}
	if st["completed_streams"] != 1 || st["active_streams"] != 0 || st["cancelled_streams"] != 0 {
		t.Fatalf("stats %v", st)
	}
}

func TestConcurrentStreamsStatsConsistent(t *testing.T) {
	baseline := runtime.NumGoroutine()
	h := newHarness(t, fastOptions())
	const n = 50
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			resp, err := h.post(context.Background(), "/v1/chat/completions", `{"max_tokens":20}`, nil)
			if err != nil {
				errs <- err
				return
			}
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			errs <- err
		}()
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if !waitFor(time.Second, func() bool { return h.srv.Stats().Completed.Load() == n }) {
		t.Fatalf("completed = %d", h.srv.Stats().Completed.Load())
	}
	if h.srv.Stats().Active.Load() != 0 {
		t.Fatalf("active = %d", h.srv.Stats().Active.Load())
	}
	h.close()
	checkNoLeaks(t, baseline)
}

func TestRunFlagValidation(t *testing.T) {
	if err := run([]string{"--provider", "nope"}); err == nil {
		t.Fatal("expected invalid provider error")
	}
	if err := run([]string{"--error-rate", "2"}); err == nil {
		t.Fatal("expected invalid error-rate error")
	}
}
