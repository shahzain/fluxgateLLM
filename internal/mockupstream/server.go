package mockupstream

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Wire formats the mock can speak.
const (
	FormatOpenAI    = "openai"
	FormatAnthropic = "anthropic"
	FormatGemini    = "gemini"
)

// Options are the server-wide defaults; per-request X-Mock-* headers override them.
type Options struct {
	Provider   string        // default format for the route-agnostic POST /stream
	TTFT       time.Duration // mean prefill delay before the first byte
	TTFTJitter time.Duration
	TPS        float64 // tokens emitted per second (<=0 means unpaced)
	Tokens     int     // default output length
	// UnpacedAtTokens, when > 0, emits streams of at least this many tokens
	// unpaced (a firehose), so slow-reader tests can fill socket buffers
	// regardless of timer granularity. X-Mock-TPS still overrides.
	UnpacedAtTokens int
	ErrorRate       float64 // probability of a random 503/429
	StallRate       float64 // probability of a StallFor hang before the first token
	StallFor        time.Duration
	KeepAliveEvery  int // emit a ": keep-alive" comment every N tokens (0 disables)
	Seed            uint64
}

// DefaultOptions mirrors the CLI defaults.
func DefaultOptions() Options {
	return Options{
		Provider:       FormatOpenAI,
		TTFT:           120 * time.Millisecond,
		TTFTJitter:     40 * time.Millisecond,
		TPS:            100,
		Tokens:         128,
		StallFor:       10 * time.Second,
		KeepAliveEvery: 32,
		Seed:           1,
	}
}

// Stats are the atomic counters exposed at /stats. Every stream that passes
// the pre-stream checks is counted in exactly one of completed, cancelled or
// dropped once it finishes.
type Stats struct {
	Active    atomic.Int64
	Completed atomic.Int64
	Cancelled atomic.Int64
	Dropped   atomic.Int64
	Total     atomic.Int64
	Errors    atomic.Int64
}

// Server is the synthetic fault-injecting LLM upstream.
type Server struct {
	opts  Options
	stats Stats

	rngMu sync.Mutex
	rng   *rand.Rand
}

// NewServer returns a Server with opts.
func NewServer(opts Options) *Server {
	return &Server{opts: opts, rng: rand.New(rand.NewPCG(opts.Seed, opts.Seed^0x9e3779b97f4a7c15))}
}

// Stats returns the live counters.
func (s *Server) Stats() *Stats { return &s.stats }

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) { s.serve(w, r, FormatOpenAI) })
	mux.HandleFunc("POST /v1/messages", func(w http.ResponseWriter, r *http.Request) { s.serve(w, r, FormatAnthropic) })
	mux.HandleFunc("POST /v1beta/models/{model}", func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.PathValue("model"), ":streamGenerateContent") {
			http.NotFound(w, r)
			return
		}
		s.serve(w, r, FormatGemini)
	})
	mux.HandleFunc("POST /stream", func(w http.ResponseWriter, r *http.Request) { s.serve(w, r, s.opts.Provider) })
	mux.HandleFunc("GET /stats", s.handleStats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	return mux
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int64{
		"active_streams":    s.stats.Active.Load(),
		"completed_streams": s.stats.Completed.Load(),
		"cancelled_streams": s.stats.Cancelled.Load(),
		"dropped_streams":   s.stats.Dropped.Load(),
		"total_requests":    s.stats.Total.Load(),
		"errors_injected":   s.stats.Errors.Load(),
	})
}

func (s *Server) randFloat() float64 {
	s.rngMu.Lock()
	defer s.rngMu.Unlock()
	return s.rng.Float64()
}

func (s *Server) jittered() time.Duration {
	d := s.opts.TTFT
	if j := s.opts.TTFTJitter; j > 0 {
		s.rngMu.Lock()
		d += time.Duration((s.rng.Float64()*2 - 1) * float64(j))
		s.rngMu.Unlock()
	}
	return max(d, 0)
}

func headerInt(r *http.Request, name string) (int, bool) {
	v := r.Header.Get(name)
	if v == "" {
		return 0, false
	}
	n, err := strconv.Atoi(v)
	return n, err == nil
}

func headerFloat(r *http.Request, name string) (float64, bool) {
	v := r.Header.Get(name)
	if v == "" {
		return 0, false
	}
	f, err := strconv.ParseFloat(v, 64)
	return f, err == nil
}

// reqBody is the subset of request fields the mock cares about.
type reqBody struct {
	MaxTokens        int `json:"max_tokens"`
	GenerationConfig struct {
		MaxOutputTokens int `json:"maxOutputTokens"`
	} `json:"generationConfig"`
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request, routeFormat string) {
	s.stats.Total.Add(1)

	body, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	var rb reqBody
	_ = json.Unmarshal(body, &rb)

	// Immediate injected failures.
	status, forced := headerInt(r, "X-Mock-Status")
	if !forced && s.opts.ErrorRate > 0 && s.randFloat() < s.opts.ErrorRate {
		status, forced = http.StatusServiceUnavailable, true
		if s.randFloat() < 0.5 {
			status = http.StatusTooManyRequests
		}
	}
	if forced && status >= 400 {
		s.stats.Errors.Add(1)
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"error":{"code":"mock_%d","message":"injected failure"}}`, status)
		return
	}

	format := routeFormat
	if f := r.Header.Get("X-Mock-Format"); f != "" {
		format = f
	}
	switch format {
	case FormatOpenAI, FormatAnthropic, FormatGemini:
	default:
		http.Error(w, "unknown X-Mock-Format", http.StatusBadRequest)
		return
	}

	tokens := s.opts.Tokens
	if rb.MaxTokens > 0 {
		tokens = rb.MaxTokens
	} else if rb.GenerationConfig.MaxOutputTokens > 0 {
		tokens = rb.GenerationConfig.MaxOutputTokens
	}
	if n, ok := headerInt(r, "X-Mock-Tokens"); ok {
		tokens = n
	}
	tps := s.opts.TPS
	if s.opts.UnpacedAtTokens > 0 && tokens >= s.opts.UnpacedAtTokens {
		tps = 0
	}
	if v, ok := headerFloat(r, "X-Mock-TPS"); ok {
		tps = v
	}
	ttft := s.jittered()
	if n, ok := headerInt(r, "X-Mock-TTFT-Ms"); ok {
		ttft = time.Duration(n) * time.Millisecond
	}
	if n, ok := headerInt(r, "X-Mock-Stall-Ms"); ok {
		ttft += time.Duration(n) * time.Millisecond
	} else if s.opts.StallRate > 0 && s.randFloat() < s.opts.StallRate {
		ttft += s.opts.StallFor
	}
	dropAfter, drop := headerInt(r, "X-Mock-Drop-After-Tokens")

	s.stats.Active.Add(1)
	outcome := &s.stats.Cancelled // default: anything that returns early was a cancellation / write failure
	defer func() {
		s.stats.Active.Add(-1)
		outcome.Add(1)
	}()

	ctx := r.Context()
	// Prefill: no bytes (not even headers) are sent until the first token is ready.
	if !sleep(ctx, ttft) {
		return
	}

	rc := http.NewResponseController(w)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Mock-Provider", format)
	w.WriteHeader(http.StatusOK)

	gen := newGenerator(format, tokens, len(body)/4+1)
	interval := time.Duration(0)
	if tps > 0 {
		interval = time.Duration(float64(time.Second) / tps)
	}

	var buf []byte
	flush := func() bool {
		if len(buf) == 0 {
			return true
		}
		_, err := w.Write(buf)
		buf = buf[:0]
		return err == nil && rc.Flush() == nil
	}

	buf = gen.start(buf)
	if !flush() {
		return
	}
	for i := 0; i < tokens; i++ {
		if drop && i >= dropAfter {
			outcome = &s.stats.Dropped
			panic(http.ErrAbortHandler) // abrupt close: no terminal chunk, no [DONE]
		}
		if i > 0 && !sleep(ctx, interval) {
			return
		}
		if k := s.opts.KeepAliveEvery; k > 0 && i > 0 && i%k == 0 {
			buf = append(buf, ": keep-alive\n\n"...)
		}
		buf = gen.token(buf, i)
		if !flush() {
			return
		}
	}
	if drop && dropAfter >= tokens { // drop requested at/after the last token: still no clean finish
		outcome = &s.stats.Dropped
		panic(http.ErrAbortHandler)
	}
	buf = gen.finish(buf, tokens)
	if !flush() {
		return
	}
	outcome = &s.stats.Completed
}

// sleep waits for d or ctx cancellation; it reports whether the full wait elapsed.
func sleep(ctx interface {
	Done() <-chan struct{}
}, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	default:
	}
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// tokenText is the deterministic text of token i; tests rely on it.
func tokenText(i int) string { return "tok" + strconv.Itoa(i) + " " }

// generator renders the provider-specific SSE frames.
type generator struct {
	format       string
	tokens       int
	promptTokens int
}

func newGenerator(format string, tokens, promptTokens int) *generator {
	return &generator{format: format, tokens: tokens, promptTokens: promptTokens}
}

func (g *generator) start(b []byte) []byte {
	switch g.format {
	case FormatAnthropic:
		b = fmt.Appendf(b, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_mock\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"mock-claude\",\"usage\":{\"input_tokens\":%d,\"output_tokens\":1}}}\n\n", g.promptTokens)
		b = append(b, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"...)
		b = append(b, "event: ping\ndata: {\"type\":\"ping\"}\n\n"...)
	case FormatGemini:
		// Gemini has no preamble frame.
	default:
		b = append(b, `data: {"id":"chatcmpl-mock","object":"chat.completion.chunk","model":"mock-gpt","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`+"\n\n"...)
	}
	return b
}

func (g *generator) token(b []byte, i int) []byte {
	txt := tokenText(i)
	switch g.format {
	case FormatAnthropic:
		return fmt.Appendf(b, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":%q}}\n\n", txt)
	case FormatGemini:
		return fmt.Appendf(b, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":%q}]},\"index\":0}],\"modelVersion\":\"mock-gemini\",\"responseId\":\"resp_mock\"}\n\n", txt)
	default:
		return fmt.Appendf(b, "data: {\"id\":\"chatcmpl-mock\",\"object\":\"chat.completion.chunk\",\"model\":\"mock-gpt\",\"choices\":[{\"index\":0,\"delta\":{\"content\":%q},\"finish_reason\":null}]}\n\n", txt)
	}
}

func (g *generator) finish(b []byte, n int) []byte {
	switch g.format {
	case FormatAnthropic:
		b = append(b, "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"...)
		b = fmt.Appendf(b, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":%d}}\n\n", n)
		b = append(b, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"...)
	case FormatGemini:
		b = fmt.Appendf(b, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"\"}]},\"finishReason\":\"STOP\",\"index\":0}],\"usageMetadata\":{\"promptTokenCount\":%d,\"candidatesTokenCount\":%d,\"totalTokenCount\":%d},\"modelVersion\":\"mock-gemini\",\"responseId\":\"resp_mock\"}\n\n", g.promptTokens, n, g.promptTokens+n)
	default:
		b = append(b, `data: {"id":"chatcmpl-mock","object":"chat.completion.chunk","model":"mock-gpt","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\n"...)
		b = fmt.Appendf(b, "data: {\"id\":\"chatcmpl-mock\",\"object\":\"chat.completion.chunk\",\"model\":\"mock-gpt\",\"choices\":[],\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d,\"total_tokens\":%d}}\n\n", g.promptTokens, n, g.promptTokens+n)
		b = append(b, "data: [DONE]\n\n"...)
	}
	return b
}
