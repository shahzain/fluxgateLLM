package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/fluxgate-llm/fluxgate-llm/internal/buffer"
	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
	"github.com/fluxgate-llm/fluxgate-llm/internal/ratelimit"
	"github.com/fluxgate-llm/fluxgate-llm/internal/router"
	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
)

// maxAggregateBytes bounds the text accumulated for a non-streaming reply.
const maxAggregateBytes = 4 << 20

// Options wires the handler's dependencies.
type Options struct {
	Config  config.Config
	Limiter ratelimit.Limiter
	Router  *router.Router
	Metrics *telemetry.Metrics // optional
	Logger  *slog.Logger       // optional
}

// Handler serves POST /v1/chat/completions.
type Handler struct {
	cfg     config.Config
	limiter ratelimit.Limiter
	router  *router.Router
	metrics *telemetry.Metrics
	bufCfg  buffer.Config
}

// New returns the full public handler (routes plus middleware chain).
func New(o Options) http.Handler {
	h := &Handler{
		cfg:     o.Config,
		limiter: o.Limiter,
		router:  o.Router,
		metrics: o.Metrics,
		bufCfg: buffer.Config{
			Slots:                  o.Config.Buffer.Slots,
			MaxBufferedBytes:       o.Config.Buffer.MaxBufferedBytes,
			MaxCoalescedChunkBytes: o.Config.Buffer.MaxCoalescedChunkBytes,
			CoalesceWatermark:      o.Config.Buffer.CoalesceWatermark,
			RecoverWatermark:       o.Config.Buffer.RecoverWatermark,
			MaxClientStall:         o.Config.Buffer.MaxClientStall,
			WriteFlushTimeout:      o.Config.Buffer.WriteFlushTimeout,
		},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", h.chat)
	return Chain(mux, o.Logger, o.Metrics)
}

// ---- helpers ---------------------------------------------------------------

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	b, _ := json.Marshal(map[string]any{"error": map[string]string{"code": code, "message": msg}})
	_, _ = w.Write(b)
}

// tenantFromRequest extracts the tenant from "Authorization: Bearer
// fg_<tenant>_<secret>" or, failing that, X-Fluxgate-Tenant. Tenant IDs must
// not contain '_'. NOTE: this establishes identity only; the secret is not
// verified (the gateway is meant to run behind a trusted edge).
func tenantFromRequest(r *http.Request) (string, bool) {
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		tok := strings.TrimSpace(auth[len("Bearer "):])
		if rest, ok := strings.CutPrefix(tok, "fg_"); ok {
			if i := strings.IndexByte(rest, '_'); i > 0 && i < len(rest)-1 {
				return rest[:i], true
			}
		}
	}
	if t := strings.TrimSpace(r.Header.Get("X-Fluxgate-Tenant")); t != "" {
		return t, true
	}
	return "", false
}

func retryAfterSeconds(d time.Duration) string {
	s := int((d + time.Second - 1) / time.Second)
	if s < 1 {
		s = 1
	}
	return strconv.Itoa(s)
}

func setRateHeaders(h http.Header, rl ratelimit.RateLimitHeaders) {
	h.Set("X-RateLimit-Limit-Requests", strconv.Itoa(rl.LimitRequests))
	h.Set("X-RateLimit-Remaining-Requests", strconv.Itoa(rl.RemainingRequests))
	h.Set("X-RateLimit-Limit-Tokens", strconv.Itoa(rl.LimitTokens))
	h.Set("X-RateLimit-Remaining-Tokens", strconv.Itoa(rl.RemainingTokens))
	h.Set("X-RateLimit-Reset-Requests", rl.ResetRequests.Round(time.Millisecond).String())
	h.Set("X-RateLimit-Reset-Tokens", rl.ResetTokens.Round(time.Millisecond).String())
}

func (h *Handler) count(code int, outcome string, info *reqInfo) {
	info.Outcome = outcome
	if h.metrics != nil {
		h.metrics.Requests.WithLabelValues(strconv.Itoa(code), outcome).Inc()
	}
}

// ---- the request path ------------------------------------------------------

func (h *Handler) chat(w http.ResponseWriter, r *http.Request) {
	arrival := time.Now()
	info := infoFrom(r.Context())
	span := trace.SpanFromContext(r.Context())

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.Server.MaxRequestBytes))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			h.count(http.StatusRequestEntityTooLarge, "bad_request", info)
			writeError(w, http.StatusRequestEntityTooLarge, "request_too_large", "request body too large")
			return
		}
		h.count(http.StatusBadRequest, "bad_request", info)
		writeError(w, http.StatusBadRequest, "bad_request", "could not read request body")
		return
	}
	var req protocol.ChatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		h.count(http.StatusBadRequest, "bad_request", info)
		writeError(w, http.StatusBadRequest, "invalid_json", "request body is not valid JSON for a chat completion")
		return
	}
	if len(req.Messages) == 0 {
		h.count(http.StatusBadRequest, "bad_request", info)
		writeError(w, http.StatusBadRequest, "invalid_request", "messages must not be empty")
		return
	}

	tenant, ok := tenantFromRequest(r)
	if !ok {
		h.count(http.StatusUnauthorized, "unauthorized", info)
		w.Header().Set("WWW-Authenticate", `Bearer realm="fluxgate"`)
		writeError(w, http.StatusUnauthorized, "missing_tenant", "provide Authorization: Bearer fg_<tenant>_<secret> or X-Fluxgate-Tenant")
		return
	}

	est := ratelimit.EstimatePromptTokens(&req)
	out := ratelimit.ReserveOutputWith(req.MaxTokens, h.cfg.Limits.DefaultOutputReserve, h.cfg.Limits.MaxOutputReserveCap)
	lease, rl, allowed := h.limiter.Acquire(tenant, est, out)
	if !allowed {
		h.reject(w, rl, info)
		return
	}

	// Guaranteed reconciliation on EVERY exit path below (normal [DONE],
	// mid-stream error, slow-consumer eviction, client disconnect, panic).
	// A closure so the usage is read at exit, not at defer time.
	usage := func() (int, int) { return 0, 0 }
	defer func() {
		p, o := usage()
		lease.Commit(p, o)
	}()

	stream, err := h.router.Open(r.Context(), &req)
	if err != nil {
		// No inference ran (no upstream produced a token), so release the
		// whole reservation, prompt included. Cancel wins over the deferred
		// Commit (shared idempotence guard).
		lease.Cancel()
		h.openFailed(w, err, rl, info)
		return
	}
	defer stream.Close()
	usage = stream.Usage
	info.Upstream, info.Failovers = stream.Upstream, stream.Failovers
	info.TTFT = stream.FirstTokenAt.Sub(arrival)
	span.SetAttributes(
		telemetry.AttrProvider.String(stream.Provider),
		telemetry.AttrModel.String(stream.Model),
		telemetry.AttrUpstream.String(stream.Upstream),
		telemetry.AttrFailoverCount.Int(stream.Failovers),
		telemetry.AttrTTFTMs.Int64(info.TTFT.Milliseconds()),
	)
	if h.metrics != nil {
		h.metrics.TTFT.WithLabelValues(stream.Upstream).Observe(info.TTFT.Seconds())
		if !stream.FirstDispatchAt.IsZero() {
			h.metrics.ProxyOverhead.Observe(stream.FirstDispatchAt.Sub(arrival).Seconds())
		}
	}

	hdr := w.Header()
	setRateHeaders(hdr, rl)
	hdr.Set("X-Fluxgate-Upstream", stream.Upstream)
	hdr.Set("X-Fluxgate-Failovers", strconv.Itoa(stream.Failovers))

	if !req.Stream {
		h.respondAggregated(w, r.Context(), stream, info)
		return
	}

	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("X-Accel-Buffering", "no")
	// No explicit WriteHeader: buffer.Run's first flush sends the 200, so the
	// status line and headers are written exactly once.
	if h.metrics != nil {
		h.metrics.ActiveStreams.Inc()
	}
	res := buffer.Run(r.Context(), w, h.bufCfg, stream.Producer())
	if h.metrics != nil {
		h.metrics.ActiveStreams.Dec()
		if n, span := stream.TokenWindow(); n >= 2 {
			h.metrics.TPOT.WithLabelValues(stream.Upstream).Observe(span.Seconds() / float64(n-1))
		}
	}
	h.count(http.StatusOK, res.Outcome.String(), info)
	span.SetAttributes(telemetry.AttrOutcome.String(res.Outcome.String()))
}

func (h *Handler) reject(w http.ResponseWriter, rl ratelimit.RateLimitHeaders, info *reqInfo) {
	setRateHeaders(w.Header(), rl)
	switch rl.Reason {
	case ratelimit.RejectUnknownTenant:
		h.count(http.StatusUnauthorized, "unauthorized", info)
		writeError(w, http.StatusUnauthorized, "unknown_tenant", "tenant is not configured")
	case ratelimit.RejectOversize:
		h.count(http.StatusRequestEntityTooLarge, "rate_limited", info)
		writeError(w, http.StatusRequestEntityTooLarge, "request_too_large", "request exceeds the tenant's maximum token burst and can never be admitted")
	case ratelimit.RejectTenantCap:
		w.Header().Set("Retry-After", retryAfterSeconds(rl.RetryAfter))
		h.count(http.StatusServiceUnavailable, "rate_limited", info)
		writeError(w, http.StatusServiceUnavailable, "overloaded", "gateway tenant table is full; retry later")
	default: // RPM / TPM
		w.Header().Set("Retry-After", retryAfterSeconds(rl.RetryAfter))
		h.count(http.StatusTooManyRequests, "rate_limited", info)
		writeError(w, http.StatusTooManyRequests, "rate_limit_exceeded", "rate limit exceeded ("+rl.Reason.String()+")")
	}
}

func (h *Handler) openFailed(w http.ResponseWriter, err error, rl ratelimit.RateLimitHeaders, info *reqInfo) {
	switch {
	case errors.Is(err, router.ErrClientGone):
		h.count(499, "client_gone", info) // nothing to write: the client is gone
	case errors.Is(err, router.ErrUpstreamRejected):
		h.count(http.StatusBadGateway, "upstream_rejected", info)
		writeError(w, http.StatusBadGateway, "upstream_rejected", "the upstream rejected the request")
	default: // all failed, all breakers open, or an internal error
		w.Header().Set("Retry-After", "1")
		h.count(http.StatusServiceUnavailable, "upstream_unavailable", info)
		writeError(w, http.StatusServiceUnavailable, "upstream_unavailable", "no upstream could serve the request before the first token")
	}
}

// ---- non-streaming ("stream": false) ---------------------------------------

type toolAcc struct {
	ID, Type, Name string
	Args           strings.Builder
}

// respondAggregated drains the committed stream into one chat.completion
// JSON body. Failover has already happened in Open, so it behaves the same
// as the streaming path; a mid-stream failure is a 502 (headers are unsent).
func (h *Handler) respondAggregated(w http.ResponseWriter, ctx context.Context, s *router.Stream, info *reqInfo) {
	var (
		text   strings.Builder
		finish string
		id     string
		tools  = map[int]*toolAcc{}
		tooBig bool
	)
	err := s.Producer()(ctx, func(ev *protocol.CanonicalEvent) error {
		if ev.ID != "" {
			id = ev.ID
		}
		switch ev.Kind {
		case protocol.EventContentDelta:
			if text.Len()+len(ev.TextDelta) > maxAggregateBytes {
				tooBig = true
				return errors.New("aggregate too large")
			}
			text.WriteString(ev.TextDelta)
		case protocol.EventToolCallDelta:
			mergeToolDelta(tools, ev.TextDelta)
		case protocol.EventUsage:
			if ev.FinishReason != "" {
				finish = ev.FinishReason
			}
		}
		return nil
	})
	if err != nil {
		code, outcome := http.StatusBadGateway, "upstream_error"
		if ctx.Err() != nil {
			code, outcome = 499, "client_gone"
		}
		h.count(code, outcome, info)
		if ctx.Err() == nil {
			msg := "upstream stream terminated unexpectedly"
			if tooBig {
				msg = "response too large to aggregate; use stream=true"
			}
			writeError(w, http.StatusBadGateway, "upstream_error", msg)
		}
		return
	}
	if id == "" {
		id = "chatcmpl-fluxgate"
	}
	if finish == "" {
		finish = protocol.FinishStop
	}
	msg := map[string]any{"role": "assistant", "content": text.String()}
	if len(tools) > 0 {
		idx := make([]int, 0, len(tools))
		for i := range tools {
			idx = append(idx, i)
		}
		sort.Ints(idx)
		calls := make([]map[string]any, 0, len(idx))
		for _, i := range idx {
			t := tools[i]
			calls = append(calls, map[string]any{"id": t.ID, "type": "function",
				"function": map[string]any{"name": t.Name, "arguments": t.Args.String()}})
		}
		msg["tool_calls"] = calls
	}
	p, o := s.Usage()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id": id, "object": "chat.completion", "created": time.Now().Unix(), "model": s.Model,
		"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": finish}},
		"usage":   map[string]int{"prompt_tokens": p, "completion_tokens": o, "total_tokens": p + o},
	})
	h.count(http.StatusOK, "completed", info)
}

// mergeToolDelta folds one OpenAI-style tool_calls delta array into acc.
func mergeToolDelta(acc map[int]*toolAcc, raw string) {
	var deltas []struct {
		Index    int    `json:"index"`
		ID       string `json:"id"`
		Type     string `json:"type"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	}
	if err := json.NewDecoder(bytes.NewReader([]byte(raw))).Decode(&deltas); err != nil {
		return
	}
	for _, d := range deltas {
		t := acc[d.Index]
		if t == nil {
			t = &toolAcc{}
			acc[d.Index] = t
		}
		if d.ID != "" {
			t.ID = d.ID
		}
		if d.Function.Name != "" {
			t.Name = d.Function.Name
		}
		t.Args.WriteString(d.Function.Arguments)
	}
}
