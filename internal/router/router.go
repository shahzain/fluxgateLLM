package router

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/fluxgate-llm/fluxgate-llm/internal/buffer"
	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/httpx"
	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
)

// DefaultStreamIdleTimeout is the default for Options.StreamIdleTimeout
// (config router.stream_idle_timeout). It bounds how long a committed upstream may go
// silent (no SSE frame, not even a keep-alive) before the stream is aborted.
const DefaultStreamIdleTimeout = 30 * time.Second

// maxPrelude bounds the role/usage events buffered before the first token.
const maxPrelude = 16

// Failover/attempt reasons (also metric label values).
const (
	ReasonBreakerOpen = "breaker_open"
	ReasonStatus429   = "status_429"
	ReasonStatus5xx   = "status_5xx"
	ReasonStatusAuth  = "status_auth"
	ReasonBadStatus   = "status_other"
	ReasonDial        = "dial_error"
	ReasonTTFT        = "ttft_timeout"
	ReasonStream      = "stream_error"
	ReasonUpstreamErr = "upstream_error"
)

// Errors returned by Open.
var (
	// ErrClientGone means the request context was cancelled before commit.
	ErrClientGone = errors.New("router: client gone")
	// ErrNoHealthyUpstream means every upstream's breaker rejected the request.
	ErrNoHealthyUpstream = errors.New("router: no healthy upstream")
	// ErrUpstreamRejected means the upstream refused the request itself
	// (4xx other than 429/401/403); failing over would not help.
	ErrUpstreamRejected = errors.New("router: upstream rejected request")
)

// Attempt records one failed upstream attempt.
type Attempt struct {
	Upstream string
	Reason   string
	Status   int
	Err      error
}

func (a Attempt) String() string {
	s := a.Upstream + ":" + a.Reason
	if a.Status != 0 {
		s += fmt.Sprintf("(%d)", a.Status)
	}
	return s
}

// ErrAllUpstreamsFailed is returned when every attempted upstream failed
// before the first token.
type ErrAllUpstreamsFailed struct{ Attempts []Attempt }

func (e *ErrAllUpstreamsFailed) Error() string {
	parts := make([]string, len(e.Attempts))
	for i, a := range e.Attempts {
		parts[i] = a.String()
	}
	return "router: all upstreams failed before first token: " + strings.Join(parts, ", ")
}

// Options configures a Router.
type Options struct {
	Upstreams []config.UpstreamConfig
	Breaker   config.BreakerConfig
	// Now is the injectable breaker clock (default time.Now).
	Now     func() time.Time
	Metrics *telemetry.Metrics // optional
	// MaxFrameBytes caps one SSE event (default protocol.DefaultMaxFrameBytes).
	MaxFrameBytes int
	// StreamIdleTimeout defaults to DefaultStreamIdleTimeout.
	StreamIdleTimeout time.Duration
	// Getenv resolves api_key_env (default os.Getenv).
	Getenv func(string) string
}

type upstream struct {
	cfg     config.UpstreamConfig
	base    string
	apiKey  string
	client  *http.Client
	tr      *http.Transport
	breaker *Breaker
}

// Router fans a request out to upstreams in priority order, failing over
// transparently until the first content token has been received.
type Router struct {
	ups     []*upstream
	byName  map[string]*upstream
	metrics *telemetry.Metrics
	maxFrm  int
	idle    time.Duration
}

// newTransport builds the dedicated, tuned transport for one upstream.
func newTransport(ttft time.Duration, h2c bool) *http.Transport {
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          4096,
		MaxIdleConnsPerHost:   2048,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   3 * time.Second,
		ResponseHeaderTimeout: ttft,
		ForceAttemptHTTP2:     true,
		DisableCompression:    true, // SSE must stream unbuffered, never gzip'd
	}
	if h2c {
		httpx.UseH2C(tr)
		// Bound upstream-side buffering per stream. With the 1 MiB defaults, a
		// handful of streams whose clients are frozen can each park ~1 MiB in
		// the shared connection window and head-of-line block every other
		// stream multiplexed on the same upstream connection.
		tr.HTTP2 = &http.HTTP2Config{
			MaxReceiveBufferPerStream:     128 << 10,
			MaxReceiveBufferPerConnection: 128 << 20,
		}
	}
	return tr
}

// New builds a Router. Upstreams are tried in ascending Priority (ties keep
// config order).
func New(o Options) (*Router, error) {
	if len(o.Upstreams) == 0 {
		return nil, errors.New("router: at least one upstream is required")
	}
	getenv := o.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	r := &Router{
		byName:  make(map[string]*upstream, len(o.Upstreams)),
		metrics: o.Metrics,
		maxFrm:  o.MaxFrameBytes,
		idle:    o.StreamIdleTimeout,
	}
	if r.idle <= 0 {
		r.idle = DefaultStreamIdleTimeout
	}
	for _, c := range o.Upstreams {
		if _, err := protocol.NewCodec(c.Provider); err != nil {
			return nil, err
		}
		tr := newTransport(c.TTFTTimeout, c.H2C)
		u := &upstream{
			cfg:     c,
			base:    strings.TrimRight(c.BaseURL, "/"),
			client:  &http.Client{Transport: tr}, // no Timeout: streams are bounded by contexts
			tr:      tr,
			breaker: NewBreaker(o.Breaker, o.Now),
		}
		if c.APIKeyEnv != "" {
			u.apiKey = getenv(c.APIKeyEnv)
		}
		r.ups = append(r.ups, u)
		r.byName[c.Name] = u
	}
	sort.SliceStable(r.ups, func(i, j int) bool { return r.ups[i].cfg.Priority < r.ups[j].cfg.Priority })
	return r, nil
}

// Close releases idle upstream connections.
func (r *Router) Close() {
	for _, u := range r.ups {
		u.tr.CloseIdleConnections()
	}
}

// Breaker returns the named upstream's breaker (nil if unknown).
func (r *Router) Breaker(name string) *Breaker {
	if u := r.byName[name]; u != nil {
		return u.breaker
	}
	return nil
}

// BreakerViews reports every breaker's state, for the metrics collector.
func (r *Router) BreakerViews() []telemetry.BreakerView {
	v := make([]telemetry.BreakerView, len(r.ups))
	for i, u := range r.ups {
		v[i] = telemetry.BreakerView{Upstream: u.cfg.Name, State: float64(u.breaker.State())}
	}
	return v
}

func (r *Router) attemptMetric(up, result string) {
	if r.metrics != nil {
		r.metrics.UpstreamAttempts.WithLabelValues(up, result).Inc()
	}
}

func (r *Router) failoverMetric(from, to, reason string) {
	if r.metrics != nil {
		r.metrics.Failovers.WithLabelValues(from, to, reason).Inc()
	}
}

// Open walks the upstreams in priority order until one delivers its first
// content (or tool-call) delta, which is the commit point: from then on the
// returned Stream is pinned to that upstream and is never retried elsewhere.
//
// Open never touches a client ResponseWriter, so failover cannot produce
// duplicate response headers, and total failure can still return a real HTTP
// status. The caller must Close the Stream (idempotent) and normally hands
// Stream.Producer to buffer.Run.
func (r *Router) Open(ctx context.Context, req *protocol.ChatRequest) (*Stream, error) {
	var (
		failed   []Attempt // attempts since the last emitted failover metric
		all      []Attempt
		firstDis time.Time
		skipped  int
	)
	flush := func(to string) {
		for _, a := range failed {
			r.failoverMetric(a.Upstream, to, a.Reason)
		}
		failed = failed[:0]
	}
	for _, u := range r.ups {
		if ctx.Err() != nil {
			return nil, ErrClientGone
		}
		permit, ok := u.breaker.Allow()
		if !ok {
			a := Attempt{Upstream: u.cfg.Name, Reason: ReasonBreakerOpen}
			r.attemptMetric(u.cfg.Name, ReasonBreakerOpen)
			failed = append(failed, a)
			skipped++
			continue
		}
		flush(u.cfg.Name)
		s, att, err := r.attempt(ctx, u, permit, req, &firstDis)
		if err != nil { // terminal, non-failover error
			return nil, err
		}
		if s != nil {
			s.Failovers = len(all)
			s.FirstDispatchAt = firstDis
			r.attemptMetric(u.cfg.Name, "ok")
			return s, nil
		}
		r.attemptMetric(u.cfg.Name, att.Reason)
		all = append(all, att)
		failed = append(failed, att)
	}
	flush("none")
	if len(all) == 0 && skipped == len(r.ups) {
		return nil, ErrNoHealthyUpstream
	}
	return nil, &ErrAllUpstreamsFailed{Attempts: all}
}

func (r *Router) buildRequest(ctx context.Context, u *upstream, codec protocol.Codec, req *protocol.ChatRequest) (*http.Request, error) {
	rq := *req
	if u.cfg.Model != "" {
		rq.Model = u.cfg.Model
	}
	rq.Stream = true
	var body bytes.Buffer
	if err := codec.EncodeRequest(&body, &rq); err != nil {
		return nil, err
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, u.base+codec.Path(rq.Model), &body)
	if err != nil {
		return nil, err
	}
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set("Accept", "text/event-stream")
	switch u.cfg.Provider {
	case "openai":
		if u.apiKey != "" {
			hr.Header.Set("Authorization", "Bearer "+u.apiKey)
		}
	case "anthropic":
		if u.apiKey != "" {
			hr.Header.Set("x-api-key", u.apiKey)
		}
		hr.Header.Set("anthropic-version", "2023-06-01")
	case "gemini":
		if u.apiKey != "" {
			hr.Header.Set("x-goog-api-key", u.apiKey)
		}
	}
	telemetry.Inject(ctx, hr.Header)
	return hr, nil
}

func statusReason(code int) (reason string, failover bool) {
	switch {
	case code == http.StatusTooManyRequests:
		return ReasonStatus429, true
	case code >= 500:
		return ReasonStatus5xx, true
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		return ReasonStatusAuth, true
	case code >= 300 && code < 400:
		return ReasonBadStatus, true
	}
	return ReasonBadStatus, false
}

func isDial(err error) bool {
	var oe *net.OpError
	return errors.As(err, &oe) && oe.Op == "dial"
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())
}

// attempt tries one upstream. It returns (stream, _, nil) on commit,
// (nil, attempt, nil) for a failover-eligible failure, and (nil, _, err) for
// a terminal error. The permit is always resolved.
func (r *Router) attempt(parent context.Context, u *upstream, permit *Permit, req *protocol.ChatRequest, firstDispatch *time.Time) (*Stream, Attempt, error) {
	att := Attempt{Upstream: u.cfg.Name}
	codec, err := protocol.NewCodec(u.cfg.Provider)
	if err != nil { // validated in New; defensive
		permit.Cancel()
		return nil, att, err
	}
	actx, cancel := context.WithCancel(parent)
	actx, span := telemetry.Tracer().Start(actx, "fluxgate.upstream.attempt", trace.WithSpanKind(trace.SpanKindClient))
	span.SetAttributes(telemetry.AttrProvider.String(u.cfg.Provider), telemetry.AttrUpstream.String(u.cfg.Name))
	var timedOut atomic.Bool
	timer := time.AfterFunc(u.cfg.TTFTTimeout, func() { timedOut.Store(true); cancel() })

	var (
		resp *http.Response
		scan *protocol.Scanner
	)
	// fail resolves a failover-eligible failure.
	fail := func(reason string, status int, cause error) (*Stream, Attempt, error) {
		timer.Stop()
		cancel()
		if scan != nil {
			scan.Close()
		}
		if resp != nil {
			resp.Body.Close()
		}
		att.Reason, att.Status, att.Err = reason, status, cause
		span.SetAttributes(attribute.String("fluxgate.failover_reason", reason))
		span.End()
		permit.Failure()
		return nil, att, nil
	}
	// abort resolves a terminal (non-failover) end.
	abort := func(err error) (*Stream, Attempt, error) {
		timer.Stop()
		cancel()
		if scan != nil {
			scan.Close()
		}
		if resp != nil {
			resp.Body.Close()
		}
		span.End()
		permit.Cancel()
		return nil, att, err
	}
	classify := func(err error, fallback string) string {
		switch {
		case timedOut.Load():
			return ReasonTTFT
		case isDial(err):
			return ReasonDial
		case isTimeout(err):
			return ReasonTTFT
		}
		return fallback
	}

	hr, err := r.buildRequest(actx, u, codec, req)
	if err != nil {
		return abort(fmt.Errorf("router: build request: %w", err))
	}
	now := time.Now()
	if firstDispatch.IsZero() {
		*firstDispatch = now
	}
	resp, err = u.client.Do(hr)
	if err != nil {
		if parent.Err() != nil {
			return abort(ErrClientGone)
		}
		return fail(classify(err, ReasonDial), 0, err)
	}
	if resp.StatusCode/100 != 2 {
		reason, canFailover := statusReason(resp.StatusCode)
		if !canFailover {
			att.Reason, att.Status = reason, resp.StatusCode
			_, _, e := abort(fmt.Errorf("%w: %s returned HTTP %d", ErrUpstreamRejected, u.cfg.Name, resp.StatusCode))
			return nil, att, e
		}
		return fail(reason, resp.StatusCode, nil)
	}

	max := r.maxFrm
	scan = protocol.NewScanner(resp.Body, max)
	var (
		prelude   []protocol.CanonicalEvent
		committed bool
		ev        protocol.CanonicalEvent
	)
	for !committed {
		fr, err := scan.Next()
		if err != nil {
			if parent.Err() != nil {
				return abort(ErrClientGone)
			}
			cause := err
			if errors.Is(err, io.EOF) {
				cause = io.ErrUnexpectedEOF
			}
			return fail(classify(err, ReasonStream), 0, cause)
		}
		ok, derr := codec.Decode(fr, &ev)
		if derr != nil {
			if errors.Is(derr, protocol.ErrMalformedFrame) {
				continue // skip a bad frame, keep scanning
			}
			return fail(ReasonStream, 0, derr)
		}
		for ok {
			switch ev.Kind {
			case protocol.EventError:
				if !committed {
					return fail(ReasonUpstreamErr, 0, fmt.Errorf("upstream error %s: %s", ev.ErrCode, ev.ErrMessage))
				}
			case protocol.EventContentDelta, protocol.EventToolCallDelta, protocol.EventDone:
				committed = true
			}
			if len(prelude) >= maxPrelude {
				return fail(ReasonStream, 0, errors.New("too many events before first token"))
			}
			prelude = append(prelude, ev)
			ok = codec.Pending(&ev)
		}
	}

	// ---- commit point: first content/tool delta (or clean done) received ----
	if !timer.Stop() || timedOut.Load() { // the TTFT budget fired concurrently
		return fail(ReasonTTFT, 0, context.DeadlineExceeded)
	}
	permit.Success()
	s := &Stream{
		Upstream:     u.cfg.Name,
		Provider:     u.cfg.Provider,
		Model:        prelude[0].Model,
		FirstTokenAt: time.Now(),
		router:       r,
		permit:       permit,
		body:         resp.Body,
		scan:         scan,
		codec:        codec,
		cancel:       cancel,
		span:         span,
		prelude:      prelude,
		idleTimeout:  r.idle,
	}
	if s.Model == "" {
		s.Model = u.cfg.Model
	}
	s.idle = time.AfterFunc(s.idleTimeout, func() { s.idleFired.Store(true); cancel() })
	return s, att, nil
}

// Stream is a committed upstream stream. It is pinned to one upstream.
type Stream struct {
	Upstream  string
	Provider  string
	Model     string
	Failovers int
	// FirstDispatchAt is when the first upstream request was sent (for
	// proxy-overhead accounting); FirstTokenAt is when the first content
	// delta was received from the committing upstream.
	FirstDispatchAt time.Time
	FirstTokenAt    time.Time

	router  *Router
	permit  *Permit
	body    io.ReadCloser
	scan    *protocol.Scanner
	codec   protocol.Codec
	cancel  context.CancelFunc
	span    trace.Span
	prelude []protocol.CanonicalEvent

	idle        *time.Timer
	idleTimeout time.Duration
	idleFired   atomic.Bool

	tokens       atomic.Int64 // content/tool deltas seen (pre-coalescing)
	usagePrompt  atomic.Int64 // authoritative, 0 if the upstream never reported
	usageOutput  atomic.Int64
	lastTokenNs  atomic.Int64
	firstTokenNs int64 // unix ns of the first content delta (== FirstTokenAt)
	done         bool

	closeOnce sync.Once
}

// Usage returns the token counts for rate-limit reconciliation: prompt is 0
// unless the upstream reported it; output is the upstream's authoritative
// count when reported, else the number of content/tool deltas received.
func (s *Stream) Usage() (prompt, output int) {
	prompt = int(s.usagePrompt.Load())
	output = int(s.usageOutput.Load())
	if output == 0 {
		output = int(s.tokens.Load())
	}
	return prompt, output
}

// TokenWindow returns the number of output tokens seen and the span between
// the first and last one, for TPOT.
func (s *Stream) TokenWindow() (n int, span time.Duration) {
	n = int(s.tokens.Load())
	if n < 2 {
		return n, 0
	}
	return n, time.Duration(s.lastTokenNs.Load() - s.firstTokenNs)
}

// Close releases the upstream connection. It is idempotent and safe to call
// whether or not Producer ran.
func (s *Stream) Close() {
	s.closeOnce.Do(func() {
		s.cancel()
		s.idle.Stop()
		s.body.Close()
		s.scan.Close()
		s.span.End()
	})
}

// upstreamError is a post-commit failure reported by the upstream itself.
type upstreamError struct{ code, msg string }

func (e *upstreamError) Error() string { return "upstream error " + e.code + ": " + e.msg }

// Producer returns the buffer.Producer that pumps the rest of the stream.
// It never fails over: any error after commit ends the stream (buffer.Run
// then emits the SSE error frame).
func (s *Stream) Producer() buffer.Producer {
	return func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		// buffer.Run's ctx is cancelled on eviction / write timeout / client
		// disconnect; propagate that to the upstream request immediately.
		stop := context.AfterFunc(ctx, s.cancel)
		defer stop()
		defer s.Close()

		err := s.pump(ctx, push)
		switch {
		case err == nil:
			s.router.attemptMetric(s.Upstream, "completed")
		case ctx.Err() != nil:
			s.router.attemptMetric(s.Upstream, "client_aborted") // neutral for the breaker
			s.permit.Cancel()
		default:
			s.router.attemptMetric(s.Upstream, "stream_error")
			s.permit.LateFailure()
			if s.idleFired.Load() {
				err = fmt.Errorf("upstream idle for %s: %w", s.idleTimeout, err)
			}
		}
		return err
	}
}

func (s *Stream) emit(push func(*protocol.CanonicalEvent) error, ev *protocol.CanonicalEvent) error {
	switch ev.Kind {
	case protocol.EventContentDelta, protocol.EventToolCallDelta:
		now := time.Now().UnixNano()
		if s.tokens.Add(1) == 1 {
			s.firstTokenNs = now
		}
		s.lastTokenNs.Store(now)
	case protocol.EventUsage:
		if ev.PromptTokens > 0 {
			s.usagePrompt.Store(int64(ev.PromptTokens))
		}
		if ev.OutputTokens > 0 {
			s.usageOutput.Store(int64(ev.OutputTokens))
		}
	case protocol.EventError:
		return &upstreamError{ev.ErrCode, ev.ErrMessage}
	case protocol.EventDone:
		s.done = true
	}
	return push(ev)
}

func (s *Stream) pump(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
	for i := range s.prelude {
		if err := s.emit(push, &s.prelude[i]); err != nil {
			return err
		}
	}
	s.prelude = nil
	if s.done {
		return nil
	}
	var ev protocol.CanonicalEvent
	for {
		fr, err := s.scan.Next()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF // closed without a terminal event
			}
			return err
		}
		s.idle.Reset(s.idleTimeout)
		ok, derr := s.codec.Decode(fr, &ev)
		if derr != nil {
			if errors.Is(derr, protocol.ErrMalformedFrame) {
				continue
			}
			return derr
		}
		for ok {
			if err := s.emit(push, &ev); err != nil {
				return err
			}
			if s.done {
				return nil
			}
			ok = s.codec.Pending(&ev)
		}
	}
}
