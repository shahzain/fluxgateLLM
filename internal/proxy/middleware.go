// Package proxy is the public ingress: auth/tenant extraction, rate limiting,
// failover routing and backpressured SSE streaming to the client.
package proxy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
)

// RequestIDHeader carries the request correlation ID.
const RequestIDHeader = "X-Request-Id"

// reqInfo is filled by the handler and read by the access-log middleware.
type reqInfo struct {
	ID        string
	Upstream  string
	Outcome   string
	Failovers int
	TTFT      time.Duration
}

type ctxKey struct{}

func infoFrom(ctx context.Context) *reqInfo {
	if v, ok := ctx.Value(ctxKey{}).(*reqInfo); ok {
		return v
	}
	return &reqInfo{} // handler invoked without the middleware chain
}

// statusRecorder captures the status for logging while staying transparent to
// http.ResponseController: Unwrap exposes the real writer so SetWriteDeadline
// and Flush (used by buffer.Run) reach the underlying connection.
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  atomic.Bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.wrote.CompareAndSwap(false, true) {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.wrote.CompareAndSwap(false, true) {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// Unwrap lets http.NewResponseController reach the real ResponseWriter.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func validRequestID(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.'
		if !ok {
			return false
		}
	}
	return true
}

// Chain wraps h with, outermost first: request ID, panic recovery, tracing
// and access logging.
func Chain(h http.Handler, log *slog.Logger, m *telemetry.Metrics) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	return requestID(recoverer(tracing(accessLog(h, log), m), log, m))
}

func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(RequestIDHeader)
		if !validRequestID(id) {
			id = newRequestID()
		}
		w.Header().Set(RequestIDHeader, id)
		info := &reqInfo{ID: id}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, info)))
	})
}

func recoverer(next http.Handler, log *slog.Logger, m *telemetry.Metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler {
				panic(v) // intentional connection abort: let net/http handle it
			}
			log.Error("panic in handler", "request_id", infoFrom(r.Context()).ID, "panic", v, "stack", string(debug.Stack()))
			if m != nil {
				m.Requests.WithLabelValues("500", "panic").Inc()
			}
			if !rec.wrote.Load() {
				writeError(rec, http.StatusInternalServerError, "internal_error", "internal server error")
			}
		}()
		next.ServeHTTP(rec, r)
	})
}

func tracing(next http.Handler, _ *telemetry.Metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := telemetry.Extract(r.Context(), r.Header)
		ctx, span := telemetry.Tracer().Start(ctx, "fluxgate.chat", trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		next.ServeHTTP(w, r.WithContext(ctx))
		if info := infoFrom(ctx); info.Outcome != "" && info.Outcome != "completed" {
			span.SetAttributes(telemetry.AttrOutcome.String(info.Outcome))
			if info.Outcome == "upstream_error" || info.Outcome == "upstream_unavailable" {
				span.SetStatus(codes.Error, info.Outcome)
			}
		}
	})
}

func accessLog(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		info := infoFrom(r.Context())
		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		log.LogAttrs(r.Context(), slog.LevelInfo, "request",
			slog.String("request_id", info.ID),
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", status),
			slog.String("outcome", info.Outcome),
			slog.String("upstream", info.Upstream),
			slog.Int("failovers", info.Failovers),
			slog.Duration("ttft", info.TTFT),
			slog.Duration("duration", time.Since(start)),
		)
	})
}
