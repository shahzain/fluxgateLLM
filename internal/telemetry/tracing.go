package telemetry

import (
	"context"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
)

// TracerName is the instrumentation scope name.
const TracerName = "github.com/fluxgate-llm/fluxgate-llm"

// Span attribute keys.
const (
	AttrProvider      = attribute.Key("llm.provider")
	AttrModel         = attribute.Key("llm.model")
	AttrFailoverCount = attribute.Key("fluxgate.failover_count")
	AttrTTFTMs        = attribute.Key("fluxgate.ttft_ms")
	AttrOutcome       = attribute.Key("fluxgate.outcome")
	AttrUpstream      = attribute.Key("fluxgate.upstream")
)

var propagator = propagation.TraceContext{}

// Setup installs W3C trace-context propagation and, when an OTLP endpoint is
// configured, an OTLP/HTTP batch exporter. Without an endpoint the global
// tracer stays a no-op, but an inbound traceparent still reaches the upstream
// because no-op spans carry the extracted remote span context.
// The returned shutdown flushes the exporter and is always non-nil.
func Setup(ctx context.Context, cfg config.TelemetryConfig) (shutdown func(context.Context) error, err error) {
	otel.SetTextMapPropagator(propagator)
	shutdown = func(context.Context) error { return nil }
	if cfg.OTLPEndpoint == "" {
		return shutdown, nil
	}
	exp, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(cfg.OTLPEndpoint))
	if err != nil {
		return shutdown, err
	}
	name := cfg.ServiceName
	if name == "" {
		name = "fluxgate"
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(resource.NewSchemaless(semconv.ServiceName(name))),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// Tracer returns the gateway tracer from the current global provider.
func Tracer() trace.Tracer { return otel.Tracer(TracerName) }

// Extract returns ctx carrying the remote span context from h's traceparent.
func Extract(ctx context.Context, h http.Header) context.Context {
	return propagator.Extract(ctx, propagation.HeaderCarrier(h))
}

// Inject writes the span context of ctx into h as a W3C traceparent.
func Inject(ctx context.Context, h http.Header) {
	propagator.Inject(ctx, propagation.HeaderCarrier(h))
}
