package telemetry

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/ratelimit"
)

func newLimiter(t *testing.T) *ratelimit.Sharded {
	t.Helper()
	c := config.Default()
	l, err := ratelimit.NewSharded(ratelimit.ShardedConfig{Tiers: c.Tiers, Tenants: map[string]string{"acme": "pro"}})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestMetricsExposeAllSeriesOnDedicatedRegistry(t *testing.T) {
	l := newLimiter(t)
	m := NewMetrics(l, func() []BreakerView { return []BreakerView{{Upstream: "primary", State: 2}} })
	m2 := NewMetrics(l, nil) // a second registry must not collide (no global state)
	_ = m2

	m.TTFT.WithLabelValues("primary").Observe(0.2)
	m.TPOT.WithLabelValues("primary").Observe(0.01)
	m.ProxyOverhead.Observe(0.0005)
	m.ActiveStreams.Inc()
	m.Requests.WithLabelValues("200", "completed").Inc()
	m.Failovers.WithLabelValues("primary", "secondary", "status_5xx").Inc()
	lease, _, ok := l.Acquire("acme", 10, 100)
	if !ok {
		t.Fatal("acquire failed")
	}
	lease.Commit(0, 20) // refunds 80

	n, err := testutil.GatherAndCount(m.Registry,
		"fluxgate_ttft_seconds", "fluxgate_tpot_seconds", "fluxgate_proxy_overhead_seconds",
		"fluxgate_active_streams", "fluxgate_requests_total", "fluxgate_failover_total",
		"fluxgate_circuit_breaker_state", "fluxgate_coalesced_tokens_total",
		"fluxgate_slow_consumer_evictions_total", "fluxgate_write_timeouts_total",
		"fluxgate_ring_buffers_in_use", "fluxgate_ring_buffer_pool_bytes", "fluxgate_tokens_reserved_total",
		"fluxgate_tokens_refunded_total", "fluxgate_tokens_overdrafted_total",
		"fluxgate_ratelimit_rejected_total")
	if err != nil {
		t.Fatal(err)
	}
	if n < 15 {
		t.Fatalf("only %d series gathered", n)
	}
	want := `
# HELP fluxgate_circuit_breaker_state Breaker state per upstream: 0 closed, 1 half-open, 2 open.
# TYPE fluxgate_circuit_breaker_state gauge
fluxgate_circuit_breaker_state{upstream="primary"} 2
`
	if err := testutil.GatherAndCompare(m.Registry, strings.NewReader(want), "fluxgate_circuit_breaker_state"); err != nil {
		t.Fatal(err)
	}
	wantRef := `
# HELP fluxgate_tokens_refunded_total Reserved tokens returned to TPM buckets after stream completion.
# TYPE fluxgate_tokens_refunded_total counter
fluxgate_tokens_refunded_total 80
`
	if err := testutil.GatherAndCompare(m.Registry, strings.NewReader(wantRef), "fluxgate_tokens_refunded_total"); err != nil {
		t.Fatal(err)
	}
}

func TestTraceparentPropagatesWithoutExporter(t *testing.T) {
	shutdown, err := Setup(context.Background(), config.TelemetryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer shutdown(context.Background())

	in := http.Header{}
	const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	in.Set("traceparent", tp)
	ctx := Extract(context.Background(), in)
	ctx, span := Tracer().Start(ctx, "test")
	defer span.End()

	out := http.Header{}
	Inject(ctx, out)
	got := out.Get("traceparent")
	if !strings.HasPrefix(got, "00-4bf92f3577b34da6a3ce929d0e0e4736-") {
		t.Fatalf("trace id not propagated: %q", got)
	}
}
