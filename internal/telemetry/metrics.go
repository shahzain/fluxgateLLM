// Package telemetry exposes Prometheus metrics (on a dedicated registry) and
// OpenTelemetry tracing for the gateway.
package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/fluxgate-llm/fluxgate-llm/internal/buffer"
	"github.com/fluxgate-llm/fluxgate-llm/internal/ratelimit"
)

// BreakerView is a scrape-time view of one upstream's circuit breaker.
type BreakerView struct {
	Upstream string
	State    float64 // 0 closed, 1 half-open, 2 open
}

// Metrics holds every gateway instrument. It owns its own registry so tests
// can run in parallel without touching the global default registry.
type Metrics struct {
	Registry *prometheus.Registry

	TTFT             *prometheus.HistogramVec // {upstream}
	TPOT             *prometheus.HistogramVec // {upstream}
	ProxyOverhead    prometheus.Histogram
	ActiveStreams    prometheus.Gauge
	Requests         *prometheus.CounterVec // {code,outcome}
	UpstreamAttempts *prometheus.CounterVec // {upstream,result}
	Failovers        *prometheus.CounterVec // {from,to,reason}
}

// TTFTBuckets and TPOTBuckets are LLM-specific histogram buckets (seconds).
var (
	TTFTBuckets = []float64{.05, .1, .2, .35, .5, .75, 1, 1.5, 2, 3, 5, 10, 20}
	TPOTBuckets = []float64{.002, .005, .01, .02, .035, .05, .075, .1, .2, .5, 1}
)

// NewMetrics builds the registry. limiter and breakers may be nil. breakers
// is invoked at scrape time only.
func NewMetrics(limiter ratelimit.Limiter, breakers func() []BreakerView) *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		TTFT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "fluxgate_ttft_seconds", Help: "Time from request arrival to first content token received from the upstream.",
			Buckets: TTFTBuckets,
		}, []string{"upstream"}),
		TPOT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "fluxgate_tpot_seconds", Help: "Mean time per output token (inter-token latency) of a stream.",
			Buckets: TPOTBuckets,
		}, []string{"upstream"}),
		ProxyOverhead: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "fluxgate_proxy_overhead_seconds", Help: "Gateway-added latency from request arrival until the upstream request is dispatched.",
			Buckets: []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1},
		}),
		ActiveStreams: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "fluxgate_active_streams", Help: "Streams currently being pumped to clients.",
		}),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fluxgate_requests_total", Help: "Requests by HTTP status code and stream outcome.",
		}, []string{"code", "outcome"}),
		UpstreamAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fluxgate_upstream_attempts_total", Help: "Upstream attempts by result.",
		}, []string{"upstream", "result"}),
		Failovers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "fluxgate_failover_total", Help: "Pre-first-token failovers.",
		}, []string{"from", "to", "reason"}),
	}
	reg.MustRegister(m.TTFT, m.TPOT, m.ProxyOverhead, m.ActiveStreams, m.Requests, m.UpstreamAttempts, m.Failovers)
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	reg.MustRegister(bufferCollector{}, newBreakerCollector(breakers))
	if limiter != nil {
		reg.MustRegister(newLimiterCollector(limiter))
	}
	return m
}

// ---- buffer.Counters (process-global atomics) -------------------------------

type bufferCollector struct{}

var (
	descCoalesced = prometheus.NewDesc("fluxgate_coalesced_tokens_total", "Token deltas merged into an existing ring slot under backpressure.", nil, nil)
	descEvicted   = prometheus.NewDesc("fluxgate_slow_consumer_evictions_total", "Streams evicted because the client stalled past MaxClientStall.", nil, nil)
	descWriteTO   = prometheus.NewDesc("fluxgate_write_timeouts_total", "Streams ended by a write/flush deadline.", nil, nil)
	descRings     = prometheus.NewDesc("fluxgate_ring_buffers_in_use", "Ring buffers currently checked out of the pool.", nil, nil)
	descRingBytes = prometheus.NewDesc("fluxgate_ring_buffer_pool_bytes", "Worst-case bytes (slot array + MaxBufferedBytes) bound by checked-out ring buffers.", nil, nil)
)

func (bufferCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- descCoalesced
	ch <- descEvicted
	ch <- descWriteTO
	ch <- descRings
	ch <- descRingBytes
}

func (bufferCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(descCoalesced, prometheus.CounterValue, float64(buffer.Counters.Coalesced.Load()))
	ch <- prometheus.MustNewConstMetric(descEvicted, prometheus.CounterValue, float64(buffer.Counters.SlowEvicted.Load()))
	ch <- prometheus.MustNewConstMetric(descWriteTO, prometheus.CounterValue, float64(buffer.Counters.WriteTimeouts.Load()))
	ch <- prometheus.MustNewConstMetric(descRings, prometheus.GaugeValue, float64(buffer.Counters.RingsInUse.Load()))
	ch <- prometheus.MustNewConstMetric(descRingBytes, prometheus.GaugeValue, float64(buffer.Counters.RingBytesBound.Load()))
}

// ---- circuit breakers ------------------------------------------------------

type breakerCollector struct {
	fn   func() []BreakerView
	desc *prometheus.Desc
}

func newBreakerCollector(fn func() []BreakerView) *breakerCollector {
	return &breakerCollector{
		fn:   fn,
		desc: prometheus.NewDesc("fluxgate_circuit_breaker_state", "Breaker state per upstream: 0 closed, 1 half-open, 2 open.", []string{"upstream"}, nil),
	}
}

func (c *breakerCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *breakerCollector) Collect(ch chan<- prometheus.Metric) {
	if c.fn == nil {
		return
	}
	for _, v := range c.fn() {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, v.State, v.Upstream)
	}
}

// ---- rate limiter ----------------------------------------------------------

type limiterCollector struct {
	l                              ratelimit.Limiter
	reserved, refunded, overdrafts *prometheus.Desc
	rejected                       *prometheus.Desc
}

func newLimiterCollector(l ratelimit.Limiter) *limiterCollector {
	return &limiterCollector{
		l:          l,
		reserved:   prometheus.NewDesc("fluxgate_tokens_reserved_total", "Tokens reserved by admitted requests.", nil, nil),
		refunded:   prometheus.NewDesc("fluxgate_tokens_refunded_total", "Reserved tokens returned to TPM buckets after stream completion.", nil, nil),
		overdrafts: prometheus.NewDesc("fluxgate_tokens_overdrafted_total", "Tokens debited beyond the reservation.", nil, nil),
		rejected:   prometheus.NewDesc("fluxgate_ratelimit_rejected_total", "Requests rejected by the rate limiter.", []string{"reason"}, nil),
	}
}

func (c *limiterCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.reserved
	ch <- c.refunded
	ch <- c.overdrafts
	ch <- c.rejected
}

func (c *limiterCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.l.Stats() // one snapshot per scrape
	ch <- prometheus.MustNewConstMetric(c.reserved, prometheus.CounterValue, float64(s.Reserved))
	ch <- prometheus.MustNewConstMetric(c.refunded, prometheus.CounterValue, float64(s.Refunded))
	ch <- prometheus.MustNewConstMetric(c.overdrafts, prometheus.CounterValue, float64(s.Overdrafted))
	ch <- prometheus.MustNewConstMetric(c.rejected, prometheus.CounterValue, float64(s.RejectedRPM), "rpm")
	ch <- prometheus.MustNewConstMetric(c.rejected, prometheus.CounterValue, float64(s.RejectedTPM), "tpm")
	ch <- prometheus.MustNewConstMetric(c.rejected, prometheus.CounterValue, float64(s.RejectedUnknown), "unknown_tenant")
	ch <- prometheus.MustNewConstMetric(c.rejected, prometheus.CounterValue, float64(s.RejectedCap), "tenant_cap")
}
