package loadgen

import (
	"strings"
	"testing"
	"time"
)

func TestHistQuantiles(t *testing.T) {
	var h Hist
	for i := 1; i <= 1000; i++ {
		h.Observe(time.Duration(i) * time.Millisecond)
	}
	if h.Count() != 1000 {
		t.Fatalf("count=%d", h.Count())
	}
	for _, c := range []struct {
		q    float64
		want time.Duration
	}{{.5, 500 * time.Millisecond}, {.95, 950 * time.Millisecond}, {.99, 990 * time.Millisecond}} {
		got := h.Quantile(c.q)
		if got < c.want || got > c.want+c.want/10 { // upper bound within ~5% bucket error (+slack)
			t.Errorf("q%.2f = %v, want ~%v", c.q, got, c.want)
		}
	}
	if m := h.Mean(); m < 495*time.Millisecond || m > 506*time.Millisecond {
		t.Errorf("mean=%v", m)
	}
	var empty Hist
	if empty.Quantile(.5) != 0 || empty.Mean() != 0 {
		t.Error("empty histogram must report zero")
	}
}

func TestParseMetrics(t *testing.T) {
	in := `# HELP x
# TYPE go_goroutines gauge
go_goroutines 42
fluxgate_requests_total{code="200",outcome="completed"} 7
fluxgate_requests_total{code="429",outcome="rate limited"} 3
fluxgate_proxy_overhead_seconds_bucket{le="0.001"} 50
fluxgate_proxy_overhead_seconds_bucket{le="0.01"} 90
fluxgate_proxy_overhead_seconds_bucket{le="+Inf"} 100
`
	s, err := ParseMetrics(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if s.Sum("go_goroutines") != 42 || s.Sum("fluxgate_requests_total") != 10 {
		t.Fatalf("bad sums: %v", s)
	}
	if got := s.HistQuantile("fluxgate_proxy_overhead_seconds", .5); got != 0.001 {
		t.Errorf("p50=%v", got)
	}
	if got := s.HistQuantile("fluxgate_proxy_overhead_seconds", .9); got != 0.01 {
		t.Errorf("p90=%v", got)
	}
}

func TestConfigValidate(t *testing.T) {
	c := DefaultConfig()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.SlowPct = 25 // 70+25+10 != 100
	if c.Validate() == nil {
		t.Error("persona mix not summing to 100 must be rejected")
	}
	c = DefaultConfig()
	c.Concurrency = 0
	if c.Validate() == nil {
		t.Error("zero concurrency must be rejected")
	}
}

func TestReportMarkdownAndAssertions(t *testing.T) {
	r := &Report{Config: DefaultConfig(), TTFT: &Hist{}, TPOT: &Hist{}, Started: time.Now()}
	r.Stats[Fast] = PersonaSnapshot{Total: 10, Completed: 10}
	r.Pre.Goroutines, r.Post.Goroutines = 10, 12
	r.assert()
	if !r.Passed() {
		t.Fatalf("healthy report must pass: %+v", r.Asserts)
	}
	md := r.Markdown()
	for _, want := range []string{"Streams by persona", "TTFT", "Assertions", "Overall: PASS"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown missing %q", want)
		}
	}
	r.Post.ActiveStreams = 3
	r.Asserts = nil
	r.assert()
	if r.Passed() || !strings.Contains(r.Markdown(), "Overall: FAIL") {
		t.Error("leaked active stream must fail the report")
	}
}
