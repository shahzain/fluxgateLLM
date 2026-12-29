package router

import (
	"sync"
	"testing"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func testBreakerCfg() config.BreakerConfig {
	return config.BreakerConfig{
		Window: 10 * time.Second, Buckets: 10, MinSamples: 10,
		FailureThreshold: 0.40, ConsecutiveFailures: 5,
		OpenCooldown: 15 * time.Second, HalfOpenMaxProbes: 2,
	}
}

func do(t *testing.T, b *Breaker, ok bool) {
	t.Helper()
	p, allowed := b.Allow()
	if !allowed {
		t.Fatalf("Allow rejected in state %s", b.State())
	}
	if ok {
		p.Success()
	} else {
		p.Failure()
	}
}

func TestBreakerConsecutiveFailuresTrip(t *testing.T) {
	clk := newClock()
	b := NewBreaker(testBreakerCfg(), clk.Now)
	for i := 0; i < 4; i++ {
		do(t, b, false)
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %s after 4 failures", b.State())
	}
	do(t, b, false)
	if b.State() != StateOpen {
		t.Fatalf("state = %s after 5 failures", b.State())
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("Allow must reject while Open")
	}
}

func TestBreakerSuccessResetsConsecutive(t *testing.T) {
	b := NewBreaker(testBreakerCfg(), newClock().Now)
	for i := 0; i < 4; i++ {
		do(t, b, false)
	}
	do(t, b, true)
	for i := 0; i < 4; i++ {
		do(t, b, false)
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %s", b.State())
	}
}

func TestBreakerFailureRateTripRespectsMinSamples(t *testing.T) {
	cfg := testBreakerCfg()
	cfg.ConsecutiveFailures = 1000
	b := NewBreaker(cfg, newClock().Now)
	for i := 0; i < 9; i++ {
		do(t, b, false)
	}
	if b.State() != StateClosed {
		t.Fatalf("tripped below MinSamples: %s", b.State())
	}
	do(t, b, true) // 10th sample: 9/10 failures >= 0.40 and total >= MinSamples
	if b.State() != StateOpen {
		t.Fatalf("state = %s, want open at MinSamples with high failure rate", b.State())
	}
}

func TestBreakerRateBelowThresholdStaysClosed(t *testing.T) {
	cfg := testBreakerCfg()
	cfg.ConsecutiveFailures = 1000
	b := NewBreaker(cfg, newClock().Now)
	for i := 0; i < 20; i++ {
		do(t, b, i%5 != 0) // 20% failures
	}
	if b.State() != StateClosed {
		t.Fatalf("state = %s", b.State())
	}
}

func TestBreakerWindowExpiresOldSamples(t *testing.T) {
	cfg := testBreakerCfg()
	cfg.ConsecutiveFailures = 1000
	clk := newClock()
	b := NewBreaker(cfg, clk.Now)
	for i := 0; i < 9; i++ {
		do(t, b, false)
	}
	clk.Advance(11 * time.Second) // whole window rolls over
	do(t, b, false)               // total in window is now 1, not 10
	if b.State() != StateClosed {
		t.Fatalf("old failures leaked into the window: %s", b.State())
	}

	// Partial roll: failures, +5s, more samples; all still inside the window.
	b2 := NewBreaker(cfg, clk.Now)
	for i := 0; i < 8; i++ {
		do(t, b2, false)
	}
	clk.Advance(5 * time.Second)
	do(t, b2, true)
	do(t, b2, false) // 10 samples, 9 failures
	if b2.State() != StateOpen {
		t.Fatalf("state = %s, want open (samples still inside window)", b2.State())
	}
}

func TestBreakerHalfOpenLifecycle(t *testing.T) {
	clk := newClock()
	b := NewBreaker(testBreakerCfg(), clk.Now)
	for i := 0; i < 5; i++ {
		do(t, b, false)
	}
	clk.Advance(14 * time.Second)
	if _, ok := b.Allow(); ok {
		t.Fatal("allowed before cooldown elapsed")
	}
	clk.Advance(2 * time.Second)
	p1, ok := b.Allow()
	if !ok || b.State() != StateHalfOpen {
		t.Fatalf("expected half-open probe, ok=%v state=%s", ok, b.State())
	}
	p2, ok := b.Allow()
	if !ok {
		t.Fatal("second probe must be allowed (HalfOpenMaxProbes=2)")
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("third probe must be rejected")
	}
	p1.Success()
	if b.State() != StateClosed {
		t.Fatalf("probe success must close: %s", b.State())
	}
	p2.Failure() // stale (issued before the transition): ignored
	if b.State() != StateClosed {
		t.Fatalf("stale permit changed state: %s", b.State())
	}
	for i := 0; i < 4; i++ { // fresh window: needs 5 consecutive again
		do(t, b, false)
	}
	if b.State() != StateClosed {
		t.Fatal("window was not cleared on close")
	}
}

func TestBreakerProbeFailureReopensImmediately(t *testing.T) {
	clk := newClock()
	b := NewBreaker(testBreakerCfg(), clk.Now)
	for i := 0; i < 5; i++ {
		do(t, b, false)
	}
	clk.Advance(16 * time.Second)
	p, _ := b.Allow()
	p.Failure()
	if b.State() != StateOpen {
		t.Fatalf("state = %s", b.State())
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("must wait a fresh cooldown")
	}
	clk.Advance(16 * time.Second)
	if _, ok := b.Allow(); !ok {
		t.Fatal("must probe again after the new cooldown")
	}
}

func TestBreakerCancelFreesProbeSlot(t *testing.T) {
	cfg := testBreakerCfg()
	cfg.HalfOpenMaxProbes = 1
	clk := newClock()
	b := NewBreaker(cfg, clk.Now)
	for i := 0; i < 5; i++ {
		do(t, b, false)
	}
	clk.Advance(16 * time.Second)
	p, ok := b.Allow()
	if !ok {
		t.Fatal("no probe")
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("probe limit not enforced")
	}
	p.Cancel()
	p.Cancel() // idempotent
	if _, ok := b.Allow(); !ok {
		t.Fatal("Cancel must free the probe slot")
	}
	if b.State() != StateHalfOpen {
		t.Fatalf("Cancel must not change state: %s", b.State())
	}
}

func TestBreakerStaleClosedPermitIgnoredAfterOpen(t *testing.T) {
	b := NewBreaker(testBreakerCfg(), newClock().Now)
	slow, _ := b.Allow()
	for i := 0; i < 5; i++ {
		do(t, b, false)
	}
	slow.Success() // would reset consec if applied
	if b.State() != StateOpen {
		t.Fatalf("state = %s", b.State())
	}
}

func TestBreakerLateFailureCountsWhileClosedOnly(t *testing.T) {
	cfg := testBreakerCfg()
	cfg.ConsecutiveFailures = 1000
	cfg.MinSamples = 4
	b := NewBreaker(cfg, newClock().Now)
	for i := 0; i < 3; i++ {
		p, _ := b.Allow()
		p.Success()
		p.LateFailure()
		p.LateFailure() // once only
	}
	if b.State() != StateOpen {
		t.Fatalf("late failures should trip: %s", b.State())
	}
}

func TestBreakerConcurrentRace(t *testing.T) {
	clk := newClock()
	b := NewBreaker(testBreakerCfg(), clk.Now)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				if p, ok := b.Allow(); ok {
					switch (i + g) % 4 {
					case 0:
						p.Failure()
					case 1:
						p.Cancel()
					default:
						p.Success()
						if i%7 == 0 {
							p.LateFailure()
						}
					}
				}
				_ = b.State()
				if i%500 == 0 {
					clk.Advance(3 * time.Second)
				}
			}
		}(g)
	}
	wg.Wait()
}
