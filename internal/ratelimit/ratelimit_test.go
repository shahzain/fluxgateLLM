package ratelimit

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} }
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

// newTest builds a limiter with tenants "a".."j" on tier "t".
func newTest(t testing.TB, tier config.TierConfig, mut func(*ShardedConfig)) (*Sharded, *fakeClock) {
	t.Helper()
	clk := newClock()
	cfg := ShardedConfig{
		Tiers:   map[string]config.TierConfig{"t": tier},
		Tenants: map[string]string{},
		Now:     clk.Now,
	}
	for c := 'a'; c <= 'j'; c++ {
		cfg.Tenants[string(c)] = "t"
	}
	if mut != nil {
		mut(&cfg)
	}
	s, err := NewSharded(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s, clk
}

// micro-balance of tenant's TPM bucket (after refill at the current clock).
func tpmMicro(s *Sharded, tenant string) int64 {
	now := s.now().UnixNano()
	sh := s.shardFor(tenant)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	ts := sh.m[tenant]
	if ts == nil {
		return -1
	}
	ts.tpm.refill(now)
	return ts.tpm.bal
}

func tokens(s *Sharded, tenant string) int64 { return tpmMicro(s, tenant) / micro }

var (
	slowTier = config.TierConfig{RPM: 60, BurstRPM: 10, TPM: 600000, BurstTPM: 1000000}     // RPM-bound
	tpmTier  = config.TierConfig{RPM: 600000, BurstRPM: 100000, TPM: 6000, BurstTPM: 10000} // TPM-bound, 100 tok/s
)

func TestRPMExhaustionAndRetryAfter(t *testing.T) {
	s, clk := newTest(t, slowTier, nil)
	for i := 0; i < 10; i++ {
		l, h, ok := s.Acquire("a", 5, 5)
		if !ok {
			t.Fatalf("request %d rejected: %+v", i, h)
		}
		if h.RemainingRequests != 9-i || h.LimitRequests != 10 {
			t.Fatalf("headers %+v at %d", h, i)
		}
		l.Commit(0, 5)
	}
	l, h, ok := s.Acquire("a", 5, 5)
	if ok || l != nil {
		t.Fatal("11th request must be rejected")
	}
	if h.Reason != RejectRPM || h.RetryAfter != time.Second || h.RemainingRequests != 0 {
		t.Fatalf("headers %+v", h)
	}
	clk.Advance(h.RetryAfter - time.Nanosecond)
	if _, _, ok := s.Acquire("a", 5, 5); ok {
		t.Fatal("admitted 1ns early")
	}
	clk.Advance(time.Nanosecond)
	if _, _, ok := s.Acquire("a", 5, 5); !ok {
		t.Fatal("rejected after RetryAfter")
	}
	if st := s.Stats(); st.RejectedRPM != 2 {
		t.Fatalf("RejectedRPM=%d", st.RejectedRPM)
	}
}

func TestTPMExhaustionAllOrNothing(t *testing.T) {
	s, clk := newTest(t, tpmTier, nil)
	l, h, ok := s.Acquire("a", 100, 5900) // cost 6000 of 10000
	if !ok || h.RemainingTokens != 4000 || h.RemainingRequests != 99999 {
		t.Fatalf("ok=%v %+v", ok, h)
	}
	_, h, ok = s.Acquire("a", 100, 5900)
	if ok || h.Reason != RejectTPM {
		t.Fatalf("ok=%v %+v", ok, h)
	}
	// deficit 2000 tokens at 100 tok/s = 20s
	if h.RetryAfter != 20*time.Second {
		t.Fatalf("RetryAfter=%v", h.RetryAfter)
	}
	// The rejected attempt must not have consumed an RPM slot or tokens.
	snap, _ := s.Snapshot("a")
	if snap.RemainingRequests != 99999 || snap.RemainingTokens != 4000 {
		t.Fatalf("rejection leaked: %+v", snap)
	}
	if snap.ResetTokens != 60*time.Second { // 6000 tokens missing at 100/s
		t.Fatalf("ResetTokens=%v", snap.ResetTokens)
	}
	clk.Advance(20 * time.Second)
	if _, _, ok := s.Acquire("a", 100, 5900); !ok {
		t.Fatal("rejected after RetryAfter")
	}
	l.Commit(0, 0)
}

func TestOversizeNeverAdmittable(t *testing.T) {
	s, _ := newTest(t, tpmTier, nil)
	_, h, ok := s.Acquire("a", 10000, 1)
	if ok || h.Reason != RejectOversize || h.RetryAfter < time.Millisecond {
		t.Fatalf("ok=%v %+v", ok, h)
	}
}

func TestRefundUnusedOutput(t *testing.T) {
	s, _ := newTest(t, tpmTier, nil)
	l, _, ok := s.Acquire("a", 100, 900) // reserve 1000
	if !ok || tokens(s, "a") != 9000 {
		t.Fatal("reserve")
	}
	l.Commit(0, 50) // actual 150 -> refund 850
	if got := tokens(s, "a"); got != 9850 {
		t.Fatalf("balance %d, want 9850", got)
	}
	st := s.Stats()
	if st.Reserved != 1000 || st.Refunded != 850 || st.Overdrafted != 0 {
		t.Fatalf("%+v", st)
	}
}

func TestAuthoritativePromptOverridesEstimate(t *testing.T) {
	s, _ := newTest(t, tpmTier, nil)
	l, _, _ := s.Acquire("a", 100, 512) // reserved 612
	l.Commit(500, 0)                    // actual 500 -> refund 112
	if got := tokens(s, "a"); got != 10000-500 {
		t.Fatalf("balance %d", got)
	}
}

func TestRefundCappedAtBurst(t *testing.T) {
	s, clk := newTest(t, tpmTier, nil)
	l, _, _ := s.Acquire("a", 100, 900)
	clk.Advance(time.Hour) // bucket refills to full while the stream runs
	l.Commit(0, 0)         // surplus 900 has nowhere to go
	if got := tokens(s, "a"); got != 10000 {
		t.Fatalf("balance %d", got)
	}
	if st := s.Stats(); st.Refunded != 0 {
		t.Fatalf("Refunded=%d, clipped refund must not be counted", st.Refunded)
	}
}

func TestOverdraftDebitAndFloor(t *testing.T) {
	s, _ := newTest(t, tpmTier, nil)
	l, _, _ := s.Acquire("a", 100, 512) // reserved 612
	l.Commit(0, 3000)                   // actual 3100 -> debit 2488
	if got := tokens(s, "a"); got != 10000-3100 {
		t.Fatalf("balance %d", got)
	}
	l, _, _ = s.Acquire("a", 1, 1)
	l.Commit(0, 1_000_000) // far past the floor
	if got := tokens(s, "a"); got != -10000 {
		t.Fatalf("balance %d, want floor -10000", got)
	}
	// Overdrawn tenant is throttled, with an accurate wait (needs 10000+2 tokens).
	_, h, ok := s.Acquire("a", 1, 1)
	if ok || h.Reason != RejectTPM {
		t.Fatalf("ok=%v %+v", ok, h)
	}
	if want := time.Duration(10002) * 10 * time.Millisecond; h.RetryAfter != want {
		t.Fatalf("RetryAfter=%v want %v", h.RetryAfter, want)
	}
	if h.RemainingTokens != 0 {
		t.Fatalf("negative balance must report 0 remaining: %+v", h)
	}
}

func TestCommitIdempotent(t *testing.T) {
	s, _ := newTest(t, tpmTier, nil)
	l, _, _ := s.Acquire("a", 100, 900)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); l.Commit(0, 50) }()
	}
	wg.Wait()
	l.Commit(0, 0)
	var nilLease *Lease
	nilLease.Commit(1, 1) // must not panic
	if got := tokens(s, "a"); got != 9850 {
		t.Fatalf("balance %d", got)
	}
	if st := s.Stats(); st.Refunded != 850 {
		t.Fatalf("%+v", st)
	}
	sh := s.shardFor("a")
	if sh.m["a"].inflight != 0 {
		t.Fatal("inflight not released exactly once")
	}
}

func TestLazyRefillLongGapNoOverflow(t *testing.T) {
	s, clk := newTest(t, tpmTier, nil)
	l, _, _ := s.Acquire("a", 100, 9000)
	l.Commit(0, 9000)
	clk.Advance(100 * 365 * 24 * time.Hour)
	if got := tokens(s, "a"); got != 10000 {
		t.Fatalf("balance %d", got)
	}
}

func TestFractionalRefillCarry(t *testing.T) {
	s, clk := newTest(t, tpmTier, nil) // 100 tokens/s
	l, _, _ := s.Acquire("a", 0, 10000)
	l.Commit(0, 10000)
	// 1000 steps of 1ms = 1s total; no remainder may be lost to truncation.
	for i := 0; i < 1000; i++ {
		clk.Advance(time.Millisecond)
		tpmMicro(s, "a")
	}
	if got := tpmMicro(s, "a"); got != 100*micro {
		t.Fatalf("balance %d µ, want %d", got, 100*micro)
	}
}

func TestUnknownTenantAllocatesNothing(t *testing.T) {
	s, _ := newTest(t, tpmTier, nil)
	for i := 0; i < 300_000; i++ {
		if _, h, ok := s.Acquire("bad-key-"+fmt.Sprint(i), 1, 1); ok || h.Reason != RejectUnknownTenant {
			t.Fatal("unknown tenant admitted")
		}
	}
	if n := s.ActiveTenants(); n != 0 {
		t.Fatalf("%d tenant states created for unknown keys", n)
	}
	if st := s.Stats(); st.RejectedUnknown != 300_000 {
		t.Fatalf("%+v", st)
	}
}

// twoInShard returns two tenant names sharing a shard.
func tenantsInSameShard(t testing.TB, n int) []string {
	t.Helper()
	byShard := map[uint64][]string{}
	for i := 0; i < 10000; i++ {
		name := fmt.Sprintf("tenant-%d", i)
		k := fnv1a64(name) & (numShards - 1)
		byShard[k] = append(byShard[k], name)
		if len(byShard[k]) == n {
			return byShard[k]
		}
	}
	t.Fatal("no colliding tenants")
	return nil
}

func evictionLimiter(t testing.TB, names []string, mut func(*ShardedConfig)) (*Sharded, *fakeClock) {
	return newTest(t, tpmTier, func(c *ShardedConfig) {
		c.Tenants = map[string]string{}
		for _, n := range names {
			c.Tenants[n] = "t"
		}
		c.IdleTTL = time.Minute
		if mut != nil {
			mut(c)
		}
	})
}

func TestIdleEvictionIsLossless(t *testing.T) {
	n := tenantsInSameShard(t, 2)
	s, clk := evictionLimiter(t, n, nil)
	l, _, _ := s.Acquire(n[0], 10, 10)
	l.Commit(0, 10)
	clk.Advance(2 * time.Minute) // idle past TTL and refilled
	l2, _, ok := s.Acquire(n[1], 10, 10)
	if !ok {
		t.Fatal("acquire")
	}
	l2.Commit(0, 10)
	if tpmMicro(s, n[0]) != -1 {
		t.Fatal("idle tenant not evicted")
	}
	if s.Stats().EvictedTenants != 1 {
		t.Fatalf("%+v", s.Stats())
	}
	h, _ := s.Snapshot(n[0])
	if h.RemainingTokens != 10000 {
		t.Fatalf("evicted tenant not full: %+v", h)
	}
}

func TestEvictionSparesInflightAndOverdrawn(t *testing.T) {
	n := tenantsInSameShard(t, 3)
	s, clk := evictionLimiter(t, n, nil)
	held, _, _ := s.Acquire(n[0], 10, 10) // stays in flight
	over, _, _ := s.Acquire(n[1], 10, 10)
	over.Commit(0, 100000) // overdrawn to the floor: needs 200s to refill
	clk.Advance(2 * time.Minute)
	l, _, ok := s.Acquire(n[2], 1, 1)
	if !ok {
		t.Fatal("acquire")
	}
	l.Commit(0, 1)
	if tpmMicro(s, n[0]) == -1 {
		t.Fatal("tenant with in-flight lease was evicted")
	}
	if tpmMicro(s, n[1]) == -1 {
		t.Fatal("overdrawn tenant was evicted before refilling")
	}
	held.Commit(0, 10)
}

func TestHardTenantCap(t *testing.T) {
	n := tenantsInSameShard(t, 3)
	s, _ := evictionLimiter(t, n, func(c *ShardedConfig) { c.MaxTenantsPerShard = 2 })
	a, _, _ := s.Acquire(n[0], 1, 1)
	b, _, _ := s.Acquire(n[1], 1, 1)
	_, h, ok := s.Acquire(n[2], 1, 1) // both live tenants are in flight: not evictable
	if ok || h.Reason != RejectTenantCap {
		t.Fatalf("ok=%v %+v", ok, h)
	}
	a.Commit(0, 1)
	b.Commit(0, 1)
	if st := s.Stats(); st.RejectedCap != 1 {
		t.Fatalf("%+v", st)
	}
}

func TestShardLayoutAndDistribution(t *testing.T) {
	if sz := unsafe.Sizeof(shard{}); sz%64 != 0 {
		t.Fatalf("shard size %d not a multiple of 64", sz)
	}
	var counts [numShards]int
	for i := 0; i < 64000; i++ {
		counts[fnv1a64(fmt.Sprintf("tenant-%d", i))&(numShards-1)]++
	}
	for i, c := range counts {
		if c < 700 || c > 1300 { // expected 1000
			t.Fatalf("shard %d has %d tenants", i, c)
		}
	}
}

func TestNewShardedValidation(t *testing.T) {
	if _, err := NewSharded(ShardedConfig{
		Tiers: map[string]config.TierConfig{"t": tpmTier}, Tenants: map[string]string{"x": "nope"},
	}); err == nil {
		t.Fatal("unknown tier accepted")
	}
	bad := tpmTier
	bad.BurstTPM = maxBurstTokens + 1
	if _, err := NewSharded(ShardedConfig{
		Tiers: map[string]config.TierConfig{"t": bad}, Tenants: map[string]string{"x": "t"},
	}); err == nil {
		t.Fatal("overflow-prone burst accepted")
	}
}

// ---- estimator ----

func TestEstimator(t *testing.T) {
	mk := func(msgs ...string) *protocol.ChatRequest {
		r := &protocol.ChatRequest{}
		for _, m := range msgs {
			r.Messages = append(r.Messages, protocol.Message{Role: "user", Content: m})
		}
		return r
	}
	cases := []struct {
		name string
		req  *protocol.ChatRequest
		want int
	}{
		{"empty", mk(), 0},
		{"ascii", mk("hello world"), (11+3)/4 + 4},
		{"non-ascii", mk("héllo"), (4+3)/4 + 2 + 4},
		{"cjk", mk("你好"), 0 + 4 + 4},
		{"two messages", mk("abcd", "efgh"), (8+3)/4 + 8},
	}
	for _, c := range cases {
		if got := EstimatePromptTokens(c.req); got != c.want {
			t.Errorf("%s: got %d want %d", c.name, got, c.want)
		}
	}
	r := mk("hello world")
	r.Tools = []protocol.Tool{{Name: "get", Description: "d", Parameters: []byte(`{}`)}}
	if got, want := EstimatePromptTokens(r), (17+3)/4+4; got != want {
		t.Errorf("tools: got %d want %d", got, want)
	}
}

func TestReserveOutput(t *testing.T) {
	for in, want := range map[int]int{-5: 512, 0: 512, 1: 1, 100: 100, 512: 512, 1000: 1000, 4096: 4096, 4097: 4096, 100000: 4096} {
		if got := ReserveOutput(in); got != want {
			t.Errorf("ReserveOutput(%d)=%d want %d", in, got, want)
		}
	}
}

func bigRequest() *protocol.ChatRequest {
	r := &protocol.ChatRequest{MaxTokens: 1000}
	for i := 0; i < 20; i++ {
		r.Messages = append(r.Messages, protocol.Message{Role: "user", Content: "The quick brown fox jumps over the lazy dog é你. "})
	}
	r.Tools = []protocol.Tool{{Name: "search", Description: "search the web", Parameters: []byte(`{"type":"object","properties":{"q":{"type":"string"}}}`)}}
	return r
}

func TestEstimatorZeroAllocAndFast(t *testing.T) {
	r := bigRequest()
	var sink int
	if a := testing.AllocsPerRun(1000, func() { sink += EstimatePromptTokens(r) }); a != 0 {
		t.Fatalf("EstimatePromptTokens allocs/op = %v", a)
	}
	if a := testing.AllocsPerRun(1000, func() { sink += ReserveOutput(sink) }); a != 0 {
		t.Fatalf("ReserveOutput allocs/op = %v", a)
	}
	start := time.Now()
	for i := 0; i < 1000; i++ {
		sink += EstimatePromptTokens(r)
	}
	if per := time.Since(start) / 1000; per > 50*time.Microsecond {
		t.Fatalf("estimate took %v, want < 50µs", per)
	}
	_ = sink
}

// ---- high-contention conservation (run with -race) ----

func conservationLimiter(t testing.TB, burstTPM float64) *Sharded {
	tier := config.TierConfig{RPM: 1, BurstRPM: 100_000_000, TPM: 1, BurstTPM: burstTPM}
	s, _ := newTest(t, tier, nil) // frozen clock: no refill
	return s
}

func TestConservationUnderContention(t *testing.T) {
	const (
		goroutines = 32
		cycles     = 10000
		burst      = 5_000_000
	)
	base := runtime.NumGoroutine()
	s := conservationLimiter(t, burst)
	tenants := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	var consumed [10]atomic.Int64 // sum of actualTotal of granted requests
	var granted, rejected atomic.Int64

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < cycles; i++ {
				ti := rng.Intn(len(tenants))
				prompt := 10 + rng.Intn(190)
				reserve := ReserveOutput(rng.Intn(2000))
				l, _, ok := s.Acquire(tenants[ti], prompt, reserve)
				if !ok {
					rejected.Add(1)
					continue
				}
				granted.Add(1)
				out := rng.Intn(1000) // sometimes exceeds the reservation
				ap := 0
				if rng.Intn(4) == 0 {
					ap = prompt + rng.Intn(50) - 25 // authoritative, may differ
					if ap <= 0 {
						ap = 1
					}
				}
				actual := prompt + out
				if ap > 0 {
					actual = ap + out
				}
				consumed[ti].Add(int64(actual))
				l.Commit(ap, out)
				if i%7 == 0 {
					l.Commit(0, 0) // double-commit must be a no-op
				}
			}
		}(int64(g))
	}
	wg.Wait()

	if granted.Load() == 0 || rejected.Load() == 0 {
		t.Fatalf("test must exercise both paths: granted=%d rejected=%d", granted.Load(), rejected.Load())
	}
	var sumConsumed int64
	for i, name := range tenants {
		want := int64(burst) - consumed[i].Load()
		if got := tokens(s, name); got != want {
			t.Errorf("tenant %s: balance %d, want %d (burst - sum actual)", name, got, want)
		}
		if n := s.shardFor(name).m[name].inflight; n != 0 {
			t.Errorf("tenant %s: inflight=%d", name, n)
		}
		sumConsumed += consumed[i].Load()
	}
	st := s.Stats()
	if int64(st.Reserved)-int64(st.Refunded)+int64(st.Overdrafted) != sumConsumed {
		t.Errorf("stats do not reconcile: %+v vs consumed %d", st, sumConsumed)
	}
	assertNoLeak(t, base)
}

func TestConservationWithOverdraftFloorClipping(t *testing.T) {
	const burst = 3000
	s := conservationLimiter(t, burst)
	var wg sync.WaitGroup
	var granted atomic.Int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 2000; i++ {
				l, _, ok := s.Acquire("a", 10, 10)
				if !ok {
					continue
				}
				granted.Add(1)
				l.Commit(0, rng.Intn(5000)) // massive overdrafts hit the floor
			}
		}(int64(g))
	}
	wg.Wait()
	bal := tokens(s, "a")
	if bal < -burst {
		t.Fatalf("balance %d below floor", bal)
	}
	st := s.Stats()
	if int64(burst)-bal != int64(st.Reserved)-int64(st.Refunded)+int64(st.Overdrafted) {
		t.Fatalf("clipped accounting broke conservation: bal=%d %+v", bal, st)
	}
}

func TestAdmissionBound(t *testing.T) {
	// RPM bound: exactly BurstRPM grants regardless of racing goroutines.
	rpmOnly := config.TierConfig{RPM: 1, BurstRPM: 1000, TPM: 1, BurstTPM: 100_000_000}
	s, _ := newTest(t, rpmOnly, nil)
	var granted atomic.Int64
	race := func(s *Sharded, cost int) {
		var wg sync.WaitGroup
		for g := 0; g < 32; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					if _, _, ok := s.Acquire("a", 0, cost); ok {
						granted.Add(1)
					}
				}
			}()
		}
		wg.Wait()
	}
	race(s, 1)
	if granted.Load() != 1000 {
		t.Fatalf("RPM bound: granted %d, want 1000", granted.Load())
	}
	// TPM bound: 500000/1000 = exactly 500 grants.
	granted.Store(0)
	tpmOnly := config.TierConfig{RPM: 1, BurstRPM: 100_000_000, TPM: 1, BurstTPM: 500_000}
	s2, _ := newTest(t, tpmOnly, nil)
	race(s2, 1000)
	if granted.Load() != 500 {
		t.Fatalf("TPM bound: granted %d, want 500", granted.Load())
	}
}

func TestEvictionRacesWithCommit(t *testing.T) {
	base := runtime.NumGoroutine()
	n := tenantsInSameShard(t, 4)
	s, _ := evictionLimiter(t, n, func(c *ShardedConfig) {
		c.IdleTTL = time.Nanosecond
		c.Now = time.Now
		c.SweepPerAcquire = 8
	})
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				l, _, ok := s.Acquire(n[(g+i)%len(n)], 5, 5)
				if ok {
					l.Commit(0, i%20)
				}
			}
		}(g)
	}
	wg.Wait()
	for _, name := range n {
		sh := s.shardFor(name)
		sh.mu.Lock()
		if ts := sh.m[name]; ts != nil {
			if ts.inflight != 0 || ts.tpm.bal > ts.tpm.burst || ts.tpm.bal < -ts.tpm.burst {
				t.Errorf("tenant %s corrupt: %+v", name, ts)
			}
		}
		sh.mu.Unlock()
	}
	assertNoLeak(t, base)
}

func assertNoLeak(t testing.TB, base int) {
	t.Helper()
	for i := 0; i < 50; i++ {
		if runtime.NumGoroutine() <= base {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutine leak: %d > baseline %d", runtime.NumGoroutine(), base)
}

func TestCancelRefundsFullReservation(t *testing.T) {
	s, _ := newTest(t, tpmTier, nil)
	l, _, ok := s.Acquire("a", 100, 900)
	if !ok || tokens(s, "a") != 9000 {
		t.Fatal("reserve")
	}
	l.Cancel()
	if got := tokens(s, "a"); got != 10000 {
		t.Fatalf("balance %d, want fully restored 10000", got)
	}
	st := s.Stats()
	if st.Reserved != 1000 || st.Refunded != 1000 || st.Overdrafted != 0 {
		t.Fatalf("%+v", st)
	}
	// Idempotent and mutually exclusive with Commit (deferred Commit is a no-op).
	l.Cancel()
	l.Commit(0, 500)
	if got := tokens(s, "a"); got != 10000 || s.Stats().Overdrafted != 0 {
		t.Fatalf("second call changed state: balance %d %+v", got, s.Stats())
	}
	// Commit first, then Cancel: Cancel must not refund again.
	l2, _, _ := s.Acquire("a", 100, 900)
	l2.Commit(0, 0) // refunds 900
	l2.Cancel()
	if got := tokens(s, "a"); got != 9900 {
		t.Fatalf("balance %d, want 9900 (prompt stays charged after Commit)", got)
	}
	var nilLease *Lease
	nilLease.Cancel() // nil-safe
}

func TestCancelRefundCappedAtBurst(t *testing.T) {
	s, clk := newTest(t, tpmTier, nil)
	l, _, _ := s.Acquire("a", 100, 900)
	clk.Advance(time.Minute) // bucket refills to burst while the lease is outstanding
	l.Cancel()
	if got := tokens(s, "a"); got != 10000 {
		t.Fatalf("balance %d exceeds burst", got)
	}
	if st := s.Stats(); st.Refunded != 0 {
		t.Fatalf("nothing could land above burst, Refunded=%d", st.Refunded)
	}
}

func TestCancelKeepsRPMConsumed(t *testing.T) {
	s, _ := newTest(t, slowTier, nil) // RPM-bound: 60/min refill, burst 10
	l, _, _ := s.Acquire("a", 10, 10)
	l.Cancel()
	h, _ := s.Snapshot("a")
	if h.RemainingRequests != 9 {
		t.Fatalf("RemainingRequests = %d, want 9 (the request still arrived)", h.RemainingRequests)
	}
}
