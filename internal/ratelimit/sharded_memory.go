package ratelimit

import (
	"fmt"
	"sync"
	"time"
	"unsafe"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
)

const (
	numShards = 64
	micro     = 1_000_000 // fixed-point: micro-tokens per token

	// Bounds keeping the int64 refill arithmetic overflow-free:
	// deficit(µ) * 60000 must fit in int64.
	maxBurstTokens = 100_000_000
	maxRatePerMin  = 1_000_000_000

	defaultIdleTTL            = 10 * time.Minute
	defaultMaxTenantsPerShard = 16384
	defaultSweepPerAcquire    = 8
)

// bucket is a fixed-point token bucket. All values are micro-tokens except
// rate (whole tokens per minute) and last (unix ns).
type bucket struct {
	bal   int64
	burst int64
	rate  int64
	last  int64
}

func newBucket(burstTokens, perMin float64, now int64) bucket {
	r := int64(perMin + 0.5)
	if r < 1 {
		r = 1
	}
	return bucket{bal: int64(burstTokens) * micro, burst: int64(burstTokens) * micro, rate: r, last: now}
}

// waitFor returns the time for deficit micro-tokens to refill.
func (b *bucket) waitFor(deficit int64) time.Duration {
	if deficit <= 0 {
		return 0
	}
	return time.Duration((deficit*60000 + b.rate - 1) / b.rate)
}

// refill lazily credits elapsed*rate, capped at burst, carrying the
// sub-micro remainder by advancing last only by the time actually consumed.
func (b *bucket) refill(now int64) {
	if b.bal >= b.burst {
		b.last = now
		return
	}
	el := now - b.last
	if el <= 0 {
		return
	}
	if el >= int64(b.waitFor(b.burst-b.bal)) {
		b.bal = b.burst
		b.last = now
		return
	}
	add := el * b.rate / 60000
	if add == 0 {
		return
	}
	b.bal += add
	b.last += add * 60000 / b.rate
}

type tenantState struct {
	rpm      bucket
	tpm      bucket
	inflight int32
	lastSeen int64
}

func (t *tenantState) full() bool { return t.rpm.bal >= t.rpm.burst && t.tpm.bal >= t.tpm.burst }

type counters struct {
	reservedMicro, refundedMicro, overdraftMicro uint64
	rejRPM, rejTPM, rejUnknown, rejCap, evicted  uint64
}

type shardData struct {
	mu sync.Mutex
	m  map[string]*tenantState
	c  counters
}

// shard is padded to a multiple of the 64-byte cache line so neighbouring
// shards never share a line.
type shard struct {
	shardData
	_ [64 - unsafe.Sizeof(shardData{})%64]byte
}

// ShardedConfig configures the in-memory limiter.
type ShardedConfig struct {
	Tiers   map[string]config.TierConfig
	Tenants map[string]string // tenant -> tier name
	// Now is the injectable clock; defaults to time.Now.
	Now func() time.Time
	// IdleTTL: a tenant idle this long, with no in-flight lease and fully
	// refilled buckets, is evicted (losslessly). Default 10m.
	IdleTTL time.Duration
	// MaxTenantsPerShard bounds live tenant states per shard. Default 16384.
	MaxTenantsPerShard int
	// SweepPerAcquire is how many map entries each Acquire inspects for
	// eviction. Default 8.
	SweepPerAcquire int
}

// Sharded is the 64-shard in-memory Limiter.
type Sharded struct {
	shards  [numShards]shard
	tenants map[string]config.TierConfig // immutable after construction
	now     func() time.Time
	ttl     int64
	maxPer  int
	sweepN  int
}

var _ Limiter = (*Sharded)(nil)
var _ leaseBackend = (*Sharded)(nil)

// NewSharded validates cfg and builds the limiter. Only configured tenants
// ever get state: unknown keys are rejected without allocating.
func NewSharded(cfg ShardedConfig) (*Sharded, error) {
	s := &Sharded{
		tenants: make(map[string]config.TierConfig, len(cfg.Tenants)),
		now:     cfg.Now,
		ttl:     int64(cfg.IdleTTL),
		maxPer:  cfg.MaxTenantsPerShard,
		sweepN:  cfg.SweepPerAcquire,
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.ttl <= 0 {
		s.ttl = int64(defaultIdleTTL)
	}
	if s.maxPer <= 0 {
		s.maxPer = defaultMaxTenantsPerShard
	}
	if s.sweepN <= 0 {
		s.sweepN = defaultSweepPerAcquire
	}
	for tenant, tier := range cfg.Tenants {
		t, ok := cfg.Tiers[tier]
		if !ok {
			return nil, fmt.Errorf("ratelimit: tenant %q references unknown tier %q", tenant, tier)
		}
		if err := validateTier(tier, t); err != nil {
			return nil, err
		}
		s.tenants[tenant] = t
	}
	for i := range s.shards {
		s.shards[i].m = make(map[string]*tenantState)
	}
	return s, nil
}

func validateTier(name string, t config.TierConfig) error {
	switch {
	case t.RPM < 1 || t.TPM < 1 || t.BurstRPM < 1 || t.BurstTPM < 1:
		return fmt.Errorf("ratelimit: tier %q: rates and bursts must be >= 1", name)
	case t.BurstRPM > maxBurstTokens || t.BurstTPM > maxBurstTokens:
		return fmt.Errorf("ratelimit: tier %q: burst exceeds %d", name, maxBurstTokens)
	case t.RPM > maxRatePerMin || t.TPM > maxRatePerMin:
		return fmt.Errorf("ratelimit: tier %q: rate exceeds %d/min", name, maxRatePerMin)
	}
	return nil
}

// fnv1a64 is allocation-free FNV-1a over the string bytes.
func fnv1a64(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func (s *Sharded) shardFor(tenant string) *shard { return &s.shards[fnv1a64(tenant)&(numShards-1)] }

// sweep inspects up to n entries and evicts idle, fully-refilled tenants
// that have no in-flight lease. Caller holds sh.mu.
func (s *Sharded) sweep(sh *shard, now int64, n int) {
	for k, ts := range sh.m {
		if n--; n < 0 {
			return
		}
		if ts.inflight != 0 || now-ts.lastSeen < s.ttl {
			continue
		}
		ts.rpm.refill(now)
		ts.tpm.refill(now)
		if ts.full() {
			delete(sh.m, k)
			sh.c.evicted++
		}
	}
}

func (t *tenantState) headers(reason RejectReason, retry time.Duration) RateLimitHeaders {
	rem := func(b int64) int {
		if b < 0 {
			return 0
		}
		return int(b / micro)
	}
	return RateLimitHeaders{
		LimitRequests:     int(t.rpm.burst / micro),
		RemainingRequests: rem(t.rpm.bal),
		LimitTokens:       int(t.tpm.burst / micro),
		RemainingTokens:   rem(t.tpm.bal),
		ResetRequests:     t.rpm.waitFor(t.rpm.burst - t.rpm.bal),
		ResetTokens:       t.tpm.waitFor(t.tpm.burst - t.tpm.bal),
		RetryAfter:        retry,
		Reason:            reason,
	}
}

// Acquire implements Limiter. promptEst and outputReserve are in tokens.
func (s *Sharded) Acquire(tenant string, promptEst, outputReserve int) (*Lease, RateLimitHeaders, bool) {
	if promptEst < 0 {
		promptEst = 0
	}
	if outputReserve < 0 {
		outputReserve = 0
	}
	cfg, known := s.tenants[tenant]
	sh := s.shardFor(tenant)
	now := s.now().UnixNano()
	cost := int64(promptEst + outputReserve)

	sh.mu.Lock()
	if !known {
		sh.c.rejUnknown++
		sh.mu.Unlock()
		return nil, RateLimitHeaders{Reason: RejectUnknownTenant}, false
	}
	if len(sh.m) > 0 {
		s.sweep(sh, now, s.sweepN)
	}
	ts := sh.m[tenant]
	if ts == nil {
		if len(sh.m) >= s.maxPer {
			s.sweep(sh, now, len(sh.m))
		}
		if len(sh.m) >= s.maxPer {
			sh.c.rejCap++
			sh.mu.Unlock()
			return nil, RateLimitHeaders{Reason: RejectTenantCap, RetryAfter: time.Second}, false
		}
		ts = &tenantState{
			rpm: newBucket(cfg.BurstRPM, cfg.RPM, now),
			tpm: newBucket(cfg.BurstTPM, cfg.TPM, now),
		}
		sh.m[tenant] = ts
	}
	ts.lastSeen = now
	ts.rpm.refill(now)
	ts.tpm.refill(now)

	needT := cost * micro
	if ts.rpm.bal >= micro && ts.tpm.bal >= needT {
		ts.rpm.bal -= micro
		ts.tpm.bal -= needT
		ts.inflight++
		sh.c.reservedMicro += uint64(needT)
		h := ts.headers(RejectNone, 0)
		sh.mu.Unlock()
		return &Lease{backend: s, sh: sh, ts: ts, promptEs: promptEst, reserved: int(cost)}, h, true
	}

	// Rejected: nothing was debited. Report the longer of the two waits.
	waitR := ts.rpm.waitFor(micro - ts.rpm.bal)
	var waitT time.Duration
	oversize := needT > ts.tpm.burst
	if oversize {
		waitT = ts.tpm.waitFor(ts.tpm.burst - ts.tpm.bal)
	} else {
		waitT = ts.tpm.waitFor(needT - ts.tpm.bal)
	}
	reason, retry := RejectRPM, waitR
	switch {
	case oversize:
		reason, retry = RejectOversize, max(waitT, waitR)
	case waitT > waitR:
		reason, retry = RejectTPM, waitT
	}
	if retry < time.Millisecond {
		retry = time.Millisecond
	}
	if reason == RejectRPM {
		sh.c.rejRPM++
	} else {
		sh.c.rejTPM++
	}
	h := ts.headers(reason, retry)
	sh.mu.Unlock()
	return nil, h, false
}

// commit implements leaseBackend.
func (s *Sharded) commit(l *Lease, actualPrompt, actualOutput int) {
	now := s.now().UnixNano()
	delta := int64(l.reserved-l.actualTotal(actualPrompt, actualOutput)) * micro
	sh, ts := l.sh, l.ts
	sh.mu.Lock()
	b := &ts.tpm
	b.refill(now)
	switch {
	case delta > 0:
		land := min(delta, b.burst-b.bal)
		if land > 0 {
			b.bal += land
			sh.c.refundedMicro += uint64(land)
		}
	case delta < 0:
		land := min(-delta, b.bal+b.burst) // distance down to the -burst floor
		if land > 0 {
			b.bal -= land
			sh.c.overdraftMicro += uint64(land)
		}
	}
	ts.inflight--
	ts.lastSeen = now
	sh.mu.Unlock()
}

// Snapshot returns the tenant's current limits without debiting anything.
func (s *Sharded) Snapshot(tenant string) (RateLimitHeaders, bool) {
	cfg, ok := s.tenants[tenant]
	if !ok {
		return RateLimitHeaders{Reason: RejectUnknownTenant}, false
	}
	now := s.now().UnixNano()
	sh := s.shardFor(tenant)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	ts := sh.m[tenant]
	if ts == nil { // never seen or evicted: equivalent to a full bucket
		ts = &tenantState{rpm: newBucket(cfg.BurstRPM, cfg.RPM, now), tpm: newBucket(cfg.BurstTPM, cfg.TPM, now)}
	} else {
		ts.rpm.refill(now)
		ts.tpm.refill(now)
	}
	return ts.headers(RejectNone, 0), true
}

// Stats returns a consistent-per-shard snapshot of the counters.
func (s *Sharded) Stats() Stats {
	var c counters
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		x := sh.c
		sh.mu.Unlock()
		c.reservedMicro += x.reservedMicro
		c.refundedMicro += x.refundedMicro
		c.overdraftMicro += x.overdraftMicro
		c.rejRPM += x.rejRPM
		c.rejTPM += x.rejTPM
		c.rejUnknown += x.rejUnknown
		c.rejCap += x.rejCap
		c.evicted += x.evicted
	}
	return Stats{
		Reserved:        c.reservedMicro / micro,
		Refunded:        c.refundedMicro / micro,
		Overdrafted:     c.overdraftMicro / micro,
		RejectedRPM:     c.rejRPM,
		RejectedTPM:     c.rejTPM,
		RejectedUnknown: c.rejUnknown,
		RejectedCap:     c.rejCap,
		EvictedTenants:  c.evicted,
	}
}

// ActiveTenants returns the number of live tenant states (for tests/metrics).
func (s *Sharded) ActiveTenants() int {
	n := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		n += len(sh.m)
		sh.mu.Unlock()
	}
	return n
}
