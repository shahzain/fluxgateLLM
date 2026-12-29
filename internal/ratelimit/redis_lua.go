//go:build redis

package ratelimit

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
)

// Both scripts use integer micro-tokens (1 token = 1e6) and Redis TIME (µs),
// so every gateway node shares one clock and the arithmetic mirrors the
// in-memory backend. Lua doubles are exact below 2^53; balances stay < 2e14.
const luaRefill = `
local MICRO = 1000000
local function refill(bal, last, rate, burst_tokens, now)
  local burst = burst_tokens * MICRO
  if bal >= burst then return burst, now end
  local el = now - last
  if el <= 0 then return bal, last end
  -- rate is tokens/min: rate/60 micro-tokens per microsecond
  local full = math.ceil((burst - bal) * 60 / rate)
  if el >= full then return burst, now end
  local add = math.floor(el * rate / 60)
  if add == 0 then return bal, last end
  return bal + add, last + math.floor(add * 60 / rate)
end
local t = redis.call('TIME')
local now = t[1] * 1000000 + t[2]
`

// KEYS[1]=tenant hash; ARGV: rpm_rate rpm_burst tpm_rate tpm_burst cost_tokens idle_ttl_ms
// Returns {allowed, rpm_bal, tpm_bal, retry_us, reason(0 ok,1 rpm,2 tpm,3 oversize)}.
var reserveScript = redis.NewScript(luaRefill + `
local rpm_rate, rpm_burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local tpm_rate, tpm_burst = tonumber(ARGV[3]), tonumber(ARGV[4])
local cost, ttl = tonumber(ARGV[5]), tonumber(ARGV[6])
local h = redis.call('HMGET', KEYS[1], 'rb', 'rt', 'tb', 'tt')
local rb, rt, tb, tt = tonumber(h[1]), tonumber(h[2]), tonumber(h[3]), tonumber(h[4])
if not rb then rb, rt, tb, tt = rpm_burst * MICRO, now, tpm_burst * MICRO, now end
rb, rt = refill(rb, rt, rpm_rate, rpm_burst, now)
tb, tt = refill(tb, tt, tpm_rate, tpm_burst, now)
local needT = cost * MICRO
if rb >= MICRO and tb >= needT then
  rb = rb - MICRO
  tb = tb - needT
  redis.call('HSET', KEYS[1], 'rb', rb, 'rt', rt, 'tb', tb, 'tt', tt)
  redis.call('PEXPIRE', KEYS[1], ttl)
  return {1, rb, tb, 0, 0}
end
redis.call('HSET', KEYS[1], 'rb', rb, 'rt', rt, 'tb', tb, 'tt', tt)
redis.call('PEXPIRE', KEYS[1], ttl)
local waitR = 0
if rb < MICRO then waitR = math.ceil((MICRO - rb) * 60 / rpm_rate) end
local reason, retry = 1, waitR
if needT > tpm_burst * MICRO then
  reason = 3
  retry = math.max(waitR, math.ceil((tpm_burst * MICRO - tb) * 60 / tpm_rate))
else
  local waitT = 0
  if tb < needT then waitT = math.ceil((needT - tb) * 60 / tpm_rate) end
  if waitT > waitR then reason, retry = 2, waitT end
end
return {0, rb, tb, retry, reason}
`)

// KEYS[1]; ARGV: tpm_rate tpm_burst delta_tokens(signed: reserved-actual) idle_ttl_ms
// Returns the signed micro-tokens that actually landed in the bucket.
var commitScript = redis.NewScript(luaRefill + `
local tpm_rate, tpm_burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local delta, ttl = tonumber(ARGV[3]) * MICRO, tonumber(ARGV[4])
local h = redis.call('HMGET', KEYS[1], 'tb', 'tt')
local tb, tt = tonumber(h[1]), tonumber(h[2])
if not tb then return 0 end -- state expired: bucket is full again, nothing to apply
tb, tt = refill(tb, tt, tpm_rate, tpm_burst, now)
local burst = tpm_burst * MICRO
local land = 0
if delta > 0 then land = math.min(delta, burst - tb)
elseif delta < 0 then land = -math.min(-delta, tb + burst) end
tb = tb + land
redis.call('HSET', KEYS[1], 'tb', tb, 'tt', tt)
redis.call('PEXPIRE', KEYS[1], ttl)
return land
`)

// RedisConfig configures the distributed limiter.
type RedisConfig struct {
	Client  redis.Scripter
	Tiers   map[string]config.TierConfig
	Tenants map[string]string
	// KeyPrefix defaults to "fg:rl:".
	KeyPrefix string
	// StateTTL is how long idle tenant state lives in Redis. Default 10m.
	StateTTL time.Duration
	// OpTimeout bounds each Redis round trip. Default 250ms.
	OpTimeout time.Duration
}

// Redis is a distributed Limiter backed by atomic Lua scripts. Unknown
// tenants are rejected client-side, so bad keys never create Redis keys.
// Redis errors fail closed (the request is rejected with RetryAfter 1s).
type Redis struct {
	cfg     RedisConfig
	tenants map[string]config.TierConfig

	reservedM, refundedM, overdraftM      atomic.Uint64
	rejRPM, rejTPM, rejUnknown, redisErrs atomic.Uint64
}

var _ Limiter = (*Redis)(nil)
var _ leaseBackend = (*Redis)(nil)

// NewRedis validates the configuration.
func NewRedis(cfg RedisConfig) (*Redis, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("ratelimit: redis client required")
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "fg:rl:"
	}
	if cfg.StateTTL <= 0 {
		cfg.StateTTL = 10 * time.Minute
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 250 * time.Millisecond
	}
	r := &Redis{cfg: cfg, tenants: map[string]config.TierConfig{}}
	for tenant, tier := range cfg.Tenants {
		t, ok := cfg.Tiers[tier]
		if !ok {
			return nil, fmt.Errorf("ratelimit: tenant %q references unknown tier %q", tenant, tier)
		}
		if err := validateTier(tier, t); err != nil {
			return nil, err
		}
		r.tenants[tenant] = t
	}
	return r, nil
}

func (r *Redis) key(tenant string) string { return r.cfg.KeyPrefix + "{" + tenant + "}" }

// Acquire implements Limiter.
func (r *Redis) Acquire(tenant string, promptEst, outputReserve int) (*Lease, RateLimitHeaders, bool) {
	t, ok := r.tenants[tenant]
	if !ok {
		r.rejUnknown.Add(1)
		return nil, RateLimitHeaders{Reason: RejectUnknownTenant}, false
	}
	if promptEst < 0 {
		promptEst = 0
	}
	if outputReserve < 0 {
		outputReserve = 0
	}
	cost := promptEst + outputReserve
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.OpTimeout)
	defer cancel()
	res, err := reserveScript.Run(ctx, r.cfg.Client, []string{r.key(tenant)},
		int64(t.RPM+0.5), int64(t.BurstRPM), int64(t.TPM+0.5), int64(t.BurstTPM), cost, r.cfg.StateTTL.Milliseconds()).Int64Slice()
	if err != nil || len(res) != 5 {
		r.redisErrs.Add(1)
		return nil, RateLimitHeaders{Reason: RejectTPM, RetryAfter: time.Second}, false
	}
	rpm := bucket{bal: res[1], burst: int64(t.BurstRPM) * micro, rate: max(int64(t.RPM+0.5), 1)}
	tpm := bucket{bal: res[2], burst: int64(t.BurstTPM) * micro, rate: max(int64(t.TPM+0.5), 1)}
	ts := tenantState{rpm: rpm, tpm: tpm}
	reason := [...]RejectReason{RejectNone, RejectRPM, RejectTPM, RejectOversize}[res[4]]
	retry := time.Duration(res[3]) * time.Microsecond
	if res[0] == 1 {
		r.reservedM.Add(uint64(cost) * micro)
		return &Lease{backend: r, tenant: tenant, promptEs: promptEst, reserved: cost}, ts.headers(RejectNone, 0), true
	}
	if retry < time.Millisecond {
		retry = time.Millisecond
	}
	if reason == RejectRPM {
		r.rejRPM.Add(1)
	} else {
		r.rejTPM.Add(1)
	}
	return nil, ts.headers(reason, retry), false
}

func (r *Redis) commit(l *Lease, actualPrompt, actualOutput int) {
	t := r.tenants[l.tenant]
	delta := l.reserved - l.actualTotal(actualPrompt, actualOutput)
	if delta == 0 {
		return
	}
	// Commit must run even if the request context is gone; bound it only by OpTimeout.
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.OpTimeout)
	defer cancel()
	landed, err := commitScript.Run(ctx, r.cfg.Client, []string{r.key(l.tenant)},
		int64(t.TPM+0.5), int64(t.BurstTPM), delta, r.cfg.StateTTL.Milliseconds()).Int64()
	if err != nil {
		r.redisErrs.Add(1)
		return
	}
	if landed > 0 {
		r.refundedM.Add(uint64(landed))
	} else if landed < 0 {
		r.overdraftM.Add(uint64(-landed))
	}
}

// Stats implements Limiter.
func (r *Redis) Stats() Stats {
	return Stats{
		Reserved:        r.reservedM.Load() / micro,
		Refunded:        r.refundedM.Load() / micro,
		Overdrafted:     r.overdraftM.Load() / micro,
		RejectedRPM:     r.rejRPM.Load(),
		RejectedTPM:     r.rejTPM.Load(),
		RejectedUnknown: r.rejUnknown.Load(),
	}
}
