package ratelimit

import (
	"sync/atomic"
	"time"
)

// RejectReason says why Acquire refused a request.
type RejectReason uint8

const (
	RejectNone RejectReason = iota
	RejectRPM
	RejectTPM
	// RejectOversize: the token cost exceeds the tenant's burst TPM and can
	// never be admitted; retrying is pointless.
	RejectOversize
	// RejectUnknownTenant: the tenant is not configured. No state is created.
	RejectUnknownTenant
	// RejectTenantCap: the shard hit MaxTenantsPerShard of active tenants.
	RejectTenantCap
)

func (r RejectReason) String() string {
	switch r {
	case RejectNone:
		return "none"
	case RejectRPM:
		return "rpm"
	case RejectTPM:
		return "tpm"
	case RejectOversize:
		return "oversize"
	case RejectUnknownTenant:
		return "unknown_tenant"
	case RejectTenantCap:
		return "tenant_cap"
	}
	return "invalid"
}

// RateLimitHeaders carries what the proxy needs for 429 / x-ratelimit-*
// headers. Limit* is the bucket's burst capacity; Remaining* is post-debit
// on success and current on rejection (never negative).
type RateLimitHeaders struct {
	LimitRequests     int
	RemainingRequests int
	LimitTokens       int
	RemainingTokens   int
	ResetRequests     time.Duration // time until the RPM bucket is full
	ResetTokens       time.Duration // time until the TPM bucket is full
	RetryAfter        time.Duration // zero when allowed
	Reason            RejectReason
}

// Limiter is the rate-limit backend interface (in-memory or Redis).
type Limiter interface {
	// Acquire atomically reserves one request and promptEst+outputReserve
	// tokens, or reserves nothing. The Lease is nil when allowed is false.
	Acquire(tenant string, promptEst, outputReserve int) (*Lease, RateLimitHeaders, bool)
	Stats() Stats
}

// Stats is a snapshot of cumulative counters, in tokens (Reserved, Refunded,
// Overdrafted) or events (Rejected*, EvictedTenants).
type Stats struct {
	Reserved        uint64 // tokens reserved by granted requests
	Refunded        uint64 // tokens actually returned to the TPM bucket
	Overdrafted     uint64 // tokens actually debited beyond the reservation
	RejectedRPM     uint64
	RejectedTPM     uint64 // includes oversize
	RejectedUnknown uint64
	RejectedCap     uint64
	EvictedTenants  uint64
}

type leaseBackend interface {
	commit(l *Lease, actualPrompt, actualOutput int)
}

// Lease is a reservation. Commit is idempotent and safe on a nil Lease, so
// `defer lease.Commit(...)` is always safe.
type Lease struct {
	done     atomic.Bool
	backend  leaseBackend
	sh       *shard       // memory backend
	ts       *tenantState // memory backend
	tenant   string       // redis backend
	promptEs int          // estimated prompt tokens
	reserved int          // promptEst + outputReserve
	canceled bool         // set by Cancel before the (single) backend commit
}

// Commit reconciles the reservation against actual usage. If actualPrompt >
// 0 it is authoritative; otherwise the pre-flight estimate stands. Surplus
// is refunded to the TPM bucket (capped at burst); a deficit is debited
// (floored at -burst). Only the first call has any effect.
func (l *Lease) Commit(actualPrompt, actualOutput int) {
	if l == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	if actualPrompt < 0 {
		actualPrompt = 0
	}
	if actualOutput < 0 {
		actualOutput = 0
	}
	l.backend.commit(l, actualPrompt, actualOutput)
}

// Cancel releases the whole reservation (promptEst + outputReserve, capped at
// burst) because no inference ran, e.g. every upstream failed before the
// first token. The RPM token stays consumed: the request did arrive. It
// shares Commit's idempotence guard, so whichever of Commit/Cancel runs
// first wins and later calls (including a deferred Commit) are no-ops.
func (l *Lease) Cancel() {
	if l == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	l.canceled = true // happens-before backend.commit: same goroutine
	l.backend.commit(l, 0, 0)
}

// actualTotal applies the authoritative-prompt rule.
func (l *Lease) actualTotal(actualPrompt, actualOutput int) int {
	if l.canceled {
		return 0
	}
	if actualPrompt > 0 {
		return actualPrompt + actualOutput
	}
	return l.promptEs + actualOutput
}
