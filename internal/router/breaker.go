// Package router implements the per-upstream circuit breaker and the
// pre-first-token failover router.
package router

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
)

// State is a circuit breaker state. The numeric values are the exported
// gauge values (fluxgate_circuit_breaker_state).
type State uint8

// Breaker states.
const (
	StateClosed State = iota
	StateHalfOpen
	StateOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateHalfOpen:
		return "half_open"
	case StateOpen:
		return "open"
	}
	return "unknown"
}

type bucket struct {
	epoch int64 // bucket index since the Unix epoch; a stale epoch means "empty"
	succ  uint32
	fail  uint32
}

// Breaker is a rolling-window circuit breaker for one upstream. The window is
// a ring of time buckets that are reset lazily on access (no goroutine). One
// short mutex guards the state machine; State() is a lock-free atomic read.
type Breaker struct {
	cfg   config.BreakerConfig
	now   func() time.Time
	width int64 // bucket width in ns

	mu       sync.Mutex
	buckets  []bucket
	state    State
	gen      uint64 // bumped on every transition; stale permits are ignored
	openedAt time.Time
	consec   int // consecutive failures while Closed
	probes   int // in-flight half-open probes

	mirror atomic.Uint32
}

// NewBreaker returns a Closed breaker. now may be nil (time.Now).
func NewBreaker(cfg config.BreakerConfig, now func() time.Time) *Breaker {
	if now == nil {
		now = time.Now
	}
	if cfg.Buckets <= 0 {
		cfg.Buckets = 10
	}
	if cfg.Window <= 0 {
		cfg.Window = 10 * time.Second
	}
	if cfg.HalfOpenMaxProbes <= 0 {
		cfg.HalfOpenMaxProbes = 1
	}
	w := int64(cfg.Window) / int64(cfg.Buckets)
	if w < 1 {
		w = 1
	}
	return &Breaker{cfg: cfg, now: now, width: w, buckets: make([]bucket, cfg.Buckets)}
}

// State returns the current state without taking the lock.
func (b *Breaker) State() State { return State(b.mirror.Load()) }

// Permit is the right to send one request to the upstream. Exactly one of
// Success, Failure or Cancel should be called; later calls are no-ops.
// LateFailure may additionally be called after Success to record a failure
// that surfaced mid-stream.
type Permit struct {
	b        *Breaker
	gen      uint64
	probe    bool
	resolved atomic.Bool
	late     atomic.Bool
}

// Allow asks whether a request may go to the upstream.
func (b *Breaker) Allow() (*Permit, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == StateOpen {
		if b.now().Sub(b.openedAt) < b.cfg.OpenCooldown {
			return nil, false
		}
		b.transitionLocked(StateHalfOpen)
	}
	if b.state == StateHalfOpen {
		if b.probes >= b.cfg.HalfOpenMaxProbes {
			return nil, false
		}
		b.probes++
		return &Permit{b: b, gen: b.gen, probe: true}, true
	}
	return &Permit{b: b, gen: b.gen}, true
}

// Success records a healthy outcome (first token received).
func (p *Permit) Success() {
	if p != nil && p.resolved.CompareAndSwap(false, true) {
		p.b.record(p, true)
	}
}

// Failure records an unhealthy outcome (5xx, 429, dial error, TTFT breach).
func (p *Permit) Failure() {
	if p != nil && p.resolved.CompareAndSwap(false, true) {
		p.b.record(p, false)
	}
}

// Cancel releases the permit without judging the upstream (client abort).
func (p *Permit) Cancel() {
	if p == nil || !p.resolved.CompareAndSwap(false, true) {
		return
	}
	b := p.b
	b.mu.Lock()
	if p.probe && p.gen == b.gen && b.state == StateHalfOpen && b.probes > 0 {
		b.probes--
	}
	b.mu.Unlock()
}

// LateFailure records a mid-stream failure after Success. It counts in the
// rolling window while Closed but never re-opens a half-open probe that has
// already succeeded.
func (p *Permit) LateFailure() {
	if p == nil || !p.resolved.Load() || !p.late.CompareAndSwap(false, true) {
		return
	}
	b := p.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.gen != b.gen || b.state != StateClosed {
		return
	}
	b.addLocked(false)
	b.consec++
	b.maybeTripLocked()
}

func (b *Breaker) record(p *Permit, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.gen != b.gen {
		return // issued in an earlier state: its result is stale
	}
	switch b.state {
	case StateClosed:
		b.addLocked(ok)
		if ok {
			b.consec = 0
		} else {
			b.consec++
		}
		b.maybeTripLocked()
	case StateHalfOpen:
		if !p.probe {
			return
		}
		if ok {
			b.transitionLocked(StateClosed)
		} else {
			b.transitionLocked(StateOpen)
		}
	}
}

func (b *Breaker) addLocked(ok bool) {
	ep := b.now().UnixNano() / b.width
	bk := &b.buckets[int(ep%int64(len(b.buckets)))]
	if bk.epoch != ep {
		*bk = bucket{epoch: ep}
	}
	if ok {
		bk.succ++
	} else {
		bk.fail++
	}
}

func (b *Breaker) totalsLocked() (succ, fail int) {
	cur := b.now().UnixNano() / b.width
	n := int64(len(b.buckets))
	for i := range b.buckets {
		bk := &b.buckets[i]
		if bk.epoch > cur-n && bk.epoch <= cur && (bk.succ|bk.fail) != 0 {
			succ += int(bk.succ)
			fail += int(bk.fail)
		}
	}
	return
}

func (b *Breaker) maybeTripLocked() {
	if b.consec >= b.cfg.ConsecutiveFailures {
		b.transitionLocked(StateOpen)
		return
	}
	s, f := b.totalsLocked()
	if total := s + f; total >= b.cfg.MinSamples && float64(f)/float64(total) >= b.cfg.FailureThreshold {
		b.transitionLocked(StateOpen)
	}
}

func (b *Breaker) transitionLocked(to State) {
	b.state = to
	b.gen++
	b.probes = 0
	switch to {
	case StateOpen:
		b.openedAt = b.now()
	case StateClosed:
		clear(b.buckets)
		b.consec = 0
	}
	b.mirror.Store(uint32(to))
}
