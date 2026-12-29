// Package buffer implements the bounded, pooled, coalescing per-stream ring
// buffer and the backpressure pump that drains it to a (possibly slow) client.
package buffer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
)

// Errors returned by Ring operations.
var (
	ErrClosed  = errors.New("buffer: ring closed")
	ErrEvicted = errors.New("buffer: slow consumer evicted")
)

// State is the backpressure watermark state of a stream.
type State uint8

// Watermark states.
const (
	StateNormal    State = iota + 1 // < coalesce watermark
	StateCoalesce                   // coalesce watermark <= occupancy < 1.0
	StateSaturated                  // slot or byte cap reached; producer waits
	StateEvicted                    // stall budget exhausted
)

func (s State) String() string {
	switch s {
	case StateNormal:
		return "normal"
	case StateCoalesce:
		return "coalesce"
	case StateSaturated:
		return "saturated"
	case StateEvicted:
		return "evicted"
	}
	return "unknown"
}

// Config bounds one stream's memory and drives the state machine.
type Config struct {
	Slots                  int           // fixed slot capacity C (default 128)
	MaxBufferedBytes       int           // hard cap on buffered text bytes (default 256 KiB)
	MaxCoalescedChunkBytes int           // max size of one merged delta (default 4096)
	CoalesceWatermark      float64       // default 0.70
	RecoverWatermark       float64       // hysteresis recovery threshold, default 0.85
	MaxClientStall         time.Duration // default 3s
	WriteFlushTimeout      time.Duration // per Write+Flush deadline, default 3s
	EvictFrameTimeout      time.Duration // best-effort error frame deadline, default 250ms
}

func (c *Config) withDefaults() {
	if c.Slots <= 0 {
		c.Slots = 128
	}
	if c.MaxBufferedBytes <= 0 {
		c.MaxBufferedBytes = 256 << 10
	}
	if c.MaxCoalescedChunkBytes <= 0 {
		c.MaxCoalescedChunkBytes = 4096
	}
	if c.CoalesceWatermark <= 0 {
		c.CoalesceWatermark = 0.70
	}
	if c.RecoverWatermark <= 0 {
		c.RecoverWatermark = 0.85
	}
	if c.MaxClientStall <= 0 {
		c.MaxClientStall = 3 * time.Second
	}
	if c.WriteFlushTimeout <= 0 {
		c.WriteFlushTimeout = 3 * time.Second
	}
	if c.EvictFrameTimeout <= 0 {
		c.EvictFrameTimeout = 250 * time.Millisecond
	}
}

// Counters are process-wide totals, intended to be exported by telemetry.
var Counters struct {
	Coalesced     atomic.Int64 // merged token deltas
	SlowEvicted   atomic.Int64 // evicted by the stall timer
	WriteTimeouts atomic.Int64 // evicted by a write deadline
	RingsInUse    atomic.Int64
	// RingBytesBound is the sum of the worst-case memory bound (slot array +
	// MaxBufferedBytes of delta text) of every checked-out ring.
	RingBytesBound atomic.Int64
}

var ringPool = sync.Pool{New: func() any {
	return &Ring{notEmpty: make(chan struct{}, 1), notFull: make(chan struct{}, 1)}
}}

// Ring is a fixed-capacity single-producer/single-consumer event queue that
// merges adjacent content deltas in place under pressure. All memory is
// bounded by Slots and MaxBufferedBytes; Rings are recycled via sync.Pool.
type Ring struct {
	cfg Config

	mu         sync.Mutex
	slots      []protocol.CanonicalEvent
	head, size int
	bytes      int
	tailBuf    []byte // pooled scratch for the tail slot while it is being merged
	tailMerged bool
	saturated  bool // hysteresis latch: set when a push is refused, cleared below RecoverWatermark
	stallSince time.Time
	evictAt    time.Time
	evicted    bool
	closed     bool
	coalesced  int64
	accounted  int64 // bytes added to Counters.RingBytesBound for this checkout

	notEmpty chan struct{}
	notFull  chan struct{}
}

// NewRing returns an empty Ring from the pool. Call Release when both the
// producer and the consumer are finished with it.
func NewRing(cfg Config) *Ring {
	cfg.withDefaults()
	r := ringPool.Get().(*Ring)
	r.cfg = cfg
	if cap(r.slots) < cfg.Slots {
		r.slots = make([]protocol.CanonicalEvent, cfg.Slots)
	} else {
		r.slots = r.slots[:cfg.Slots]
	}
	r.accounted = int64(cfg.Slots)*int64(unsafe.Sizeof(protocol.CanonicalEvent{})) + int64(cfg.MaxBufferedBytes)
	Counters.RingBytesBound.Add(r.accounted)
	Counters.RingsInUse.Add(1)
	return r
}

// Release zeroes the ring and returns it to the pool. The caller must ensure
// no goroutine still uses it.
func (r *Ring) Release() {
	r.mu.Lock()
	clear(r.slots[:cap(r.slots)]) // drop all string references (including beyond the current len)
	r.head, r.size, r.bytes = 0, 0, 0
	clear(r.tailBuf[:cap(r.tailBuf)]) // scrub merged token bytes before pooling
	r.tailBuf = r.tailBuf[:0]
	if cap(r.tailBuf) > 2*r.cfg.MaxCoalescedChunkBytes {
		r.tailBuf = nil
	}
	r.tailMerged, r.saturated, r.evicted, r.closed = false, false, false, false
	r.stallSince, r.evictAt = time.Time{}, time.Time{}
	r.coalesced = 0
	r.mu.Unlock()
	drain(r.notEmpty)
	drain(r.notFull)
	Counters.RingBytesBound.Add(-r.accounted)
	r.accounted = 0
	Counters.RingsInUse.Add(-1)
	ringPool.Put(r)
}

func drain(ch chan struct{}) {
	select {
	case <-ch:
	default:
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// ratioLocked is max(slot occupancy, byte occupancy).
func (r *Ring) ratioLocked() float64 {
	a := float64(r.size) / float64(len(r.slots))
	b := float64(r.bytes) / float64(r.cfg.MaxBufferedBytes)
	return max(a, b)
}

// State reports the current watermark state.
func (r *Ring) State() State {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.evicted:
		return StateEvicted
	case r.saturated || r.ratioLocked() >= 1:
		return StateSaturated
	case r.ratioLocked() >= r.cfg.CoalesceWatermark:
		return StateCoalesce
	}
	return StateNormal
}

// Len returns the number of occupied slots.
func (r *Ring) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.size
}

// Coalesced returns how many deltas were merged into an existing slot.
func (r *Ring) Coalesced() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.coalesced
}

// Evicted reports whether the stall budget was exhausted.
func (r *Ring) Evicted() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.evicted
}

// EvictDeadline returns the instant the stall budget expired (zero if not evicted).
func (r *Ring) EvictDeadline() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.evictAt
}

// Close marks the ring finished. The consumer drains what is buffered and
// then sees ErrClosed; a blocked producer wakes with ErrClosed.
func (r *Ring) Close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	signal(r.notEmpty)
	signal(r.notFull)
}

func (r *Ring) tailLocked() *protocol.CanonicalEvent {
	return &r.slots[(r.head+r.size-1)%len(r.slots)]
}

// materializeLocked folds the merge scratch back into the tail slot's string.
func (r *Ring) materializeLocked() {
	if r.tailMerged {
		r.tailLocked().TextDelta = string(r.tailBuf)
		r.tailMerged = false
	}
}

// pushLocked tries to enqueue ev, merging when under pressure. It reports
// whether ev was accepted.
func (r *Ring) pushLocked(ev *protocol.CanonicalEvent) bool {
	n := len(ev.TextDelta)
	ratio := r.ratioLocked()

	if ev.Kind == protocol.EventContentDelta && r.size > 0 && ratio >= r.cfg.CoalesceWatermark {
		tail := r.tailLocked()
		if tail.Kind == protocol.EventContentDelta && tail.Model == ev.Model && tail.ID == ev.ID {
			tl := len(tail.TextDelta)
			if r.tailMerged {
				tl = len(r.tailBuf)
			}
			if tl+n <= r.cfg.MaxCoalescedChunkBytes && r.bytes+n <= r.cfg.MaxBufferedBytes {
				if !r.tailMerged {
					r.tailBuf = append(r.tailBuf[:0], tail.TextDelta...)
					r.tailMerged = true
				}
				r.tailBuf = append(r.tailBuf, ev.TextDelta...)
				r.bytes += n
				r.coalesced++
				Counters.Coalesced.Add(1)
				return true
			}
		}
	}

	full := r.size == len(r.slots) || (r.size > 0 && r.bytes+n > r.cfg.MaxBufferedBytes)
	if full || (r.saturated && ratio >= r.cfg.RecoverWatermark) {
		r.saturated = true
		return false
	}
	r.materializeLocked()
	r.slots[(r.head+r.size)%len(r.slots)] = *ev
	r.size++
	r.bytes += n
	return true
}

// Push enqueues ev. When the ring is saturated it waits, up to the remaining
// MaxClientStall budget, for the consumer to drain below RecoverWatermark;
// if the budget expires the ring is evicted and ErrEvicted is returned. It
// returns ctx.Err() if ctx ends first and ErrClosed after Close.
func (r *Ring) Push(ctx context.Context, ev *protocol.CanonicalEvent) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		r.mu.Lock()
		switch {
		case r.evicted:
			r.mu.Unlock()
			return ErrEvicted
		case r.closed:
			r.mu.Unlock()
			return ErrClosed
		}
		if r.pushLocked(ev) {
			r.mu.Unlock()
			signal(r.notEmpty)
			return nil
		}
		now := time.Now()
		if r.stallSince.IsZero() {
			r.stallSince = now
		}
		remaining := r.cfg.MaxClientStall - now.Sub(r.stallSince)
		if remaining <= 0 {
			r.evicted = true
			r.evictAt = r.stallSince.Add(r.cfg.MaxClientStall)
			r.mu.Unlock()
			signal(r.notEmpty)
			return ErrEvicted
		}
		r.mu.Unlock()

		if timer == nil {
			timer = time.NewTimer(remaining)
		} else {
			timer.Reset(remaining)
		}
		select {
		case <-r.notFull:
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Pop dequeues the oldest event, blocking until one is available. Buffered
// events are drained after Close; after eviction Pop returns ErrEvicted
// immediately (the backlog is discarded).
func (r *Ring) Pop(ctx context.Context) (protocol.CanonicalEvent, error) {
	for {
		r.mu.Lock()
		if r.evicted {
			r.mu.Unlock()
			return protocol.CanonicalEvent{}, ErrEvicted
		}
		if r.size > 0 {
			if r.size == 1 {
				r.materializeLocked()
			}
			ev := r.slots[r.head]
			r.slots[r.head] = protocol.CanonicalEvent{}
			r.head = (r.head + 1) % len(r.slots)
			r.size--
			r.bytes -= len(ev.TextDelta)
			if r.size == 0 {
				r.head, r.bytes = 0, 0
			}
			if r.ratioLocked() < r.cfg.RecoverWatermark {
				r.saturated = false
				r.stallSince = time.Time{}
			}
			r.mu.Unlock()
			signal(r.notFull)
			return ev, nil
		}
		if r.closed {
			r.mu.Unlock()
			return protocol.CanonicalEvent{}, ErrClosed
		}
		r.mu.Unlock()
		select {
		case <-r.notEmpty:
		case <-ctx.Done():
			return protocol.CanonicalEvent{}, ctx.Err()
		}
	}
}
