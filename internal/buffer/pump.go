package buffer

import (
	"context"
	"errors"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
)

// Outcome is how a pumped stream ended.
type Outcome uint8

// Stream outcomes.
const (
	OutcomeCompleted     Outcome = iota + 1 // producer finished, everything flushed
	OutcomeSlowEvicted                      // client too slow: stall budget exhausted
	OutcomeWriteTimeout                     // a Write/Flush exceeded its deadline
	OutcomeClientGone                       // client disconnected / reset
	OutcomeUpstreamError                    // producer failed; error frame sent
)

func (o Outcome) String() string {
	switch o {
	case OutcomeCompleted:
		return "completed"
	case OutcomeSlowEvicted:
		return "slow_evicted"
	case OutcomeWriteTimeout:
		return "write_timeout"
	case OutcomeClientGone:
		return "client_gone"
	case OutcomeUpstreamError:
		return "upstream_error"
	}
	return "unknown"
}

// Evicted reports whether the client was terminated by backpressure.
func (o Outcome) Evicted() bool { return o == OutcomeSlowEvicted || o == OutcomeWriteTimeout }

// Result summarizes one Run.
type Result struct {
	Outcome Outcome
	Err     error // producer or write error, if any

	Flushed          int  // events written to the client
	ContentFlushed   bool // at least one content/tool delta reached the client (stream is committed)
	Coalesced        int64
	EvictDeadline    time.Time // when the stall budget expired (slow eviction only)
	UpstreamCancelAt time.Time // when the upstream context was cancelled by eviction
}

// Producer generates events. It must stop promptly when ctx is cancelled and
// must call push for each event; a non-nil push error means stop (ctx is
// already cancelled when the cause is eviction). ctx is the upstream context:
// use it for the upstream http.Request so eviction and client disconnects
// abort the upstream call immediately.
type Producer func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error

// evictGate serializes deadline updates with eviction so that an interrupted
// consumer cannot re-arm a long write deadline after the producer side has
// decided to evict.
type evictGate struct {
	mu      sync.Mutex
	evicted bool
}

func (g *evictGate) isEvicted() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.evicted
}

// evict marks the stream evicted and forces any blocked Write to fail now.
func (g *evictGate) evict(rc *http.ResponseController) {
	g.mu.Lock()
	g.evicted = true
	_ = rc.SetWriteDeadline(time.Now().Add(-time.Second))
	g.mu.Unlock()
}

// arm sets the write deadline unless the stream was already evicted.
func (g *evictGate) arm(rc *http.ResponseController, d time.Duration) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.evicted {
		return false
	}
	_ = rc.SetWriteDeadline(time.Now().Add(d)) // ErrNotSupported is tolerated
	return true
}

func isWriteDeadline(err error) bool { return errors.Is(err, os.ErrDeadlineExceeded) }

// Run drives one stream: prod fills a pooled ring buffer on its own
// goroutine while this goroutine drains it to w with a write deadline on
// every Write+Flush. It returns only after the producer goroutine has exited
// and all resources are released, so callers can assert zero goroutine leaks.
//
// Client disconnect (ctx done), write-deadline expiry and slow-consumer
// eviction all cancel the upstream context immediately.
func Run(ctx context.Context, w http.ResponseWriter, cfg Config, prod Producer) Result {
	cfg.withDefaults()
	upCtx, cancelUp := context.WithCancel(ctx)
	defer cancelUp()

	ring := NewRing(cfg)
	rc := http.NewResponseController(w)
	var (
		gate      evictGate
		wg        sync.WaitGroup
		prodErr   error
		cancelAt  time.Time
		cancelOne sync.Once
	)

	push := func(ev *protocol.CanonicalEvent) error {
		err := ring.Push(upCtx, ev)
		if errors.Is(err, ErrEvicted) {
			cancelOne.Do(func() {
				cancelAt = time.Now()
				cancelUp() // stop burning upstream tokens right now
				gate.evict(rc)
			})
		}
		return err
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		prodErr = prod(upCtx, push)
		ring.Close()
	}()

	var (
		res     Result
		frame   []byte
		outcome Outcome
		werr    error
	)
loop:
	for {
		ev, err := ring.Pop(upCtx)
		if err != nil {
			switch {
			case errors.Is(err, ErrEvicted) || ring.Evicted():
				outcome = OutcomeSlowEvicted
			case ctx.Err() != nil:
				outcome = OutcomeClientGone
			case errors.Is(err, ErrClosed):
				outcome = OutcomeCompleted // refined below once the producer is joined
			default:
				outcome = OutcomeClientGone
			}
			break loop
		}
		frame = protocol.AppendClientFrame(frame[:0], &ev)
		if len(frame) == 0 {
			continue
		}
		if !gate.arm(rc, cfg.WriteFlushTimeout) {
			outcome = OutcomeSlowEvicted
			break loop
		}
		_, werr = w.Write(frame)
		if werr == nil {
			werr = rc.Flush()
		}
		if werr != nil {
			switch {
			case gate.isEvicted():
				outcome = OutcomeSlowEvicted
			case isWriteDeadline(werr):
				outcome = OutcomeWriteTimeout
			default:
				outcome = OutcomeClientGone
			}
			res.Err = werr
			break loop
		}
		res.Flushed++
		if ev.Kind == protocol.EventContentDelta || ev.Kind == protocol.EventToolCallDelta {
			res.ContentFlushed = true
		}
	}

	// Tear down: stop upstream, unblock and join the producer.
	cancelUp()
	ring.Close()
	wg.Wait()

	if outcome == OutcomeCompleted && prodErr != nil && ctx.Err() == nil {
		outcome = OutcomeUpstreamError
		res.Err = prodErr
	}
	if outcome == OutcomeCompleted && ctx.Err() != nil && prodErr != nil {
		outcome = OutcomeClientGone
	}

	switch outcome {
	case OutcomeSlowEvicted:
		Counters.SlowEvicted.Add(1)
		res.EvictDeadline = ring.EvictDeadline()
		res.UpstreamCancelAt = cancelAt
		// Best effort: the socket may be frozen, so use a short deadline.
		writeFinal(w, rc, cfg.EvictFrameTimeout, &protocol.CanonicalEvent{
			Kind:       protocol.EventError,
			ErrCode:    "slow_consumer_evicted",
			ErrMessage: "Client read rate too slow; stream terminated by backpressure controller",
		})
	case OutcomeWriteTimeout:
		Counters.WriteTimeouts.Add(1)
	case OutcomeUpstreamError:
		writeFinal(w, rc, cfg.WriteFlushTimeout, &protocol.CanonicalEvent{
			Kind:       protocol.EventError,
			ErrCode:    "upstream_error",
			ErrMessage: "Upstream stream terminated unexpectedly",
		})
	}

	res.Outcome = outcome
	res.Coalesced = ring.Coalesced()
	ring.Release()
	return res
}

// writeFinal writes one terminal frame with a short deadline, ignoring errors.
func writeFinal(w http.ResponseWriter, rc *http.ResponseController, d time.Duration, ev *protocol.CanonicalEvent) {
	_ = rc.SetWriteDeadline(time.Now().Add(d))
	if _, err := w.Write(protocol.AppendClientFrame(nil, ev)); err == nil {
		_ = rc.Flush()
	}
}
