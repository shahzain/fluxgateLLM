package buffer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
)

func delta(s string) *protocol.CanonicalEvent {
	return &protocol.CanonicalEvent{Kind: protocol.EventContentDelta, ID: "id", Model: "m", TextDelta: s}
}

func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return cond()
}

func checkNoLeaks(t *testing.T, baseline int) {
	t.Helper()
	if !waitFor(3*time.Second, func() bool { return runtime.NumGoroutine() <= baseline }) {
		buf := make([]byte, 1<<16)
		buf = buf[:runtime.Stack(buf, true)]
		t.Fatalf("goroutine leak: baseline=%d now=%d\n%s", baseline, runtime.NumGoroutine(), buf)
	}
}

// ---- test response writers -------------------------------------------------

// testWriter is a controllable http.ResponseWriter + http.Flusher that honors
// SetWriteDeadline. freeze: "none", "first" (first Write blocks until its
// deadline), or "always".
type testWriter struct {
	mu      sync.Mutex
	hdr     http.Header
	buf     bytes.Buffer
	writes  int
	dl      time.Time
	changed chan struct{}
	freeze  string
	delay   time.Duration // per-Write latency (slow reader)
	onWrite func(n int)   // called after each successful write (n = total writes)
}

func newTestWriter(freeze string) *testWriter {
	return &testWriter{hdr: http.Header{}, changed: make(chan struct{}), freeze: freeze}
}

func (w *testWriter) Header() http.Header { return w.hdr }
func (w *testWriter) WriteHeader(int)     {}
func (w *testWriter) Flush()              {}

func (w *testWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	w.dl = t
	close(w.changed)
	w.changed = make(chan struct{})
	w.mu.Unlock()
	return nil
}

func (w *testWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	freeze := w.freeze == "always" || (w.freeze == "first" && w.writes == 0)
	delay := w.delay
	w.mu.Unlock()
	if freeze {
		for {
			w.mu.Lock()
			dl, ch := w.dl, w.changed
			w.mu.Unlock()
			if !dl.IsZero() && !time.Now().Before(dl) {
				w.mu.Lock()
				w.writes++ // the frozen attempt is consumed
				w.mu.Unlock()
				return 0, os.ErrDeadlineExceeded
			}
			var tc <-chan time.Time
			var tm *time.Timer
			if !dl.IsZero() {
				tm = time.NewTimer(time.Until(dl))
				tc = tm.C
			}
			select {
			case <-tc:
			case <-ch:
			}
			if tm != nil {
				tm.Stop()
			}
		}
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	w.mu.Lock()
	w.buf.Write(p)
	w.writes++
	n, cb := w.writes, w.onWrite
	w.mu.Unlock()
	if cb != nil {
		cb(n)
	}
	return len(p), nil
}

func (w *testWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// clientText re-parses what a client received and returns the joined content
// text plus whether an error frame with the given code was seen.
func clientParse(t *testing.T, raw string) (texts []string, errCodes []string, done bool) {
	t.Helper()
	sc := protocol.NewScanner(strings.NewReader(raw), 0)
	defer sc.Close()
	codec, _ := protocol.NewCodec("openai")
	for {
		fr, err := sc.Next()
		if err != nil {
			return
		}
		var ev protocol.CanonicalEvent
		ok, derr := codec.Decode(fr, &ev)
		if derr != nil {
			t.Fatalf("client received invalid frame %q: %v", fr.Data, derr)
		}
		for ok {
			switch ev.Kind {
			case protocol.EventContentDelta:
				texts = append(texts, ev.TextDelta)
			case protocol.EventError:
				errCodes = append(errCodes, ev.ErrCode)
			case protocol.EventDone:
				done = true
			}
			ev = protocol.CanonicalEvent{}
			ok = codec.Pending(&ev)
		}
	}
}

// ---- ring tests -----------------------------------------------------------

// 1. Fast consumer: 100 discrete deltas, zero coalescing.
func TestRingFastConsumerNoCoalescing(t *testing.T) {
	r := NewRing(Config{})
	defer r.Release()
	ctx := context.Background()
	for i := 0; i < 100; i++ {
		if err := r.Push(ctx, delta(fmt.Sprintf("t%d ", i))); err != nil {
			t.Fatal(err)
		}
		ev, err := r.Pop(ctx)
		if err != nil || ev.TextDelta != fmt.Sprintf("t%d ", i) {
			t.Fatalf("i=%d ev=%+v err=%v", i, ev, err)
		}
	}
	if r.Coalesced() != 0 || r.State() != StateNormal {
		t.Fatalf("coalesced=%d state=%v", r.Coalesced(), r.State())
	}
}

// 2. Paused consumer: coalesced, lossless.
func TestRingPausedConsumerCoalescesLosslessly(t *testing.T) {
	r := NewRing(Config{Slots: 100, MaxClientStall: time.Second})
	defer r.Release()
	ctx := context.Background()
	var in strings.Builder
	const total = 400
	for i := 0; i < total; i++ {
		s := fmt.Sprintf("w%d ", i)
		in.WriteString(s)
		if err := r.Push(ctx, delta(s)); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
		if i == 68 && r.State() != StateNormal { // 69 of 100 slots < 0.70
			t.Fatalf("state at 69%% = %v", r.State())
		}
	}
	if st := r.State(); st != StateCoalesce {
		t.Fatalf("state = %v, want coalesce", st)
	}
	if r.Coalesced() == 0 || r.Len() >= total {
		t.Fatalf("expected coalescing: coalesced=%d len=%d", r.Coalesced(), r.Len())
	}
	if r.Len() != 70 { // 70 discrete slots (0.70), the rest merged into the 70th
		t.Fatalf("slots used = %d, want 70", r.Len())
	}
	r.Close()
	var out strings.Builder
	n := 0
	for {
		ev, err := r.Pop(ctx)
		if err != nil {
			break
		}
		out.WriteString(ev.TextDelta)
		n++
	}
	if out.String() != in.String() {
		t.Fatalf("lossy coalescing:\n in=%q\nout=%q", in.String(), out.String())
	}
	if n != 70 {
		t.Fatalf("popped %d events", n)
	}
}

func TestRingCoalesceRespectsChunkAndKindBoundaries(t *testing.T) {
	r := NewRing(Config{Slots: 10, MaxCoalescedChunkBytes: 8, CoalesceWatermark: 0.1, MaxClientStall: time.Second})
	defer r.Release()
	ctx := context.Background()
	push := func(ev *protocol.CanonicalEvent) {
		t.Helper()
		if err := r.Push(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	push(delta("aa")) // ratio 0 -> new slot
	push(delta("bb")) // merges (ratio .1)
	push(delta("cc")) // merges
	push(delta("dd")) // merges -> 8 bytes (cap)
	push(delta("ee")) // cap hit -> new slot
	push(&protocol.CanonicalEvent{Kind: protocol.EventToolCallDelta, TextDelta: `[{"index":0}]`})
	push(delta("ff")) // tail is a tool call: must not merge into it
	push(&protocol.CanonicalEvent{Kind: protocol.EventContentDelta, ID: "other", Model: "m", TextDelta: "zz"})
	r.Close()
	var got []string
	for {
		ev, err := r.Pop(ctx)
		if err != nil {
			break
		}
		got = append(got, fmt.Sprintf("%v:%s", ev.Kind, ev.TextDelta))
	}
	want := []string{"content_delta:aabbccdd", "content_delta:ee", `tool_call_delta:[{"index":0}]`, "content_delta:ff", "content_delta:zz"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func TestRingByteCapSaturatesAndEvicts(t *testing.T) {
	r := NewRing(Config{Slots: 1000, MaxBufferedBytes: 64, MaxCoalescedChunkBytes: 16, MaxClientStall: 40 * time.Millisecond})
	defer r.Release()
	ctx := context.Background()
	big := strings.Repeat("x", 16)
	var err error
	start := time.Now()
	for i := 0; i < 100 && err == nil; i++ {
		err = r.Push(ctx, delta(big))
	}
	if err != ErrEvicted {
		t.Fatalf("want ErrEvicted, got %v", err)
	}
	if d := time.Since(start); d < 35*time.Millisecond {
		t.Fatalf("evicted after %v, before stall budget", d)
	}
	if r.State() != StateEvicted {
		t.Fatalf("state %v", r.State())
	}
	if _, err := r.Pop(ctx); err != ErrEvicted {
		t.Fatalf("pop after eviction: %v", err)
	}
}

func TestRingSaturationRecoversWithHysteresis(t *testing.T) {
	r := NewRing(Config{Slots: 10, CoalesceWatermark: 0.7, RecoverWatermark: 0.85, MaxClientStall: 2 * time.Second})
	defer r.Release()
	ctx := context.Background()
	// Fill with non-coalescable events to saturate.
	for i := 0; i < 10; i++ {
		if err := r.Push(ctx, &protocol.CanonicalEvent{Kind: protocol.EventToolCallDelta, TextDelta: "[]"}); err != nil {
			t.Fatal(err)
		}
	}
	if r.State() != StateSaturated {
		t.Fatalf("state %v", r.State())
	}
	pushed := make(chan error, 1)
	go func() {
		pushed <- r.Push(ctx, &protocol.CanonicalEvent{Kind: protocol.EventToolCallDelta, TextDelta: "[]"})
	}()
	select {
	case <-pushed:
		t.Fatal("push must block while saturated")
	case <-time.After(30 * time.Millisecond):
	}
	// Free one slot (9/10 = 0.9 >= 0.85): producer must stay blocked.
	if _, err := r.Pop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pushed:
		t.Fatal("push released before dropping below the recovery watermark")
	case <-time.After(30 * time.Millisecond):
	}
	// Drop to 8/10 = 0.8 < 0.85: producer proceeds.
	if _, err := r.Pop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-pushed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("push did not resume after recovery")
	}
}

func TestRingPushUnblocksOnCloseAndCtx(t *testing.T) {
	r := NewRing(Config{Slots: 1, MaxClientStall: 5 * time.Second})
	defer r.Release()
	ctx, cancel := context.WithCancel(context.Background())
	tc := func() *protocol.CanonicalEvent {
		return &protocol.CanonicalEvent{Kind: protocol.EventToolCallDelta, TextDelta: "[]"}
	}
	_ = r.Push(ctx, tc())
	res := make(chan error, 2)
	go func() { res <- r.Push(ctx, tc()) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-res; err != context.Canceled {
		t.Fatalf("got %v", err)
	}
	go func() { res <- r.Push(context.Background(), tc()) }()
	time.Sleep(20 * time.Millisecond)
	r.Close()
	if err := <-res; err != ErrClosed {
		t.Fatalf("got %v", err)
	}
}

func TestRingReleaseZeroesAndPoolReuse(t *testing.T) {
	r := NewRing(Config{Slots: 8})
	_ = r.Push(context.Background(), delta("SECRET"))
	slots := r.slots
	r.Release()
	for i := range slots {
		if slots[i] != (protocol.CanonicalEvent{}) {
			t.Fatalf("slot %d not zeroed: %+v", i, slots[i])
		}
	}
	r2 := NewRing(Config{Slots: 4})
	defer r2.Release()
	if r2.Len() != 0 || len(r2.slots) != 4 || r2.State() != StateNormal || r2.Evicted() {
		t.Fatalf("reused ring not clean: len=%d slots=%d", r2.Len(), len(r2.slots))
	}
}

// ---- pump tests -----------------------------------------------------------

func emitN(n int, mk func(i int) string) Producer {
	return func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		for i := 0; i < n; i++ {
			if err := push(delta(mk(i))); err != nil {
				return err
			}
		}
		return push(&protocol.CanonicalEvent{Kind: protocol.EventDone})
	}
}

// Pump-level proof of (1): lock-step producer/consumer -> 100 discrete frames.
func TestPumpFastConsumerReceives100DiscreteDeltas(t *testing.T) {
	baseline := runtime.NumGoroutine()
	w := newTestWriter("none")
	acks := make(chan struct{}, 256)
	w.onWrite = func(int) { acks <- struct{}{} }
	prod := func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		for i := 0; i < 100; i++ {
			if err := push(delta(fmt.Sprintf("t%d ", i))); err != nil {
				return err
			}
			select {
			case <-acks: // wait for the consumer to flush it: stays in StateNormal
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return push(&protocol.CanonicalEvent{Kind: protocol.EventDone})
	}
	res := Run(context.Background(), w, Config{}, prod)
	if res.Outcome != OutcomeCompleted || res.Coalesced != 0 || !res.ContentFlushed {
		t.Fatalf("%+v", res)
	}
	texts, _, done := clientParse(t, w.String())
	if len(texts) != 100 || !done {
		t.Fatalf("client got %d deltas done=%v", len(texts), done)
	}
	for i, s := range texts {
		if s != fmt.Sprintf("t%d ", i) {
			t.Fatalf("delta %d = %q", i, s)
		}
	}
	checkNoLeaks(t, baseline)
}

// Pump-level proof of (2): slow reader sees fewer frames but identical text.
func TestPumpSlowConsumerCoalescesLosslessly(t *testing.T) {
	baseline := runtime.NumGoroutine()
	w := newTestWriter("none")
	w.delay = 2 * time.Millisecond
	var in strings.Builder
	const n = 600
	mk := func(i int) string { s := fmt.Sprintf("w%d ", i); return s }
	for i := 0; i < n; i++ {
		in.WriteString(mk(i))
	}
	res := Run(context.Background(), w, Config{Slots: 32, MaxClientStall: 5 * time.Second}, emitN(n, mk))
	if res.Outcome != OutcomeCompleted {
		t.Fatalf("%+v", res)
	}
	texts, _, done := clientParse(t, w.String())
	if strings.Join(texts, "") != in.String() || !done {
		t.Fatal("coalesced stream is not lossless")
	}
	if res.Coalesced == 0 || len(texts) >= n {
		t.Fatalf("expected coalescing: coalesced=%d frames=%d", res.Coalesced, len(texts))
	}
	checkNoLeaks(t, baseline)
}

// 3. Frozen consumer: eviction, upstream cancel < 30ms after the stall
// budget, and an error frame once the socket is writable again.
func TestPumpFrozenConsumerEvicted(t *testing.T) {
	baseline := runtime.NumGoroutine()
	const stall = 100 * time.Millisecond
	w := newTestWriter("first") // first write hangs; later writes (the error frame) succeed
	var upstreamCtx context.Context
	var cancelObserved time.Time
	var mu sync.Mutex
	prod := func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		mu.Lock()
		upstreamCtx = ctx
		mu.Unlock()
		for i := 0; ; i++ {
			if err := push(delta(strings.Repeat("x", 100))); err != nil {
				<-ctx.Done()
				mu.Lock()
				cancelObserved = time.Now()
				mu.Unlock()
				return err
			}
		}
	}
	cfg := Config{Slots: 8, MaxBufferedBytes: 2048, MaxCoalescedChunkBytes: 256, MaxClientStall: stall, WriteFlushTimeout: 5 * time.Second}
	start := time.Now()
	res := Run(context.Background(), w, cfg, prod)
	if res.Outcome != OutcomeSlowEvicted {
		t.Fatalf("outcome %v err=%v", res.Outcome, res.Err)
	}
	if total := time.Since(start); total > 2*time.Second {
		t.Fatalf("eviction took %v; write deadline was not interrupted", total)
	}
	mu.Lock()
	defer mu.Unlock()
	if upstreamCtx.Err() == nil {
		t.Fatal("upstream context not cancelled")
	}
	if lag := cancelObserved.Sub(res.EvictDeadline); lag < 0 || lag > 30*time.Millisecond {
		t.Fatalf("upstream cancel observed %v after stall deadline, want < 30ms", lag)
	}
	if lag := res.UpstreamCancelAt.Sub(res.EvictDeadline); lag > 30*time.Millisecond {
		t.Fatalf("cancel issued %v after stall deadline", lag)
	}
	_, errs, _ := clientParse(t, w.String())
	if len(errs) != 1 || errs[0] != "slow_consumer_evicted" {
		t.Fatalf("client frames: %q", w.String())
	}
	if want := `data: {"error":{"code":"slow_consumer_evicted","message":"Client read rate too slow; stream terminated by backpressure controller"}}`; !strings.Contains(w.String(), want) {
		t.Fatalf("error frame not byte-exact: %q", w.String())
	}
	checkNoLeaks(t, baseline)
}

func TestPumpFullyFrozenSocketStillReturns(t *testing.T) {
	baseline := runtime.NumGoroutine()
	w := newTestWriter("always") // even the error frame cannot be written
	prod := func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		for {
			if err := push(delta(strings.Repeat("y", 64))); err != nil {
				return err
			}
		}
	}
	cfg := Config{Slots: 4, MaxBufferedBytes: 512, MaxClientStall: 50 * time.Millisecond, WriteFlushTimeout: 10 * time.Second, EvictFrameTimeout: 50 * time.Millisecond}
	start := time.Now()
	res := Run(context.Background(), w, cfg, prod)
	if !res.Outcome.Evicted() {
		t.Fatalf("outcome %v", res.Outcome)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("took %v with a frozen socket (10s write deadline must be bypassed)", d)
	}
	checkNoLeaks(t, baseline)
}

func TestPumpWriteDeadlineTimeoutCancelsUpstream(t *testing.T) {
	baseline := runtime.NumGoroutine()
	w := newTestWriter("always")
	cancelled := make(chan struct{})
	prod := func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		if err := push(delta("hello")); err != nil {
			return err
		}
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	}
	start := time.Now()
	res := Run(context.Background(), w, Config{WriteFlushTimeout: 60 * time.Millisecond, MaxClientStall: 10 * time.Second}, prod)
	if res.Outcome != OutcomeWriteTimeout {
		t.Fatalf("outcome %v err=%v", res.Outcome, res.Err)
	}
	select {
	case <-cancelled:
	default:
		t.Fatal("upstream ctx not cancelled")
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("took %v", d)
	}
	checkNoLeaks(t, baseline)
}

func TestPumpClientDisconnectCancelsUpstream(t *testing.T) {
	baseline := runtime.NumGoroutine()
	w := newTestWriter("none")
	ctx, cancel := context.WithCancel(context.Background())
	upstreamDone := make(chan time.Time, 1)
	prod := func(uctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		for i := 0; ; i++ {
			if err := push(delta("t")); err != nil {
				upstreamDone <- time.Now()
				return err
			}
			select {
			case <-time.After(time.Millisecond):
			case <-uctx.Done():
				upstreamDone <- time.Now()
				return uctx.Err()
			}
		}
	}
	go func() { time.Sleep(30 * time.Millisecond); cancel() }()
	res := Run(ctx, w, Config{}, prod)
	if res.Outcome != OutcomeClientGone {
		t.Fatalf("outcome %v err=%v", res.Outcome, res.Err)
	}
	select {
	case <-upstreamDone:
	default:
		t.Fatal("producer did not observe cancellation before Run returned")
	}
	checkNoLeaks(t, baseline)
}

func TestPumpUpstreamErrorEmitsErrorFrame(t *testing.T) {
	baseline := runtime.NumGoroutine()
	w := newTestWriter("none")
	prod := func(ctx context.Context, push func(*protocol.CanonicalEvent) error) error {
		for i := 0; i < 5; i++ {
			_ = push(delta(fmt.Sprintf("t%d ", i)))
		}
		return fmt.Errorf("upstream reset")
	}
	res := Run(context.Background(), w, Config{}, prod)
	if res.Outcome != OutcomeUpstreamError || !res.ContentFlushed {
		t.Fatalf("%+v", res)
	}
	texts, errs, done := clientParse(t, w.String())
	if len(texts) != 5 || len(errs) != 1 || errs[0] != "upstream_error" || done {
		t.Fatalf("texts=%v errs=%v done=%v", texts, errs, done)
	}
	for _, raw := range strings.Split(w.String(), "\n\n") {
		if p := strings.TrimPrefix(raw, "data: "); p != "" && p != "[DONE]" && !json.Valid([]byte(p)) {
			t.Fatalf("invalid frame %q", p)
		}
	}
	checkNoLeaks(t, baseline)
}

// 500 concurrent pumps (mixed fast / slow / frozen / cancelled): goroutines
// and ring pool usage return to baseline.
func TestPumpGoroutineLeak500Mixed(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ringsBefore := Counters.RingsInUse.Load()
	cfg := Config{Slots: 16, MaxBufferedBytes: 4096, MaxCoalescedChunkBytes: 256,
		MaxClientStall: 40 * time.Millisecond, WriteFlushTimeout: 80 * time.Millisecond, EvictFrameTimeout: 20 * time.Millisecond}
	var wg sync.WaitGroup
	outcomes := make([]Outcome, 500)
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var w *testWriter
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			kind := i % 4
			switch kind {
			case 0: // fast
				w = newTestWriter("none")
			case 1: // slow reader
				w = newTestWriter("none")
				w.delay = 3 * time.Millisecond
			case 2: // frozen
				w = newTestWriter("always")
			case 3: // client cancels mid-stream
				w = newTestWriter("none")
				w.delay = time.Millisecond
				go func() { time.Sleep(time.Duration(5+rand.IntN(20)) * time.Millisecond); cancel() }()
			}
			prod := func(uctx context.Context, push func(*protocol.CanonicalEvent) error) error {
				for j := 0; j < 400; j++ {
					if err := push(delta(fmt.Sprintf("tok%d ", j))); err != nil {
						return err
					}
					if kind == 0 && j%20 == 0 {
						time.Sleep(100 * time.Microsecond)
					}
				}
				return push(&protocol.CanonicalEvent{Kind: protocol.EventDone})
			}
			outcomes[i] = Run(ctx, w, cfg, prod).Outcome
		}(i)
	}
	wg.Wait()
	counts := map[Outcome]int{}
	for _, o := range outcomes {
		counts[o]++
	}
	t.Logf("outcomes: %v", counts)
	if counts[OutcomeCompleted] == 0 || counts[OutcomeClientGone] == 0 || (counts[OutcomeSlowEvicted]+counts[OutcomeWriteTimeout]) == 0 {
		t.Fatalf("expected a mix of outcomes, got %v", counts)
	}
	checkNoLeaks(t, baseline)
	if got := Counters.RingsInUse.Load(); got != ringsBefore {
		t.Fatalf("rings leaked: before=%d after=%d", ringsBefore, got)
	}
}

func TestOutcomeAndStateStrings(t *testing.T) {
	for _, s := range []State{StateNormal, StateCoalesce, StateSaturated, StateEvicted} {
		if s.String() == "unknown" {
			t.Fatal(s)
		}
	}
	for _, o := range []Outcome{OutcomeCompleted, OutcomeSlowEvicted, OutcomeWriteTimeout, OutcomeClientGone, OutcomeUpstreamError} {
		if o.String() == "unknown" {
			t.Fatal(o)
		}
	}
}

func TestRingReleaseScrubsMergeScratch(t *testing.T) {
	r := NewRing(Config{Slots: 4, CoalesceWatermark: 0.1, MaxClientStall: time.Second})
	ctx := context.Background()
	for _, s := range []string{"aa", "SECRET-A", "SECRET-B"} {
		if err := r.Push(ctx, delta(s)); err != nil {
			t.Fatal(err)
		}
	}
	if !r.tailMerged || len(r.tailBuf) == 0 {
		t.Fatal("test precondition: tail should be mid-merge")
	}
	scratch, slots := r.tailBuf[:cap(r.tailBuf)], r.slots[:cap(r.slots)]
	r.Release()
	for i, b := range scratch {
		if b != 0 {
			t.Fatalf("tailBuf byte %d not zeroed", i)
		}
	}
	for i := range slots {
		if slots[i] != (protocol.CanonicalEvent{}) {
			t.Fatalf("slot %d not zeroed", i)
		}
	}
}

func BenchmarkRingPushPop(b *testing.B) {
	r := NewRing(Config{})
	defer r.Release()
	ctx := context.Background()
	ev := delta("token ")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := r.Push(ctx, ev); err != nil {
			b.Fatal(err)
		}
		if _, err := r.Pop(ctx); err != nil {
			b.Fatal(err)
		}
	}
	if r.Coalesced() != 0 {
		b.Fatal("normal path must not coalesce")
	}
}

// BenchmarkRingCoalesce keeps the ring at the 70% watermark (90 of 128 slots)
// and measures merge-into-tail pushes. One slot is popped per chunk-cap's worth
// of merges so occupancy stays at the watermark.
func BenchmarkRingCoalesce(b *testing.B) {
	r := NewRing(Config{MaxBufferedBytes: 1 << 30, MaxClientStall: time.Minute}) // slot occupancy drives the watermark
	defer r.Release()
	ctx := context.Background()
	seed := delta(strings.Repeat("s", 4096)) // same size as a full merged chunk: each pop frees what a cycle adds
	for i := 0; i < 90; i++ {                // 90/128 = 0.703 >= 0.70
		if err := r.Push(ctx, seed); err != nil {
			b.Fatal(err)
		}
	}
	if r.State() != StateCoalesce {
		b.Fatalf("precondition: state %v", r.State())
	}
	ev := delta("12345678") // 8 bytes: 512 merges fill one 4 KiB chunk
	b.ReportAllocs()
	b.ResetTimer()
	for i := 1; i <= b.N; i++ {
		if err := r.Push(ctx, ev); err != nil {
			b.Fatal(err)
		}
		if i%512 == 0 {
			if _, err := r.Pop(ctx); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.StopTimer()
	if b.N >= 64 && r.Coalesced() < int64(b.N)*9/10 {
		b.Fatalf("expected mostly merges: coalesced=%d of %d", r.Coalesced(), b.N)
	}
}
