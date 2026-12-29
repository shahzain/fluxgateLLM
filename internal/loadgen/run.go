package loadgen

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/httpx"
)

// Persona identifies a client behaviour.
type Persona int

const (
	Fast Persona = iota
	Slow
	Abort
	numPersonas
)

func (p Persona) String() string { return [...]string{"fast", "slow", "abort"}[p] }

// PersonaStats are the atomic outcome counters of one persona.
type PersonaStats struct {
	Total       atomic.Int64 // streams attempted
	Completed   atomic.Int64 // full stream incl. [DONE]
	Evicted     atomic.Int64 // ended with slow_consumer_evicted frame
	Aborted     atomic.Int64 // client cancelled on purpose (abort persona, slow max-life)
	Reset       atomic.Int64 // transport reset / EOF without terminator
	RateLimited atomic.Int64 // HTTP 429
	HTTPErrors  atomic.Int64 // other non-200 statuses / dial errors
	FailedOver  atomic.Int64 // X-Fluxgate-Failovers > 0
	Violations  atomic.Int64 // protocol violations (bad JSON, no [DONE], empty text)
	StreamError atomic.Int64 // in-band non-eviction error frame
	Tokens      atomic.Int64 // content deltas received
}

// state is the mutable run state.
type state struct {
	cfg     Config
	stats   [numPersonas]PersonaStats
	ttft    Hist // fast persona, request sent -> first content delta
	tpot    Hist // fast persona, mean inter-delta gap per stream
	bufPool sync.Pool

	errMu    sync.Mutex
	errKinds map[string]int64 // distinct HTTP/dial error summaries -> count
}

func (s *state) noteErr(kind string) {
	if len(kind) > 120 {
		kind = kind[:120]
	}
	s.errMu.Lock()
	if s.errKinds == nil {
		s.errKinds = map[string]int64{}
	}
	if len(s.errKinds) < 16 || s.errKinds[kind] > 0 {
		s.errKinds[kind]++
	}
	s.errMu.Unlock()
}

func newTransport(cfg Config, smallWindow bool) *http.Transport {
	d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	if smallWindow && !cfg.H2C {
		d.Control = func(_, _ string, c syscall.RawConn) error { setRcvBuf(c, 4096); return nil }
	}
	tr := &http.Transport{
		DialContext:         d.DialContext,
		MaxIdleConns:        0,
		MaxIdleConnsPerHost: 4096,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	if cfg.H2C {
		httpx.UseH2C(tr)
		h2 := &http.HTTP2Config{MaxReceiveBufferPerConnection: 64 << 20}
		if smallWindow {
			// A tiny per-stream window makes a client that stops reading fill the
			// stream's flow-control window after a few KB, as a real frozen
			// socket would, so the gateway's backpressure path is exercised.
			h2.MaxReceiveBufferPerStream = 16 << 10
		} else {
			h2.MaxReceiveBufferPerStream = 1 << 20
		}
		tr.HTTP2 = h2
	}
	return tr
}

type clients struct {
	trs  []*http.Transport
	fast []*http.Client // striped by worker index
	slow []*http.Client
}

func newClients(cfg Config) *clients {
	c := &clients{}
	mk := func(small bool, n int) []*http.Client {
		out := make([]*http.Client, n)
		for i := range out {
			tr := newTransport(cfg, small)
			c.trs = append(c.trs, tr)
			out[i] = &http.Client{Transport: tr} // no Timeout: streams are bounded by contexts
		}
		return out
	}
	if cfg.H2C {
		c.fast = mk(false, cfg.H2Conns)
		c.slow = mk(true, max(1, cfg.H2Conns/2))
	} else {
		c.fast = mk(false, 1)
		c.slow = mk(true, 1)
	}
	return c
}

func (c *clients) closeIdle() {
	for _, t := range c.trs {
		t.CloseIdleConnections()
	}
}

func (s *state) newReq(ctx context.Context, maxTokens int) (*http.Request, error) {
	body := `{"model":"gpt-chaos","stream":true,"max_tokens":` + strconv.Itoa(maxTokens) +
		`,"messages":[{"role":"user","content":"Tell me a long story about gateways."}]}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.Target+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", "Bearer fg_"+s.cfg.Tenant+"_loadgen")
	return req, nil
}

type chunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Error *struct {
		Code string `json:"code"`
	} `json:"error"`
}

// open issues the request and classifies non-200 responses. On ok the caller
// owns resp.Body.
func (s *state) open(ctx context.Context, c *http.Client, p Persona, maxTokens int) (*http.Response, bool) {
	st := &s.stats[p]
	st.Total.Add(1)
	req, err := s.newReq(ctx, maxTokens)
	if err != nil {
		st.HTTPErrors.Add(1)
		return nil, false
	}
	resp, err := c.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			st.Aborted.Add(1)
		} else {
			st.HTTPErrors.Add(1)
			s.noteErr("transport: " + err.Error())
			backoff(ctx)
		}
		return nil, false
	}
	switch resp.StatusCode {
	case 200:
	case 429:
		st.RateLimited.Add(1)
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return nil, false
	default:
		st.HTTPErrors.Add(1)
		s.noteErr("status " + strconv.Itoa(resp.StatusCode))
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		backoff(ctx)
		return nil, false
	}
	if n, _ := strconv.Atoi(resp.Header.Get("X-Fluxgate-Failovers")); n > 0 {
		st.FailedOver.Add(1)
	}
	return resp, true
}

// backoff keeps a failing client from hot-looping on connection errors.
func backoff(ctx context.Context) {
	select {
	case <-time.After(100 * time.Millisecond):
	case <-ctx.Done():
	}
}

func (s *state) getBuf() *[]byte {
	if b, ok := s.bufPool.Get().(*[]byte); ok {
		return b
	}
	b := make([]byte, 64<<10)
	return &b
}

// runFast drains a stream immediately, validating every frame.
func (s *state) runFast(ctx context.Context, c *http.Client) {
	st := &s.stats[Fast]
	start := time.Now()
	resp, ok := s.open(ctx, c, Fast, s.cfg.MaxTokens)
	if !ok {
		return
	}
	defer resp.Body.Close()
	buf := s.getBuf()
	defer s.bufPool.Put(buf)
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(*buf, 1<<20)

	var first, last time.Time
	var deltas int64
	var text int
	sawDone, errFrame, violation := false, false, false
	for sc.Scan() {
		payload, isData := bytes.CutPrefix(sc.Bytes(), []byte("data: "))
		if !isData {
			continue
		}
		if string(payload) == "[DONE]" {
			sawDone = true
			continue
		}
		var ch chunk
		if err := json.Unmarshal(payload, &ch); err != nil {
			violation = true
			break
		}
		if ch.Error != nil {
			errFrame = true
			continue
		}
		for _, choice := range ch.Choices {
			if choice.Delta.Content == "" {
				continue
			}
			now := time.Now()
			if deltas == 0 {
				first = now
			}
			last = now
			deltas++
			text += len(choice.Delta.Content)
		}
	}
	err := sc.Err()
	st.Tokens.Add(deltas)
	switch {
	case violation:
		st.Violations.Add(1)
	case errFrame:
		st.StreamError.Add(1)
	case err != nil:
		st.Reset.Add(1)
	case sawDone && deltas > 0 && text > 0:
		st.Completed.Add(1)
		s.ttft.Observe(first.Sub(start))
		if deltas > 1 {
			s.tpot.Observe(last.Sub(first) / time.Duration(deltas-1))
		}
	default:
		st.Violations.Add(1) // clean EOF without [DONE] or without content
	}
}

var evictMarker = []byte("slow_consumer_evicted")

// runSlow reads SlowReadBytes every SlowReadEvery and periodically freezes.
func (s *state) runSlow(ctx context.Context, c *http.Client, rng *rand.Rand) {
	st := &s.stats[Slow]
	ctx, cancel := context.WithTimeout(ctx, s.cfg.SlowMaxLife)
	defer cancel()
	resp, ok := s.open(ctx, c, Slow, s.cfg.SlowMaxTokens)
	if !ok {
		return
	}
	defer resp.Body.Close()
	buf := make([]byte, s.cfg.SlowReadBytes)
	tail := make([]byte, 0, 1024)
	reads, freezes := 0, 0
	// Jitter so thousands of slow clients do not all freeze in lockstep.
	freezeAt := s.cfg.SlowFreezeEvery + rng.IntN(max(1, s.cfg.SlowFreezeEvery))
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			tail = append(tail, buf[:n]...)
			if len(tail) > 768 {
				tail = append(tail[:0], tail[len(tail)-512:]...)
			}
		}
		if bytes.Contains(tail, evictMarker) {
			io.Copy(io.Discard, resp.Body)
			st.Evicted.Add(1)
			return
		}
		if err != nil {
			switch {
			case err == io.EOF && bytes.Contains(tail, []byte("[DONE]")):
				st.Completed.Add(1)
			case ctx.Err() != nil:
				st.Aborted.Add(1)
			default:
				// Terminated without [DONE] or a readable eviction frame: the frame is
				// best-effort and cannot be delivered while the client window is full.
				st.Reset.Add(1)
			}
			return
		}
		reads++
		wait := s.cfg.SlowReadEvery
		if freezes >= s.cfg.SlowFreezes {
			wait = 0 // recovered: drain at full speed and observe how the stream ended
		} else if reads >= freezeAt {
			reads = 0
			freezes++
			wait = s.cfg.SlowFreeze
		}
		if wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				st.Aborted.Add(1)
				return
			}
		}
	}
}

// runAbort reads AbortMin..AbortMax content deltas, then cancels its context.
func (s *state) runAbort(ctx context.Context, c *http.Client, rng *rand.Rand) {
	st := &s.stats[Abort]
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	resp, ok := s.open(ctx, c, Abort, s.cfg.MaxTokens)
	if !ok {
		return
	}
	defer resp.Body.Close()
	target := s.cfg.AbortMinTokens + rng.IntN(s.cfg.AbortMaxTokens-s.cfg.AbortMinTokens+1)
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 4096), 1<<20)
	got := 0
	for sc.Scan() {
		payload, isData := bytes.CutPrefix(sc.Bytes(), []byte("data: "))
		if !isData || string(payload) == "[DONE]" {
			continue
		}
		var ch chunk
		if json.Unmarshal(payload, &ch) != nil {
			st.Violations.Add(1)
			return
		}
		for _, choice := range ch.Choices {
			if choice.Delta.Content != "" {
				got++
			}
		}
		if got >= target {
			st.Tokens.Add(int64(got))
			st.Aborted.Add(1)
			cancel() // RST_STREAM (h2) / TCP close (h1)
			return
		}
	}
	st.Tokens.Add(int64(got))
	st.Completed.Add(1) // stream ended before reaching the abort point
}

func (s *state) pick(rng *rand.Rand) Persona {
	r := rng.IntN(100)
	switch {
	case r < s.cfg.FastPct:
		return Fast
	case r < s.cfg.FastPct+s.cfg.SlowPct:
		return Slow
	default:
		return Abort
	}
}

// loop runs one closed-loop worker until ctx ends; in-flight streams are cut
// only by hardCtx.
func (s *state) loop(ctx, hardCtx context.Context, idx int, cl *clients, wg *sync.WaitGroup) {
	defer wg.Done()
	rng := rand.New(rand.NewPCG(s.cfg.Seed, uint64(idx)+1))
	if s.cfg.Ramp > 0 {
		select {
		case <-time.After(time.Duration(rng.Int64N(int64(s.cfg.Ramp)))):
		case <-ctx.Done():
			return
		}
	}
	fast := cl.fast[idx%len(cl.fast)]
	slow := cl.slow[idx%len(cl.slow)]
	for ctx.Err() == nil {
		switch s.pick(rng) {
		case Fast:
			s.runFast(hardCtx, fast)
		case Slow:
			s.runSlow(hardCtx, slow, rng)
		case Abort:
			s.runAbort(hardCtx, fast, rng)
		}
	}
}
