package loadgen

import (
	"errors"
	"fmt"
	"runtime"
	"time"
)

// Config drives one load run.
type Config struct {
	Target        string   // gateway public base URL, e.g. http://127.0.0.1:8080
	Admin         string   // gateway admin base URL (serves /metrics)
	UpstreamStats []string // mock-upstream base URLs (serve /stats)

	Concurrency int
	Duration    time.Duration
	Ramp        time.Duration // spread worker start-up over this long
	Settle      time.Duration // max wait for the system to drain after load stops
	Seed        uint64

	FastPct, SlowPct, AbortPct int

	H2C     bool // cleartext HTTP/2 with prior knowledge (else HTTP/1.1)
	H2Conns int  // h2c: fixed pool of client connections workers are striped over

	Tenant        string
	MaxTokens     int // fast + abort personas
	SlowMaxTokens int // slow persona (large enough to fill socket buffers)

	// Slow-consumer persona: read SlowReadBytes every SlowReadEvery; after every
	// SlowFreezeEvery reads, stop reading for SlowFreeze (should exceed the
	// gateway's max_client_stall). A slow stream is abandoned after SlowMaxLife.
	SlowReadBytes   int
	SlowReadEvery   time.Duration
	SlowFreezeEvery int
	SlowFreeze      time.Duration
	SlowFreezes     int // freezes before the client "recovers" and drains at full speed
	SlowMaxLife     time.Duration

	AbortMinTokens, AbortMaxTokens int

	// Health assertions.
	MaxHeapMB      int // post-drain heap in use ceiling
	GoroutineSlack int // post-drain goroutines may exceed baseline by this much
	MaxFastFailPct float64
}

// DefaultConfig returns the documented defaults.
func DefaultConfig() Config {
	return Config{
		Target:          "http://127.0.0.1:8080",
		Admin:           "http://127.0.0.1:9090",
		Concurrency:     1000,
		Duration:        30 * time.Second,
		Ramp:            2 * time.Second,
		Settle:          15 * time.Second,
		Seed:            1,
		FastPct:         70,
		SlowPct:         20,
		AbortPct:        10,
		H2C:             true,
		H2Conns:         max(8, runtime.NumCPU()),
		Tenant:          "chaos",
		MaxTokens:       128,
		SlowMaxTokens:   2048,
		SlowReadBytes:   256,
		SlowReadEvery:   500 * time.Millisecond,
		SlowFreezeEvery: 6,
		SlowFreeze:      4 * time.Second,
		SlowFreezes:     1,
		SlowMaxLife:     20 * time.Second,
		AbortMinTokens:  5,
		AbortMaxTokens:  15,
		MaxHeapMB:       1024,
		GoroutineSlack:  50,
		MaxFastFailPct:  1,
	}
}

// Validate checks the config.
func (c *Config) Validate() error {
	var errs []error
	if c.Target == "" || c.Admin == "" {
		errs = append(errs, errors.New("target and admin URLs are required"))
	}
	if c.Concurrency <= 0 {
		errs = append(errs, errors.New("concurrency must be > 0"))
	}
	if c.Duration <= 0 {
		errs = append(errs, errors.New("duration must be > 0"))
	}
	if c.FastPct < 0 || c.SlowPct < 0 || c.AbortPct < 0 || c.FastPct+c.SlowPct+c.AbortPct != 100 {
		errs = append(errs, fmt.Errorf("persona percentages must be >= 0 and sum to 100 (got %d+%d+%d)", c.FastPct, c.SlowPct, c.AbortPct))
	}
	if c.H2C && c.H2Conns <= 0 {
		errs = append(errs, errors.New("h2-conns must be > 0 in h2c mode"))
	}
	if c.AbortMinTokens <= 0 || c.AbortMaxTokens < c.AbortMinTokens {
		errs = append(errs, errors.New("abort token range invalid"))
	}
	if c.SlowReadBytes <= 0 || c.SlowReadEvery <= 0 || c.SlowFreezeEvery <= 0 {
		errs = append(errs, errors.New("slow persona read parameters must be > 0"))
	}
	if c.MaxTokens <= 0 || c.SlowMaxTokens <= 0 {
		errs = append(errs, errors.New("max tokens must be > 0"))
	}
	return errors.Join(errs...)
}

func fmtErr(format string, a ...any) error { return fmt.Errorf("loadgen: "+format, a...) }
