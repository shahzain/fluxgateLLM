// Command loadgen is the chaos load generator: fast, slow-consumer and
// mid-stream-abort personas against a running fluxgate, followed by automated
// pre/post-drain health assertions and a Markdown report.
//
// With --spawn it also builds and launches two mock upstreams and the gateway
// as child processes, captures pprof profiles mid-run, and tears everything
// down, so `go run ./cmd/loadgen --spawn` is a complete, self-contained
// benchmark on any OS.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/fluxgate-llm/fluxgate-llm/internal/loadgen"
)

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg := loadgen.DefaultConfig()
	fs := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	var stats multiFlag
	fs.StringVar(&cfg.Target, "target", cfg.Target, "gateway public base URL")
	fs.StringVar(&cfg.Admin, "admin", cfg.Admin, "gateway admin base URL (/metrics, /debug/pprof)")
	fs.Var(&stats, "upstream-stats", "mock-upstream base URL serving /stats (repeatable)")
	fs.IntVar(&cfg.Concurrency, "concurrency", cfg.Concurrency, "concurrent closed-loop workers (= concurrent streams)")
	fs.DurationVar(&cfg.Duration, "duration", cfg.Duration, "how long workers keep starting streams")
	fs.DurationVar(&cfg.Ramp, "ramp", cfg.Ramp, "spread worker start-up over this long")
	fs.DurationVar(&cfg.Settle, "settle", cfg.Settle, "max wait for the system to drain after load stops")
	fs.Uint64Var(&cfg.Seed, "seed", cfg.Seed, "random seed")
	fs.IntVar(&cfg.FastPct, "fast-pct", cfg.FastPct, "percent fast healthy readers")
	fs.IntVar(&cfg.SlowPct, "slow-pct", cfg.SlowPct, "percent throttled slow consumers")
	fs.IntVar(&cfg.AbortPct, "abort-pct", cfg.AbortPct, "percent abrupt mid-stream disconnectors")
	h1 := fs.Bool("http1", false, "use HTTP/1.1 instead of cleartext HTTP/2")
	fs.BoolVar(&cfg.H2C, "h2c", cfg.H2C, "use cleartext HTTP/2 with prior knowledge (default)")
	fs.IntVar(&cfg.H2Conns, "h2-conns", cfg.H2Conns, "h2c: fixed pool of TCP connections workers are striped over")
	fs.StringVar(&cfg.Tenant, "tenant", cfg.Tenant, "gateway tenant (must exist in the gateway config)")
	fs.IntVar(&cfg.MaxTokens, "max-tokens", cfg.MaxTokens, "max_tokens for fast and abort streams")
	fs.IntVar(&cfg.SlowMaxTokens, "slow-max-tokens", cfg.SlowMaxTokens, "max_tokens for slow-consumer streams")
	fs.IntVar(&cfg.SlowReadBytes, "slow-read-bytes", cfg.SlowReadBytes, "slow persona: bytes per read")
	fs.DurationVar(&cfg.SlowReadEvery, "slow-read-every", cfg.SlowReadEvery, "slow persona: interval between reads")
	fs.IntVar(&cfg.SlowFreezeEvery, "slow-freeze-every", cfg.SlowFreezeEvery, "slow persona: reads between freezes (jittered x1-2)")
	fs.DurationVar(&cfg.SlowFreeze, "slow-freeze", cfg.SlowFreeze, "slow persona: freeze length (must exceed the gateway max_client_stall)")
	fs.IntVar(&cfg.SlowFreezes, "slow-freezes", cfg.SlowFreezes, "slow persona: freezes before it recovers and drains")
	fs.DurationVar(&cfg.SlowMaxLife, "slow-max-life", cfg.SlowMaxLife, "slow persona: abandon a stream after this long")
	fs.IntVar(&cfg.MaxHeapMB, "max-heap-mb", cfg.MaxHeapMB, "assert post-drain gateway heap in use below this (MiB)")
	fs.IntVar(&cfg.GoroutineSlack, "goroutine-slack", cfg.GoroutineSlack, "assert post-drain goroutines <= baseline + slack")
	fs.Float64Var(&cfg.MaxFastFailPct, "max-fast-fail-pct", cfg.MaxFastFailPct, "assert fast-persona failure rate below this percent")
	reportOut := fs.String("report-out", "", "also write the Markdown report to this file")

	var sp spawnConfig
	fs.BoolVar(&sp.Enabled, "spawn", false, "build and launch 2 mock upstreams + fluxgate as child processes, capture pprof")
	sp.register(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *h1 {
		cfg.H2C = false
	}
	cfg.UpstreamStats = stats

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var rep *loadgen.Report
	var err error
	if sp.Enabled {
		rep, err = spawnAndRun(ctx, cfg, sp)
	} else {
		rep, err = loadgen.Run(ctx, cfg)
	}
	if rep != nil {
		md := rep.Markdown()
		fmt.Println(md)
		if *reportOut != "" {
			if werr := os.WriteFile(*reportOut, []byte(md), 0o644); werr != nil {
				return werr
			}
		}
	}
	if err != nil {
		return err
	}
	if !rep.Passed() {
		return errors.New("health assertions failed")
	}
	return nil
}
