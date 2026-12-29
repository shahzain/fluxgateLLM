package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/loadgen"
)

// spawnConfig configures --spawn: the self-contained benchmark topology
//
//	loadgen -> fluxgate -> primary (OpenAI mock, injected faults)
//	                    -> secondary (Anthropic mock, healthy)
type spawnConfig struct {
	Enabled bool

	Repo    string
	BinDir  string
	WorkDir string
	Pprof   string

	GatewayAddr, AdminAddr string
	PrimaryPort            int
	SecondaryPort          int

	ErrorRate      float64
	StallRate      float64
	TTFTTimeout    time.Duration
	MockTPS        float64
	MockTTFTMs     int
	UnpacedAt      int
	MaxClientStall time.Duration
	UpstreamH1     bool
	GatewayH1      bool
	NoPprof        bool
	CPUSeconds     int
}

func (s *spawnConfig) register(fs *flag.FlagSet) {
	fs.StringVar(&s.Repo, "repo", ".", "spawn: repository root (to `go build` the binaries)")
	fs.StringVar(&s.BinDir, "bin-dir", "bin", "spawn: where binaries are built")
	fs.StringVar(&s.WorkDir, "work-dir", "", "spawn: config + child logs directory (default: <bin-dir>/bench)")
	fs.StringVar(&s.Pprof, "pprof-dir", "docs/pprof", "spawn: directory for captured pprof profiles and summaries")
	fs.StringVar(&s.GatewayAddr, "gateway-addr", "127.0.0.1:8080", "spawn: gateway public listen addr")
	fs.StringVar(&s.AdminAddr, "gateway-admin-addr", "127.0.0.1:9090", "spawn: gateway admin listen addr")
	fs.IntVar(&s.PrimaryPort, "primary-port", 9001, "spawn: primary (OpenAI) mock port")
	fs.IntVar(&s.SecondaryPort, "secondary-port", 9002, "spawn: secondary (Anthropic) mock port")
	fs.Float64Var(&s.ErrorRate, "primary-error-rate", 0.01, "spawn: primary injected 503/429 probability")
	fs.Float64Var(&s.StallRate, "primary-stall-rate", 0.01, "spawn: primary injected pre-first-token stall probability")
	fs.DurationVar(&s.TTFTTimeout, "ttft-timeout", 500*time.Millisecond, "spawn: gateway ttft_timeout for the primary")
	fs.Float64Var(&s.MockTPS, "mock-tps", 200, "spawn: mock tokens per second")
	fs.IntVar(&s.MockTTFTMs, "mock-ttft-ms", 60, "spawn: mock mean TTFT (ms)")
	fs.IntVar(&s.UnpacedAt, "mock-unpaced-at-tokens", 1000, "spawn: mock emits streams >= this many tokens unpaced (slow-reader fixture)")
	fs.DurationVar(&s.MaxClientStall, "gw-max-client-stall", time.Second, "spawn: gateway buffer.max_client_stall")
	fs.BoolVar(&s.UpstreamH1, "upstream-http1", false, "spawn: gateway talks HTTP/1.1 to the mocks instead of h2c")
	fs.BoolVar(&s.GatewayH1, "gateway-http1-only", false, "spawn: disable h2c on the gateway listener")
	fs.BoolVar(&s.NoPprof, "no-pprof", false, "spawn: skip pprof capture")
	fs.IntVar(&s.CPUSeconds, "pprof-cpu-seconds", 20, "spawn: CPU profile length")
}

func exe(name string) string {
	if runtime.GOOS == "windows" {
		return name + ".exe"
	}
	return name
}

func spawnAndRun(ctx context.Context, cfg loadgen.Config, s spawnConfig) (*loadgen.Report, error) {
	repo, err := filepath.Abs(s.Repo)
	if err != nil {
		return nil, err
	}
	bin, err := filepath.Abs(filepath.Join(repo, s.BinDir))
	if s.BinDir != "" && filepath.IsAbs(s.BinDir) {
		bin = s.BinDir
	}
	if err != nil {
		return nil, err
	}
	work := s.WorkDir
	if work == "" {
		work = filepath.Join(bin, "bench")
	}
	if err := os.MkdirAll(work, 0o755); err != nil {
		return nil, err
	}

	fmt.Fprintln(os.Stderr, "spawn: building fluxgate and mock-upstream")
	for _, c := range []string{"fluxgate", "mock-upstream"} {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(bin, exe(c)), "./cmd/"+c)
		cmd.Dir = repo
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("go build %s: %w", c, err)
		}
	}

	primaryURL := "http://127.0.0.1:" + strconv.Itoa(s.PrimaryPort)
	secondaryURL := "http://127.0.0.1:" + strconv.Itoa(s.SecondaryPort)
	cfgPath := filepath.Join(work, "config.bench.yaml")
	if err := os.WriteFile(cfgPath, []byte(gatewayYAML(s, cfg, primaryURL, secondaryURL)), 0o644); err != nil {
		return nil, err
	}

	var procs []*exec.Cmd
	defer func() {
		for _, p := range procs {
			if p.Process != nil {
				_ = p.Process.Kill()
				_, _ = p.Process.Wait()
			}
		}
	}()
	start := func(name string, args ...string) error {
		logf, err := os.Create(filepath.Join(work, name+".log"))
		if err != nil {
			return err
		}
		cmd := exec.Command(filepath.Join(bin, exe(args[0])), args[1:]...)
		cmd.Stdout, cmd.Stderr = logf, logf
		if err := cmd.Start(); err != nil {
			return fmt.Errorf("start %s: %w", name, err)
		}
		procs = append(procs, cmd)
		return nil
	}
	common := []string{"--tps", fmt.Sprint(s.MockTPS), "--ttft-ms", strconv.Itoa(s.MockTTFTMs), "--ttft-jitter-ms", strconv.Itoa(s.MockTTFTMs / 3),
		"--tokens", strconv.Itoa(cfg.MaxTokens), "--unpaced-at-tokens", strconv.Itoa(s.UnpacedAt)}
	pArgs := append([]string{"mock-upstream", "--addr", "127.0.0.1:" + strconv.Itoa(s.PrimaryPort), "--provider", "openai",
		"--error-rate", fmt.Sprint(s.ErrorRate), "--stall-rate", fmt.Sprint(s.StallRate), "--seed", "7"}, common...)
	sArgs := append([]string{"mock-upstream", "--addr", "127.0.0.1:" + strconv.Itoa(s.SecondaryPort), "--provider", "anthropic", "--seed", "11"}, common...)
	if s.UpstreamH1 {
		pArgs, sArgs = append(pArgs, "--http1-only"), append(sArgs, "--http1-only")
	}
	if err := start("mock-primary", pArgs...); err != nil {
		return nil, err
	}
	if err := start("mock-secondary", sArgs...); err != nil {
		return nil, err
	}
	if err := start("fluxgate", "fluxgate", "--config", cfgPath); err != nil {
		return nil, err
	}

	hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 3 * time.Second}
	for _, u := range []string{primaryURL + "/healthz", secondaryURL + "/healthz", "http://" + s.AdminAddr + "/readyz"} {
		if err := waitHealthy(ctx, hc, u); err != nil {
			return nil, fmt.Errorf("%w (see logs in %s)", err, work)
		}
	}
	fmt.Fprintf(os.Stderr, "spawn: topology up (logs: %s); running %d streams for %s\n", work, cfg.Concurrency, cfg.Duration)

	cfg.Target = "http://" + s.GatewayAddr
	cfg.Admin = "http://" + s.AdminAddr
	cfg.UpstreamStats = []string{primaryURL, secondaryURL}

	pprofDone := make(chan struct{})
	if s.NoPprof {
		close(pprofDone)
	} else {
		go func() {
			defer close(pprofDone)
			capturePprof(ctx, s, cfg)
		}()
	}
	rep, err := loadgen.Run(ctx, cfg)
	<-pprofDone
	return rep, err
}

func waitHealthy(ctx context.Context, c *http.Client, url string) error {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := c.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return nil
			}
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fmt.Errorf("timed out waiting for %s", url)
}

func gatewayYAML(s spawnConfig, cfg loadgen.Config, primary, secondary string) string {
	h2c := !s.UpstreamH1
	return fmt.Sprintf(`# generated by loadgen --spawn
server:
  listen_addr: %q
  admin_addr: %q
  h2c: %v
  http2_max_concurrent_streams: 20000
buffer:
  max_client_stall: %s
tiers:
  chaos: { rpm: 1000000000, burst_rpm: 100000000, tpm: 1000000000, burst_tpm: 100000000 }
tenants:
  %s: chaos
upstreams:
  - { name: primary-openai, provider: openai, base_url: %q, model: gpt-mock, ttft_timeout: %s, priority: 1, h2c: %v }
  - { name: secondary-anthropic, provider: anthropic, base_url: %q, model: claude-mock, ttft_timeout: 5s, priority: 2, h2c: %v }
telemetry:
  otlp_endpoint: ""
`, s.GatewayAddr, s.AdminAddr, !s.GatewayH1, s.MaxClientStall, cfg.Tenant, primary, s.TTFTTimeout, h2c, secondary, h2c)
}

// capturePprof waits until the load is at steady state, then records a CPU
// profile plus heap and allocs profiles from the gateway's admin listener and
// writes `go tool pprof -top` summaries next to them.
func capturePprof(ctx context.Context, s spawnConfig, cfg loadgen.Config) {
	if err := os.MkdirAll(s.Pprof, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "pprof:", err)
		return
	}
	cpuSec := min(s.CPUSeconds, max(1, int(cfg.Duration.Seconds())/2))
	// Steady state starts after ramp-up; centre the CPU window inside the run.
	wait := cfg.Ramp + (cfg.Duration-cfg.Ramp-time.Duration(cpuSec)*time.Second)/2
	if wait < cfg.Ramp {
		wait = cfg.Ramp
	}
	select {
	case <-time.After(wait):
	case <-ctx.Done():
		return
	}
	c := &http.Client{Timeout: time.Duration(cpuSec+30) * time.Second}
	base := cfg.Admin + "/debug/pprof/"
	get := func(path, out string) bool {
		resp, err := c.Get(base + path)
		if err != nil {
			fmt.Fprintln(os.Stderr, "pprof:", err)
			return false
		}
		defer resp.Body.Close()
		f, err := os.Create(filepath.Join(s.Pprof, out))
		if err != nil {
			fmt.Fprintln(os.Stderr, "pprof:", err)
			return false
		}
		defer f.Close()
		_, err = io.Copy(f, resp.Body)
		return err == nil
	}
	fmt.Fprintf(os.Stderr, "pprof: capturing %ds CPU profile\n", cpuSec)
	haveCPU := get("profile?seconds="+strconv.Itoa(cpuSec), "cpu.pprof")
	// Heap and allocs are sampled at the end of the CPU window, still under load.
	haveHeap := get("heap?gc=1", "heap.pprof")
	haveAllocs := get("allocs", "allocs.pprof")

	top := func(out string, args ...string) {
		full := append([]string{"tool", "pprof", "-top", "-nodecount=25"}, args...)
		b, err := exec.Command("go", full...).CombinedOutput()
		if err != nil {
			b = append(b, []byte("\n(go tool pprof failed: "+err.Error()+")\n")...)
		}
		_ = os.WriteFile(filepath.Join(s.Pprof, out), b, 0o644)
	}
	if haveCPU {
		top("cpu.top.txt", filepath.Join(s.Pprof, "cpu.pprof"))
	}
	if haveHeap {
		top("heap_inuse_space.top.txt", "-sample_index=inuse_space", filepath.Join(s.Pprof, "heap.pprof"))
	}
	if haveAllocs {
		top("heap_alloc_space.top.txt", "-sample_index=alloc_space", filepath.Join(s.Pprof, "allocs.pprof"))
	}
}
