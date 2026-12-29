// Command mock-upstream is a synthetic, fault-injecting LLM streaming server
// speaking OpenAI, Anthropic and Gemini SSE formats. It exists so every
// failure path of fluxgate can be triggered deterministically, with no API keys.
//
// Per-request headers override the flags: X-Mock-TTFT-Ms, X-Mock-TPS,
// X-Mock-Status, X-Mock-Drop-After-Tokens, X-Mock-Format, X-Mock-Tokens,
// X-Mock-Stall-Ms. GET /stats exposes active/completed/cancelled stream counters.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/httpx"
	"github.com/fluxgate-llm/fluxgate-llm/internal/mockupstream"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "mock-upstream:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	opts := mockupstream.DefaultOptions()
	fs := flag.NewFlagSet("mock-upstream", flag.ContinueOnError)
	addr := fs.String("addr", ":9001", "listen address")
	fs.StringVar(&opts.Provider, "provider", opts.Provider, "default wire format for POST /stream: openai|anthropic|gemini (typed routes always use their own format)")
	ttftMs := fs.Int("ttft-ms", int(opts.TTFT/time.Millisecond), "mean prefill delay before the first byte, ms")
	jitterMs := fs.Int("ttft-jitter-ms", int(opts.TTFTJitter/time.Millisecond), "uniform +/- jitter applied to --ttft-ms")
	fs.Float64Var(&opts.TPS, "tps", opts.TPS, "tokens emitted per second (0 = unpaced)")
	fs.IntVar(&opts.Tokens, "tokens", opts.Tokens, "default output length when the request has no max_tokens")
	fs.Float64Var(&opts.ErrorRate, "error-rate", 0, "probability of an injected 503/429")
	fs.Float64Var(&opts.StallRate, "stall-rate", 0, "probability of hanging 10s before the first token")
	fs.IntVar(&opts.UnpacedAtTokens, "unpaced-at-tokens", 0, "emit streams of at least this many tokens unpaced (0 = never)")
	http1Only := fs.Bool("http1-only", false, "disable cleartext HTTP/2 (h2c)")
	fs.Uint64Var(&opts.Seed, "seed", opts.Seed, "random seed")
	if err := fs.Parse(args); err != nil {
		return err
	}
	opts.TTFT = time.Duration(*ttftMs) * time.Millisecond
	opts.TTFTJitter = time.Duration(*jitterMs) * time.Millisecond
	switch opts.Provider {
	case mockupstream.FormatOpenAI, mockupstream.FormatAnthropic, mockupstream.FormatGemini:
	default:
		return fmt.Errorf("invalid --provider %q", opts.Provider)
	}
	if opts.ErrorRate < 0 || opts.ErrorRate > 1 || opts.StallRate < 0 || opts.StallRate > 1 {
		return errors.New("--error-rate and --stall-rate must be within [0,1]")
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mockupstream.NewServer(opts).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	httpx.ConfigureServer(srv, !*http1Only, 100000)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	slog.Info("mock-upstream listening", "addr", *addr, "default_format", opts.Provider)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
	}
	return nil
}
