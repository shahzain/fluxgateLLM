// Command fluxgate is the LLM streaming & backpressure gateway: a public
// proxy listener plus an admin listener (/metrics, /healthz, /readyz, pprof).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/httpx"
	"github.com/fluxgate-llm/fluxgate-llm/internal/proxy"
	"github.com/fluxgate-llm/fluxgate-llm/internal/ratelimit"
	"github.com/fluxgate-llm/fluxgate-llm/internal/router"
	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], nil); err != nil {
		fmt.Fprintln(os.Stderr, "fluxgate:", err)
		os.Exit(1)
	}
}

// adminMux builds the admin handler on its own mux (never DefaultServeMux).
func adminMux(m *telemetry.Metrics, ready *atomic.Bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "draining\n", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

// run boots the gateway from args and blocks until ctx is cancelled. bound,
// if non-nil, receives the public and admin addresses once listening.
func run(ctx context.Context, args []string, bound chan<- [2]string) error {
	fs := flag.NewFlagSet("fluxgate", flag.ContinueOnError)
	cfgPath := fs.String("config", "config.yaml", "path to the YAML config")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	if len(cfg.Upstreams) == 0 {
		return errors.New("config: at least one upstream is required")
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	shutdownTrace, err := telemetry.Setup(ctx, cfg.Telemetry)
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	limiter, err := ratelimit.NewSharded(ratelimit.ShardedConfig{Tiers: cfg.Tiers, Tenants: cfg.Tenants})
	if err != nil {
		return err
	}
	// The metrics collector needs the router's breakers and the router needs
	// the metrics; break the cycle with a late-bound reference.
	var rt *router.Router
	metrics := telemetry.NewMetrics(limiter, func() []telemetry.BreakerView { return rt.BreakerViews() })
	rt, err = router.New(router.Options{Upstreams: cfg.Upstreams, Breaker: cfg.Breaker, Metrics: metrics, StreamIdleTimeout: cfg.Router.StreamIdleTimeout})
	if err != nil {
		return err
	}
	defer rt.Close()

	for _, u := range cfg.Upstreams {
		if u.APIKeyEnv != "" && os.Getenv(u.APIKeyEnv) == "" {
			log.Warn("upstream api key env var is empty; sending no credentials", "upstream", u.Name, "env", u.APIKeyEnv)
		}
	}

	var ready atomic.Bool
	public := proxy.New(proxy.Options{Config: cfg, Limiter: limiter, Router: rt, Metrics: metrics, Logger: log})
	return serve(ctx, cfg.Server, log, public, adminMux(metrics, &ready), &ready, bound)
}

// serve runs the public and admin servers until ctx is cancelled, then drains
// gracefully. If bound is non-nil it receives the public and admin addresses
// once both listeners are up (used by tests).
func serve(ctx context.Context, sc config.ServerConfig, log *slog.Logger, public, admin http.Handler, ready *atomic.Bool, bound chan<- [2]string) error {
	pubLn, err := net.Listen("tcp", sc.ListenAddr)
	if err != nil {
		return err
	}
	admLn, err := net.Listen("tcp", sc.AdminAddr)
	if err != nil {
		pubLn.Close()
		return err
	}
	// No WriteTimeout: streams are long-lived and every flush carries its own
	// write deadline inside internal/buffer.
	pubSrv := &http.Server{Handler: public, ReadHeaderTimeout: sc.ReadHeaderTimeout, IdleTimeout: 120 * time.Second}
	admSrv := &http.Server{Handler: admin, ReadHeaderTimeout: sc.ReadHeaderTimeout}
	httpx.ConfigureServer(pubSrv, sc.H2C, sc.HTTP2MaxConcurrentStreams)
	httpx.ConfigureServer(admSrv, sc.H2C, 0)

	errc := make(chan error, 2)
	var wg sync.WaitGroup
	for _, s := range []struct {
		srv *http.Server
		ln  net.Listener
	}{{pubSrv, pubLn}, {admSrv, admLn}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.srv.Serve(s.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}()
	}
	ready.Store(true)
	log.Info("fluxgate listening", "public", pubLn.Addr().String(), "admin", admLn.Addr().String())
	if bound != nil {
		bound <- [2]string{pubLn.Addr().String(), admLn.Addr().String()}
	}

	var serveErr error
	select {
	case <-ctx.Done():
		log.Info("shutdown signal received; draining")
	case serveErr = <-errc:
		log.Error("server failed", "err", serveErr)
	}

	ready.Store(false) // fail readiness first so load balancers stop sending
	grace, cancel := context.WithTimeout(context.Background(), sc.ShutdownGrace)
	defer cancel()
	if err := pubSrv.Shutdown(grace); err != nil {
		// Grace expired with streams still open: closing the listener's conns
		// cancels each request ctx, which cancels upstream requests and
		// commits every rate-limit lease via the handlers' defers.
		log.Warn("graceful drain timed out; closing remaining streams", "err", err)
		_ = pubSrv.Close()
	}
	adminGrace, cancelAdmin := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelAdmin()
	if err := admSrv.Shutdown(adminGrace); err != nil {
		_ = admSrv.Close()
	}
	wg.Wait()
	return serveErr
}
