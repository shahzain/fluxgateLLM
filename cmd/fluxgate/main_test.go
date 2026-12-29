package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/telemetry"
	"github.com/fluxgate-llm/fluxgate-llm/internal/testutil"
)

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestServeAdminEndpointsAndGracefulDrain(t *testing.T) {
	testutil.NoLeaks(t)
	sc := config.Default().Server
	sc.ListenAddr, sc.AdminAddr = "127.0.0.1:0", "127.0.0.1:0"
	sc.ShutdownGrace = 2 * time.Second

	m := telemetry.NewMetrics(nil, nil)
	var ready atomic.Bool
	public := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "pub") })

	ctx, cancel := context.WithCancel(context.Background())
	bound := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, sc, slog.New(slog.NewTextHandler(io.Discard, nil)), public, adminMux(m, &ready), &ready, bound)
	}()
	addrs := <-bound
	pub, adm := "http://"+addrs[0], "http://"+addrs[1]

	if code, body := get(t, pub+"/"); code != 200 || body != "pub" {
		t.Fatalf("public: %d %q", code, body)
	}
	if code, _ := get(t, adm+"/healthz"); code != 200 {
		t.Fatalf("healthz = %d", code)
	}
	if code, _ := get(t, adm+"/readyz"); code != 200 {
		t.Fatalf("readyz = %d", code)
	}
	if code, body := get(t, adm+"/metrics"); code != 200 || len(body) == 0 {
		t.Fatalf("metrics = %d", code)
	}
	if code, _ := get(t, adm+"/debug/pprof/"); code != 200 {
		t.Fatalf("pprof = %d", code)
	}
	if code, _ := get(t, pub+"/metrics"); code != 200 { // public handler answers everything with "pub"
		t.Fatalf("public listener must not expose admin routes specially: %d", code)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after shutdown")
	}
	if ready.Load() {
		t.Fatal("readiness must be false after drain")
	}
	http.DefaultClient.CloseIdleConnections()
}

// Boots the real wiring (config.Load -> limiter -> router -> metrics ->
// proxy -> servers) from the shipped config.example.yaml and shuts it down.
func TestRunBootsFromExampleConfigAndShutsDownCleanly(t *testing.T) {
	testutil.NoLeaks(t)
	// Only the listen addresses are overridden (ephemeral ports); everything
	// else comes from the unmodified example file.
	t.Setenv("FLUXGATE_LISTEN_ADDR", "127.0.0.1:0")
	t.Setenv("FLUXGATE_ADMIN_ADDR", "127.0.0.1:0")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bound := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"-config", "../../config.example.yaml"}, bound) }()

	var addrs [2]string
	select {
	case addrs = <-bound:
	case err := <-done:
		t.Fatalf("run exited during boot: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("gateway did not start")
	}
	pub, adm := "http://"+addrs[0], "http://"+addrs[1]

	if code, _ := get(t, adm+"/readyz"); code != 200 {
		t.Fatalf("readyz = %d", code)
	}
	code, metrics := get(t, adm+"/metrics")
	if code != 200 {
		t.Fatalf("metrics = %d", code)
	}
	// Both example upstreams are wired into the breaker gauge, and the
	// limiter collector is registered.
	for _, want := range []string{
		`fluxgate_circuit_breaker_state{upstream="primary-openai"} 0`,
		`fluxgate_circuit_breaker_state{upstream="secondary-anthropic"} 0`,
		"fluxgate_tokens_reserved_total",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q", want)
		}
	}

	post := func(tenant string) int {
		req, _ := http.NewRequest(http.MethodPost, pub+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":true,"max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer fg_"+tenant+"_secret")
		resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	// "acme" is a tenant in the example file; "ghost" is not.
	if got := post("ghost"); got != http.StatusUnauthorized {
		t.Fatalf("unknown tenant = %d, want 401", got)
	}
	// Known tenant passes auth + rate limiting and reaches the router (the
	// example upstreams on :9001/:9002 are normally down => 503; 200 if a
	// local mock-upstream happens to be running).
	if got := post("acme"); got != http.StatusServiceUnavailable && got != http.StatusOK {
		t.Fatalf("known tenant = %d, want 503 (upstreams down) or 200", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after shutdown")
	}
	if _, err := http.Get(pub + "/"); err == nil {
		t.Fatal("public listener still accepting after shutdown")
	}
	http.DefaultClient.CloseIdleConnections()
}

func TestRunRejectsBadConfigPath(t *testing.T) {
	if err := run(context.Background(), []string{"-config", "does-not-exist.yaml"}, nil); err == nil {
		t.Fatal("expected an error for a missing config file")
	}
}
