package config

import "testing"

func TestH2CDefaultsAndOverrides(t *testing.T) {
	cfg, err := Parse([]byte(`
upstreams:
  - { name: a, provider: openai, base_url: "http://x", model: m, ttft_timeout: 1s, h2c: true }
`), func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Server.H2C || cfg.Server.HTTP2MaxConcurrentStreams != 10000 || !cfg.Upstreams[0].H2C {
		t.Fatalf("unexpected defaults: %+v / %+v", cfg.Server, cfg.Upstreams[0])
	}
	env := map[string]string{"FLUXGATE_H2C": "false", "FLUXGATE_HTTP2_MAX_CONCURRENT_STREAMS": "77"}
	cfg, err = Parse([]byte(`
upstreams:
  - { name: a, provider: openai, base_url: "http://x", model: m, ttft_timeout: 1s }
`), func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.H2C || cfg.Server.HTTP2MaxConcurrentStreams != 77 || cfg.Upstreams[0].H2C {
		t.Fatalf("env overrides not applied: %+v", cfg.Server)
	}
}
