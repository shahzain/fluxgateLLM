package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestDefaultValid(t *testing.T) {
	c := Default()
	if err := c.Validate(); err != nil {
		t.Fatalf("default config invalid: %v", err)
	}
}

func TestExampleYAMLLoads(t *testing.T) {
	c, err := Load("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Upstreams) != 2 || c.Upstreams[1].Provider != "anthropic" {
		t.Fatalf("unexpected upstreams: %+v", c.Upstreams)
	}
	if c.Tenants["acme"] != "pro" {
		t.Fatalf("tenants: %+v", c.Tenants)
	}
	if c.Buffer.MaxClientStall != 3*time.Second {
		t.Fatalf("stall = %v", c.Buffer.MaxClientStall)
	}
}

func TestUnknownFieldRejected(t *testing.T) {
	_, err := Parse([]byte("server:\n  bogus: 1\n"), func(string) string { return "" })
	if err == nil {
		t.Fatal("expected error for unknown field")
	}
}

func TestEmptyFileUsesDefaults(t *testing.T) {
	c, err := Parse(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if c.Buffer.Slots != 128 {
		t.Fatalf("slots = %d", c.Buffer.Slots)
	}
}

func TestEnvOverride(t *testing.T) {
	env := map[string]string{
		"FLUXGATE_LISTEN_ADDR":      ":1234",
		"FLUXGATE_MAX_CLIENT_STALL": "100ms",
		"FLUXGATE_BUFFER_SLOTS":     "64",
	}
	c, err := Parse(nil, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if c.Server.ListenAddr != ":1234" || c.Buffer.MaxClientStall != 100*time.Millisecond || c.Buffer.Slots != 64 {
		t.Fatalf("env not applied: %+v %+v", c.Server, c.Buffer)
	}
	env["FLUXGATE_BUFFER_SLOTS"] = "abc"
	if _, err := Parse(nil, func(k string) string { return env[k] }); err == nil {
		t.Fatal("expected bad int error")
	}
}

func TestValidateFailures(t *testing.T) {
	up := UpstreamConfig{Name: "a", Provider: "openai", BaseURL: "http://x", TTFTTimeout: time.Second}
	tests := []struct {
		name string
		mut  func(*Config)
		want string
	}{
		{"slots", func(c *Config) { c.Buffer.Slots = 0 }, "buffer.slots"},
		{"bytes", func(c *Config) { c.Buffer.MaxBufferedBytes = -1 }, "max_buffered_bytes"},
		{"watermarks", func(c *Config) { c.Buffer.CoalesceWatermark = 0.9 }, "watermarks"},
		{"stall", func(c *Config) { c.Buffer.MaxClientStall = 0 }, "max_client_stall"},
		{"limits", func(c *Config) { c.Limits.MaxOutputReserveCap = 1 }, "limits"},
		{"tenant tier", func(c *Config) { c.Tenants["x"] = "nope" }, "unknown tier"},
		{"tier", func(c *Config) { c.Tiers["free"] = TierConfig{} }, "tier \"free\""},
		{"dup upstream", func(c *Config) { c.Upstreams = []UpstreamConfig{up, up} }, "duplicate"},
		{"provider", func(c *Config) { u := up; u.Provider = "x"; c.Upstreams = []UpstreamConfig{u} }, "provider"},
		{"base url", func(c *Config) { u := up; u.BaseURL = ""; c.Upstreams = []UpstreamConfig{u} }, "base_url"},
		{"ttft", func(c *Config) { u := up; u.TTFTTimeout = 0; c.Upstreams = []UpstreamConfig{u} }, "ttft_timeout"},
		{"breaker", func(c *Config) { c.Breaker.FailureThreshold = 2 }, "breaker"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := Default()
			tc.mut(&c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(os.TempDir() + "/definitely-missing-fluxgate.yaml"); err == nil {
		t.Fatal("expected error")
	}
}
