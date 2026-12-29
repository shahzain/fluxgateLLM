// Package config holds typed, validated gateway configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ServerConfig configures the public and admin listeners.
type ServerConfig struct {
	ListenAddr        string        `yaml:"listen_addr"`
	AdminAddr         string        `yaml:"admin_addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ShutdownGrace     time.Duration `yaml:"shutdown_grace"`
	MaxRequestBytes   int64         `yaml:"max_request_bytes"`
	// H2C enables cleartext HTTP/2 (prior knowledge) alongside HTTP/1.1.
	H2C bool `yaml:"h2c"`
	// HTTP2MaxConcurrentStreams caps concurrent streams per h2 connection.
	HTTP2MaxConcurrentStreams int `yaml:"http2_max_concurrent_streams"`
}

// BufferConfig configures the per-stream ring buffer and backpressure.
type BufferConfig struct {
	Slots                  int           `yaml:"slots"`
	MaxBufferedBytes       int           `yaml:"max_buffered_bytes"`
	MaxCoalescedChunkBytes int           `yaml:"max_coalesced_chunk_bytes"`
	MaxClientStall         time.Duration `yaml:"max_client_stall"`
	WriteFlushTimeout      time.Duration `yaml:"write_flush_timeout"`
	CoalesceWatermark      float64       `yaml:"coalesce_watermark"`
	RecoverWatermark       float64       `yaml:"recover_watermark"`
}

// TierConfig is a rate-limit tier.
type TierConfig struct {
	RPM      float64 `yaml:"rpm"`
	BurstRPM float64 `yaml:"burst_rpm"`
	TPM      float64 `yaml:"tpm"`
	BurstTPM float64 `yaml:"burst_tpm"`
}

// LimitConfig configures output-token reservation.
type LimitConfig struct {
	DefaultOutputReserve int `yaml:"default_output_reserve"`
	MaxOutputReserveCap  int `yaml:"max_output_reserve_cap"`
}

// UpstreamConfig describes one upstream inference provider.
type UpstreamConfig struct {
	Name        string        `yaml:"name"`
	Provider    string        `yaml:"provider"` // openai | anthropic | gemini
	BaseURL     string        `yaml:"base_url"`
	APIKeyEnv   string        `yaml:"api_key_env"`
	Model       string        `yaml:"model"`
	TTFTTimeout time.Duration `yaml:"ttft_timeout"`
	Priority    int           `yaml:"priority"`
	// H2C dials this upstream with cleartext HTTP/2 (prior knowledge). Only
	// meaningful for http:// base URLs whose server speaks h2c.
	H2C bool `yaml:"h2c"`
}

// BreakerConfig configures the per-upstream circuit breaker.
type BreakerConfig struct {
	Window              time.Duration `yaml:"window"`
	Buckets             int           `yaml:"buckets"`
	MinSamples          int           `yaml:"min_samples"`
	FailureThreshold    float64       `yaml:"failure_threshold"`
	ConsecutiveFailures int           `yaml:"consecutive_failures"`
	OpenCooldown        time.Duration `yaml:"open_cooldown"`
	HalfOpenMaxProbes   int           `yaml:"half_open_max_probes"`
}

// RouterConfig tunes the upstream router.
type RouterConfig struct {
	// StreamIdleTimeout aborts a committed upstream stream that sends no SSE
	// frame (not even a keep-alive) for this long.
	StreamIdleTimeout time.Duration `yaml:"stream_idle_timeout"`
}

// TelemetryConfig configures metrics and tracing.
type TelemetryConfig struct {
	MetricsEnabled bool   `yaml:"metrics_enabled"`
	OTLPEndpoint   string `yaml:"otlp_endpoint"`
	ServiceName    string `yaml:"service_name"`
}

// Config is the root gateway configuration.
type Config struct {
	Server    ServerConfig          `yaml:"server"`
	Buffer    BufferConfig          `yaml:"buffer"`
	Tiers     map[string]TierConfig `yaml:"tiers"`
	Tenants   map[string]string     `yaml:"tenants"`
	Limits    LimitConfig           `yaml:"limits"`
	Upstreams []UpstreamConfig      `yaml:"upstreams"`
	Breaker   BreakerConfig         `yaml:"breaker"`
	Router    RouterConfig          `yaml:"router"`
	Telemetry TelemetryConfig       `yaml:"telemetry"`
}

// Default returns a Config populated with the SPEC defaults.
func Default() Config {
	return Config{
		Server: ServerConfig{
			ListenAddr:        ":8080",
			AdminAddr:         ":9090",
			ReadHeaderTimeout: 5 * time.Second,
			ShutdownGrace:     30 * time.Second,
			MaxRequestBytes:   4 << 20,
			H2C:               true,

			HTTP2MaxConcurrentStreams: 10000,
		},
		Buffer: BufferConfig{
			Slots:                  128,
			MaxBufferedBytes:       256 << 10,
			MaxCoalescedChunkBytes: 4096,
			MaxClientStall:         3 * time.Second,
			WriteFlushTimeout:      3 * time.Second,
			CoalesceWatermark:      0.70,
			RecoverWatermark:       0.85,
		},
		Tiers: map[string]TierConfig{
			"free":       {RPM: 60, BurstRPM: 10, TPM: 40000, BurstTPM: 20000},
			"pro":        {RPM: 600, BurstRPM: 100, TPM: 400000, BurstTPM: 200000},
			"enterprise": {RPM: 6000, BurstRPM: 1000, TPM: 4000000, BurstTPM: 2000000},
		},
		Tenants: map[string]string{},
		Limits: LimitConfig{
			DefaultOutputReserve: 512,
			MaxOutputReserveCap:  4096,
		},
		Breaker: BreakerConfig{
			Window:              10 * time.Second,
			Buckets:             10,
			MinSamples:          10,
			FailureThreshold:    0.40,
			ConsecutiveFailures: 5,
			OpenCooldown:        15 * time.Second,
			HalfOpenMaxProbes:   2,
		},
		Router:    RouterConfig{StreamIdleTimeout: 30 * time.Second},
		Telemetry: TelemetryConfig{MetricsEnabled: true, ServiceName: "fluxgate"},
	}
}

// Load reads path (YAML) over the defaults, applies FLUXGATE_* env overrides
// and validates. Unknown YAML fields are rejected.
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("config: read %s: %w", path, err)
	}
	return Parse(raw, os.Getenv)
}

// Parse is Load without file IO; getenv is injectable for tests.
func Parse(raw []byte, getenv func(string) string) (Config, error) {
	cfg := Default()
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("config: parse: %w", err)
	}
	if err := cfg.ApplyEnv(getenv); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ApplyEnv applies FLUXGATE_* overrides.
func (c *Config) ApplyEnv(getenv func(string) string) error {
	var errs []error
	str := func(key string, dst *string) {
		if v := getenv(key); v != "" {
			*dst = v
		}
	}
	dur := func(key string, dst *time.Duration) {
		if v := getenv(key); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("config: %s: %w", key, err))
				return
			}
			*dst = d
		}
	}
	num := func(key string, dst *int) {
		if v := getenv(key); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("config: %s: %w", key, err))
				return
			}
			*dst = n
		}
	}
	str("FLUXGATE_LISTEN_ADDR", &c.Server.ListenAddr)
	str("FLUXGATE_ADMIN_ADDR", &c.Server.AdminAddr)
	dur("FLUXGATE_MAX_CLIENT_STALL", &c.Buffer.MaxClientStall)
	dur("FLUXGATE_WRITE_FLUSH_TIMEOUT", &c.Buffer.WriteFlushTimeout)
	num("FLUXGATE_BUFFER_SLOTS", &c.Buffer.Slots)
	num("FLUXGATE_MAX_BUFFERED_BYTES", &c.Buffer.MaxBufferedBytes)
	str("FLUXGATE_OTLP_ENDPOINT", &c.Telemetry.OTLPEndpoint)
	num("FLUXGATE_HTTP2_MAX_CONCURRENT_STREAMS", &c.Server.HTTP2MaxConcurrentStreams)
	if v := getenv("FLUXGATE_H2C"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("config: FLUXGATE_H2C: %w", err))
		} else {
			c.Server.H2C = b
		}
	}
	return errors.Join(errs...)
}

// Validate reports every configuration problem at once.
func (c *Config) Validate() error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf("config: "+format, args...)) }

	b := c.Buffer
	if b.Slots <= 0 {
		bad("buffer.slots must be > 0 (got %d)", b.Slots)
	}
	if b.MaxBufferedBytes <= 0 {
		bad("buffer.max_buffered_bytes must be > 0 (got %d)", b.MaxBufferedBytes)
	}
	if b.MaxCoalescedChunkBytes <= 0 {
		bad("buffer.max_coalesced_chunk_bytes must be > 0 (got %d)", b.MaxCoalescedChunkBytes)
	}
	if b.MaxClientStall <= 0 {
		bad("buffer.max_client_stall must be > 0")
	}
	if b.WriteFlushTimeout <= 0 {
		bad("buffer.write_flush_timeout must be > 0")
	}
	if !(b.CoalesceWatermark > 0 && b.CoalesceWatermark < b.RecoverWatermark && b.RecoverWatermark <= 1) {
		bad("buffer watermarks must satisfy 0 < coalesce (%v) < recover (%v) <= 1", b.CoalesceWatermark, b.RecoverWatermark)
	}

	if c.Limits.DefaultOutputReserve <= 0 || c.Limits.MaxOutputReserveCap < c.Limits.DefaultOutputReserve {
		bad("limits: need 0 < default_output_reserve (%d) <= max_output_reserve_cap (%d)",
			c.Limits.DefaultOutputReserve, c.Limits.MaxOutputReserveCap)
	}

	for name, t := range c.Tiers {
		if t.RPM <= 0 || t.TPM <= 0 || t.BurstRPM < 1 || t.BurstTPM <= 0 {
			bad("tier %q: rpm, tpm, burst_tpm must be > 0 and burst_rpm >= 1", name)
		}
	}
	if c.Server.MaxRequestBytes <= 0 {
		bad("server.max_request_bytes must be > 0")
	}
	for tenant, tier := range c.Tenants {
		if strings.Contains(tenant, "_") {
			bad("tenant %q must not contain '_' (it delimits fg_<tenant>_<secret>)", tenant)
		}
		if _, ok := c.Tiers[tier]; !ok {
			bad("tenant %q references unknown tier %q", tenant, tier)
		}
	}

	seen := map[string]bool{}
	for i, u := range c.Upstreams {
		switch {
		case u.Name == "":
			bad("upstreams[%d]: name required", i)
		case seen[u.Name]:
			bad("upstreams[%d]: duplicate name %q", i, u.Name)
		}
		seen[u.Name] = true
		switch u.Provider {
		case "openai", "anthropic", "gemini":
		default:
			bad("upstreams[%d] (%s): provider must be openai|anthropic|gemini (got %q)", i, u.Name, u.Provider)
		}
		if u.BaseURL == "" {
			bad("upstreams[%d] (%s): base_url required", i, u.Name)
		}
		if u.TTFTTimeout <= 0 {
			bad("upstreams[%d] (%s): ttft_timeout must be > 0", i, u.Name)
		}
	}

	if c.Router.StreamIdleTimeout <= 0 {
		bad("router.stream_idle_timeout must be > 0")
	}
	br := c.Breaker
	if br.Window <= 0 || br.Buckets <= 0 || br.MinSamples <= 0 || br.ConsecutiveFailures <= 0 ||
		br.OpenCooldown <= 0 || br.HalfOpenMaxProbes <= 0 || br.FailureThreshold <= 0 || br.FailureThreshold > 1 {
		bad("breaker: all values must be > 0 and failure_threshold in (0,1]")
	}
	return errors.Join(errs...)
}
