package ratelimit

import (
	"fmt"
	"testing"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
	"github.com/fluxgate-llm/fluxgate-llm/internal/protocol"
)

func BenchmarkEstimator(b *testing.B) {
	small := bigRequest()
	small.Messages = small.Messages[:1]
	small.Tools = nil
	for name, req := range map[string]*protocol.ChatRequest{"small": small, "20msgs_tools_nonascii": bigRequest()} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var sink int
			for i := 0; i < b.N; i++ {
				sink += EstimatePromptTokens(req)
			}
			_ = sink
		})
	}
}

func BenchmarkReserveOutput(b *testing.B) {
	b.ReportAllocs()
	var sink int
	for i := 0; i < b.N; i++ {
		sink += ReserveOutput(i & 8191)
	}
	_ = sink
}

func BenchmarkFNV1a(b *testing.B) {
	b.ReportAllocs()
	var sink uint64
	for i := 0; i < b.N; i++ {
		sink += fnv1a64("tenant-12345") & (numShards - 1)
	}
	_ = sink
}

var benchTier = config.TierConfig{RPM: 6_000_000, BurstRPM: 100_000_000, TPM: 600_000_000, BurstTPM: 100_000_000}

func benchLimiter(b *testing.B, n int) (*Sharded, []string) {
	cfg := ShardedConfig{Tiers: map[string]config.TierConfig{"t": benchTier}, Tenants: map[string]string{}}
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("tenant-%d", i)
		cfg.Tenants[names[i]] = "t"
	}
	s, err := NewSharded(cfg)
	if err != nil {
		b.Fatal(err)
	}
	return s, names
}

func BenchmarkAcquireCommit(b *testing.B) {
	s, names := benchLimiter(b, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l, _, ok := s.Acquire(names[0], 1, 1)
		if !ok {
			b.Fatal("rejected")
		}
		l.Commit(0, 0)
	}
}

func BenchmarkAcquireCommitParallel(b *testing.B) {
	for _, n := range []int{1, 1000, 10000} {
		b.Run(fmt.Sprintf("tenants=%d", n), func(b *testing.B) {
			s, names := benchLimiter(b, n)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					l, _, ok := s.Acquire(names[i%n], 1, 1)
					i++
					if ok {
						l.Commit(0, 0)
					}
				}
			})
		})
	}
}

func BenchmarkAcquireReject(b *testing.B) {
	s, names := benchLimiter(b, 1)
	// Exhaust RPM-independent TPM: ask for more than remains.
	l, _, _ := s.Acquire(names[0], 0, 99_000_000)
	_ = l
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, ok := s.Acquire(names[0], 0, 99_000_000); ok {
			b.Fatal("admitted")
		}
	}
}
