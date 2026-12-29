//go:build redis

package ratelimit

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/fluxgate-llm/fluxgate-llm/internal/config"
)

// Runs only with `-tags redis` and FLUXGATE_REDIS_ADDR pointing at a live
// Redis; otherwise it skips cleanly. Rates are tiny so wall-clock refill
// during the test is negligible.
func newRedisTest(t *testing.T) *Redis {
	addr := os.Getenv("FLUXGATE_REDIS_ADDR")
	if addr == "" {
		t.Skip("FLUXGATE_REDIS_ADDR not set; skipping Redis backend test")
	}
	cli := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := cli.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not reachable at %s: %v", addr, err)
	}
	t.Cleanup(func() { cli.Close() })
	tenant := fmt.Sprintf("t%d", time.Now().UnixNano())
	r, err := NewRedis(RedisConfig{
		Client:    cli,
		Tiers:     map[string]config.TierConfig{"t": {RPM: 1, BurstRPM: 5, TPM: 1, BurstTPM: 10000}},
		Tenants:   map[string]string{tenant: "t", "other": "t"},
		KeyPrefix: "fgtest:" + tenant + ":",
		StateTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("FG_TENANT", tenant)
	return r
}

func TestRedisReserveRefundAndRejection(t *testing.T) {
	r := newRedisTest(t)
	tenant := os.Getenv("FG_TENANT")
	l, h, ok := r.Acquire(tenant, 100, 900)
	if !ok || h.RemainingTokens < 8999 || h.RemainingTokens > 9000 {
		t.Fatalf("ok=%v %+v", ok, h)
	}
	_, h, ok = r.Acquire(tenant, 100, 9900) // needs 10000, ~9000 left
	if ok || h.Reason != RejectTPM || h.RetryAfter <= 0 {
		t.Fatalf("ok=%v %+v", ok, h)
	}
	l.Commit(0, 50)
	l.Commit(0, 50) // idempotent
	if st := r.Stats(); st.Refunded != 850 || st.Reserved != 1000 {
		t.Fatalf("%+v", st)
	}
	if _, h, ok := r.Acquire(tenant, 0, 20000); ok || h.Reason != RejectOversize {
		t.Fatalf("ok=%v %+v", ok, h)
	}
	if _, h, ok := r.Acquire("stranger", 1, 1); ok || h.Reason != RejectUnknownTenant {
		t.Fatalf("%+v", h)
	}
}

func TestRedisAdmissionBoundAcrossClients(t *testing.T) {
	r := newRedisTest(t)
	tenant := os.Getenv("FG_TENANT")
	var mu sync.Mutex
	granted := 0
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				if _, _, ok := r.Acquire(tenant, 0, 1); ok {
					mu.Lock()
					granted++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if granted != 5 { // BurstRPM = 5, refill ~1/min
		t.Fatalf("granted %d, want 5", granted)
	}
}
