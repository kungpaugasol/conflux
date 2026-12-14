package enforcement

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/testredis"
)

var redisRateTestPrefixSeq atomic.Uint64

func newRedisRateLimiterForTest(t *testing.T, limits map[string]RateLimit, opts func(*RedisRateLimiterOptions)) *RedisRateLimiter {
	t.Helper()
	srv, err := testredis.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	options := RedisRateLimiterOptions{
		Addr:      srv.Addr,
		KeyPrefix: fmt.Sprintf("test:ratelimit:%d:%d:", time.Now().UnixNano(), redisRateTestPrefixSeq.Add(1)),
		OpTimeout: 100 * time.Millisecond,
	}
	if opts != nil {
		opts(&options)
	}
	limiter, err := NewRedisRateLimiter(limits, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = limiter.Close() })
	return limiter
}

func TestRedisRateLimiterBurstRefillAndRetryAfter(t *testing.T) {
	limiter := newRedisRateLimiterForTest(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 20, Burst: 2, TokensPerMinute: 1_000_000},
	}, nil)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		d, err := limiter.Allow(ctx, "t1", "k1", 10)
		if err != nil || !d.Allowed {
			t.Fatalf("request %d should be allowed: %+v %v", i, d, err)
		}
	}
	d, err := limiter.Allow(ctx, "t1", "k1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatal("third request should be denied")
	}
	if d.RetryAfter <= 0 || d.RetryAfter > time.Second {
		t.Fatalf("unexpected retry after: %v", d)
	}
	if d.RetryAfterSeconds() < 1 {
		t.Fatalf("retry-after header seconds must be >=1: %d", d.RetryAfterSeconds())
	}
	if d.Scope != "tenant" || d.Limit != "requests_per_second" {
		t.Fatalf("unexpected decision: %+v", d)
	}
	var rl *RateLimitedError
	if !errors.As(d.Err(), &rl) || rl.HTTPStatus() != 429 || rl.Code() != "rate_limit_exceeded" {
		t.Fatalf("unexpected error mapping: %v", d.Err())
	}
	time.Sleep(150 * time.Millisecond)
	d, err = limiter.Allow(ctx, "t1", "k1", 10)
	if err != nil || !d.Allowed {
		t.Fatalf("refilled request should be allowed: %+v %v", d, err)
	}
	if limiter.FallbackCount() != 0 {
		t.Fatalf("unexpected fallback count: %d", limiter.FallbackCount())
	}
}

func TestRedisRateLimiterTokensPerMinute(t *testing.T) {
	limiter := newRedisRateLimiterForTest(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 100, Burst: 100, TokensPerMinute: 60},
	}, nil)
	ctx := context.Background()
	if d, err := limiter.Allow(ctx, "t1", "k1", 40); err != nil || !d.Allowed {
		t.Fatalf("first request denied: %+v %v", d, err)
	}
	d, err := limiter.Allow(ctx, "t1", "k1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatalf("over-token request should be denied: %+v", d)
	}
	if d.Limit != "tokens_per_minute" || d.Scope != "tenant" {
		t.Fatalf("unexpected token denial: %+v", d)
	}
	if d.RetryAfter < 9*time.Second || d.RetryAfter > 11*time.Second {
		t.Fatalf("expected ~10s retry after, got %v", d.RetryAfter)
	}
}

func TestRedisRateLimiterConcurrentAtomic(t *testing.T) {
	limiter := newRedisRateLimiterForTest(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 0.1, Burst: 50, TokensPerMinute: 1_000_000},
	}, nil)
	ctx := context.Background()
	results := make(chan bool, 100)
	var wg sync.WaitGroup
	wg.Add(100)
	for i := 0; i < 100; i++ {
		go func() {
			defer wg.Done()
			d, err := limiter.Allow(ctx, "t1", "k1", 1)
			results <- err == nil && d.Allowed
		}()
	}
	wg.Wait()
	close(results)
	allowed := 0
	for ok := range results {
		if ok {
			allowed++
		}
	}
	if allowed != 50 {
		t.Fatalf("allowed = %d, want 50", allowed)
	}
}

func TestRedisRateLimiterFallsBackToLocalWhenRedisDown(t *testing.T) {
	limiter, err := NewRedisRateLimiter(map[string]RateLimit{
		"t1": {RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 60},
	}, RedisRateLimiterOptions{
		Addr:      "127.0.0.1:1",
		KeyPrefix: fmt.Sprintf("test:ratelimit:down:%d:", time.Now().UnixNano()),
		OpTimeout: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer limiter.Close()
	ctx := context.Background()
	d, err := limiter.Allow(ctx, "t1", "k1", 1)
	if err != nil || !d.Allowed {
		t.Fatalf("first fallback request should be allowed: %+v %v", d, err)
	}
	if limiter.FallbackCount() == 0 {
		t.Fatal("expected local fallback to be engaged")
	}
	d, err = limiter.Allow(ctx, "t1", "k1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatal("fallback limiter must enforce configured limit, not fail open")
	}
	if d.RetryAfter <= 0 || d.RetryAfter > 2*time.Second {
		t.Fatalf("unexpected fallback retry after: %v", d)
	}
	if _, err := limiter.Allow(ctx, "missing", "k1", 1); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("expected unknown tenant error, got %v", err)
	}
}
