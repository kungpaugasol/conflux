package enforcement

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time          { return c.now }
func (c *fakeClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

func newTestLimiter(t *testing.T, limits map[string]RateLimit, opts ...RateLimiterOption) (*MemoryRateLimiter, *fakeClock) {
	t.Helper()
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	allOpts := append([]RateLimiterOption{WithRateLimiterClock(clock.Now)}, opts...)
	limiter, err := NewMemoryRateLimiter(limits, allOpts...)
	if err != nil {
		t.Fatal(err)
	}
	return limiter, clock
}

func TestBurstAndRefill(t *testing.T) {
	limiter, clock := newTestLimiter(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 1, Burst: 3, TokensPerMinute: 1_000_000},
	})
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		decision, err := limiter.Allow(ctx, "t1", "k1", 10)
		if err != nil || !decision.Allowed {
			t.Fatalf("request %d should be allowed: decision=%+v err=%v", i, decision, err)
		}
	}
	decision, err := limiter.Allow(ctx, "t1", "k1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Allowed {
		t.Fatal("4th request should be denied")
	}
	if decision.RetryAfter <= 0 || decision.RetryAfter > time.Second {
		t.Fatalf("unexpected retry after: %v", decision.RetryAfter)
	}
	if decision.RetryAfterSeconds() < 1 {
		t.Fatalf("retry-after header seconds must be >=1: %d", decision.RetryAfterSeconds())
	}
	if decision.Scope != "tenant" || decision.Limit != "requests_per_second" {
		t.Fatalf("unexpected decision: %+v", decision)
	}
	var rl *RateLimitedError
	if !errors.As(decision.Err(), &rl) {
		t.Fatalf("expected RateLimitedError, got %T", decision.Err())
	}
	if rl.HTTPStatus() != http.StatusTooManyRequests || rl.Code() != "rate_limit_exceeded" {
		t.Fatalf("unexpected error mapping: %+v", rl)
	}
	h := http.Header{}
	SetRetryAfterHeader(h, decision.RetryAfter)
	if h.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After header = %q", h.Get("Retry-After"))
	}
	clock.Advance(time.Second)
	decision, err = limiter.Allow(ctx, "t1", "k1", 10)
	if err != nil || !decision.Allowed {
		t.Fatalf("refilled request should be allowed: %+v err=%v", decision, err)
	}
}

func TestPerKeyAndTenantIsolation(t *testing.T) {
	limiter, _ := newTestLimiter(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 10, Burst: 100, TokensPerMinute: 1_000_000},
		"t2": {RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 1_000_000},
	}, WithRateLimiterMaxEntries(100))
	ctx := context.Background()

	if d, err := limiter.Allow(ctx, "t1", "k1", 1); err != nil || !d.Allowed {
		t.Fatalf("t1/k1 denied: %+v %v", d, err)
	}
	if limiter.Len() != 2 {
		t.Fatalf("expected tenant+key buckets, len=%d", limiter.Len())
	}
	if d, err := limiter.Allow(ctx, "t1", "k2", 1); err != nil || !d.Allowed {
		t.Fatalf("t1/k2 denied: %+v %v", d, err)
	}
	if limiter.Len() != 3 {
		t.Fatalf("expected separate key bucket, len=%d", limiter.Len())
	}
	if d, err := limiter.Allow(ctx, "t2", "k3", 1); err != nil || !d.Allowed {
		t.Fatalf("first t2 request denied: %+v %v", d, err)
	}
	if d, err := limiter.Allow(ctx, "t2", "k3", 1); err != nil || d.Allowed {
		t.Fatalf("second t2 burst should be denied: %+v %v", d, err)
	}
	// t1 is isolated from t2's exhaustion.
	if d, err := limiter.Allow(ctx, "t1", "k1", 1); err != nil || !d.Allowed {
		t.Fatalf("t1 affected by t2: %+v %v", d, err)
	}
}

func TestTokensPerMinute(t *testing.T) {
	limiter, clock := newTestLimiter(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 100, Burst: 100, TokensPerMinute: 60},
	})
	ctx := context.Background()
	// Capacity is 60 tokens; 40 tokens leave 20 tokens.
	if d, err := limiter.Allow(ctx, "t1", "k1", 40); err != nil || !d.Allowed {
		t.Fatalf("first request denied: %+v %v", d, err)
	}
	if d, err := limiter.Allow(ctx, "t1", "k1", 30); err != nil || d.Allowed {
		t.Fatalf("over-token request should be denied: %+v %v", d, err)
	} else if d.Limit != "tokens_per_minute" || d.Scope != "tenant" {
		t.Fatalf("unexpected token denial: %+v", d)
	} else if d.RetryAfter <= 9*time.Second || d.RetryAfter > 11*time.Second {
		t.Fatalf("expected ~10s retry after, got %v", d.RetryAfter)
	}
	// Refill 1 token/sec: after 10s we have 30 tokens.
	clock.Advance(10 * time.Second)
	if d, err := limiter.Allow(ctx, "t1", "k1", 30); err != nil || !d.Allowed {
		t.Fatalf("refilled token request denied: %+v %v", d, err)
	}
}

func TestIdleEvictionAndBoundedMemory(t *testing.T) {
	limiter, clock := newTestLimiter(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 10},
		"t2": {RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 10},
	},
		WithRateLimiterIdleTTL(time.Second),
		WithRateLimiterSweepInterval(time.Second),
		WithRateLimiterMaxEntries(100),
	)
	ctx := context.Background()
	if d, err := limiter.Allow(ctx, "t1", "k1", 1); err != nil || !d.Allowed {
		t.Fatalf("t1 denied: %+v %v", d, err)
	}
	if limiter.Len() != 2 {
		t.Fatalf("expected 2 entries, got %d", limiter.Len())
	}
	// Advance beyond TTL and sweep interval; old tenant+key buckets are evicted.
	clock.Advance(2 * time.Second)
	if d, err := limiter.Allow(ctx, "t2", "k2", 1); err != nil || !d.Allowed {
		t.Fatalf("t2 denied: %+v %v", d, err)
	}
	if limiter.Len() != 2 {
		t.Fatalf("expected idle t1 buckets evicted, len=%d", limiter.Len())
	}

	// Hard max entries cap.
	limitMap := make(map[string]RateLimit)
	for _, tenant := range []string{"a", "b", "c", "d"} {
		limitMap[tenant] = RateLimit{RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 10}
	}
	capped, clock2 := newTestLimiter(t, limitMap,
		WithRateLimiterMaxEntries(3),
		WithRateLimiterSweepInterval(time.Hour),
		WithRateLimiterIdleTTL(time.Hour),
	)
	for _, tenant := range []string{"a", "b", "c", "d"} {
		clock2.Advance(time.Millisecond)
		if _, err := capped.Allow(ctx, tenant, "key-"+tenant, 1); err != nil {
			t.Fatal(err)
		}
		if capped.Len() > 3 {
			t.Fatalf("limiter exceeded max entries: len=%d", capped.Len())
		}
	}
}

func TestFailClosedErrors(t *testing.T) {
	limiter, _ := newTestLimiter(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 10},
	})
	ctx := context.Background()
	if _, err := limiter.Allow(ctx, "missing", "k1", 1); !errors.Is(err, ErrUnknownTenant) {
		t.Fatalf("expected unknown tenant error, got %v", err)
	}
	if _, err := limiter.Allow(ctx, "t1", "k1", -1); !errors.Is(err, ErrInvalidTokens) {
		t.Fatalf("expected invalid tokens error, got %v", err)
	}
	if _, err := limiter.Allow(ctx, "t1", "", 1); err == nil {
		t.Fatal("expected empty key id error")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := limiter.Allow(canceled, "t1", "k1", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled context error, got %v", err)
	}
	// Canceled context must not consume a token.
	if d, err := limiter.Allow(ctx, "t1", "k1", 1); err != nil || !d.Allowed {
		t.Fatalf("cancellation consumed bucket: %+v %v", d, err)
	}
}

func TestNewMemoryRateLimiterValidation(t *testing.T) {
	bad := []map[string]RateLimit{
		{"": {}},
		{"t": {RequestsPerSecond: -1}},
		{"t": {Burst: -1}},
		{"t": {TokensPerMinute: -1}},
		{"t": {RequestsPerSecond: 1, Burst: 0}},
		{"t": {RequestsPerSecond: 0, Burst: 1}},
	}
	for i, limits := range bad {
		if _, err := NewMemoryRateLimiter(limits); err == nil {
			t.Fatalf("case %d expected validation error", i)
		}
	}
}

func TestConcurrentAllow(t *testing.T) {
	limiter, _ := newTestLimiter(t, map[string]RateLimit{
		"t1": {RequestsPerSecond: 1, Burst: 50, TokensPerMinute: 1_000_000},
	})
	ctx := context.Background()
	results := make(chan bool, 100)
	for i := 0; i < 100; i++ {
		go func() {
			d, err := limiter.Allow(ctx, "t1", "k1", 1)
			results <- err == nil && d.Allowed
		}()
	}
	allowed := 0
	for i := 0; i < 100; i++ {
		if <-results {
			allowed++
		}
	}
	if allowed != 50 {
		t.Fatalf("allowed = %d, want 50", allowed)
	}
}
