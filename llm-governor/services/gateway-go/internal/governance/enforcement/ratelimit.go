// Package enforcement provides rate limiting enforcement for governance.
package enforcement

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"
)

// RateLimit configures request and token rate limits for a tenant. A zero
// limit disables that dimension.
type RateLimit struct {
	RequestsPerSecond float64
	Burst             int
	TokensPerMinute   int
}

// Decision is the result of a rate limit check.
type Decision struct {
	Allowed    bool
	RetryAfter time.Duration
	Scope      string
	Limit      string
}

// Err returns a typed 429 error when the decision is denied.
func (d Decision) Err() error {
	if d.Allowed {
		return nil
	}
	return &RateLimitedError{RetryAfter: d.RetryAfter, Scope: d.Scope, Limit: d.Limit}
}

// RetryAfterSeconds returns the Retry-After header value in whole seconds.
func (d Decision) RetryAfterSeconds() int {
	return RetryAfterSeconds(d.RetryAfter)
}

// RateLimitedError is a typed 429 rate limit failure.
type RateLimitedError struct {
	RetryAfter time.Duration
	Scope      string
	Limit      string
}

func (e *RateLimitedError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("rate limit exceeded (%s %s)", e.Scope, e.Limit)
}

// Code returns the OpenAI error code.
func (e *RateLimitedError) Code() string { return "rate_limit_exceeded" }

// Type returns the OpenAI error type.
func (e *RateLimitedError) Type() string { return "rate_limit_error" }

// HTTPStatus returns 429 Too Many Requests.
func (e *RateLimitedError) HTTPStatus() int { return http.StatusTooManyRequests }

// RetryAfterSeconds returns the Retry-After header value in whole seconds.
func (e *RateLimitedError) RetryAfterSeconds() int {
	if e == nil {
		return 1
	}
	return RetryAfterSeconds(e.RetryAfter)
}

// RetryAfterSeconds converts a retry delay to a positive whole-second value.
func RetryAfterSeconds(d time.Duration) int {
	if d <= 0 {
		return 1
	}
	secs := int(math.Ceil(d.Seconds()))
	if secs < 1 {
		return 1
	}
	return secs
}

// SetRetryAfterHeader sets the standard Retry-After response header.
func SetRetryAfterHeader(h http.Header, d time.Duration) {
	if h == nil {
		return
	}
	h.Set("Retry-After", strconv.Itoa(RetryAfterSeconds(d)))
}

// RateLimiter enforces per-tenant and per-key request and token limits.
type RateLimiter interface {
	Allow(ctx context.Context, tenantID, keyID string, tokens int) (Decision, error)
}

var (
	// ErrUnknownTenant indicates no rate limit configuration exists for a tenant.
	ErrUnknownTenant = errors.New("enforcement: tenant rate limit is not configured")
	// ErrInvalidTokens indicates a negative token amount.
	ErrInvalidTokens = errors.New("enforcement: token amount must be non-negative")
)

type entryKey struct {
	scope byte
	id    string
}

type bucketEntry struct {
	requestTokens float64
	tokenTokens   float64
	lastRefill    time.Time
	lastSeen      time.Time
}

// MemoryRateLimiter is an in-memory token-bucket RateLimiter with idle-bucket
// eviction and a hard entry cap.
type MemoryRateLimiter struct {
	mu            sync.Mutex
	limits        map[string]RateLimit
	entries       map[entryKey]*bucketEntry
	now           func() time.Time
	idleTTL       time.Duration
	maxEntries    int
	sweepInterval time.Duration
	lastSweep     time.Time
}

type rateLimiterOptions struct {
	now           func() time.Time
	idleTTL       time.Duration
	maxEntries    int
	sweepInterval time.Duration
}

// RateLimiterOption configures NewMemoryRateLimiter.
type RateLimiterOption func(*rateLimiterOptions)

// WithRateLimiterClock injects the clock used for token refill and eviction.
func WithRateLimiterClock(now func() time.Time) RateLimiterOption {
	return func(o *rateLimiterOptions) {
		if now != nil {
			o.now = now
		}
	}
}

// WithRateLimiterIdleTTL sets how long an idle bucket is retained.
func WithRateLimiterIdleTTL(ttl time.Duration) RateLimiterOption {
	return func(o *rateLimiterOptions) { o.idleTTL = ttl }
}

// WithRateLimiterMaxEntries sets the hard cap on bucket entries.
func WithRateLimiterMaxEntries(n int) RateLimiterOption {
	return func(o *rateLimiterOptions) { o.maxEntries = n }
}

// WithRateLimiterSweepInterval sets how often idle buckets are swept.
func WithRateLimiterSweepInterval(interval time.Duration) RateLimiterOption {
	return func(o *rateLimiterOptions) { o.sweepInterval = interval }
}

const (
	defaultRateLimiterIdleTTL       = 10 * time.Minute
	defaultRateLimiterMaxEntries    = 10_000
	defaultRateLimiterSweepInterval = time.Minute
)

// NewMemoryRateLimiter builds an in-memory rate limiter for configured tenants.
func NewMemoryRateLimiter(limits map[string]RateLimit, opts ...RateLimiterOption) (*MemoryRateLimiter, error) {
	cfg := rateLimiterOptions{
		now:           time.Now,
		idleTTL:       defaultRateLimiterIdleTTL,
		maxEntries:    defaultRateLimiterMaxEntries,
		sweepInterval: defaultRateLimiterSweepInterval,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.now == nil {
		return nil, fmt.Errorf("enforcement: clock must not be nil")
	}
	if cfg.idleTTL <= 0 {
		return nil, fmt.Errorf("enforcement: idle ttl must be positive")
	}
	if cfg.maxEntries <= 0 {
		return nil, fmt.Errorf("enforcement: max entries must be positive")
	}
	if cfg.sweepInterval <= 0 {
		return nil, fmt.Errorf("enforcement: sweep interval must be positive")
	}
	limiter := &MemoryRateLimiter{
		limits:        make(map[string]RateLimit, len(limits)),
		entries:       make(map[entryKey]*bucketEntry),
		now:           cfg.now,
		idleTTL:       cfg.idleTTL,
		maxEntries:    cfg.maxEntries,
		sweepInterval: cfg.sweepInterval,
		lastSweep:     cfg.now(),
	}
	for tenant, limit := range limits {
		if tenant == "" {
			return nil, fmt.Errorf("enforcement: tenant id must not be empty")
		}
		if err := validateRateLimit(tenant, limit); err != nil {
			return nil, err
		}
		limiter.limits[tenant] = limit
	}
	return limiter, nil
}

func validateRateLimit(tenant string, limit RateLimit) error {
	if math.IsNaN(limit.RequestsPerSecond) || math.IsInf(limit.RequestsPerSecond, 0) {
		return fmt.Errorf("enforcement: tenant %q requests_per_second must be finite", tenant)
	}
	if limit.RequestsPerSecond < 0 {
		return fmt.Errorf("enforcement: tenant %q requests_per_second must be non-negative", tenant)
	}
	if limit.Burst < 0 {
		return fmt.Errorf("enforcement: tenant %q burst must be non-negative", tenant)
	}
	if limit.RequestsPerSecond > 0 && limit.Burst <= 0 {
		return fmt.Errorf("enforcement: tenant %q burst must be positive when requests_per_second is set", tenant)
	}
	if limit.Burst > 0 && limit.RequestsPerSecond <= 0 {
		return fmt.Errorf("enforcement: tenant %q requests_per_second must be positive when burst is set", tenant)
	}
	if limit.TokensPerMinute < 0 {
		return fmt.Errorf("enforcement: tenant %q tokens_per_minute must be non-negative", tenant)
	}
	return nil
}

// Allow checks and consumes one request plus tokens against both the tenant and
// key token buckets. It is all-or-nothing: denied requests consume nothing.
func (l *MemoryRateLimiter) Allow(ctx context.Context, tenantID, keyID string, tokens int) (Decision, error) {
	if ctx != nil && ctx.Err() != nil {
		return Decision{}, ctx.Err()
	}
	if tokens < 0 {
		return Decision{}, ErrInvalidTokens
	}
	if tenantID == "" {
		return Decision{}, ErrUnknownTenant
	}
	if keyID == "" {
		return Decision{}, fmt.Errorf("enforcement: key id must not be empty")
	}
	limit, ok := l.limits[tenantID]
	if !ok {
		return Decision{}, fmt.Errorf("%w: %q", ErrUnknownTenant, tenantID)
	}
	requestsEnabled := limit.RequestsPerSecond > 0 && limit.Burst > 0
	tokensEnabled := limit.TokensPerMinute > 0
	if !requestsEnabled && !tokensEnabled {
		return Decision{Allowed: true}, nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	l.maybeSweepLocked(now)
	tenantEntry := l.getOrCreateLocked(entryKey{scope: 't', id: tenantID}, limit, now, requestsEnabled, tokensEnabled)
	keyEntry := l.getOrCreateLocked(entryKey{scope: 'k', id: keyID}, limit, now, requestsEnabled, tokensEnabled)
	l.refillLocked(tenantEntry, limit, now, requestsEnabled, tokensEnabled)
	l.refillLocked(keyEntry, limit, now, requestsEnabled, tokensEnabled)
	if len(l.entries) > l.maxEntries {
		l.sweepLocked(now)
	}

	type failure struct {
		retry time.Duration
		scope string
		limit string
	}
	var failures []failure
	check := func(entry *bucketEntry, scope string) {
		if requestsEnabled && entry.requestTokens < 1 {
			deficit := 1 - entry.requestTokens
			failures = append(failures, failure{
				retry: secondsToDuration(deficit / limit.RequestsPerSecond),
				scope: scope,
				limit: "requests_per_second",
			})
		}
		if tokensEnabled && entry.tokenTokens < float64(tokens) {
			deficit := float64(tokens) - entry.tokenTokens
			ratePerSecond := float64(limit.TokensPerMinute) / 60.0
			failures = append(failures, failure{
				retry: secondsToDuration(deficit / ratePerSecond),
				scope: scope,
				limit: "tokens_per_minute",
			})
		}
	}
	check(tenantEntry, "tenant")
	check(keyEntry, "key")

	if len(failures) > 0 {
		chosen := failures[0]
		for _, f := range failures[1:] {
			if f.retry > chosen.retry {
				chosen = f
			}
		}
		return Decision{
			Allowed:    false,
			RetryAfter: chosen.retry,
			Scope:      chosen.scope,
			Limit:      chosen.limit,
		}, nil
	}

	if requestsEnabled {
		tenantEntry.requestTokens = math.Max(0, tenantEntry.requestTokens-1)
		keyEntry.requestTokens = math.Max(0, keyEntry.requestTokens-1)
	}
	if tokensEnabled {
		tenantEntry.tokenTokens = math.Max(0, tenantEntry.tokenTokens-float64(tokens))
		keyEntry.tokenTokens = math.Max(0, keyEntry.tokenTokens-float64(tokens))
	}
	return Decision{Allowed: true}, nil
}

func (l *MemoryRateLimiter) getOrCreateLocked(key entryKey, limit RateLimit, now time.Time, requestsEnabled, tokensEnabled bool) *bucketEntry {
	entry, ok := l.entries[key]
	if !ok {
		entry = &bucketEntry{lastRefill: now, lastSeen: now}
		if requestsEnabled {
			entry.requestTokens = float64(limit.Burst)
		}
		if tokensEnabled {
			entry.tokenTokens = float64(limit.TokensPerMinute)
		}
		l.entries[key] = entry
		return entry
	}
	return entry
}

func (l *MemoryRateLimiter) refillLocked(entry *bucketEntry, limit RateLimit, now time.Time, requestsEnabled, tokensEnabled bool) {
	elapsed := now.Sub(entry.lastRefill).Seconds()
	if elapsed > 0 {
		if requestsEnabled {
			entry.requestTokens = math.Min(float64(limit.Burst), entry.requestTokens+elapsed*limit.RequestsPerSecond)
		}
		if tokensEnabled {
			ratePerSecond := float64(limit.TokensPerMinute) / 60.0
			entry.tokenTokens = math.Min(float64(limit.TokensPerMinute), entry.tokenTokens+elapsed*ratePerSecond)
		}
		entry.lastRefill = now
	} else if elapsed < 0 {
		entry.lastRefill = now
	}
	entry.lastSeen = now
}

func secondsToDuration(seconds float64) time.Duration {
	if seconds <= 0 || math.IsNaN(seconds) {
		return time.Nanosecond
	}
	if seconds > float64(math.MaxInt64)/float64(time.Second) {
		return time.Duration(math.MaxInt64)
	}
	d := time.Duration(math.Ceil(seconds * float64(time.Second)))
	if d <= 0 {
		return time.Nanosecond
	}
	return d
}

func (l *MemoryRateLimiter) maybeSweepLocked(now time.Time) {
	if len(l.entries) <= l.maxEntries && now.Sub(l.lastSweep) < l.sweepInterval {
		return
	}
	l.sweepLocked(now)
}

func (l *MemoryRateLimiter) sweepLocked(now time.Time) {
	for key, entry := range l.entries {
		if now.Sub(entry.lastSeen) >= l.idleTTL {
			delete(l.entries, key)
		}
	}
	if len(l.entries) > l.maxEntries {
		type candidate struct {
			key  entryKey
			seen time.Time
		}
		candidates := make([]candidate, 0, len(l.entries))
		for key, entry := range l.entries {
			candidates = append(candidates, candidate{key: key, seen: entry.lastSeen})
		}
		sort.Slice(candidates, func(i, j int) bool {
			if candidates[i].seen.Equal(candidates[j].seen) {
				if candidates[i].key.scope != candidates[j].key.scope {
					return candidates[i].key.scope < candidates[j].key.scope
				}
				return candidates[i].key.id < candidates[j].key.id
			}
			return candidates[i].seen.Before(candidates[j].seen)
		})
		remove := len(l.entries) - l.maxEntries
		for i := 0; i < remove; i++ {
			delete(l.entries, candidates[i].key)
		}
	}
	l.lastSweep = now
}

// Len returns the number of tracked bucket entries. It is intended for tests
// and memory-bound verification.
func (l *MemoryRateLimiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}
