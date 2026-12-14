package enforcement

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultRedisRateLimitAddr      = "localhost:6379"
	defaultRedisRateLimitPrefix    = "conflux:ratelimit:"
	defaultRedisRateLimitOpTimeout = 50 * time.Millisecond
	defaultRedisRateLimitPoolSize  = 16
	defaultRedisRateLimitKeyTTL    = 10 * time.Minute
)

// RedisRateLimiterOptions configures NewRedisRateLimiter.
type RedisRateLimiterOptions struct {
	Addr        string
	KeyPrefix   string
	OpTimeout   time.Duration
	PoolSize    int
	MinIdle     int
	DialTimeout time.Duration
	IdleTTL     time.Duration
}

// RedisRateLimiter is a shared atomic token-bucket RateLimiter backed by Redis.
// On Redis errors it falls back to a local in-memory limiter configured at the
// same per-node limits; it never fails open to an unlimited state.
type RedisRateLimiter struct {
	limits        map[string]RateLimit
	client        *redis.Client
	prefix        string
	opTimeout     time.Duration
	keyTTLMs      int64
	fallback      *MemoryRateLimiter
	fallbackCount atomic.Int64
}

// NewRedisRateLimiter builds a Redis-backed limiter and its local fallback.
func NewRedisRateLimiter(limits map[string]RateLimit, opts RedisRateLimiterOptions) (*RedisRateLimiter, error) {
	if opts.Addr == "" {
		opts.Addr = defaultRedisRateLimitAddr
	}
	if opts.KeyPrefix == "" {
		opts.KeyPrefix = defaultRedisRateLimitPrefix
	}
	if !strings.HasSuffix(opts.KeyPrefix, ":") {
		opts.KeyPrefix += ":"
	}
	if opts.OpTimeout <= 0 {
		opts.OpTimeout = defaultRedisRateLimitOpTimeout
	}
	if opts.PoolSize <= 0 {
		opts.PoolSize = defaultRedisRateLimitPoolSize
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = opts.OpTimeout
	}
	if opts.IdleTTL == 0 {
		opts.IdleTTL = defaultRedisRateLimitKeyTTL
	}
	if opts.IdleTTL < 0 {
		return nil, fmt.Errorf("enforcement: redis rate limit idle ttl must be positive")
	}
	fallback, err := NewMemoryRateLimiter(limits)
	if err != nil {
		return nil, err
	}
	copied := make(map[string]RateLimit, len(limits))
	for tenant, limit := range limits {
		copied[tenant] = limit
	}
	keyTTLMs := int64((opts.IdleTTL + time.Millisecond - 1) / time.Millisecond)
	if keyTTLMs < 1 {
		keyTTLMs = 1
	}
	client := redis.NewClient(&redis.Options{
		Addr:         opts.Addr,
		PoolSize:     opts.PoolSize,
		MinIdleConns: opts.MinIdle,
		DialTimeout:  opts.DialTimeout,
		ReadTimeout:  opts.OpTimeout,
		WriteTimeout: opts.OpTimeout,
		MaxRetries:   -1,
		PoolTimeout:  opts.OpTimeout,
	})
	return &RedisRateLimiter{
		limits:    copied,
		client:    client,
		prefix:    opts.KeyPrefix,
		opTimeout: opts.OpTimeout,
		keyTTLMs:  keyTTLMs,
		fallback:  fallback,
	}, nil
}

// Close closes the Redis client.
func (l *RedisRateLimiter) Close() error {
	if l == nil || l.client == nil {
		return nil
	}
	return l.client.Close()
}

var _ io.Closer = (*RedisRateLimiter)(nil)

// FallbackCount returns the number of Allow calls served by the local fallback.
func (l *RedisRateLimiter) FallbackCount() int64 {
	if l == nil {
		return 0
	}
	return l.fallbackCount.Load()
}

func (l *RedisRateLimiter) opContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, l.opTimeout)
}

// Allow checks and consumes one request plus tokens atomically in Redis. On
// backend failure it applies the local per-node limiter.
func (l *RedisRateLimiter) Allow(ctx context.Context, tenantID, keyID string, tokens int) (Decision, error) {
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
	opCtx, cancel := l.opContext(ctx)
	defer cancel()
	tenantKey := l.prefix + "bucket:t:" + tenantID
	keyKey := l.prefix + "bucket:k:" + keyID
	res, err := l.client.Eval(opCtx, redisRateLimitScript, []string{tenantKey, keyKey},
		strconv.FormatFloat(limit.RequestsPerSecond, 'g', -1, 64),
		limit.Burst,
		limit.TokensPerMinute,
		tokens,
		l.keyTTLMs,
	).Result()
	if err != nil {
		l.fallbackCount.Add(1)
		return l.fallback.Allow(ctx, tenantID, keyID, tokens)
	}
	values, ok := res.([]interface{})
	if !ok || len(values) < 4 {
		l.fallbackCount.Add(1)
		return l.fallback.Allow(ctx, tenantID, keyID, tokens)
	}
	allowed, ok := redisRateInt(values[0])
	if !ok {
		l.fallbackCount.Add(1)
		return l.fallback.Allow(ctx, tenantID, keyID, tokens)
	}
	if allowed == 1 {
		return Decision{Allowed: true}, nil
	}
	retryMs, ok := redisRateInt(values[1])
	if !ok {
		l.fallbackCount.Add(1)
		return l.fallback.Allow(ctx, tenantID, keyID, tokens)
	}
	scope, _ := values[2].(string)
	limitName, _ := values[3].(string)
	if retryMs < 1 {
		retryMs = 1
	}
	return Decision{
		Allowed:    false,
		RetryAfter: time.Duration(retryMs) * time.Millisecond,
		Scope:      scope,
		Limit:      limitName,
	}, nil
}

func redisRateInt(value interface{}) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		return n, err == nil
	case []byte:
		n, err := strconv.ParseInt(string(v), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

var redisRateLimitScript = (`
local tkey = KEYS[1]
local kkey = KEYS[2]
local rps = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local tpm = tonumber(ARGV[3])
local tokens = tonumber(ARGV[4])
local ttlMs = tonumber(ARGV[5])
local reqEnabled = rps > 0 and burst > 0
local tokEnabled = tpm > 0
local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local function refill(key)
  local cur = redis.call('HMGET', key, 'rq', 'tk', 'lr')
  local rq = tonumber(cur[1])
  local tk = tonumber(cur[2])
  local lr = tonumber(cur[3])
  if not lr then
    if reqEnabled then rq = burst else rq = 0 end
    if tokEnabled then tk = tpm else tk = 0 end
    lr = nowMs
  else
    local elapsed = (nowMs - lr) / 1000
    if elapsed > 0 then
      if reqEnabled then
        rq = math.min(burst, (rq or 0) + elapsed * rps)
      end
      if tokEnabled then
        tk = math.min(tpm, (tk or 0) + elapsed * (tpm / 60))
      end
      lr = nowMs
    elseif elapsed < 0 then
      lr = nowMs
    end
  end
  return rq or 0, tk or 0, lr
end

local trq, ttk, tlr = refill(tkey)
local krq, ktk, klr = refill(kkey)
local denied = false
local bestRetry = 0
local bestScope = ''
local bestLimit = ''

local function consider(retry, scope, limitName)
  if (not denied) or retry > bestRetry then
    denied = true
    bestRetry = retry
    bestScope = scope
    bestLimit = limitName
  end
end

local function check(rq, tk, scope)
  if reqEnabled and rq < 1 then
    consider((1 - rq) / rps, scope, 'requests_per_second')
  end
  if tokEnabled and tk < tokens then
    consider((tokens - tk) / (tpm / 60), scope, 'tokens_per_minute')
  end
end

check(trq, ttk, 'tenant')
check(krq, ktk, 'key')

if not denied then
  if reqEnabled then
    trq = math.max(0, trq - 1)
    krq = math.max(0, krq - 1)
  end
  if tokEnabled then
    ttk = math.max(0, ttk - tokens)
    ktk = math.max(0, ktk - tokens)
  end
end

local function save(key, rq, tk, lr)
  redis.call('HSET', key,
    'rq', string.format('%.17g', rq),
    'tk', string.format('%.17g', tk),
    'lr', string.format('%.0f', lr))
  redis.call('PEXPIRE', key, ttlMs)
end

save(tkey, trq, ttk, tlr)
save(kkey, krq, ktk, klr)

if denied then
  local retryMs = math.ceil(bestRetry * 1000)
  if retryMs < 1 then retryMs = 1 end
  return {0, retryMs, bestScope, bestLimit}
end
return {1, 0, '', ''}
`)
