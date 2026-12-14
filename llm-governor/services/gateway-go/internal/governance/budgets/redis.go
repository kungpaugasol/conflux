package budgets

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// UnavailableError indicates the shared budget backend failed. Callers must
// fail closed: reject without executing a provider call.
type UnavailableError struct {
	Err error
}

func (e *UnavailableError) Error() string {
	if e != nil && e.Err != nil {
		return "budgets: budget backend unavailable"
	}
	return "budgets: budget backend unavailable"
}

func (e *UnavailableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *UnavailableError) Code() string    { return "budget_unavailable" }
func (e *UnavailableError) Type() string    { return "server_error" }
func (e *UnavailableError) HTTPStatus() int { return 503 }

const (
	defaultRedisBudgetAddr           = "localhost:6379"
	defaultRedisBudgetPrefix         = "conflux:budget:"
	defaultRedisBudgetOpTimeout      = 50 * time.Millisecond
	defaultRedisBudgetPoolSize       = 16
	defaultRedisBudgetReservationTTL = 5 * time.Minute
	defaultRedisBudgetSweepInterval  = 30 * time.Second
)

// RedisBudgetOptions configures NewRedisBudgetStore.
type RedisBudgetOptions struct {
	Addr            string
	KeyPrefix       string
	OpTimeout       time.Duration
	PoolSize        int
	MinIdle         int
	DialTimeout     time.Duration
	ReservationTTL  time.Duration
	SweeperInterval time.Duration
	Clock           func() time.Time
}

// RedisBudgetStore is a shared, multi-replica BudgetStore backed by Redis.
// Reserve, Settle, and Release each execute one atomic Lua script.
type RedisBudgetStore struct {
	limits         map[string]Limits
	client         *redis.Client
	prefix         string
	opTimeout      time.Duration
	reservationTTL time.Duration
	now            func() time.Time
	sweepInterval  time.Duration

	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}
}

// NewRedisBudgetStore builds a Redis-backed budget store. It does not connect
// eagerly so the gateway can start even when Redis is down.
func NewRedisBudgetStore(limits map[string]Limits, opts RedisBudgetOptions) (*RedisBudgetStore, error) {
	if opts.Addr == "" {
		opts.Addr = defaultRedisBudgetAddr
	}
	if opts.KeyPrefix == "" {
		opts.KeyPrefix = defaultRedisBudgetPrefix
	}
	if !strings.HasSuffix(opts.KeyPrefix, ":") {
		opts.KeyPrefix += ":"
	}
	if opts.OpTimeout <= 0 {
		opts.OpTimeout = defaultRedisBudgetOpTimeout
	}
	if opts.PoolSize <= 0 {
		opts.PoolSize = defaultRedisBudgetPoolSize
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = opts.OpTimeout
	}
	if opts.ReservationTTL == 0 {
		opts.ReservationTTL = defaultRedisBudgetReservationTTL
	}
	if opts.ReservationTTL < 0 {
		return nil, fmt.Errorf("budgets: redis reservation ttl must be positive")
	}
	if opts.SweeperInterval == 0 {
		opts.SweeperInterval = defaultRedisBudgetSweepInterval
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	validated := make(map[string]Limits, len(limits))
	for tenant, limit := range limits {
		if tenant == "" {
			return nil, fmt.Errorf("budgets: tenant id must not be empty")
		}
		if limit.DailyMicros < 0 || limit.MonthlyMicros < 0 || limit.PerRequestMicros < 0 {
			return nil, fmt.Errorf("budgets: tenant %q limits must be non-negative", tenant)
		}
		validated[tenant] = limit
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
	store := &RedisBudgetStore{
		limits:         validated,
		client:         client,
		prefix:         opts.KeyPrefix,
		opTimeout:      opts.OpTimeout,
		reservationTTL: opts.ReservationTTL,
		now:            opts.Clock,
		sweepInterval:  opts.SweeperInterval,
	}
	if opts.SweeperInterval > 0 {
		store.stop = make(chan struct{})
		store.done = make(chan struct{})
		go store.sweepLoop()
	}
	return store, nil
}

func (s *RedisBudgetStore) sweepLoop() {
	defer close(s.done)
	ticker := time.NewTicker(s.sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			_, _ = s.SweepExpired()
		case <-s.stop:
			return
		}
	}
}

// Close stops the sweeper and closes the Redis client.
func (s *RedisBudgetStore) Close() error {
	if s == nil {
		return nil
	}
	s.stopOnce.Do(func() {
		if s.stop != nil {
			close(s.stop)
			<-s.done
		}
	})
	if s.client == nil {
		return nil
	}
	return s.client.Close()
}

var _ io.Closer = (*RedisBudgetStore)(nil)

func (s *RedisBudgetStore) opContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.opTimeout)
}

func (s *RedisBudgetStore) windowKeys() (string, string) {
	now := s.now().UTC()
	return now.Format("2006-01-02"), now.Format("2006-01")
}

func (s *RedisBudgetStore) ttlMillis() int64 {
	ms := int64((s.reservationTTL + time.Millisecond - 1) / time.Millisecond)
	if ms < 1 {
		ms = 1
	}
	return ms
}

func redisBudgetUnavailable(err error) error {
	if err == nil {
		err = errors.New("budget backend unavailable")
	}
	return &UnavailableError{Err: err}
}

// Reserve atomically holds amount against per-request, daily, and monthly
// limits. Expired reservations are reconciled in the same script.
func (s *RedisBudgetStore) Reserve(tenant string, amount int64) (ReservationID, error) {
	if amount < 0 {
		return "", ErrInvalidAmount
	}
	limit, ok := s.limits[tenant]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrTenantNotConfigured, tenant)
	}
	dayKey, monthKey := s.windowKeys()
	ctx, cancel := s.opContext()
	defer cancel()
	res, err := s.client.Eval(ctx, redisReserveBudgetScript, nil,
		s.prefix, tenant, amount, limit.PerRequestMicros, limit.DailyMicros, limit.MonthlyMicros,
		dayKey, monthKey, s.ttlMillis(),
	).Result()
	if err != nil {
		return "", redisBudgetUnavailable(err)
	}
	values, ok := res.([]interface{})
	if !ok || len(values) == 0 {
		return "", redisBudgetUnavailable(fmt.Errorf("unexpected reserve response"))
	}
	status, ok := redisInt(values[0])
	if !ok {
		return "", redisBudgetUnavailable(fmt.Errorf("unexpected reserve status"))
	}
	if status == 0 {
		if len(values) < 2 {
			return "", redisBudgetUnavailable(fmt.Errorf("missing reservation id"))
		}
		id, ok := values[1].(string)
		if !ok || id == "" {
			return "", redisBudgetUnavailable(fmt.Errorf("invalid reservation id"))
		}
		return ReservationID(id), nil
	}
	return "", redisExceeded(tenant, values)
}

func redisExceeded(tenant string, values []interface{}) error {
	if len(values) < 6 {
		return redisBudgetUnavailable(fmt.Errorf("unexpected exceeded response"))
	}
	scope, _ := values[1].(string)
	limit, _ := redisInt(values[2])
	spent, _ := redisInt(values[3])
	reserved, _ := redisInt(values[4])
	requested, _ := redisInt(values[5])
	return &ExceededError{
		Tenant: tenant, Scope: scope, Limit: limit,
		Spent: spent, Reserved: reserved, Requested: requested,
	}
}

// Settle closes a reservation and charges actualCost atomically.
func (s *RedisBudgetStore) Settle(id ReservationID, actualCost int64) error {
	if actualCost < 0 {
		return ErrInvalidAmount
	}
	if id == "" {
		return ErrReservationNotFound
	}
	dayKey, monthKey := s.windowKeys()
	ctx, cancel := s.opContext()
	defer cancel()
	res, err := s.client.Eval(ctx, redisSettleBudgetScript, nil,
		s.prefix, string(id), actualCost, dayKey, monthKey,
	).Result()
	if err != nil {
		return redisBudgetUnavailable(err)
	}
	status, ok := redisInt(res)
	if !ok {
		return redisBudgetUnavailable(fmt.Errorf("unexpected settle response"))
	}
	if status == 0 {
		return ErrReservationNotFound
	}
	return nil
}

// Release frees a reservation without charging spend. Unknown or already-closed
// reservations are a safe no-op.
func (s *RedisBudgetStore) Release(id ReservationID) error {
	if id == "" {
		return nil
	}
	dayKey, monthKey := s.windowKeys()
	ctx, cancel := s.opContext()
	defer cancel()
	_, err := s.client.Eval(ctx, redisReleaseBudgetScript, nil,
		s.prefix, string(id), dayKey, monthKey,
	).Result()
	if err != nil {
		return redisBudgetUnavailable(err)
	}
	return nil
}

// SweepExpired reconciles expired reservations for every configured tenant.
// Scripts are atomic and idempotent, so concurrent replicas may sweep safely.
func (s *RedisBudgetStore) SweepExpired() (int, error) {
	dayKey, monthKey := s.windowKeys()
	ctx, cancel := s.opContext()
	defer cancel()
	total := 0
	for tenant := range s.limits {
		res, err := s.client.Eval(ctx, redisSweepBudgetScript, nil,
			s.prefix, tenant, dayKey, monthKey,
		).Result()
		if err != nil {
			return total, redisBudgetUnavailable(err)
		}
		count, ok := redisInt(res)
		if !ok {
			return total, redisBudgetUnavailable(fmt.Errorf("unexpected sweep response"))
		}
		total += int(count)
	}
	return total, nil
}

// Snapshot reports a tenant's current budget accounting after reconciling
// expired reservations.
func (s *RedisBudgetStore) Snapshot(tenant string) (Snapshot, error) {
	if _, ok := s.limits[tenant]; !ok {
		return Snapshot{}, fmt.Errorf("%w: %q", ErrTenantNotConfigured, tenant)
	}
	dayKey, monthKey := s.windowKeys()
	ctx, cancel := s.opContext()
	defer cancel()
	res, err := s.client.Eval(ctx, redisSnapshotBudgetScript, nil,
		s.prefix, tenant, dayKey, monthKey,
	).Result()
	if err != nil {
		return Snapshot{}, redisBudgetUnavailable(err)
	}
	values, ok := res.([]interface{})
	if !ok || len(values) < 6 {
		return Snapshot{}, redisBudgetUnavailable(fmt.Errorf("unexpected snapshot response"))
	}
	dailySpent, _ := redisInt(values[0])
	dailyReserved, _ := redisInt(values[1])
	monthlySpent, _ := redisInt(values[2])
	monthlyReserved, _ := redisInt(values[3])
	outstandingCount, _ := redisInt(values[4])
	outstandingAmount, _ := redisInt(values[5])
	return Snapshot{
		DailySpent:        dailySpent,
		DailyReserved:     dailyReserved,
		MonthlySpent:      monthlySpent,
		MonthlyReserved:   monthlyReserved,
		OutstandingCount:  int(outstandingCount),
		OutstandingAmount: outstandingAmount,
	}, nil
}

func redisInt(value interface{}) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case string:
		var n int64
		_, err := fmt.Sscan(v, &n)
		return n, err == nil
	case []byte:
		var n int64
		_, err := fmt.Sscan(string(v), &n)
		return n, err == nil
	default:
		return 0, false
	}
}

const redisBudgetPrelude = `
local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function to_int(v)
  if not v then return 0 end
  return tonumber(v) or 0
end

local function rotate(stateKey, dayKey, monthKey)
  local dk = redis.call('HGET', stateKey, 'day_key')
  if dk ~= dayKey then
    redis.call('HSET', stateKey, 'day_key', dayKey, 'day_spent', 0, 'day_reserved', 0)
  end
  local mk = redis.call('HGET', stateKey, 'month_key')
  if mk ~= monthKey then
    redis.call('HSET', stateKey, 'month_key', monthKey, 'month_spent', 0, 'month_reserved', 0)
  end
end

local function clamp_sub(value, delta)
  local nextv = value - delta
  if nextv < 0 then nextv = 0 end
  return nextv
end

local function prune(stateKey, zkey, prefix, nowMs, dayKey, monthKey)
  local expired = redis.call('ZRANGEBYSCORE', zkey, '-inf', nowMs)
  local count = 0
  for _, member in ipairs(expired) do
    local ok, rec = pcall(cjson.decode, member)
    if ok and rec and rec.id then
      local amount = tonumber(rec.amount) or 0
      if rec.day == dayKey then
        local cur = to_int(redis.call('HGET', stateKey, 'day_reserved'))
        redis.call('HSET', stateKey, 'day_reserved', clamp_sub(cur, amount))
      end
      if rec.month == monthKey then
        local cur = to_int(redis.call('HGET', stateKey, 'month_reserved'))
        redis.call('HSET', stateKey, 'month_reserved', clamp_sub(cur, amount))
      end
      redis.call('DEL', prefix .. 'res:' .. rec.id)
    end
    redis.call('ZREM', zkey, member)
    count = count + 1
  end
  return count
end

local function exceeds(limit, spent, reserved, requested)
  if limit <= 0 then return false end
  if requested > limit then return true end
  local remaining = limit - requested
  if reserved > remaining then return true end
  remaining = remaining - reserved
  return spent > remaining
end
`

var redisReserveBudgetScript = (redisBudgetPrelude + `
local prefix = ARGV[1]
local tenant = ARGV[2]
local amount = tonumber(ARGV[3])
local perReq = tonumber(ARGV[4])
local daily = tonumber(ARGV[5])
local monthly = tonumber(ARGV[6])
local dayKey = ARGV[7]
local monthKey = ARGV[8]
local ttlMs = tonumber(ARGV[9])
local stateKey = prefix .. 'state:' .. tenant
local zkey = prefix .. 'tenant:' .. tenant .. ':res'
local seqKey = prefix .. 'seq'
rotate(stateKey, dayKey, monthKey)
local nowMs = now_ms()
prune(stateKey, zkey, prefix, nowMs, dayKey, monthKey)
local daySpent = to_int(redis.call('HGET', stateKey, 'day_spent'))
local dayReserved = to_int(redis.call('HGET', stateKey, 'day_reserved'))
local monthSpent = to_int(redis.call('HGET', stateKey, 'month_spent'))
local monthReserved = to_int(redis.call('HGET', stateKey, 'month_reserved'))
if exceeds(perReq, 0, 0, amount) then
  return {1, 'per_request', perReq, 0, 0, amount}
end
if exceeds(daily, daySpent, dayReserved, amount) then
  return {1, 'daily', daily, daySpent, dayReserved, amount}
end
if exceeds(monthly, monthSpent, monthReserved, amount) then
  return {1, 'monthly', monthly, monthSpent, monthReserved, amount}
end
local seq = redis.call('INCR', seqKey)
local id = 'res-' .. tostring(seq)
local member = cjson.encode({id=id, tenant=tenant, amount=amount, day=dayKey, month=monthKey})
redis.call('SET', prefix .. 'res:' .. id, member, 'PX', ttlMs)
redis.call('ZADD', zkey, nowMs + ttlMs, member)
redis.call('HINCRBY', stateKey, 'day_reserved', amount)
redis.call('HINCRBY', stateKey, 'month_reserved', amount)
return {0, id}
`)

var redisSettleBudgetScript = (redisBudgetPrelude + `
local prefix = ARGV[1]
local id = ARGV[2]
local actual = tonumber(ARGV[3])
local dayKey = ARGV[4]
local monthKey = ARGV[5]
local resKey = prefix .. 'res:' .. id
local member = redis.call('GET', resKey)
if not member then return 0 end
local ok, rec = pcall(cjson.decode, member)
if not ok or not rec or not rec.tenant then
  redis.call('DEL', resKey)
  return 0
end
local stateKey = prefix .. 'state:' .. rec.tenant
local zkey = prefix .. 'tenant:' .. rec.tenant .. ':res'
rotate(stateKey, dayKey, monthKey)
prune(stateKey, zkey, prefix, now_ms(), dayKey, monthKey)
local current = redis.call('GET', resKey)
if not current then return 0 end
local ok2, rec2 = pcall(cjson.decode, current)
if not ok2 or not rec2 or not rec2.tenant then
  redis.call('DEL', resKey)
  return 0
end
if rec2.day == dayKey then
  local cur = to_int(redis.call('HGET', stateKey, 'day_reserved'))
  redis.call('HSET', stateKey, 'day_reserved', clamp_sub(cur, tonumber(rec2.amount) or 0))
end
if rec2.month == monthKey then
  local cur = to_int(redis.call('HGET', stateKey, 'month_reserved'))
  redis.call('HSET', stateKey, 'month_reserved', clamp_sub(cur, tonumber(rec2.amount) or 0))
end
redis.call('DEL', resKey)
redis.call('ZREM', zkey, current)
redis.call('HINCRBY', stateKey, 'day_spent', actual)
redis.call('HINCRBY', stateKey, 'month_spent', actual)
return 1
`)

var redisReleaseBudgetScript = (redisBudgetPrelude + `
local prefix = ARGV[1]
local id = ARGV[2]
local dayKey = ARGV[3]
local monthKey = ARGV[4]
local resKey = prefix .. 'res:' .. id
local member = redis.call('GET', resKey)
if not member then return 0 end
local ok, rec = pcall(cjson.decode, member)
if not ok or not rec or not rec.tenant then
  redis.call('DEL', resKey)
  return 0
end
local stateKey = prefix .. 'state:' .. rec.tenant
local zkey = prefix .. 'tenant:' .. rec.tenant .. ':res'
rotate(stateKey, dayKey, monthKey)
prune(stateKey, zkey, prefix, now_ms(), dayKey, monthKey)
local current = redis.call('GET', resKey)
if not current then return 0 end
local ok2, rec2 = pcall(cjson.decode, current)
if not ok2 or not rec2 or not rec2.tenant then
  redis.call('DEL', resKey)
  return 0
end
if rec2.day == dayKey then
  local cur = to_int(redis.call('HGET', stateKey, 'day_reserved'))
  redis.call('HSET', stateKey, 'day_reserved', clamp_sub(cur, tonumber(rec2.amount) or 0))
end
if rec2.month == monthKey then
  local cur = to_int(redis.call('HGET', stateKey, 'month_reserved'))
  redis.call('HSET', stateKey, 'month_reserved', clamp_sub(cur, tonumber(rec2.amount) or 0))
end
redis.call('DEL', resKey)
redis.call('ZREM', zkey, current)
return 1
`)

var redisSweepBudgetScript = (redisBudgetPrelude + `
local prefix = ARGV[1]
local tenant = ARGV[2]
local dayKey = ARGV[3]
local monthKey = ARGV[4]
local stateKey = prefix .. 'state:' .. tenant
local zkey = prefix .. 'tenant:' .. tenant .. ':res'
rotate(stateKey, dayKey, monthKey)
return prune(stateKey, zkey, prefix, now_ms(), dayKey, monthKey)
`)

var redisSnapshotBudgetScript = (redisBudgetPrelude + `
local prefix = ARGV[1]
local tenant = ARGV[2]
local dayKey = ARGV[3]
local monthKey = ARGV[4]
local stateKey = prefix .. 'state:' .. tenant
local zkey = prefix .. 'tenant:' .. tenant .. ':res'
rotate(stateKey, dayKey, monthKey)
prune(stateKey, zkey, prefix, now_ms(), dayKey, monthKey)
local members = redis.call('ZRANGE', zkey, 0, -1)
local amount = 0
for _, member in ipairs(members) do
  local ok, rec = pcall(cjson.decode, member)
  if ok and rec then amount = amount + (tonumber(rec.amount) or 0) end
end
return {
  to_int(redis.call('HGET', stateKey, 'day_spent')),
  to_int(redis.call('HGET', stateKey, 'day_reserved')),
  to_int(redis.call('HGET', stateKey, 'month_spent')),
  to_int(redis.call('HGET', stateKey, 'month_reserved')),
  #members,
  amount,
}
`)
