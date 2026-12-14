package invalidation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Scope names accepted by admin invalidation.
type Scope string

const (
	ScopeAll           Scope = "all"
	ScopeModel         Scope = "model"
	ScopePolicyVersion Scope = "policy_version"
)

var (
	ErrTenantRequired = errors.New("cache invalidation: tenant is required")
	ErrUnknownScope   = errors.New("cache invalidation: unknown scope")
	ErrTargetRequired = errors.New("cache invalidation: target is required for scope")
)

// ParseScope validates an admin invalidation scope.
func ParseScope(raw string) (Scope, error) {
	switch Scope(strings.ToLower(strings.TrimSpace(raw))) {
	case ScopeAll:
		return ScopeAll, nil
	case ScopeModel:
		return ScopeModel, nil
	case ScopePolicyVersion:
		return ScopePolicyVersion, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnknownScope, raw)
	}
}

// EpochTracker returns the cache epoch for a tenant. Changing the epoch
// invalidates all exact cache entries for that tenant.
type EpochTracker interface {
	Epoch(tenantID string) string
}

// ScopedEpochTracker extends EpochTracker with per-model and per-policy-version
// invalidation plus automatic reconciliation on configuration load.
type ScopedEpochTracker interface {
	EpochTracker
	EpochFor(ctx context.Context, tenantID, model, policyVersion string) string
	InvalidateScope(ctx context.Context, tenantID string, scope Scope, target string) (string, error)
	ReconcileConfig(ctx context.Context, tenantID string, models []string, policyVersion string) ([]string, error)
}

// MemoryEpoch is a concurrency-safe in-process epoch tracker.
type MemoryEpoch struct {
	mu         sync.RWMutex
	base       string
	gens       map[string]uint64
	policyGens map[string]uint64
	modelGens  map[modelEpochKey]uint64
	seenModels map[string]map[string]struct{}
	seenPolicy map[string]string
}

type modelEpochKey struct {
	tenant string
	model  string
}

// NewMemoryEpoch builds an epoch tracker with the given base epoch value.
func NewMemoryEpoch(base string) *MemoryEpoch {
	if base == "" {
		base = "1"
	}
	return &MemoryEpoch{
		base:       base,
		gens:       make(map[string]uint64),
		policyGens: make(map[string]uint64),
		modelGens:  make(map[modelEpochKey]uint64),
		seenModels: make(map[string]map[string]struct{}),
		seenPolicy: make(map[string]string),
	}
}

// Epoch returns the current base epoch string for tenantID.
func (e *MemoryEpoch) Epoch(tenantID string) string {
	if e == nil {
		return "1"
	}
	e.mu.RLock()
	gen := e.gens[tenantID]
	e.mu.RUnlock()
	return e.format(gen)
}

// Invalidate bumps the tenant epoch and returns the new value.
func (e *MemoryEpoch) Invalidate(tenantID string) string {
	if e == nil {
		return "1"
	}
	e.mu.Lock()
	e.gens[tenantID]++
	gen := e.gens[tenantID]
	e.mu.Unlock()
	return e.format(gen)
}

// EpochFor returns the effective epoch including scoped model/policy bumps.
func (e *MemoryEpoch) EpochFor(_ context.Context, tenantID, model, _ string) string {
	if e == nil {
		return "1"
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	base := e.format(e.gens[tenantID])
	return formatScoped(base, e.policyGens[tenantID], model, e.modelGens[modelEpochKey{tenant: tenantID, model: model}])
}

// InvalidateScope bumps the requested tenant epoch scope.
func (e *MemoryEpoch) InvalidateScope(_ context.Context, tenantID string, scope Scope, target string) (string, error) {
	if e == nil {
		return "1", nil
	}
	if strings.TrimSpace(tenantID) == "" {
		return "", ErrTenantRequired
	}
	target = strings.TrimSpace(target)
	e.mu.Lock()
	switch scope {
	case ScopeAll:
		e.gens[tenantID]++
		result := e.format(e.gens[tenantID])
		e.mu.Unlock()
		return result, nil
	case ScopeModel:
		if target == "" {
			e.mu.Unlock()
			return "", ErrTargetRequired
		}
		e.modelGens[modelEpochKey{tenant: tenantID, model: target}]++
		e.mu.Unlock()
		return e.EpochFor(context.Background(), tenantID, target, ""), nil
	case ScopePolicyVersion:
		e.policyGens[tenantID]++
		e.mu.Unlock()
		return e.EpochFor(context.Background(), tenantID, "", ""), nil
	default:
		e.mu.Unlock()
		return "", fmt.Errorf("%w: %q", ErrUnknownScope, scope)
	}
}

// ReconcileConfig records the tenant's allowed models and policy version and
// bumps scoped epochs when a model is removed or the policy version changes.
func (e *MemoryEpoch) ReconcileConfig(_ context.Context, tenantID string, models []string, policyVersion string) ([]string, error) {
	if e == nil {
		return nil, nil
	}
	if strings.TrimSpace(tenantID) == "" {
		return nil, ErrTenantRequired
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	var bumped []string
	if prev, ok := e.seenPolicy[tenantID]; ok && policyVersion != "" && prev != policyVersion {
		e.policyGens[tenantID]++
		bumped = append(bumped, "policy_version")
	}
	if policyVersion != "" {
		e.seenPolicy[tenantID] = policyVersion
	}
	next := make(map[string]struct{}, len(models))
	for _, model := range models {
		model = strings.TrimSpace(model)
		if model != "" {
			next[model] = struct{}{}
		}
	}
	if prev, ok := e.seenModels[tenantID]; ok {
		removed := make([]string, 0)
		for model := range prev {
			if _, still := next[model]; !still {
				removed = append(removed, model)
			}
		}
		sort.Strings(removed)
		for _, model := range removed {
			if model == "*" {
				continue
			}
			e.modelGens[modelEpochKey{tenant: tenantID, model: model}]++
			bumped = append(bumped, "model:"+model)
		}
	}
	copied := make(map[string]struct{}, len(next))
	for model := range next {
		copied[model] = struct{}{}
	}
	e.seenModels[tenantID] = copied
	return bumped, nil
}

func (e *MemoryEpoch) format(gen uint64) string {
	if gen == 0 {
		return e.base
	}
	return e.base + "-" + strconv.FormatUint(gen, 10)
}

func formatScoped(base string, policyGen uint64, model string, modelGen uint64) string {
	var b strings.Builder
	b.WriteString(base)
	if policyGen > 0 {
		b.WriteString("|p:")
		b.WriteString(strconv.FormatUint(policyGen, 10))
	}
	if model != "" && modelGen > 0 {
		b.WriteString("|m:")
		b.WriteString(url.PathEscape(model))
		b.WriteByte(':')
		b.WriteString(strconv.FormatUint(modelGen, 10))
	}
	return b.String()
}

// Global returns a tracker that ignores tenant ID.
type Global struct {
	mu  sync.RWMutex
	val string
	gen uint64
}

// NewGlobal builds a single global epoch tracker.
func NewGlobal(base string) *Global {
	if base == "" {
		base = "1"
	}
	return &Global{val: base}
}

// Epoch returns the global epoch.
func (g *Global) Epoch(string) string {
	if g == nil {
		return "1"
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.val
}

// Invalidate bumps the global epoch.
func (g *Global) Invalidate(string) string {
	if g == nil {
		return "1"
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gen++
	g.val = fmt.Sprintf("%s-%d", baseOf(g.val), g.gen)
	return g.val
}

func baseOf(value string) string {
	for i := len(value) - 1; i >= 0; i-- {
		if value[i] == '-' {
			if _, err := strconv.ParseUint(value[i+1:], 10, 64); err == nil {
				return value[:i]
			}
		}
	}
	return value
}

// RedisEpochOptions configures a Redis-backed per-tenant epoch tracker.
type RedisEpochOptions struct {
	Addr        string
	Prefix      string
	OpTimeout   time.Duration
	PoolSize    int
	DialTimeout time.Duration
}

// RedisEpoch stores tenant cache epochs in Redis. Read failures return an
// empty epoch so callers degrade to a cache miss, never an error.
type RedisEpoch struct {
	client    *redis.Client
	prefix    string
	opTimeout time.Duration
}

var bumpBaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == false then
  redis.call('SET', KEYS[1], '1')
end
return redis.call('INCR', KEYS[1])
`)

var bumpScopedScript = redis.NewScript(`
return redis.call('INCR', KEYS[1])
`)

// NewRedisEpoch builds a lazy Redis epoch client.
func NewRedisEpoch(opts RedisEpochOptions) *RedisEpoch {
	if opts.Addr == "" {
		opts.Addr = "localhost:6379"
	}
	if opts.Prefix == "" {
		opts.Prefix = "conflux:cache:epoch:"
	}
	if opts.OpTimeout <= 0 {
		opts.OpTimeout = 50 * time.Millisecond
	}
	if opts.PoolSize <= 0 {
		opts.PoolSize = 8
	}
	dialTimeout := opts.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = opts.OpTimeout
	}
	client := redis.NewClient(&redis.Options{
		Addr:         opts.Addr,
		PoolSize:     opts.PoolSize,
		DialTimeout:  dialTimeout,
		ReadTimeout:  opts.OpTimeout,
		WriteTimeout: opts.OpTimeout,
		MaxRetries:   -1,
		PoolTimeout:  opts.OpTimeout,
	})
	return &RedisEpoch{client: client, prefix: opts.Prefix, opTimeout: opts.OpTimeout}
}

// NewRedisEpochWithClient wraps an existing Redis client.
func NewRedisEpochWithClient(client *redis.Client, prefix string, opTimeout time.Duration) *RedisEpoch {
	if client == nil {
		return nil
	}
	if prefix == "" {
		prefix = "conflux:cache:epoch:"
	}
	if opTimeout <= 0 {
		opTimeout = 50 * time.Millisecond
	}
	return &RedisEpoch{client: client, prefix: prefix, opTimeout: opTimeout}
}

func (r *RedisEpoch) opContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, r.opTimeout)
}

func (r *RedisEpoch) tenantKey(tenantID string) string {
	return r.prefix + url.PathEscape(tenantID)
}

func (r *RedisEpoch) policyKey(tenantID string) string {
	return r.tenantKey(tenantID) + ":policy_version"
}

func (r *RedisEpoch) modelKey(tenantID, model string) string {
	return r.tenantKey(tenantID) + ":model:" + url.PathEscape(model)
}

func (r *RedisEpoch) reconcileKey(tenantID string) string {
	return r.tenantKey(tenantID) + ":reconcile"
}

func (r *RedisEpoch) getEpochInt(key string, fallback int64) (int64, error) {
	if r == nil || r.client == nil {
		return 0, errors.New("cache epoch: redis unavailable")
	}
	ctx, cancel := r.opContext(context.Background())
	defer cancel()
	value, err := r.client.Get(ctx, key).Int64()
	if errors.Is(err, redis.Nil) {
		return fallback, nil
	}
	if err != nil {
		return 0, err
	}
	return value, nil
}

// Epoch returns the tenant base epoch or "" when Redis is unavailable.
func (r *RedisEpoch) Epoch(tenantID string) string {
	if r == nil {
		return "1"
	}
	value, err := r.getEpochInt(r.tenantKey(tenantID), 1)
	if err != nil {
		return ""
	}
	return strconv.FormatInt(value, 10)
}

// EpochFor returns the effective epoch or "" when Redis is unavailable.
func (r *RedisEpoch) EpochFor(parent context.Context, tenantID, model, _ string) string {
	if r == nil {
		return "1"
	}
	if strings.TrimSpace(tenantID) == "" {
		return ""
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := r.opContext(parent)
	defer cancel()
	keys := []string{r.tenantKey(tenantID), r.policyKey(tenantID)}
	if strings.TrimSpace(model) != "" {
		keys = append(keys, r.modelKey(tenantID, model))
	}
	values, err := r.client.MGet(ctx, keys...).Result()
	if err != nil {
		return ""
	}
	base := int64(1)
	policyGen := int64(0)
	modelGen := int64(0)
	parse := func(value any, fallback int64) int64 {
		if value == nil {
			return fallback
		}
		text, ok := value.(string)
		if !ok {
			return fallback
		}
		parsed, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return fallback
		}
		return parsed
	}
	if len(values) > 0 {
		base = parse(values[0], 1)
	}
	if len(values) > 1 {
		policyGen = parse(values[1], 0)
	}
	if len(values) > 2 {
		modelGen = parse(values[2], 0)
	}
	return formatScoped(strconv.FormatInt(base, 10), uint64(maxInt64(policyGen, 0)), model, uint64(maxInt64(modelGen, 0)))
}

func maxInt64(v, floor int64) int64 {
	if v < floor {
		return floor
	}
	return v
}

// InvalidateScope bumps a Redis epoch scope and returns the effective epoch.
func (r *RedisEpoch) InvalidateScope(parent context.Context, tenantID string, scope Scope, target string) (string, error) {
	if r == nil || r.client == nil {
		return "", errors.New("cache epoch: redis unavailable")
	}
	if strings.TrimSpace(tenantID) == "" {
		return "", ErrTenantRequired
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := r.opContext(parent)
	defer cancel()
	target = strings.TrimSpace(target)
	switch scope {
	case ScopeAll:
		next, err := bumpBaseScript.Run(ctx, r.client, []string{r.tenantKey(tenantID)}).Int64()
		if err != nil {
			return "", err
		}
		return strconv.FormatInt(next, 10), nil
	case ScopeModel:
		if target == "" {
			return "", ErrTargetRequired
		}
		if _, err := bumpScopedScript.Run(ctx, r.client, []string{r.modelKey(tenantID, target)}).Int64(); err != nil {
			return "", err
		}
		return r.EpochFor(ctx, tenantID, target, ""), nil
	case ScopePolicyVersion:
		if _, err := bumpScopedScript.Run(ctx, r.client, []string{r.policyKey(tenantID)}).Int64(); err != nil {
			return "", err
		}
		return r.EpochFor(ctx, tenantID, "", ""), nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnknownScope, scope)
	}
}

// ReconcileConfig compares the tenant's stored models/policy version against
// Redis and bumps scoped epochs when a model is removed or policy changes.
func (r *RedisEpoch) ReconcileConfig(parent context.Context, tenantID string, models []string, policyVersion string) ([]string, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("cache epoch: redis unavailable")
	}
	if strings.TrimSpace(tenantID) == "" {
		return nil, ErrTenantRequired
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := r.opContext(parent)
	defer cancel()
	key := r.reconcileKey(tenantID)
	stored, err := r.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	var bumped []string
	prevPolicy, hadPolicy := stored["policy_version"]
	if hadPolicy && policyVersion != "" && prevPolicy != policyVersion {
		if _, err := bumpScopedScript.Run(ctx, r.client, []string{r.policyKey(tenantID)}).Int64(); err != nil {
			return nil, err
		}
		bumped = append(bumped, "policy_version")
	}
	next := make(map[string]struct{}, len(models))
	cleanModels := make([]string, 0, len(models))
	for _, model := range models {
		model = strings.TrimSpace(model)
		if model == "" {
			continue
		}
		if _, exists := next[model]; exists {
			continue
		}
		next[model] = struct{}{}
		cleanModels = append(cleanModels, model)
	}
	sort.Strings(cleanModels)
	if raw, ok := stored["models"]; ok && raw != "" {
		var prev []string
		if err := json.Unmarshal([]byte(raw), &prev); err == nil {
			removed := make([]string, 0)
			for _, model := range prev {
				if _, still := next[model]; !still && model != "*" {
					removed = append(removed, model)
				}
			}
			sort.Strings(removed)
			for _, model := range removed {
				if _, err := bumpScopedScript.Run(ctx, r.client, []string{r.modelKey(tenantID, model)}).Int64(); err != nil {
					return nil, err
				}
				bumped = append(bumped, "model:"+model)
			}
		}
	}
	encoded, err := json.Marshal(cleanModels)
	if err != nil {
		return nil, err
	}
	fields := map[string]any{"models": string(encoded)}
	if policyVersion != "" {
		fields["policy_version"] = policyVersion
	}
	if err := r.client.HSet(ctx, key, fields).Err(); err != nil {
		return nil, err
	}
	return bumped, nil
}

// Close closes the underlying Redis client.
func (r *RedisEpoch) Close() error {
	if r == nil || r.client == nil {
		return nil
	}
	return r.client.Close()
}
