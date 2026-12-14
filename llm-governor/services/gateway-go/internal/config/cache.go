package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	defaultCacheRedisAddr     = "localhost:6379"
	defaultCacheKeyPrefix     = "conflux:cache:exact:"
	defaultCacheOpTimeout     = 3 * time.Millisecond
	defaultCacheTTL           = 5 * time.Minute
	defaultCacheMaxEntryBytes = 1 << 20
	defaultCacheQueueCapacity = 256
	defaultCacheWorkers       = 2
	defaultCachePoolSize      = 16
	defaultCacheEpoch         = "1"
)

// CacheConfig holds exact-cache runtime configuration.
type CacheConfig struct {
	Enabled               bool
	RedisAddr             string
	KeyPrefix             string
	OpTimeout             time.Duration
	TTL                   time.Duration
	MaxEntryBytes         int
	PopulateQueueCapacity int
	PopulateWorkers       int
	PoolSize              int
	Epoch                 string
}

// LoadCache reads CACHE_* configuration from the environment.
func LoadCache() (CacheConfig, error) {
	enabledRaw := getenv("CACHE_ENABLED", "true")
	enabled, err := strconv.ParseBool(enabledRaw)
	if err != nil {
		return CacheConfig{}, fmt.Errorf("invalid CACHE_ENABLED %q: %w", enabledRaw, err)
	}
	opTimeout, err := durationEnv("CACHE_OP_TIMEOUT", defaultCacheOpTimeout)
	if err != nil {
		return CacheConfig{}, err
	}
	ttl, err := durationEnv("CACHE_TTL", defaultCacheTTL)
	if err != nil {
		return CacheConfig{}, err
	}
	maxEntryBytes, err := positiveIntEnv("CACHE_MAX_ENTRY_BYTES", defaultCacheMaxEntryBytes)
	if err != nil {
		return CacheConfig{}, err
	}
	queueCapacity, err := positiveIntEnv("CACHE_POPULATE_QUEUE", defaultCacheQueueCapacity)
	if err != nil {
		return CacheConfig{}, err
	}
	workers, err := positiveIntEnv("CACHE_POPULATE_WORKERS", defaultCacheWorkers)
	if err != nil {
		return CacheConfig{}, err
	}
	poolSize, err := positiveIntEnv("CACHE_POOL_SIZE", defaultCachePoolSize)
	if err != nil {
		return CacheConfig{}, err
	}
	redisAddr := strings.TrimSpace(getenv("CACHE_REDIS_ADDR", defaultCacheRedisAddr))
	if redisAddr == "" {
		return CacheConfig{}, fmt.Errorf("invalid CACHE_REDIS_ADDR: must not be empty")
	}
	prefix := getenv("CACHE_KEY_PREFIX", defaultCacheKeyPrefix)
	if strings.TrimSpace(prefix) == "" {
		return CacheConfig{}, fmt.Errorf("invalid CACHE_KEY_PREFIX: must not be empty")
	}
	epoch := strings.TrimSpace(getenv("CACHE_EPOCH", defaultCacheEpoch))
	if epoch == "" {
		return CacheConfig{}, fmt.Errorf("invalid CACHE_EPOCH: must not be empty")
	}
	return CacheConfig{
		Enabled:               enabled,
		RedisAddr:             redisAddr,
		KeyPrefix:             prefix,
		OpTimeout:             opTimeout,
		TTL:                   ttl,
		MaxEntryBytes:         maxEntryBytes,
		PopulateQueueCapacity: queueCapacity,
		PopulateWorkers:       workers,
		PoolSize:              poolSize,
		Epoch:                 epoch,
	}, nil
}

func positiveIntEnv(key string, fallback int) (int, error) {
	raw := getenv(key, strconv.Itoa(fallback))
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("invalid %s %d: must be positive", key, value)
	}
	return value, nil
}
