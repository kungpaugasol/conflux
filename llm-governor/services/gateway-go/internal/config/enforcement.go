package config

import (
	"fmt"
	"strings"
	"time"
)

const (
	defaultEnforcementRedisAddr     = "localhost:6379"
	defaultBudgetKeyPrefix          = "conflux:budget:"
	defaultRateLimitKeyPrefix       = "conflux:ratelimit:"
	defaultEnforcementOpTimeout     = 50 * time.Millisecond
	defaultBudgetReservationTTL     = 5 * time.Minute
	defaultBudgetSweepInterval      = 30 * time.Second
	defaultEnforcementRedisPoolSize = 16
	storeBackendMemory              = "memory"
	storeBackendRedis               = "redis"
)

// EnforcementConfig holds budget and rate-limit store configuration.
type EnforcementConfig struct {
	BudgetStore          string
	RateLimitStore       string
	BudgetRedisAddr      string
	RateLimitRedisAddr   string
	BudgetKeyPrefix      string
	RateLimitKeyPrefix   string
	BudgetOpTimeout      time.Duration
	RateLimitOpTimeout   time.Duration
	BudgetReservationTTL time.Duration
	BudgetSweepInterval  time.Duration
	BudgetPoolSize       int
	RateLimitPoolSize    int
}

// LoadEnforcement reads BUDGET_* and RATELIMIT_* configuration from the
// environment. Both stores default to local memory.
func LoadEnforcement() (EnforcementConfig, error) {
	budgetStore, err := storeBackendEnv("BUDGET_STORE")
	if err != nil {
		return EnforcementConfig{}, err
	}
	rateLimitStore, err := storeBackendEnv("RATELIMIT_STORE")
	if err != nil {
		return EnforcementConfig{}, err
	}
	budgetAddr := strings.TrimSpace(getenv("BUDGET_REDIS_ADDR", defaultEnforcementRedisAddr))
	if budgetAddr == "" {
		return EnforcementConfig{}, fmt.Errorf("invalid BUDGET_REDIS_ADDR: must not be empty")
	}
	rateLimitAddr := strings.TrimSpace(getenv("RATELIMIT_REDIS_ADDR", defaultEnforcementRedisAddr))
	if rateLimitAddr == "" {
		return EnforcementConfig{}, fmt.Errorf("invalid RATELIMIT_REDIS_ADDR: must not be empty")
	}
	budgetPrefix := strings.TrimSpace(getenv("BUDGET_KEY_PREFIX", defaultBudgetKeyPrefix))
	if budgetPrefix == "" {
		return EnforcementConfig{}, fmt.Errorf("invalid BUDGET_KEY_PREFIX: must not be empty")
	}
	rateLimitPrefix := strings.TrimSpace(getenv("RATELIMIT_KEY_PREFIX", defaultRateLimitKeyPrefix))
	if rateLimitPrefix == "" {
		return EnforcementConfig{}, fmt.Errorf("invalid RATELIMIT_KEY_PREFIX: must not be empty")
	}
	budgetOpTimeout, err := durationEnv("BUDGET_OP_TIMEOUT", defaultEnforcementOpTimeout)
	if err != nil {
		return EnforcementConfig{}, err
	}
	rateLimitOpTimeout, err := durationEnv("RATELIMIT_OP_TIMEOUT", defaultEnforcementOpTimeout)
	if err != nil {
		return EnforcementConfig{}, err
	}
	reservationTTL, err := durationEnv("BUDGET_RESERVATION_TTL", defaultBudgetReservationTTL)
	if err != nil {
		return EnforcementConfig{}, err
	}
	sweepInterval, err := durationEnv("BUDGET_SWEEP_INTERVAL", defaultBudgetSweepInterval)
	if err != nil {
		return EnforcementConfig{}, err
	}
	budgetPoolSize, err := positiveIntEnv("BUDGET_POOL_SIZE", defaultEnforcementRedisPoolSize)
	if err != nil {
		return EnforcementConfig{}, err
	}
	rateLimitPoolSize, err := positiveIntEnv("RATELIMIT_POOL_SIZE", defaultEnforcementRedisPoolSize)
	if err != nil {
		return EnforcementConfig{}, err
	}
	return EnforcementConfig{
		BudgetStore:          budgetStore,
		RateLimitStore:       rateLimitStore,
		BudgetRedisAddr:      budgetAddr,
		RateLimitRedisAddr:   rateLimitAddr,
		BudgetKeyPrefix:      budgetPrefix,
		RateLimitKeyPrefix:   rateLimitPrefix,
		BudgetOpTimeout:      budgetOpTimeout,
		RateLimitOpTimeout:   rateLimitOpTimeout,
		BudgetReservationTTL: reservationTTL,
		BudgetSweepInterval:  sweepInterval,
		BudgetPoolSize:       budgetPoolSize,
		RateLimitPoolSize:    rateLimitPoolSize,
	}, nil
}

func storeBackendEnv(key string) (string, error) {
	raw := strings.ToLower(strings.TrimSpace(getenv(key, storeBackendMemory)))
	switch raw {
	case storeBackendMemory, storeBackendRedis:
		return raw, nil
	default:
		return "", fmt.Errorf("invalid %s %q: must be one of %s, %s",
			key, raw, storeBackendMemory, storeBackendRedis)
	}
}
