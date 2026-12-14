package config

import (
	"testing"
	"time"
)

func TestLoadEnforcementDefaults(t *testing.T) {
	clearEnv(t)
	cfg, err := LoadEnforcement()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BudgetStore != "memory" || cfg.RateLimitStore != "memory" {
		t.Fatalf("store defaults must be memory: %+v", cfg)
	}
	if cfg.BudgetRedisAddr != "localhost:6379" || cfg.RateLimitRedisAddr != "localhost:6379" {
		t.Fatalf("unexpected redis defaults: %+v", cfg)
	}
	if cfg.BudgetKeyPrefix != "conflux:budget:" || cfg.RateLimitKeyPrefix != "conflux:ratelimit:" {
		t.Fatalf("unexpected prefix defaults: %+v", cfg)
	}
	if cfg.BudgetOpTimeout != 50*time.Millisecond || cfg.RateLimitOpTimeout != 50*time.Millisecond {
		t.Fatalf("unexpected op timeout defaults: %+v", cfg)
	}
	if cfg.BudgetReservationTTL != 5*time.Minute || cfg.BudgetSweepInterval != 30*time.Second {
		t.Fatalf("unexpected budget timing defaults: %+v", cfg)
	}
	if cfg.BudgetPoolSize != 16 || cfg.RateLimitPoolSize != 16 {
		t.Fatalf("unexpected pool defaults: %+v", cfg)
	}
}

func TestLoadEnforcementOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("BUDGET_STORE", "REDIS")
	t.Setenv("RATELIMIT_STORE", "redis")
	t.Setenv("BUDGET_REDIS_ADDR", "budget-redis:6380")
	t.Setenv("RATELIMIT_REDIS_ADDR", "ratelimit-redis:6381")
	t.Setenv("BUDGET_KEY_PREFIX", "b:")
	t.Setenv("RATELIMIT_KEY_PREFIX", "r:")
	t.Setenv("BUDGET_OP_TIMEOUT", "75ms")
	t.Setenv("RATELIMIT_OP_TIMEOUT", "80ms")
	t.Setenv("BUDGET_RESERVATION_TTL", "2m")
	t.Setenv("BUDGET_SWEEP_INTERVAL", "5s")
	t.Setenv("BUDGET_POOL_SIZE", "4")
	t.Setenv("RATELIMIT_POOL_SIZE", "5")
	cfg, err := LoadEnforcement()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BudgetStore != "redis" || cfg.RateLimitStore != "redis" ||
		cfg.BudgetRedisAddr != "budget-redis:6380" || cfg.RateLimitRedisAddr != "ratelimit-redis:6381" ||
		cfg.BudgetKeyPrefix != "b:" || cfg.RateLimitKeyPrefix != "r:" ||
		cfg.BudgetOpTimeout != 75*time.Millisecond || cfg.RateLimitOpTimeout != 80*time.Millisecond ||
		cfg.BudgetReservationTTL != 2*time.Minute || cfg.BudgetSweepInterval != 5*time.Second ||
		cfg.BudgetPoolSize != 4 || cfg.RateLimitPoolSize != 5 {
		t.Fatalf("unexpected overrides: %+v", cfg)
	}
}

func TestLoadEnforcementInvalidValues(t *testing.T) {
	tests := []struct {
		key string
		val string
	}{
		{"BUDGET_STORE", "postgres"},
		{"RATELIMIT_STORE", "file"},
		{"BUDGET_REDIS_ADDR", " "},
		{"RATELIMIT_REDIS_ADDR", " "},
		{"BUDGET_KEY_PREFIX", " "},
		{"RATELIMIT_KEY_PREFIX", " "},
		{"BUDGET_OP_TIMEOUT", "0s"},
		{"RATELIMIT_OP_TIMEOUT", "soon"},
		{"BUDGET_RESERVATION_TTL", "-1s"},
		{"BUDGET_SWEEP_INTERVAL", "0s"},
		{"BUDGET_POOL_SIZE", "0"},
		{"RATELIMIT_POOL_SIZE", "many"},
	}
	for _, tc := range tests {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			clearEnv(t)
			t.Setenv(tc.key, tc.val)
			if _, err := LoadEnforcement(); err == nil {
				t.Fatalf("expected error for %s=%q", tc.key, tc.val)
			}
		})
	}
}
