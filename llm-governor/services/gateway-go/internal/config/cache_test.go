package config

import (
	"testing"
	"time"
)

func TestLoadCacheDefaults(t *testing.T) {
	clearEnv(t)
	cfg, err := LoadCache()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Enabled || cfg.RedisAddr != "localhost:6379" || cfg.KeyPrefix != "conflux:cache:exact:" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.OpTimeout != 3*time.Millisecond || cfg.TTL != 5*time.Minute {
		t.Fatalf("unexpected durations: %+v", cfg)
	}
	if cfg.MaxEntryBytes != 1<<20 || cfg.PopulateQueueCapacity != 256 || cfg.PopulateWorkers != 2 || cfg.PoolSize != 16 || cfg.Epoch != "1" {
		t.Fatalf("unexpected cache defaults: %+v", cfg)
	}
}

func TestLoadCacheOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("CACHE_ENABLED", "false")
	t.Setenv("CACHE_REDIS_ADDR", "redis:6380")
	t.Setenv("CACHE_KEY_PREFIX", "test:")
	t.Setenv("CACHE_OP_TIMEOUT", "7ms")
	t.Setenv("CACHE_TTL", "30s")
	t.Setenv("CACHE_MAX_ENTRY_BYTES", "4096")
	t.Setenv("CACHE_POPULATE_QUEUE", "12")
	t.Setenv("CACHE_POPULATE_WORKERS", "3")
	t.Setenv("CACHE_POOL_SIZE", "5")
	t.Setenv("CACHE_EPOCH", "epoch-9")
	cfg, err := LoadCache()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Enabled || cfg.RedisAddr != "redis:6380" || cfg.KeyPrefix != "test:" || cfg.OpTimeout != 7*time.Millisecond ||
		cfg.TTL != 30*time.Second || cfg.MaxEntryBytes != 4096 || cfg.PopulateQueueCapacity != 12 ||
		cfg.PopulateWorkers != 3 || cfg.PoolSize != 5 || cfg.Epoch != "epoch-9" {
		t.Fatalf("unexpected overrides: %+v", cfg)
	}
}

func TestLoadCacheInvalidValues(t *testing.T) {
	tests := []struct {
		key string
		val string
	}{
		{"CACHE_ENABLED", "maybe"},
		{"CACHE_OP_TIMEOUT", "0s"},
		{"CACHE_OP_TIMEOUT", "soon"},
		{"CACHE_TTL", "-1s"},
		{"CACHE_MAX_ENTRY_BYTES", "0"},
		{"CACHE_MAX_ENTRY_BYTES", "big"},
		{"CACHE_POPULATE_QUEUE", "0"},
		{"CACHE_POPULATE_WORKERS", "-1"},
		{"CACHE_POOL_SIZE", "abc"},
	}
	for _, tc := range tests {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			clearEnv(t)
			t.Setenv(tc.key, tc.val)
			if _, err := LoadCache(); err == nil {
				t.Fatalf("expected error for %s=%q", tc.key, tc.val)
			}
		})
	}
}
