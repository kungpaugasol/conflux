package config

import (
	"testing"
	"time"
)

var allEnvKeys = []string{
	"GATEWAY_ADDR",
	"GATEWAY_PORT",
	"GATEWAY_INTELLIGENCE_GRPC_ADDR",
	"GATEWAY_LOG_LEVEL",
	"GATEWAY_READ_TIMEOUT",
	"GATEWAY_WRITE_TIMEOUT",
	"GATEWAY_IDLE_TIMEOUT",
	"GATEWAY_SHUTDOWN_TIMEOUT",
	"GATEWAY_MAX_BODY_BYTES",
	"GATEWAY_REQUEST_TIMEOUT",
	"GATEWAY_MAX_INFLIGHT",
	"GATEWAY_QUEUE_WAIT_TIMEOUT",
	"CACHE_ENABLED",
	"CACHE_REDIS_ADDR",
	"CACHE_KEY_PREFIX",
	"CACHE_OP_TIMEOUT",
	"CACHE_TTL",
	"CACHE_MAX_ENTRY_BYTES",
	"CACHE_POPULATE_QUEUE",
	"CACHE_POPULATE_WORKERS",
	"CACHE_POOL_SIZE",
	"CACHE_EPOCH",
	"BUDGET_STORE",
	"RATELIMIT_STORE",
	"BUDGET_REDIS_ADDR",
	"RATELIMIT_REDIS_ADDR",
	"BUDGET_KEY_PREFIX",
	"RATELIMIT_KEY_PREFIX",
	"BUDGET_OP_TIMEOUT",
	"RATELIMIT_OP_TIMEOUT",
	"BUDGET_RESERVATION_TTL",
	"BUDGET_SWEEP_INTERVAL",
	"BUDGET_POOL_SIZE",
	"RATELIMIT_POOL_SIZE",
}

func clearEnv(t *testing.T) {
	t.Helper()
	for _, key := range allEnvKeys {
		t.Setenv(key, "")
	}
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != ":8080" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, ":8080")
	}
	if cfg.Port != 8080 {
		t.Errorf("Port = %d, want %d", cfg.Port, 8080)
	}
	if cfg.IntelligenceGRPCAddr != "localhost:50051" {
		t.Errorf("IntelligenceGRPCAddr = %q, want %q", cfg.IntelligenceGRPCAddr, "localhost:50051")
	}
	if cfg.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "info")
	}
	if cfg.ReadTimeout != 10*time.Second {
		t.Errorf("ReadTimeout = %s, want %s", cfg.ReadTimeout, 10*time.Second)
	}
	if cfg.WriteTimeout != 30*time.Second {
		t.Errorf("WriteTimeout = %s, want %s", cfg.WriteTimeout, 30*time.Second)
	}
	if cfg.IdleTimeout != 60*time.Second {
		t.Errorf("IdleTimeout = %s, want %s", cfg.IdleTimeout, 60*time.Second)
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %s, want %s", cfg.ShutdownTimeout, 10*time.Second)
	}
	if cfg.MaxBodyBytes != 1<<20 {
		t.Errorf("MaxBodyBytes = %d, want %d", cfg.MaxBodyBytes, 1<<20)
	}
}

func TestLoadOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("GATEWAY_ADDR", "127.0.0.1:9000")
	t.Setenv("GATEWAY_PORT", "9001")
	t.Setenv("GATEWAY_INTELLIGENCE_GRPC_ADDR", "intel:50052")
	t.Setenv("GATEWAY_LOG_LEVEL", "DEBUG")
	t.Setenv("GATEWAY_READ_TIMEOUT", "2s")
	t.Setenv("GATEWAY_WRITE_TIMEOUT", "4s")
	t.Setenv("GATEWAY_IDLE_TIMEOUT", "6s")
	t.Setenv("GATEWAY_SHUTDOWN_TIMEOUT", "3s")
	t.Setenv("GATEWAY_MAX_BODY_BYTES", "2048")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != "127.0.0.1:9000" {
		t.Errorf("Addr = %q", cfg.Addr)
	}
	if cfg.Port != 9001 {
		t.Errorf("Port = %d", cfg.Port)
	}
	if cfg.IntelligenceGRPCAddr != "intel:50052" {
		t.Errorf("IntelligenceGRPCAddr = %q", cfg.IntelligenceGRPCAddr)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("LogLevel = %q", cfg.LogLevel)
	}
	if cfg.ReadTimeout != 2*time.Second {
		t.Errorf("ReadTimeout = %s", cfg.ReadTimeout)
	}
	if cfg.WriteTimeout != 4*time.Second {
		t.Errorf("WriteTimeout = %s", cfg.WriteTimeout)
	}
	if cfg.IdleTimeout != 6*time.Second {
		t.Errorf("IdleTimeout = %s", cfg.IdleTimeout)
	}
	if cfg.ShutdownTimeout != 3*time.Second {
		t.Errorf("ShutdownTimeout = %s", cfg.ShutdownTimeout)
	}
	if cfg.MaxBodyBytes != 2048 {
		t.Errorf("MaxBodyBytes = %d", cfg.MaxBodyBytes)
	}
}

func TestLoadPortDerivesAddr(t *testing.T) {
	clearEnv(t)
	t.Setenv("GATEWAY_PORT", "9100")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Port != 9100 {
		t.Errorf("Port = %d, want 9100", cfg.Port)
	}
	if cfg.Addr != ":9100" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, ":9100")
	}
}

func TestLoadAddrTakesPrecedenceOverPort(t *testing.T) {
	clearEnv(t)
	t.Setenv("GATEWAY_ADDR", "0.0.0.0:9999")
	t.Setenv("GATEWAY_PORT", "9100")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != "0.0.0.0:9999" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, "0.0.0.0:9999")
	}
}

func TestLoadInvalidValues(t *testing.T) {
	tests := []struct {
		name string
		key  string
		val  string
	}{
		{name: "non-numeric port", key: "GATEWAY_PORT", val: "abc"},
		{name: "port zero", key: "GATEWAY_PORT", val: "0"},
		{name: "port too high", key: "GATEWAY_PORT", val: "70000"},
		{name: "invalid log level", key: "GATEWAY_LOG_LEVEL", val: "verbose"},
		{name: "invalid read timeout", key: "GATEWAY_READ_TIMEOUT", val: "not-a-duration"},
		{name: "zero read timeout", key: "GATEWAY_READ_TIMEOUT", val: "0s"},
		{name: "negative write timeout", key: "GATEWAY_WRITE_TIMEOUT", val: "-1s"},
		{name: "invalid idle timeout", key: "GATEWAY_IDLE_TIMEOUT", val: "soon"},
		{name: "non-numeric max body", key: "GATEWAY_MAX_BODY_BYTES", val: "lots"},
		{name: "zero max body", key: "GATEWAY_MAX_BODY_BYTES", val: "0"},
		{name: "negative max body", key: "GATEWAY_MAX_BODY_BYTES", val: "-10"},
		{name: "invalid shutdown timeout", key: "GATEWAY_SHUTDOWN_TIMEOUT", val: "not-a-duration"},
		{name: "zero shutdown timeout", key: "GATEWAY_SHUTDOWN_TIMEOUT", val: "0s"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			t.Setenv(tc.key, tc.val)
			if _, err := Load(); err == nil {
				t.Fatalf("Load() expected error for %s=%q, got nil", tc.key, tc.val)
			}
		})
	}
}
