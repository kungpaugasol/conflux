package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("GATEWAY_ADDR", "")
	t.Setenv("GATEWAY_INTELLIGENCE_GRPC_ADDR", "")
	t.Setenv("GATEWAY_SHUTDOWN_TIMEOUT", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != ":8080" {
		t.Errorf("Addr = %q, want %q", cfg.Addr, ":8080")
	}
	if cfg.IntelligenceGRPCAddr != "localhost:50051" {
		t.Errorf("IntelligenceGRPCAddr = %q, want %q", cfg.IntelligenceGRPCAddr, "localhost:50051")
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %s, want %s", cfg.ShutdownTimeout, 10*time.Second)
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("GATEWAY_ADDR", "127.0.0.1:9000")
	t.Setenv("GATEWAY_INTELLIGENCE_GRPC_ADDR", "intel:50052")
	t.Setenv("GATEWAY_SHUTDOWN_TIMEOUT", "3s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != "127.0.0.1:9000" {
		t.Errorf("Addr = %q", cfg.Addr)
	}
	if cfg.IntelligenceGRPCAddr != "intel:50052" {
		t.Errorf("IntelligenceGRPCAddr = %q", cfg.IntelligenceGRPCAddr)
	}
	if cfg.ShutdownTimeout != 3*time.Second {
		t.Errorf("ShutdownTimeout = %s", cfg.ShutdownTimeout)
	}
}

func TestLoadInvalidTimeout(t *testing.T) {
	t.Setenv("GATEWAY_SHUTDOWN_TIMEOUT", "not-a-duration")
	if _, err := Load(); err == nil {
		t.Fatal("Load() expected error for invalid duration, got nil")
	}
}
