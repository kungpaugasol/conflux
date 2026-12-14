// Package config loads gateway runtime configuration from the environment.
//
// Convention: every gateway setting is read from a GATEWAY_* environment
// variable. See docs/deployment/configuration.md for the full key contract.
package config

import (
	"fmt"
	"os"
	"time"
)

// Config holds the resolved gateway configuration.
type Config struct {
	Addr                 string
	IntelligenceGRPCAddr string
	ShutdownTimeout      time.Duration
}

// Load reads configuration from the environment, applying defaults and
// validating values.
func Load() (Config, error) {
	cfg := Config{
		Addr:                 getenv("GATEWAY_ADDR", ":8080"),
		IntelligenceGRPCAddr: getenv("GATEWAY_INTELLIGENCE_GRPC_ADDR", "localhost:50051"),
	}

	timeout, err := time.ParseDuration(getenv("GATEWAY_SHUTDOWN_TIMEOUT", "10s"))
	if err != nil {
		return Config{}, fmt.Errorf("invalid GATEWAY_SHUTDOWN_TIMEOUT: %w", err)
	}
	if timeout <= 0 {
		return Config{}, fmt.Errorf("GATEWAY_SHUTDOWN_TIMEOUT must be positive, got %s", timeout)
	}
	cfg.ShutdownTimeout = timeout

	return cfg, nil
}

func getenv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}
