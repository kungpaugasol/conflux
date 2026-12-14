// Package config loads gateway runtime configuration from the environment.
//
// Convention: every gateway setting is read from a GATEWAY_* environment
// variable. See docs/deployment/configuration.md for the full key contract.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPort             = 8080
	defaultIntelligenceAddr = "localhost:50051"
	defaultLogLevel         = "info"
	defaultReadTimeout      = 10 * time.Second
	defaultWriteTimeout     = 30 * time.Second
	defaultIdleTimeout      = 60 * time.Second
	defaultShutdownTimeout  = 10 * time.Second
	defaultMaxBodyBytes     = 1 << 20
)

// Config holds the resolved gateway configuration.
type Config struct {
	Addr                 string
	Port                 int
	IntelligenceGRPCAddr string
	LogLevel             string
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	IdleTimeout          time.Duration
	ShutdownTimeout      time.Duration
	MaxBodyBytes         int64
}

// Load reads configuration from the environment, applying defaults and
// validating values.
func Load() (Config, error) {
	cfg := Config{
		IntelligenceGRPCAddr: getenv("GATEWAY_INTELLIGENCE_GRPC_ADDR", defaultIntelligenceAddr),
		LogLevel:             strings.ToLower(strings.TrimSpace(getenv("GATEWAY_LOG_LEVEL", defaultLogLevel))),
	}

	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("invalid GATEWAY_LOG_LEVEL %q: must be one of debug, info, warn, error", cfg.LogLevel)
	}

	portStr := getenv("GATEWAY_PORT", strconv.Itoa(defaultPort))
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid GATEWAY_PORT %q: %w", portStr, err)
	}
	if port < 1 || port > 65535 {
		return Config{}, fmt.Errorf("invalid GATEWAY_PORT %d: must be between 1 and 65535", port)
	}
	cfg.Port = port

	if addr, ok := lookupNonEmpty("GATEWAY_ADDR"); ok {
		cfg.Addr = addr
	} else {
		cfg.Addr = ":" + strconv.Itoa(port)
	}

	cfg.ReadTimeout, err = durationEnv("GATEWAY_READ_TIMEOUT", defaultReadTimeout)
	if err != nil {
		return Config{}, err
	}
	cfg.WriteTimeout, err = durationEnv("GATEWAY_WRITE_TIMEOUT", defaultWriteTimeout)
	if err != nil {
		return Config{}, err
	}
	cfg.IdleTimeout, err = durationEnv("GATEWAY_IDLE_TIMEOUT", defaultIdleTimeout)
	if err != nil {
		return Config{}, err
	}
	cfg.ShutdownTimeout, err = durationEnv("GATEWAY_SHUTDOWN_TIMEOUT", defaultShutdownTimeout)
	if err != nil {
		return Config{}, err
	}

	maxBodyBytesStr := getenv("GATEWAY_MAX_BODY_BYTES", strconv.FormatInt(defaultMaxBodyBytes, 10))
	maxBodyBytes, err := strconv.ParseInt(maxBodyBytesStr, 10, 64)
	if err != nil {
		return Config{}, fmt.Errorf("invalid GATEWAY_MAX_BODY_BYTES %q: %w", maxBodyBytesStr, err)
	}
	if maxBodyBytes <= 0 {
		return Config{}, fmt.Errorf("invalid GATEWAY_MAX_BODY_BYTES %d: must be positive", maxBodyBytes)
	}
	cfg.MaxBodyBytes = maxBodyBytes

	return cfg, nil
}

func durationEnv(key string, fallback time.Duration) (time.Duration, error) {
	raw := getenv(key, fallback.String())
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be positive", key, raw)
	}
	return value, nil
}

func getenv(key, fallback string) string {
	if v, ok := lookupNonEmpty(key); ok {
		return v
	}
	return fallback
}

func lookupNonEmpty(key string) (string, bool) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return "", false
	}
	return v, true
}
