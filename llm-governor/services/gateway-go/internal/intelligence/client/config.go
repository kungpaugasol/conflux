package client

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/fallback"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	"go.opentelemetry.io/otel/trace"
)

const (
	// DefaultAddr is the default advisory gRPC target (Unix domain socket).
	DefaultAddr = "unix:///run/intel/intel.sock"
	// DefaultRouteTimeout is the default per-call deadline for RecommendRoute.
	DefaultRouteTimeout = 20 * time.Millisecond
	// DefaultEmbedTimeout is the default per-call deadline for Embed.
	DefaultEmbedTimeout = 100 * time.Millisecond
	// DefaultMaxInflight is the default semaphore size for advisory calls.
	DefaultMaxInflight = 64

	// EnvEnabled toggles advisory intelligence.
	EnvEnabled = "INTEL_ENABLED"
	// EnvAddr selects the gRPC target (unix:///path or tcp://host:port).
	EnvAddr = "INTEL_ADDR"
	// EnvRouteTimeout configures the RecommendRoute per-call deadline.
	EnvRouteTimeout = "INTEL_ROUTE_TIMEOUT"
	// EnvEmbedTimeout configures the Embed per-call deadline.
	EnvEmbedTimeout = "INTEL_EMBED_TIMEOUT"
	// EnvMaxInflight configures the advisory concurrency semaphore.
	EnvMaxInflight = "INTEL_MAX_INFLIGHT"
)

// Config configures the advisory gRPC client.
type Config struct {
	Enabled        bool
	Addr           string
	RouteTimeout   time.Duration
	EmbedTimeout   time.Duration
	MaxInflight    int
	Breaker        fallback.Config
	TracerProvider trace.TracerProvider
	Metrics        *metrics.Telemetry
}

// LoadConfigFromEnv reads the INTEL_* client configuration from the process
// environment and applies defaults.
func LoadConfigFromEnv() (Config, error) {
	cfg := Config{
		Enabled:      false,
		Addr:         DefaultAddr,
		RouteTimeout: DefaultRouteTimeout,
		EmbedTimeout: DefaultEmbedTimeout,
		MaxInflight:  DefaultMaxInflight,
	}
	if raw, ok := lookupNonEmpty(EnvEnabled); ok {
		enabled, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("invalid %s %q: %w", EnvEnabled, raw, err)
		}
		cfg.Enabled = enabled
	}
	if raw, ok := lookupNonEmpty(EnvAddr); ok {
		cfg.Addr = strings.TrimSpace(raw)
	}
	if raw, ok := lookupNonEmpty(EnvRouteTimeout); ok {
		value, err := parsePositiveDuration(EnvRouteTimeout, raw)
		if err != nil {
			return Config{}, err
		}
		cfg.RouteTimeout = value
	}
	if raw, ok := lookupNonEmpty(EnvEmbedTimeout); ok {
		value, err := parsePositiveDuration(EnvEmbedTimeout, raw)
		if err != nil {
			return Config{}, err
		}
		cfg.EmbedTimeout = value
	}
	if raw, ok := lookupNonEmpty(EnvMaxInflight); ok {
		value, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("invalid %s %q: %w", EnvMaxInflight, raw, err)
		}
		if value <= 0 {
			return Config{}, fmt.Errorf("invalid %s %d: must be positive", EnvMaxInflight, value)
		}
		cfg.MaxInflight = value
	}
	return cfg, nil
}

// LoadConfig is an alias for LoadConfigFromEnv.
func LoadConfig() (Config, error) { return LoadConfigFromEnv() }

func parsePositiveDuration(key, raw string) (time.Duration, error) {
	value, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be positive", key, raw)
	}
	return value, nil
}

func lookupNonEmpty(key string) (string, bool) {
	value, ok := os.LookupEnv(key)
	if !ok || value == "" {
		return "", false
	}
	return value, true
}
