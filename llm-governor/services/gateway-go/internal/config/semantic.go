package config

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultSemanticThreshold is the default cosine similarity threshold.
	DefaultSemanticThreshold = 0.95
	// DefaultSemanticEmbedTimeout is derived from the Phase 5 UDS p99 for the
	// real embedding backend (22.5327ms), rounded up to 23ms and capped at 25ms.
	DefaultSemanticEmbedTimeout = 23 * time.Millisecond
	// DefaultSemanticSearchTimeout bounds the Postgres vector search.
	DefaultSemanticSearchTimeout = 50 * time.Millisecond
	defaultSemanticQueueCapacity = 256
	defaultSemanticWorkers       = 2
	defaultSemanticPoolSize      = 8
)

// SemanticConfig holds semantic-cache runtime configuration.
type SemanticConfig struct {
	Enabled               bool
	PostgresDSN           string
	Threshold             float64
	EmbedTimeout          time.Duration
	SearchTimeout         time.Duration
	PopulateQueueCapacity int
	PopulateWorkers       int
	PoolSize              int
}

// LoadSemantic reads SEMANTIC_* configuration from the environment.
func LoadSemantic() (SemanticConfig, error) {
	enabledRaw := getenv("SEMANTIC_ENABLED", "false")
	enabled, err := strconv.ParseBool(strings.TrimSpace(enabledRaw))
	if err != nil {
		return SemanticConfig{}, fmt.Errorf("invalid SEMANTIC_ENABLED %q: %w", enabledRaw, err)
	}
	dsn := strings.TrimSpace(getenv("SEMANTIC_POSTGRES_DSN", ""))
	if enabled && dsn == "" {
		return SemanticConfig{}, fmt.Errorf("invalid SEMANTIC_POSTGRES_DSN: must not be empty when SEMANTIC_ENABLED=true")
	}
	thresholdRaw := strings.TrimSpace(getenv("SEMANTIC_THRESHOLD", strconv.FormatFloat(DefaultSemanticThreshold, 'f', -1, 64)))
	threshold, err := strconv.ParseFloat(thresholdRaw, 64)
	if err != nil || math.IsNaN(threshold) || math.IsInf(threshold, 0) {
		return SemanticConfig{}, fmt.Errorf("invalid SEMANTIC_THRESHOLD %q: must be a number in (0,1]", thresholdRaw)
	}
	if threshold <= 0 || threshold > 1 {
		return SemanticConfig{}, fmt.Errorf("invalid SEMANTIC_THRESHOLD %v: must be in (0,1]", threshold)
	}
	embedTimeout, err := durationEnv("SEMANTIC_EMBED_TIMEOUT", DefaultSemanticEmbedTimeout)
	if err != nil {
		return SemanticConfig{}, err
	}
	searchTimeout, err := durationEnv("SEMANTIC_SEARCH_TIMEOUT", DefaultSemanticSearchTimeout)
	if err != nil {
		return SemanticConfig{}, err
	}
	queueCapacity, err := positiveIntEnv("SEMANTIC_POPULATE_QUEUE", defaultSemanticQueueCapacity)
	if err != nil {
		return SemanticConfig{}, err
	}
	workers, err := positiveIntEnv("SEMANTIC_POPULATE_WORKERS", defaultSemanticWorkers)
	if err != nil {
		return SemanticConfig{}, err
	}
	poolSize, err := positiveIntEnv("SEMANTIC_POOL_SIZE", defaultSemanticPoolSize)
	if err != nil {
		return SemanticConfig{}, err
	}
	return SemanticConfig{
		Enabled:               enabled,
		PostgresDSN:           dsn,
		Threshold:             threshold,
		EmbedTimeout:          embedTimeout,
		SearchTimeout:         searchTimeout,
		PopulateQueueCapacity: queueCapacity,
		PopulateWorkers:       workers,
		PoolSize:              poolSize,
	}, nil
}
