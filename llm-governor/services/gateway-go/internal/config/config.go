// Package config loads gateway runtime configuration from the environment.
//
// Convention: every gateway setting is read from a GATEWAY_* environment
// variable. See docs/deployment/configuration.md for the full key contract.
package config

import (
	"encoding/json"
	"fmt"
	"net/url"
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
	defaultProviderTimeout  = 30 * time.Second
	defaultRequestTimeout   = 30 * time.Second
	defaultMaxInflight      = 256
	defaultQueueWaitTimeout = 250 * time.Millisecond

	providerEnvPrefix = "GATEWAY_PROVIDER_"
)

// ProviderConfig holds one upstream provider's configuration.
type ProviderConfig struct {
	Name    string
	BaseURL string
	APIKey  string
	Timeout time.Duration
}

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
	RequestTimeout       time.Duration
	MaxInflight          int
	QueueWaitTimeout     time.Duration
	Providers            map[string]ProviderConfig
	ModelMap             map[string]string
	Cache                CacheConfig
	Semantic             SemanticConfig
	Enforcement          EnforcementConfig
	Admin                AdminConfig
	Observability        ObservabilityConfig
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

	cfg.RequestTimeout, err = durationEnv("GATEWAY_REQUEST_TIMEOUT", defaultRequestTimeout)
	if err != nil {
		return Config{}, err
	}
	cfg.QueueWaitTimeout, err = durationEnv("GATEWAY_QUEUE_WAIT_TIMEOUT", defaultQueueWaitTimeout)
	if err != nil {
		return Config{}, err
	}
	maxInflightStr := getenv("GATEWAY_MAX_INFLIGHT", strconv.Itoa(defaultMaxInflight))
	maxInflight, err := strconv.Atoi(maxInflightStr)
	if err != nil {
		return Config{}, fmt.Errorf("invalid GATEWAY_MAX_INFLIGHT %q: %w", maxInflightStr, err)
	}
	if maxInflight <= 0 {
		return Config{}, fmt.Errorf("invalid GATEWAY_MAX_INFLIGHT %d: must be positive", maxInflight)
	}
	cfg.MaxInflight = maxInflight

	cfg.Providers, err = loadProviders()
	if err != nil {
		return Config{}, err
	}
	cfg.ModelMap, err = loadModelMap(cfg.Providers)
	if err != nil {
		return Config{}, err
	}
	cfg.Cache, err = LoadCache()
	if err != nil {
		return Config{}, err
	}
	cfg.Semantic, err = LoadSemantic()
	if err != nil {
		return Config{}, err
	}
	cfg.Enforcement, err = LoadEnforcement()
	if err != nil {
		return Config{}, err
	}
	cfg.Admin, err = LoadAdmin()
	if err != nil {
		return Config{}, err
	}
	cfg.Observability, err = LoadObservability()
	if err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func loadProviders() (map[string]ProviderConfig, error) {
	type rawProvider struct {
		baseURL string
		apiKey  string
		timeout string
		seen    map[string]bool
	}
	raw := make(map[string]*rawProvider)

	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(key, providerEnvPrefix) {
			continue
		}
		rest := strings.TrimPrefix(key, providerEnvPrefix)
		suffix, field := providerField(rest)
		if suffix == "" {
			return nil, fmt.Errorf("invalid provider environment variable %s: unknown field (expected BASE_URL, API_KEY, or TIMEOUT)", key)
		}
		rawName := strings.TrimSuffix(rest, suffix)
		if rawName == "" {
			return nil, fmt.Errorf("invalid provider environment variable %s: empty provider name", key)
		}
		name, err := NormalizeProviderName(rawName)
		if err != nil {
			return nil, fmt.Errorf("invalid provider environment variable %s: %w", key, err)
		}
		entryCfg := raw[name]
		if entryCfg == nil {
			entryCfg = &rawProvider{seen: make(map[string]bool)}
			raw[name] = entryCfg
		}
		if entryCfg.seen[field] {
			return nil, fmt.Errorf("duplicate provider setting for %q field %s", name, field)
		}
		entryCfg.seen[field] = true
		switch field {
		case "base_url":
			entryCfg.baseURL = strings.TrimSpace(value)
		case "api_key":
			entryCfg.apiKey = value
		case "timeout":
			entryCfg.timeout = strings.TrimSpace(value)
		}
	}

	providers := make(map[string]ProviderConfig, len(raw))
	for name, entryCfg := range raw {
		timeout := defaultProviderTimeout
		if entryCfg.timeout != "" {
			parsed, err := time.ParseDuration(entryCfg.timeout)
			if err != nil {
				return nil, fmt.Errorf("invalid provider %q timeout %q: %w", name, entryCfg.timeout, err)
			}
			if parsed <= 0 {
				return nil, fmt.Errorf("invalid provider %q timeout %q: must be positive", name, entryCfg.timeout)
			}
			timeout = parsed
		}
		if name != "mock" {
			if entryCfg.baseURL == "" {
				return nil, fmt.Errorf("provider %q: base URL must not be empty", name)
			}
			if err := validateBaseURL(entryCfg.baseURL); err != nil {
				return nil, fmt.Errorf("provider %q: invalid base URL: %w", name, err)
			}
		}
		providers[name] = ProviderConfig{
			Name:    name,
			BaseURL: entryCfg.baseURL,
			APIKey:  entryCfg.apiKey,
			Timeout: timeout,
		}
	}
	return providers, nil
}

func providerField(rest string) (suffix, field string) {
	for _, candidate := range []struct {
		suffix string
		field  string
	}{
		{"_BASE_URL", "base_url"},
		{"_API_KEY", "api_key"},
		{"_TIMEOUT", "timeout"},
	} {
		if strings.HasSuffix(rest, candidate.suffix) {
			return candidate.suffix, candidate.field
		}
	}
	return "", ""
}

// NormalizeProviderName lowercases and validates a provider name.
func NormalizeProviderName(name string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(name))
	if normalized == "" {
		return "", fmt.Errorf("provider name must not be empty")
	}
	for _, segment := range strings.Split(normalized, "_") {
		if segment == "" {
			return "", fmt.Errorf("invalid provider name %q", name)
		}
		for _, r := range segment {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
				return "", fmt.Errorf("invalid provider name %q", name)
			}
		}
	}
	return normalized, nil
}

func validateBaseURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https")
	}
	if parsed.Host == "" {
		return fmt.Errorf("host must not be empty")
	}
	return nil
}

func loadModelMap(providers map[string]ProviderConfig) (map[string]string, error) {
	raw, ok := lookupNonEmpty("GATEWAY_MODEL_MAP")
	if !ok {
		return nil, nil
	}
	var decoded map[string]string
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return nil, fmt.Errorf("invalid GATEWAY_MODEL_MAP: %w", err)
	}
	modelMap := make(map[string]string, len(decoded))
	for model, target := range decoded {
		modelName := strings.TrimSpace(model)
		if modelName == "" {
			return nil, fmt.Errorf("invalid GATEWAY_MODEL_MAP: model name must not be empty")
		}
		providerName, err := NormalizeProviderName(target)
		if err != nil {
			return nil, fmt.Errorf("invalid GATEWAY_MODEL_MAP entry for model %q: %w", modelName, err)
		}
		if providerName == "mock" {
			modelMap[modelName] = providerName
			continue
		}
		providerCfg, exists := providers[providerName]
		if !exists {
			return nil, fmt.Errorf("invalid GATEWAY_MODEL_MAP entry for model %q: provider %q is not configured", modelName, providerName)
		}
		if providerCfg.BaseURL == "" {
			return nil, fmt.Errorf("invalid GATEWAY_MODEL_MAP entry for model %q: provider %q has an empty base URL", modelName, providerName)
		}
		modelMap[modelName] = providerName
	}
	return modelMap, nil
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
