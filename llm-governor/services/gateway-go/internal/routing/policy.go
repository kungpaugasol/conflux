// Package routing implements deterministic, config-driven model routing.
package routing

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
)

// EnvPolicyPath names the environment variable holding the routing policy path.
const EnvPolicyPath = "CONFIG_POLICY_PATH"

// Strategy names.
const (
	StrategyStatic             = "static"
	StrategyCheapestEligible   = "cheapest_eligible"
	StrategyFixedFallbackChain = "fixed_fallback_chain"
)

// PolicyConfig is the JSON routing policy document.
type PolicyConfig struct {
	Version              string              `json:"version"`
	Strategy             string              `json:"strategy"`
	StaticMap            map[string]string   `json:"static_map,omitempty"`
	FallbackChain        []string            `json:"fallback_chain,omitempty"`
	TenantAllowLists     map[string][]string `json:"tenant_allow_lists,omitempty"`
	ContextWindows       map[string]int      `json:"context_windows,omitempty"`
	DefaultContextWindow int                 `json:"default_context_window,omitempty"`
}

// Policy is an immutable validated routing policy.
type Policy struct {
	cfg PolicyConfig
}

// NewPolicy validates and copies a PolicyConfig.
func NewPolicy(cfg PolicyConfig) (*Policy, error) {
	normalized := PolicyConfig{
		Version:              strings.TrimSpace(cfg.Version),
		Strategy:             strings.ToLower(strings.TrimSpace(cfg.Strategy)),
		StaticMap:            make(map[string]string, len(cfg.StaticMap)),
		FallbackChain:        make([]string, 0, len(cfg.FallbackChain)),
		TenantAllowLists:     make(map[string][]string, len(cfg.TenantAllowLists)),
		ContextWindows:       make(map[string]int, len(cfg.ContextWindows)),
		DefaultContextWindow: cfg.DefaultContextWindow,
	}
	if normalized.Version == "" {
		return nil, fmt.Errorf("routing: policy version must not be empty")
	}
	switch normalized.Strategy {
	case StrategyStatic, StrategyCheapestEligible, StrategyFixedFallbackChain:
	default:
		return nil, fmt.Errorf("routing: unknown strategy %q", normalized.Strategy)
	}
	for from, to := range cfg.StaticMap {
		from = strings.TrimSpace(from)
		to = strings.TrimSpace(to)
		if from == "" || to == "" {
			return nil, fmt.Errorf("routing: static_map entries must be non-empty")
		}
		normalized.StaticMap[from] = to
	}
	for _, model := range cfg.FallbackChain {
		model = strings.TrimSpace(model)
		if model == "" {
			return nil, fmt.Errorf("routing: fallback_chain entries must be non-empty")
		}
		normalized.FallbackChain = append(normalized.FallbackChain, model)
	}
	if normalized.Strategy == StrategyFixedFallbackChain && len(normalized.FallbackChain) == 0 {
		return nil, fmt.Errorf("routing: fixed_fallback_chain strategy requires fallback_chain")
	}
	for tenant, models := range cfg.TenantAllowLists {
		tenant = strings.TrimSpace(tenant)
		if tenant == "" {
			return nil, fmt.Errorf("routing: tenant allow-list tenant must not be empty")
		}
		list := make([]string, 0, len(models))
		for _, model := range models {
			model = strings.TrimSpace(model)
			if model == "" {
				return nil, fmt.Errorf("routing: tenant %q allow-list contains empty model", tenant)
			}
			list = append(list, model)
		}
		normalized.TenantAllowLists[tenant] = list
	}
	if normalized.DefaultContextWindow < 0 {
		return nil, fmt.Errorf("routing: default_context_window must be non-negative")
	}
	for model, window := range cfg.ContextWindows {
		model = strings.TrimSpace(model)
		if model == "" {
			return nil, fmt.Errorf("routing: context window model must not be empty")
		}
		if window < 0 {
			return nil, fmt.Errorf("routing: context window for %q must be non-negative", model)
		}
		normalized.ContextWindows[model] = window
	}
	return &Policy{cfg: normalized}, nil
}

// Version returns the policy version string.
func (p *Policy) Version() string {
	if p == nil {
		return ""
	}
	return p.cfg.Version
}

// Config returns a defensive copy of the policy configuration.
func (p *Policy) Config() PolicyConfig {
	if p == nil {
		return PolicyConfig{}
	}
	cfg := p.cfg
	cfg.StaticMap = make(map[string]string, len(p.cfg.StaticMap))
	for k, v := range p.cfg.StaticMap {
		cfg.StaticMap[k] = v
	}
	cfg.FallbackChain = append([]string(nil), p.cfg.FallbackChain...)
	cfg.TenantAllowLists = make(map[string][]string, len(p.cfg.TenantAllowLists))
	for k, v := range p.cfg.TenantAllowLists {
		cfg.TenantAllowLists[k] = append([]string(nil), v...)
	}
	cfg.ContextWindows = make(map[string]int, len(p.cfg.ContextWindows))
	for k, v := range p.cfg.ContextWindows {
		cfg.ContextWindows[k] = v
	}
	return cfg
}

// ContextWindow returns the configured context window for a model, or the
// policy default when no override exists.
func (p *Policy) ContextWindow(model string) int {
	if p == nil {
		return 0
	}
	if window, ok := p.cfg.ContextWindows[model]; ok {
		return window
	}
	return p.cfg.DefaultContextWindow
}

// ParsePolicy decodes and validates a JSON routing policy document.
func ParsePolicy(data []byte) (*Policy, error) {
	var cfg PolicyConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("routing: parse policy: %w", err)
	}
	return NewPolicy(cfg)
}

// LoadPolicyFile loads and validates a routing policy JSON file.
func LoadPolicyFile(path string) (*Policy, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("routing: read policy: %w", err)
	}
	return ParsePolicy(data)
}

// LoadPolicyFromEnv loads policy from CONFIG_POLICY_PATH.
func LoadPolicyFromEnv() (*Policy, error) {
	path := strings.TrimSpace(os.Getenv(EnvPolicyPath))
	if path == "" {
		return nil, fmt.Errorf("routing: %s is not set", EnvPolicyPath)
	}
	return LoadPolicyFile(path)
}

// NoRouteError indicates no model candidate satisfies policy and availability.
type NoRouteError struct {
	Reason string
}

func (e *NoRouteError) Error() string {
	if e == nil || e.Reason == "" {
		return "routing: no eligible model available"
	}
	return fmt.Sprintf("routing: no eligible model available (%s)", e.Reason)
}

// HTTPStatus returns 503 Service Unavailable.
func (e *NoRouteError) HTTPStatus() int { return http.StatusServiceUnavailable }

// Type returns the OpenAI error type.
func (e *NoRouteError) Type() string { return "server_error" }

// Code returns the OpenAI error code.
func (e *NoRouteError) Code() string { return "no_available_model" }

func sortedStrings(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s != "" {
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}
