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
	StrategyMLAssisted         = "ml_assisted"

	// DefaultMLConfidenceThreshold is applied when a policy enables
	// ml_assisted without an explicit threshold.
	DefaultMLConfidenceThreshold = 0.5
	// DefaultFeatureSchemaVersion is the features schema sent to Python.
	DefaultFeatureSchemaVersion uint32 = 1
)

// WorkflowOverlayConfig is a scoped, content-addressed routing overlay
// created by an approved workflow optimization. It only narrows the choice
// among already-eligible candidates; it can never widen tenant authz,
// budgets, rate limits, or circuit-breaker eligibility.
type WorkflowOverlayConfig struct {
	ID                 string `json:"id,omitempty"`
	Type               string `json:"type,omitempty"`
	TenantID           string `json:"tenant_id"`
	AgentID            string `json:"agent_id,omitempty"`
	TaskType           string `json:"task_type,omitempty"`
	Model              string `json:"model,omitempty"`
	HoldoutFractionBps int    `json:"holdout_fraction_bps,omitempty"`
}

// PolicyConfig is the JSON routing policy document.
type PolicyConfig struct {
	Version               string                  `json:"version"`
	Strategy              string                  `json:"strategy"`
	BaseStrategy          string                  `json:"base_strategy,omitempty"`
	StaticMap             map[string]string       `json:"static_map,omitempty"`
	FallbackChain         []string                `json:"fallback_chain,omitempty"`
	TenantAllowLists      map[string][]string     `json:"tenant_allow_lists,omitempty"`
	ContextWindows        map[string]int          `json:"context_windows,omitempty"`
	DefaultContextWindow  int                     `json:"default_context_window,omitempty"`
	MLEligible            []string                `json:"ml_eligible,omitempty"`
	MLEligibleAll         bool                    `json:"-"`
	MLConfidenceThreshold float64                 `json:"ml_confidence_threshold,omitempty"`
	FeatureSchemaVersion  uint32                  `json:"feature_schema_version,omitempty"`
	WorkflowOverlays      []WorkflowOverlayConfig `json:"workflow_overlays,omitempty"`
}

// UnmarshalJSON accepts flexible ml_eligible shapes (boolean, model list,
// provider/model map, or {"all":true,"models":[...]}) as well as threshold
// aliases while keeping the canonical JSON fields.
func (c *PolicyConfig) UnmarshalJSON(data []byte) error {
	if c == nil {
		return fmt.Errorf("routing: nil policy target")
	}
	var aux struct {
		Version               string              `json:"version"`
		Strategy              string              `json:"strategy"`
		BaseStrategy          string              `json:"base_strategy"`
		StaticMap             map[string]string   `json:"static_map"`
		FallbackChain         []string            `json:"fallback_chain"`
		TenantAllowLists      map[string][]string `json:"tenant_allow_lists"`
		ContextWindows        map[string]int      `json:"context_windows"`
		DefaultContextWindow  int                 `json:"default_context_window"`
		MLEligible            json.RawMessage     `json:"ml_eligible"`
		MLConfidenceThreshold *float64            `json:"ml_confidence_threshold"`
		ConfidenceThreshold   *float64            `json:"confidence_threshold"`
		MLThreshold           *float64                `json:"ml_threshold"`
		Threshold             *float64                `json:"threshold"`
		FeatureSchemaVersion  *uint32                 `json:"feature_schema_version"`
		WorkflowOverlays      []WorkflowOverlayConfig `json:"workflow_overlays"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*c = PolicyConfig{
		Version: aux.Version, Strategy: aux.Strategy, BaseStrategy: aux.BaseStrategy,
		StaticMap: aux.StaticMap, FallbackChain: aux.FallbackChain,
		TenantAllowLists: aux.TenantAllowLists, ContextWindows: aux.ContextWindows,
		DefaultContextWindow: aux.DefaultContextWindow,
		WorkflowOverlays:     aux.WorkflowOverlays,
	}
	all, models, err := parseMLEligible(aux.MLEligible)
	if err != nil {
		return err
	}
	c.MLEligibleAll = all
	c.MLEligible = models
	for _, candidate := range []*float64{aux.MLConfidenceThreshold, aux.ConfidenceThreshold, aux.MLThreshold, aux.Threshold} {
		if candidate != nil {
			c.MLConfidenceThreshold = *candidate
			break
		}
	}
	if aux.FeatureSchemaVersion != nil {
		c.FeatureSchemaVersion = *aux.FeatureSchemaVersion
	}
	return nil
}

func parseMLEligible(raw json.RawMessage) (bool, []string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return false, nil, nil
	}
	if trimmed == "true" || trimmed == "false" {
		return trimmed == "true", nil, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return false, list, nil
	}
	var flags map[string]bool
	if err := json.Unmarshal(raw, &flags); err == nil {
		for key, enabled := range flags {
			if !enabled {
				continue
			}
			if key == "all" {
				return true, nil, nil
			}
			list = append(list, key)
		}
		sort.Strings(list)
		return false, list, nil
	}
	var object struct {
		All    bool     `json:"all"`
		Models []string `json:"models"`
		Routes []string `json:"routes"`
	}
	if err := json.Unmarshal(raw, &object); err == nil {
		models := append(append([]string(nil), object.Models...), object.Routes...)
		return object.All, models, nil
	}
	return false, nil, fmt.Errorf("routing: invalid ml_eligible value")
}

// Policy is a validated routing policy.
type Policy struct {
	cfg PolicyConfig
}

// NewPolicy validates and copies a PolicyConfig.
func NewPolicy(cfg PolicyConfig) (*Policy, error) {
	normalized := PolicyConfig{
		Version:               strings.TrimSpace(cfg.Version),
		Strategy:              strings.ToLower(strings.TrimSpace(cfg.Strategy)),
		BaseStrategy:          strings.ToLower(strings.TrimSpace(cfg.BaseStrategy)),
		StaticMap:             make(map[string]string, len(cfg.StaticMap)),
		FallbackChain:         make([]string, 0, len(cfg.FallbackChain)),
		TenantAllowLists:      make(map[string][]string, len(cfg.TenantAllowLists)),
		ContextWindows:        make(map[string]int, len(cfg.ContextWindows)),
		DefaultContextWindow:  cfg.DefaultContextWindow,
		MLEligibleAll:         cfg.MLEligibleAll,
		MLConfidenceThreshold: cfg.MLConfidenceThreshold,
		FeatureSchemaVersion:  cfg.FeatureSchemaVersion,
		WorkflowOverlays:      make([]WorkflowOverlayConfig, 0, len(cfg.WorkflowOverlays)),
	}
	if normalized.Version == "" {
		return nil, fmt.Errorf("routing: policy version must not be empty")
	}
	switch normalized.Strategy {
	case StrategyStatic, StrategyCheapestEligible, StrategyFixedFallbackChain, StrategyMLAssisted:
	default:
		return nil, fmt.Errorf("routing: unknown strategy %q", normalized.Strategy)
	}
	if normalized.Strategy == StrategyMLAssisted {
		if normalized.BaseStrategy == "" {
			normalized.BaseStrategy = StrategyCheapestEligible
		}
		switch normalized.BaseStrategy {
		case StrategyStatic, StrategyCheapestEligible, StrategyFixedFallbackChain:
		default:
			return nil, fmt.Errorf("routing: unknown base_strategy %q", normalized.BaseStrategy)
		}
	} else if normalized.BaseStrategy != "" {
		switch normalized.BaseStrategy {
		case StrategyStatic, StrategyCheapestEligible, StrategyFixedFallbackChain:
		default:
			return nil, fmt.Errorf("routing: unknown base_strategy %q", normalized.BaseStrategy)
		}
	}
	if normalized.MLConfidenceThreshold == 0 {
		normalized.MLConfidenceThreshold = DefaultMLConfidenceThreshold
	}
	if normalized.MLConfidenceThreshold < 0 || normalized.MLConfidenceThreshold > 1 || normalized.MLConfidenceThreshold != normalized.MLConfidenceThreshold {
		return nil, fmt.Errorf("routing: ml_confidence_threshold must be in [0,1]")
	}
	if normalized.FeatureSchemaVersion == 0 {
		normalized.FeatureSchemaVersion = DefaultFeatureSchemaVersion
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
	if (normalized.Strategy == StrategyFixedFallbackChain || normalized.BaseStrategy == StrategyFixedFallbackChain) && len(normalized.FallbackChain) == 0 {
		return nil, fmt.Errorf("routing: fixed_fallback_chain strategy requires fallback_chain")
	}
	for _, entry := range cfg.MLEligible {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, fmt.Errorf("routing: ml_eligible entries must be non-empty")
		}
		normalized.MLEligible = append(normalized.MLEligible, entry)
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
	for _, overlay := range cfg.WorkflowOverlays {
		clean := WorkflowOverlayConfig{
			ID:                 strings.TrimSpace(overlay.ID),
			Type:               strings.ToLower(strings.TrimSpace(overlay.Type)),
			TenantID:           strings.TrimSpace(overlay.TenantID),
			AgentID:            strings.TrimSpace(overlay.AgentID),
			TaskType:           strings.TrimSpace(overlay.TaskType),
			Model:              strings.TrimSpace(overlay.Model),
			HoldoutFractionBps: overlay.HoldoutFractionBps,
		}
		if clean.TenantID == "" {
			return nil, fmt.Errorf("routing: workflow overlay tenant_id must not be empty")
		}
		if clean.HoldoutFractionBps < 0 || clean.HoldoutFractionBps > 10000 {
			return nil, fmt.Errorf("routing: workflow overlay holdout_fraction_bps must be in [0,10000]")
		}
		for name, value := range map[string]string{
			"id": clean.ID, "type": clean.Type, "agent_id": clean.AgentID,
			"task_type": clean.TaskType, "model": clean.Model,
		} {
			if len(value) > 128 {
				return nil, fmt.Errorf("routing: workflow overlay %s exceeds 128 bytes", name)
			}
			for i := 0; i < len(value); i++ {
				if value[i] < 0x20 || value[i] == 0x7f {
					return nil, fmt.Errorf("routing: workflow overlay %s contains control characters", name)
				}
			}
		}
		normalized.WorkflowOverlays = append(normalized.WorkflowOverlays, clean)
	}
	return &Policy{cfg: normalized}, nil
}

// WorkflowOverlays returns a defensive copy of the policy's routing overlays.
func (p *Policy) WorkflowOverlays() []WorkflowOverlayConfig {
	if p == nil {
		return nil
	}
	return append([]WorkflowOverlayConfig(nil), p.cfg.WorkflowOverlays...)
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
	cfg.MLEligible = append([]string(nil), p.cfg.MLEligible...)
	cfg.WorkflowOverlays = append([]WorkflowOverlayConfig(nil), p.cfg.WorkflowOverlays...)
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

// Strategy returns the normalized routing strategy.
func (p *Policy) Strategy() string {
	if p == nil {
		return ""
	}
	return p.cfg.Strategy
}

// MLEligible reports whether a provider/model route is flagged ml_eligible.
func (p *Policy) MLEligible(provider, model string) bool {
	if p == nil {
		return false
	}
	if p.cfg.MLEligibleAll {
		return true
	}
	key := provider + "/" + model
	for _, entry := range p.cfg.MLEligible {
		if entry == "*" || entry == model || entry == key {
			return true
		}
	}
	return false
}

// MLConfidenceThreshold returns the policy threshold for accepting advisor picks.
func (p *Policy) MLConfidenceThreshold() float64 {
	if p == nil {
		return DefaultMLConfidenceThreshold
	}
	return p.cfg.MLConfidenceThreshold
}

// FeatureSchemaVersion returns the configured features schema version.
func (p *Policy) FeatureSchemaVersion() uint32 {
	if p == nil || p.cfg.FeatureSchemaVersion == 0 {
		return DefaultFeatureSchemaVersion
	}
	return p.cfg.FeatureSchemaVersion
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
