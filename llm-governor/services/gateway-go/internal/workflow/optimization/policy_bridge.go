package optimization

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
)

const (
	EnvPolicyJSON = "WORKFLOW_OPTIMIZATION_POLICY"
	EnvPolicyPath = "WORKFLOW_OPTIMIZATION_POLICY_PATH"
)

const DefaultHoldoutFraction = 0.10

type Policy struct {
	Version               string   `json:"version,omitempty"`
	AutoApply             bool     `json:"auto_apply"`
	AllowedTypes          []string `json:"allowed_types,omitempty"`
	MaxQualityRisk        string   `json:"max_quality_risk,omitempty"`
	MaxAffectedExecutions int      `json:"max_affected_executions,omitempty"`
	HoldoutFraction       float64  `json:"holdout_fraction"`
	KillSwitch            bool     `json:"kill_switch"`
}

func DefaultPolicy() Policy {
	return Policy{
		Version:         "workflow-optimization-default",
		AutoApply:       false,
		MaxQualityRisk:  workflow.QualityRiskHigh,
		HoldoutFraction: DefaultHoldoutFraction,
	}
}

type rawPolicy struct {
	Version               string   `json:"version"`
	AutoApply             *bool    `json:"auto_apply"`
	AllowedTypes          []string `json:"allowed_types"`
	MaxQualityRisk        string   `json:"max_quality_risk"`
	MaxAffectedExecutions *int     `json:"max_affected_executions"`
	HoldoutFraction       *float64 `json:"holdout_fraction"`
	KillSwitch            *bool    `json:"kill_switch"`
}

func ParsePolicy(data []byte) (Policy, error) {
	var raw rawPolicy
	if err := json.Unmarshal(data, &raw); err != nil {
		return Policy{}, fmt.Errorf("workflow optimization policy: %w", err)
	}
	p := DefaultPolicy()
	if strings.TrimSpace(raw.Version) != "" {
		p.Version = strings.TrimSpace(raw.Version)
	}
	if raw.AutoApply != nil {
		p.AutoApply = *raw.AutoApply
	}
	if raw.AllowedTypes != nil {
		p.AllowedTypes = append([]string(nil), raw.AllowedTypes...)
	}
	if strings.TrimSpace(raw.MaxQualityRisk) != "" {
		p.MaxQualityRisk = strings.ToLower(strings.TrimSpace(raw.MaxQualityRisk))
	}
	if raw.MaxAffectedExecutions != nil {
		p.MaxAffectedExecutions = *raw.MaxAffectedExecutions
	}
	if raw.HoldoutFraction != nil {
		p.HoldoutFraction = *raw.HoldoutFraction
	}
	if raw.KillSwitch != nil {
		p.KillSwitch = *raw.KillSwitch
	}
	return p.Normalize()
}

func (p Policy) Normalize() (Policy, error) {
	out := p
	out.Version = strings.TrimSpace(out.Version)
	if out.Version == "" {
		out.Version = DefaultPolicy().Version
	}
	out.MaxQualityRisk = strings.ToLower(strings.TrimSpace(out.MaxQualityRisk))
	if out.MaxQualityRisk == "" {
		out.MaxQualityRisk = workflow.QualityRiskHigh
	}
	if _, ok := riskRank[out.MaxQualityRisk]; !ok {
		return Policy{}, fmt.Errorf("workflow optimization policy: invalid max_quality_risk %q", out.MaxQualityRisk)
	}
	if out.MaxAffectedExecutions < 0 {
		return Policy{}, fmt.Errorf("workflow optimization policy: max_affected_executions must be non-negative")
	}
	if math.IsNaN(out.HoldoutFraction) || math.IsInf(out.HoldoutFraction, 0) ||
		out.HoldoutFraction < 0 || out.HoldoutFraction > 1 {
		return Policy{}, fmt.Errorf("workflow optimization policy: holdout_fraction must be in [0,1]")
	}
	out.AllowedTypes = normalizeTypeList(out.AllowedTypes)
	return out, nil
}

func (p Policy) HoldoutFractionBps() int {
	if p.HoldoutFraction <= 0 {
		return 0
	}
	if p.HoldoutFraction >= 1 {
		return 10000
	}
	return int(math.Round(p.HoldoutFraction * 10000))
}

func (p Policy) TypeAllowed(typ string) bool {
	if len(p.AllowedTypes) == 0 {
		return true
	}
	normalized := normalizeTypeAlias(typ)
	for _, allowed := range p.AllowedTypes {
		if normalizeTypeAlias(allowed) == normalized || allowed == "*" {
			return true
		}
	}
	return false
}

type PolicyRefusal struct {
	Code   string
	Detail string
}

func (e *PolicyRefusal) Error() string {
	if e == nil {
		return ""
	}
	if e.Detail != "" {
		return e.Detail
	}
	return e.Code
}

func (e *PolicyRefusal) Reason() string {
	if e == nil {
		return ""
	}
	return e.Code
}

func (p Policy) Check(rec workflow.Recommendation) error {
	if p.KillSwitch {
		return &PolicyRefusal{Code: "kill_switch", Detail: "workflow optimization kill switch is enabled"}
	}
	typ := NormalizeType(rec.Type, rec.ProposedStrategy, rec.OriginalStrategy)
	if !p.TypeAllowed(typ) {
		return &PolicyRefusal{
			Code:   "type_not_allowed",
			Detail: fmt.Sprintf("recommendation type %q is not allowed by tenant policy", typ),
		}
	}
	risk := strings.ToLower(strings.TrimSpace(rec.QualityRisk))
	if risk == "" {
		risk = workflow.QualityRiskHigh
	}
	allowedRisk := p.MaxQualityRisk
	if allowedRisk == "" {
		allowedRisk = workflow.QualityRiskHigh
	}
	recRank, ok := riskRank[risk]
	if !ok {
		recRank = riskRank[workflow.QualityRiskHigh]
	}
	limitRank := riskRank[allowedRisk]
	if recRank > limitRank {
		return &PolicyRefusal{
			Code:   "quality_risk_exceeded",
			Detail: fmt.Sprintf("quality_risk %q exceeds tenant max_quality_risk %q", risk, allowedRisk),
		}
	}
	if p.MaxAffectedExecutions > 0 {
		affected := AffectedExecutionCount(rec)
		if affected > p.MaxAffectedExecutions {
			return &PolicyRefusal{
				Code:   "affected_executions_exceeded",
				Detail: fmt.Sprintf("affected executions %d exceeds tenant max_affected_executions %d", affected, p.MaxAffectedExecutions),
			}
		}
	}
	return nil
}

var riskRank = map[string]int{
	workflow.QualityRiskLow:    1,
	workflow.QualityRiskMedium: 2,
	workflow.QualityRiskHigh:   3,
}

type PolicyBridge struct {
	mu       sync.RWMutex
	def      Policy
	byTenant map[string]Policy
}

func NewPolicyBridge() *PolicyBridge {
	b := &PolicyBridge{def: DefaultPolicy(), byTenant: make(map[string]Policy)}
	if data := loadPolicyEnv(); len(data) > 0 {
		if def, tenants, err := ParsePolicyDocument(data); err == nil {
			if def != nil {
				_ = b.SetDefault(*def)
			}
			for tenant, policy := range tenants {
				_ = b.SetPolicy(tenant, policy)
			}
		}
	}
	return b
}

func loadPolicyEnv() []byte {
	if raw := strings.TrimSpace(os.Getenv(EnvPolicyJSON)); raw != "" {
		return []byte(raw)
	}
	path := strings.TrimSpace(os.Getenv(EnvPolicyPath))
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	return data
}

func ParsePolicyDocument(data []byte) (*Policy, map[string]Policy, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, nil, fmt.Errorf("workflow optimization policy document: %w", err)
	}
	for _, key := range []string{"auto_apply", "allowed_types", "max_quality_risk", "max_affected_executions", "holdout_fraction", "kill_switch", "version"} {
		if _, ok := raw[key]; ok {
			p, err := ParsePolicy(data)
			if err != nil {
				return nil, nil, err
			}
			return &p, nil, nil
		}
	}
	var def *Policy
	tenants := make(map[string]Policy)
	if defRaw, ok := raw["default"]; ok {
		p, err := ParsePolicy(defRaw)
		if err != nil {
			return nil, nil, err
		}
		def = &p
	}
	if tenantsRaw, ok := raw["tenants"]; ok {
		var entries map[string]json.RawMessage
		if err := json.Unmarshal(tenantsRaw, &entries); err != nil {
			return nil, nil, fmt.Errorf("workflow optimization policy tenants: %w", err)
		}
		for tenant, body := range entries {
			p, err := ParsePolicy(body)
			if err != nil {
				return nil, nil, err
			}
			tenants[strings.TrimSpace(tenant)] = p
		}
		return def, tenants, nil
	}
	for tenant, body := range raw {
		if tenant == "default" {
			continue
		}
		p, err := ParsePolicy(body)
		if err != nil {
			return nil, nil, err
		}
		tenants[strings.TrimSpace(tenant)] = p
	}
	return def, tenants, nil
}

func (b *PolicyBridge) SetDefault(p Policy) error {
	normalized, err := p.Normalize()
	if err != nil {
		return err
	}
	if b == nil {
		return nil
	}
	b.mu.Lock()
	b.def = normalized
	b.mu.Unlock()
	return nil
}

func (b *PolicyBridge) SetPolicy(tenantID string, p Policy) error {
	normalized, err := p.Normalize()
	if err != nil {
		return err
	}
	if b == nil {
		return nil
	}
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return fmt.Errorf("workflow optimization policy: tenant is required")
	}
	b.mu.Lock()
	if b.byTenant == nil {
		b.byTenant = make(map[string]Policy)
	}
	b.byTenant[tenantID] = normalized
	b.mu.Unlock()
	return nil
}

func (b *PolicyBridge) PolicyFor(tenantID string) Policy {
	if b == nil {
		return DefaultPolicy()
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if p, ok := b.byTenant[strings.TrimSpace(tenantID)]; ok {
		return p
	}
	return b.def
}

func (b *PolicyBridge) Check(tenantID string, rec workflow.Recommendation) error {
	return b.PolicyFor(tenantID).Check(rec)
}
