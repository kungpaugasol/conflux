package routing

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strings"
	"sync"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/fallback"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

// Candidate is one routable provider+model target. Prices are integer
// micro-dollars per million tokens. Open reflects circuit-breaker state.
type Candidate struct {
	Provider                     string `json:"provider"`
	Model                        string `json:"model"`
	ContextWindow                int    `json:"context_window,omitempty"`
	InputMicrosPerMillionTokens  int64  `json:"input_microdollars_per_million_tokens,omitempty"`
	OutputMicrosPerMillionTokens int64  `json:"output_microdollars_per_million_tokens,omitempty"`
	Open                         bool   `json:"open,omitempty"`
	MLEligible                   bool   `json:"ml_eligible,omitempty"`
	BudgetInfeasible             bool   `json:"-"`
}

// Candidates is the candidate set offered to the router.
type Candidates []Candidate

// Fallback is an ordered fallback target.
type Fallback struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
}

// Decision is the deterministic routing result. It is stored in context for
// audit/ledger consumers.
type Decision struct {
	Provider                   string     `json:"provider"`
	Model                      string     `json:"model"`
	Reason                     string     `json:"reason"`
	PolicyVersion              string     `json:"policy_version"`
	Fallbacks                  []Fallback `json:"fallbacks,omitempty"`
	AdvisorUsed                bool       `json:"advisor_used"`
	AdvisorMode                string     `json:"advisor_mode,omitempty"`
	AdvisorRecommendedProvider string     `json:"advisor_recommended_provider,omitempty"`
	AdvisorRecommendedModel    string     `json:"advisor_recommended_model,omitempty"`
	CounterfactualCostMicros   int64      `json:"counterfactual_cost_micros,omitempty"`
	ModelVersion               string     `json:"model_version"`
	FeatureSchemaVersion       uint32     `json:"feature_schema_version"`
	Confidence                 float64    `json:"confidence"`
	FallbackReason             string     `json:"fallback_reason"`
}

// Advisor is the advisory routing surface implemented by the intelligence
// client. Errors must be treated as unavailable and gracefully fall back.
type Advisor interface {
	RecommendRoute(ctx context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error)
}

// Router selects a model deterministically from candidates.
type Router interface {
	Route(ctx context.Context, meta metadata.RequestMeta, candidates Candidates) (Decision, error)
	PolicyVersion() string
}

// PolicySnapshot is the content-addressed policy identity produced when an
// optimization overlay is applied or rolled back.
type PolicySnapshot struct {
	PolicyVersion string `json:"policy_version"`
	SHA256        string `json:"sha256"`
	Body          []byte `json:"-"`
	BaseVersion   string `json:"base_version"`
}

// DeterministicRouter is a pure policy evaluator. Identical inputs always
// produce identical decisions. Policy overlays replace the policy atomically.
type DeterministicRouter struct {
	policyMu      sync.RWMutex
	policy        *Policy
	baseCfg       PolicyConfig
	extraOverlays []WorkflowOverlayConfig
	baseConfigSHA string

	advisorMu   sync.RWMutex
	advisor     Advisor
	advisorMode AdvisorMode
}

// NewRouter builds a deterministic router from a validated policy.
func NewRouter(policy *Policy) (*DeterministicRouter, error) {
	if policy == nil {
		return nil, &NoRouteError{Reason: "nil_policy"}
	}
	base := policy.Config()
	baseSHA, err := policyConfigSHA(base)
	if err != nil {
		return nil, err
	}
	return &DeterministicRouter{
		policy:        policy,
		baseCfg:       base,
		baseConfigSHA: baseSHA,
	}, nil
}

// SetBaseConfigSHA records the content-addressed snapshot hash of the base
// policy file so rollback restores the exact prior identity.
func (r *DeterministicRouter) SetBaseConfigSHA(sha string) {
	if r == nil {
		return
	}
	sha = strings.TrimSpace(sha)
	if sha == "" {
		return
	}
	r.policyMu.Lock()
	r.baseConfigSHA = sha
	r.policyMu.Unlock()
}

func (r *DeterministicRouter) currentPolicy() *Policy {
	if r == nil {
		return nil
	}
	r.policyMu.RLock()
	policy := r.policy
	r.policyMu.RUnlock()
	return policy
}

// CurrentPolicy is an alias for Policy.
func (r *DeterministicRouter) CurrentPolicy() *Policy { return r.currentPolicy() }

// PolicyConfigSHA256 returns the content-addressed snapshot hash of the active
// policy, including any applied workflow overlay.
func (r *DeterministicRouter) PolicyConfigSHA256() string {
	if r == nil {
		return ""
	}
	r.policyMu.RLock()
	defer r.policyMu.RUnlock()
	if len(r.extraOverlays) == 0 {
		return r.baseConfigSHA
	}
	sha, _ := r.snapshotLocked()
	return sha
}

// BasePolicyVersion returns the underlying non-overlay policy version.
func (r *DeterministicRouter) BasePolicyVersion() string {
	if r == nil {
		return ""
	}
	r.policyMu.RLock()
	defer r.policyMu.RUnlock()
	return r.baseCfg.Version
}

func policyConfigSHA(cfg PolicyConfig) (string, error) {
	body, err := json.Marshal(cfg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

func (r *DeterministicRouter) snapshotLocked() (string, []byte) {
	cfg := r.composeCfgLocked()
	body, err := json.Marshal(cfg)
	if err != nil {
		return "", nil
	}
	if len(r.extraOverlays) == 0 {
		return r.baseConfigSHA, body
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), body
}

func (r *DeterministicRouter) composeCfgLocked() PolicyConfig {
	cfg := clonePolicyConfig(r.baseCfg)
	if len(r.extraOverlays) == 0 {
		cfg.Version = r.baseCfg.Version
		return cfg
	}
	cfg.WorkflowOverlays = append(append([]WorkflowOverlayConfig(nil), r.baseCfg.WorkflowOverlays...), r.extraOverlays...)
	seed := clonePolicyConfig(cfg)
	seed.Version = r.baseCfg.Version
	seedBody, _ := json.Marshal(seed)
	sum := sha256.Sum256(seedBody)
	cfg.Version = r.baseCfg.Version + "-wo-" + hex.EncodeToString(sum[:8])
	return cfg
}

func clonePolicyConfig(cfg PolicyConfig) PolicyConfig {
	out := cfg
	out.StaticMap = make(map[string]string, len(cfg.StaticMap))
	for k, v := range cfg.StaticMap {
		out.StaticMap[k] = v
	}
	out.FallbackChain = append([]string(nil), cfg.FallbackChain...)
	out.TenantAllowLists = make(map[string][]string, len(cfg.TenantAllowLists))
	for k, v := range cfg.TenantAllowLists {
		out.TenantAllowLists[k] = append([]string(nil), v...)
	}
	out.ContextWindows = make(map[string]int, len(cfg.ContextWindows))
	for k, v := range cfg.ContextWindows {
		out.ContextWindows[k] = v
	}
	out.MLEligible = append([]string(nil), cfg.MLEligible...)
	out.WorkflowOverlays = append([]WorkflowOverlayConfig(nil), cfg.WorkflowOverlays...)
	return out
}

// ApplyWorkflowOverlay adds or replaces a scoped overlay, producing a new
// deterministic policy_version and content-addressed config body.
func (r *DeterministicRouter) ApplyWorkflowOverlay(overlay WorkflowOverlayConfig) (PolicySnapshot, error) {
	if r == nil {
		return PolicySnapshot{}, &NoRouteError{Reason: "nil_policy"}
	}
	overlay.ID = strings.TrimSpace(overlay.ID)
	overlay.Type = strings.ToLower(strings.TrimSpace(overlay.Type))
	overlay.TenantID = strings.TrimSpace(overlay.TenantID)
	overlay.AgentID = strings.TrimSpace(overlay.AgentID)
	overlay.TaskType = strings.TrimSpace(overlay.TaskType)
	overlay.Model = strings.TrimSpace(overlay.Model)
	if overlay.TenantID == "" {
		return PolicySnapshot{}, fmt.Errorf("routing: overlay tenant_id is required")
	}
	if overlay.ID == "" {
		overlay.ID = overlay.TenantID + ":" + overlay.Type + ":" + overlay.AgentID + ":" + overlay.TaskType
	}
	r.policyMu.Lock()
	defer r.policyMu.Unlock()
	overlays := make([]WorkflowOverlayConfig, 0, len(r.extraOverlays)+1)
	replaced := false
	for _, existing := range r.extraOverlays {
		if existing.ID == overlay.ID {
			overlays = append(overlays, overlay)
			replaced = true
		} else {
			overlays = append(overlays, existing)
		}
	}
	if !replaced {
		overlays = append(overlays, overlay)
	}
	sort.SliceStable(overlays, func(i, j int) bool { return overlays[i].ID < overlays[j].ID })
	previous := r.extraOverlays
	r.extraOverlays = overlays
	cfg := r.composeCfgLocked()
	nextPolicy, err := NewPolicy(cfg)
	if err != nil {
		r.extraOverlays = previous
		return PolicySnapshot{}, err
	}
	r.policy = nextPolicy
	sha, body := r.snapshotLocked()
	return PolicySnapshot{
		PolicyVersion: nextPolicy.Version(),
		SHA256:        sha,
		Body:          body,
		BaseVersion:   r.baseCfg.Version,
	}, nil
}

// RemoveWorkflowOverlay removes an overlay by id. Removing the last overlay
// restores the exact base policy version and snapshot identity.
func (r *DeterministicRouter) RemoveWorkflowOverlay(id string) (PolicySnapshot, error) {
	if r == nil {
		return PolicySnapshot{}, &NoRouteError{Reason: "nil_policy"}
	}
	id = strings.TrimSpace(id)
	r.policyMu.Lock()
	defer r.policyMu.Unlock()
	overlays := make([]WorkflowOverlayConfig, 0, len(r.extraOverlays))
	removed := false
	for _, existing := range r.extraOverlays {
		if existing.ID == id {
			removed = true
			continue
		}
		overlays = append(overlays, existing)
	}
	if !removed {
		sha, body := r.snapshotLocked()
		return PolicySnapshot{PolicyVersion: r.policy.Version(), SHA256: sha, Body: body, BaseVersion: r.baseCfg.Version}, nil
	}
	previous := r.extraOverlays
	r.extraOverlays = overlays
	cfg := r.composeCfgLocked()
	nextPolicy, err := NewPolicy(cfg)
	if err != nil {
		r.extraOverlays = previous
		return PolicySnapshot{}, err
	}
	r.policy = nextPolicy
	sha, body := r.snapshotLocked()
	return PolicySnapshot{
		PolicyVersion: nextPolicy.Version(),
		SHA256:        sha,
		Body:          body,
		BaseVersion:   r.baseCfg.Version,
	}, nil
}

// Holdout reports the deterministic holdout assignment for a workflow id.
// The fraction is expressed in basis points (10000 = 100%).
func Holdout(workflowID string, fractionBps int) bool {
	if fractionBps <= 0 || strings.TrimSpace(workflowID) == "" {
		return false
	}
	if fractionBps >= 10000 {
		return true
	}
	sum := sha256.Sum256([]byte(workflowID))
	bucket := binary.BigEndian.Uint64(sum[:8]) % 10000
	return int(bucket) < fractionBps
}

// LoadRouterFromEnv loads policy from CONFIG_POLICY_PATH and builds a router.
func LoadRouterFromEnv() (*DeterministicRouter, error) {
	policy, err := LoadPolicyFromEnv()
	if err != nil {
		return nil, err
	}
	mode, err := AdvisorModeFromEnv()
	if err != nil {
		return nil, err
	}
	router, err := NewRouter(policy)
	if err != nil {
		return nil, err
	}
	if err := router.SetAdvisorMode(mode); err != nil {
		return nil, err
	}
	return router, nil
}

// PolicyVersion returns the configured policy version.
func (r *DeterministicRouter) PolicyVersion() string {
	policy := r.currentPolicy()
	if policy == nil {
		return ""
	}
	return policy.Version()
}

// Strategy returns the normalized routing strategy.
func (r *DeterministicRouter) Strategy() string {
	policy := r.currentPolicy()
	if policy == nil {
		return ""
	}
	return policy.Strategy()
}

// SetAdvisor attaches the advisory client used by the ml_assisted strategy.
func (r *DeterministicRouter) SetAdvisor(advisor Advisor) {
	if r == nil {
		return
	}
	r.advisorMu.Lock()
	r.advisor = advisor
	r.advisorMu.Unlock()
}

// SetAdvisorMode sets off|shadow|active behavior for advisory calls.
func (r *DeterministicRouter) SetAdvisorMode(mode AdvisorMode) error {
	if r == nil {
		return nil
	}
	parsed, err := ParseAdvisorMode(string(mode))
	if err != nil {
		return err
	}
	r.advisorMu.Lock()
	r.advisorMode = parsed
	r.advisorMu.Unlock()
	return nil
}

// AdvisorMode returns the configured advisor mode (default off).
func (r *DeterministicRouter) AdvisorMode() AdvisorMode {
	if r == nil {
		return AdvisorModeOff
	}
	r.advisorMu.RLock()
	mode := r.advisorMode
	r.advisorMu.RUnlock()
	if mode == "" {
		return AdvisorModeOff
	}
	return mode
}

func (r *DeterministicRouter) getAdvisorMode() AdvisorMode {
	if r == nil {
		return AdvisorModeOff
	}
	r.advisorMu.RLock()
	mode := r.advisorMode
	r.advisorMu.RUnlock()
	if mode == "" {
		return AdvisorModeOff
	}
	return mode
}

func (r *DeterministicRouter) getAdvisor() Advisor {
	if r == nil {
		return nil
	}
	r.advisorMu.RLock()
	advisor := r.advisor
	r.advisorMu.RUnlock()
	return advisor
}

// Policy returns the router's policy.
func (r *DeterministicRouter) Policy() *Policy {
	return r.currentPolicy()
}

// Route evaluates tenant allow-lists, context length, breaker availability,
// and the configured strategy.
func (r *DeterministicRouter) Route(ctx context.Context, meta metadata.RequestMeta, candidates Candidates) (Decision, error) {
	if ctx != nil && ctx.Err() != nil {
		return Decision{}, ctx.Err()
	}
	policy := r.currentPolicy()
	if r == nil || policy == nil {
		return Decision{}, &NoRouteError{Reason: "nil_policy"}
	}
	cfg := policy.cfg
	if len(candidates) == 0 {
		return Decision{}, &NoRouteError{Reason: "no_candidates"}
	}

	sorted := append(Candidates(nil), candidates...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Provider != sorted[j].Provider {
			return sorted[i].Provider < sorted[j].Provider
		}
		return sorted[i].Model < sorted[j].Model
	})

	requiredContext := meta.EstimatedPromptTokens + meta.EstimatedCompletionTokens
	if requiredContext == 0 && meta.MaxTokens > 0 {
		requiredContext = meta.MaxTokens
	}

	eligible := make([]Candidate, 0, len(sorted))
	seen := make(map[string]bool, len(sorted))
	openCount := 0
	filteredReasons := 0
	for _, candidate := range sorted {
		if candidate.Model == "" || candidate.Provider == "" {
			filteredReasons++
			continue
		}
		if seen[candidate.Model] {
			continue
		}
		if candidate.Open {
			openCount++
			filteredReasons++
			continue
		}
		if !tenantAllows(meta, cfg, candidate.Model) {
			filteredReasons++
			continue
		}
		contextWindow := candidate.ContextWindow
		if contextWindow == 0 {
			contextWindow = policy.ContextWindow(candidate.Model)
		}
		if contextWindow > 0 && requiredContext > contextWindow {
			filteredReasons++
			continue
		}
		eligible = append(eligible, candidate)
		seen[candidate.Model] = true
	}
	if len(eligible) == 0 {
		reason := "no_eligible_candidates"
		if openCount > 0 && filteredReasons == openCount {
			reason = "all_breakers_open"
		}
		return Decision{}, &NoRouteError{Reason: reason}
	}

	working := eligible
	budgetFeasible := true
	if cfg.Strategy == StrategyMLAssisted {
		feasible := make([]Candidate, 0, len(eligible))
		for _, candidate := range eligible {
			if !candidate.BudgetInfeasible {
				feasible = append(feasible, candidate)
			}
		}
		if len(feasible) > 0 {
			working = feasible
		} else {
			budgetFeasible = false
		}
	}

	byModel := make(map[string]Candidate, len(working))
	for _, candidate := range working {
		byModel[candidate.Model] = candidate
	}

	if overlay, ok := matchWorkflowOverlay(cfg.WorkflowOverlays, meta); ok {
		var (
			primary Candidate
			reason  = "workflow_overlay"
		)
		if overlay.Model != "" {
			candidate, found := byModel[overlay.Model]
			if !found {
				return Decision{}, &NoRouteError{Reason: "overlay_target_not_eligible"}
			}
			primary = candidate
		} else {
			primary = cheapest(working, meta)
			reason = "workflow_overlay_cheapest"
		}
		decision := buildDecision(cfg, working, primary, reason, meta, false)
		return decision, nil
	}

	strategy := cfg.Strategy
	if strategy == StrategyMLAssisted {
		strategy = cfg.BaseStrategy
	}

	var primary Candidate
	reason := ""
	switch strategy {
	case StrategyStatic:
		target := meta.Model
		if mapped, ok := cfg.StaticMap[meta.Model]; ok {
			target = mapped
			reason = "static_map"
		} else {
			reason = "requested_model"
		}
		if candidate, ok := byModel[target]; ok {
			primary = candidate
		} else {
			reason = "fallback_chain"
			var ok bool
			primary, ok = firstInChain(cfg.FallbackChain, byModel)
			if !ok {
				return Decision{}, &NoRouteError{Reason: "static_target_unavailable"}
			}
		}
	case StrategyFixedFallbackChain:
		var ok bool
		primary, ok = firstInChain(cfg.FallbackChain, byModel)
		if !ok {
			return Decision{}, &NoRouteError{Reason: "fallback_chain_exhausted"}
		}
		reason = "fixed_fallback_chain"
	case StrategyCheapestEligible:
		primary = cheapest(working, meta)
		reason = "cheapest_eligible"
	default:
		return Decision{}, &NoRouteError{Reason: "unknown_strategy"}
	}

	decision := buildDecision(cfg, working, primary, reason, meta, strategy == StrategyCheapestEligible)
	mode := r.getAdvisorMode()
	if cfg.Strategy != StrategyMLAssisted {
		if mode == AdvisorModeShadow {
			decision.AdvisorMode = string(AdvisorModeShadow)
			r.applyShadowRecommendation(ctx, cfg, meta, working, budgetFeasible, &decision)
		}
		return decision, nil
	}
	decision.AdvisorMode = string(mode)
	decision.FeatureSchemaVersion = policy.FeatureSchemaVersion()
	if mode == AdvisorModeOff {
		decision.FallbackReason = "advisor_mode_off"
		return decision, nil
	}

	advisorCandidates := make([]Candidate, 0, len(working))
	if budgetFeasible {
		for _, candidate := range working {
			if policy.MLEligible(candidate.Provider, candidate.Model) || candidate.MLEligible {
				advisorCandidates = append(advisorCandidates, candidate)
			}
		}
	}
	if len(advisorCandidates) == 0 {
		decision.FallbackReason = "no_ml_eligible_candidates"
		return decision, nil
	}
	advisor := r.getAdvisor()
	if advisor == nil {
		decision.FallbackReason = "disabled"
		return decision, nil
	}
	if mode == AdvisorModeShadow {
		r.callAdvisorShadow(ctx, meta, advisorCandidates, &decision)
		return decision, nil
	}

	req := buildRouteRequest(policy, meta, advisorCandidates)
	resp, err := advisor.RecommendRoute(ctx, req)
	if err != nil {
		fallbackReason := fallback.Reason(err)
		if fallbackReason == "" {
			fallbackReason = "unavailable"
		}
		decision.FallbackReason = fallbackReason
		return decision, nil
	}
	if err := intelligencev1.ValidateRouteResponse(req, resp); err != nil {
		decision.FallbackReason = "invalid_response"
		return decision, nil
	}
	top := resp.GetRecommendations()[0]
	recommended := advisorCandidates[int(top.GetCandidateIndex())]
	decision.ModelVersion = modelVersionString(resp.GetModelVersion())
	decision.FeatureSchemaVersion = resp.GetFeatureSchemaVersion()
	decision.Confidence = top.GetConfidence()
	decision.AdvisorRecommendedProvider = recommended.Provider
	decision.AdvisorRecommendedModel = recommended.Model
	decision.CounterfactualCostMicros = routeCost(recommended, meta)
	if decision.Confidence < policy.MLConfidenceThreshold() {
		decision.FallbackReason = "below_threshold"
		return decision, nil
	}
	decision = buildDecision(cfg, working, recommended, "ml_assisted", meta, strategy == StrategyCheapestEligible)
	decision.AdvisorMode = string(mode)
	decision.AdvisorUsed = true
	decision.ModelVersion = modelVersionString(resp.GetModelVersion())
	decision.FeatureSchemaVersion = resp.GetFeatureSchemaVersion()
	decision.Confidence = top.GetConfidence()
	decision.AdvisorRecommendedProvider = recommended.Provider
	decision.AdvisorRecommendedModel = recommended.Model
	decision.CounterfactualCostMicros = routeCost(recommended, meta)
	return decision, nil
}

func matchWorkflowOverlay(overlays []WorkflowOverlayConfig, meta metadata.RequestMeta) (WorkflowOverlayConfig, bool) {
	if strings.TrimSpace(meta.WorkflowID) == "" || len(overlays) == 0 {
		return WorkflowOverlayConfig{}, false
	}
	var best WorkflowOverlayConfig
	found := false
	bestScore := -1
	for _, overlay := range overlays {
		if overlay.Type != "" && overlay.Type != "model_routing" {
			continue
		}
		if overlay.TenantID != meta.TenantID {
			continue
		}
		if overlay.AgentID != "" && overlay.AgentID != meta.AgentID {
			continue
		}
		if overlay.TaskType != "" && overlay.TaskType != meta.TaskID {
			continue
		}
		if Holdout(meta.WorkflowID, overlay.HoldoutFractionBps) {
			continue
		}
		score := 0
		if overlay.AgentID != "" {
			score += 2
		}
		if overlay.TaskType != "" {
			score++
		}
		if !found || score > bestScore || (score == bestScore && overlay.ID < best.ID) {
			best = overlay
			bestScore = score
			found = true
		}
	}
	return best, found
}

func (r *DeterministicRouter) applyShadowRecommendation(
	ctx context.Context,
	cfg PolicyConfig,
	meta metadata.RequestMeta,
	working []Candidate,
	budgetFeasible bool,
	decision *Decision,
) {
	if decision == nil || !budgetFeasible {
		return
	}
	policy := r.currentPolicy()
	if policy == nil {
		return
	}
	advisorCandidates := make([]Candidate, 0, len(working))
	for _, candidate := range working {
		if policy.MLEligible(candidate.Provider, candidate.Model) || candidate.MLEligible {
			advisorCandidates = append(advisorCandidates, candidate)
		}
	}
	if len(advisorCandidates) == 0 {
		advisorCandidates = append(advisorCandidates, working...)
	}
	advisor := r.getAdvisor()
	if advisor == nil || len(advisorCandidates) == 0 {
		return
	}
	req := buildRouteRequest(policy, meta, advisorCandidates)
	resp, err := advisor.RecommendRoute(ctx, req)
	if err != nil {
		fallbackReason := fallback.Reason(err)
		if fallbackReason == "" {
			fallbackReason = "unavailable"
		}
		decision.FallbackReason = fallbackReason
		return
	}
	if err := intelligencev1.ValidateRouteResponse(req, resp); err != nil {
		decision.FallbackReason = "invalid_response"
		return
	}
	top := resp.GetRecommendations()[0]
	recommended := advisorCandidates[int(top.GetCandidateIndex())]
	decision.AdvisorMode = string(AdvisorModeShadow)
	decision.AdvisorUsed = false
	decision.ModelVersion = modelVersionString(resp.GetModelVersion())
	decision.FeatureSchemaVersion = resp.GetFeatureSchemaVersion()
	decision.Confidence = top.GetConfidence()
	decision.AdvisorRecommendedProvider = recommended.Provider
	decision.AdvisorRecommendedModel = recommended.Model
	decision.CounterfactualCostMicros = routeCost(recommended, meta)
	_ = cfg
}

func (r *DeterministicRouter) callAdvisorShadow(
	ctx context.Context,
	meta metadata.RequestMeta,
	advisorCandidates []Candidate,
	decision *Decision,
) {
	advisor := r.getAdvisor()
	policy := r.currentPolicy()
	if advisor == nil || decision == nil || policy == nil {
		return
	}
	req := buildRouteRequest(policy, meta, advisorCandidates)
	resp, err := advisor.RecommendRoute(ctx, req)
	if err != nil {
		fallbackReason := fallback.Reason(err)
		if fallbackReason == "" {
			fallbackReason = "unavailable"
		}
		decision.FallbackReason = fallbackReason
		return
	}
	if err := intelligencev1.ValidateRouteResponse(req, resp); err != nil {
		decision.FallbackReason = "invalid_response"
		return
	}
	top := resp.GetRecommendations()[0]
	recommended := advisorCandidates[int(top.GetCandidateIndex())]
	decision.AdvisorMode = string(AdvisorModeShadow)
	decision.AdvisorUsed = false
	decision.ModelVersion = modelVersionString(resp.GetModelVersion())
	decision.FeatureSchemaVersion = resp.GetFeatureSchemaVersion()
	decision.Confidence = top.GetConfidence()
	decision.AdvisorRecommendedProvider = recommended.Provider
	decision.AdvisorRecommendedModel = recommended.Model
	decision.CounterfactualCostMicros = routeCost(recommended, meta)
}

func buildDecision(cfg PolicyConfig, eligible []Candidate, primary Candidate, reason string, meta metadata.RequestMeta, byCost bool) Decision {
	remaining := make([]Candidate, 0, len(eligible)-1)
	for _, candidate := range eligible {
		if candidate.Model == primary.Model && candidate.Provider == primary.Provider {
			continue
		}
		remaining = append(remaining, candidate)
	}
	ordered := orderFallbacks(cfg, remaining, meta, byCost)
	var fallbacks []Fallback
	for _, candidate := range ordered {
		fallbacks = append(fallbacks, Fallback{Provider: candidate.Provider, Model: candidate.Model})
	}
	return Decision{
		Provider:      primary.Provider,
		Model:         primary.Model,
		Reason:        reason,
		PolicyVersion: cfg.Version,
		Fallbacks:     fallbacks,
	}
}

func buildRouteRequest(policy *Policy, meta metadata.RequestMeta, candidates []Candidate) *intelligencev1.RouteRequest {
	prompt := clampUint32(meta.EstimatedPromptTokens)
	completion := clampUint32(meta.EstimatedCompletionTokens)
	features := &intelligencev1.Features{
		FeatureSchemaVersion:       policy.FeatureSchemaVersion(),
		PromptTokensLowerBound:     prompt,
		PromptTokensUpperBound:     prompt,
		CompletionTokensLowerBound: completion,
		CompletionTokensUpperBound: completion,
		MessageCount:               clampUint32(meta.MessageCount),
		LengthBucket:               lengthBucket(prompt, completion),
		TenantTags:                 append([]string(nil), meta.Tags...),
	}
	protoCandidates := make([]*intelligencev1.Candidate, 0, len(candidates))
	for _, candidate := range candidates {
		contextLimit := candidate.ContextWindow
		if contextLimit == 0 && policy != nil {
			contextLimit = policy.ContextWindow(candidate.Model)
		}
		protoCandidates = append(protoCandidates, &intelligencev1.Candidate{
			Provider:        candidate.Provider,
			Model:           candidate.Model,
			EstCostMicroUsd: routeCost(candidate, meta),
			ContextLimit:    clampUint32(contextLimit),
		})
	}
	return &intelligencev1.RouteRequest{
		Ctx: &commonv1.CorrelationContext{
			RequestId: meta.RequestID,
			TenantId:  meta.TenantID,
		},
		Features:      features,
		Candidates:    protoCandidates,
		PolicyVersion: policy.Version(),
	}
}

func modelVersionString(mv *commonv1.ModelVersion) string {
	if mv == nil {
		return ""
	}
	if mv.GetName() == "" {
		return mv.GetVersion()
	}
	if mv.GetVersion() == "" {
		return mv.GetName()
	}
	return mv.GetName() + "/" + mv.GetVersion()
}

func clampUint32(value int) uint32 {
	if value <= 0 {
		return 0
	}
	if uint64(value) > uint64(math.MaxUint32) {
		return math.MaxUint32
	}
	return uint32(value)
}

func lengthBucket(prompt, completion uint32) intelligencev1.LengthBucket {
	total := uint64(prompt) + uint64(completion)
	switch {
	case total >= 32768:
		return intelligencev1.LengthBucket_LENGTH_BUCKET_EXTENDED
	case total >= 8192:
		return intelligencev1.LengthBucket_LENGTH_BUCKET_LONG
	case total >= 1024:
		return intelligencev1.LengthBucket_LENGTH_BUCKET_MEDIUM
	default:
		return intelligencev1.LengthBucket_LENGTH_BUCKET_SHORT
	}
}

func tenantAllows(meta metadata.RequestMeta, cfg PolicyConfig, model string) bool {
	if len(meta.AllowedModels) > 0 && !listAllows(meta.AllowedModels, model) {
		return false
	}
	if list, ok := cfg.TenantAllowLists[meta.TenantID]; ok && len(list) > 0 && !listAllows(list, model) {
		return false
	}
	return true
}

func listAllows(list []string, model string) bool {
	for _, allowed := range list {
		if allowed == "*" || allowed == model {
			return true
		}
	}
	return false
}

func firstInChain(chain []string, byModel map[string]Candidate) (Candidate, bool) {
	for _, model := range chain {
		if candidate, ok := byModel[model]; ok {
			return candidate, true
		}
	}
	return Candidate{}, false
}

func orderFallbacks(cfg PolicyConfig, remaining []Candidate, meta metadata.RequestMeta, byCost bool) []Candidate {
	if byCost {
		sort.Slice(remaining, func(i, j int) bool {
			ci, cj := routeCost(remaining[i], meta), routeCost(remaining[j], meta)
			if ci != cj {
				return ci < cj
			}
			if remaining[i].Provider != remaining[j].Provider {
				return remaining[i].Provider < remaining[j].Provider
			}
			return remaining[i].Model < remaining[j].Model
		})
		return remaining
	}
	byModel := make(map[string]Candidate, len(remaining))
	for _, candidate := range remaining {
		byModel[candidate.Model] = candidate
	}
	out := make([]Candidate, 0, len(remaining))
	used := make(map[string]bool, len(remaining))
	for _, model := range cfg.FallbackChain {
		if candidate, ok := byModel[model]; ok && !used[model] {
			out = append(out, candidate)
			used[model] = true
		}
	}
	rest := make([]Candidate, 0, len(remaining)-len(out))
	for _, candidate := range remaining {
		if !used[candidate.Model] {
			rest = append(rest, candidate)
		}
	}
	sort.Slice(rest, func(i, j int) bool {
		if rest[i].Provider != rest[j].Provider {
			return rest[i].Provider < rest[j].Provider
		}
		return rest[i].Model < rest[j].Model
	})
	return append(out, rest...)
}

func cheapest(eligible []Candidate, meta metadata.RequestMeta) Candidate {
	best := eligible[0]
	bestCost := routeCost(best, meta)
	for _, candidate := range eligible[1:] {
		cost := routeCost(candidate, meta)
		if cost < bestCost ||
			(cost == bestCost && (candidate.Provider < best.Provider ||
				(candidate.Provider == best.Provider && candidate.Model < best.Model))) {
			best = candidate
			bestCost = cost
		}
	}
	return best
}

func routeCost(c Candidate, meta metadata.RequestMeta) int64 {
	prompt := uint64(maxInt(meta.EstimatedPromptTokens, 0))
	completion := uint64(maxInt(meta.EstimatedCompletionTokens, 0))
	input := mulDivCeilClamped(prompt, uint64(maxInt64(c.InputMicrosPerMillionTokens, 0)))
	output := mulDivCeilClamped(completion, uint64(maxInt64(c.OutputMicrosPerMillionTokens, 0)))
	if input > math.MaxInt64-output {
		return math.MaxInt64
	}
	return int64(input + output)
}

func mulDivCeilClamped(a, b uint64) uint64 {
	if a == 0 || b == 0 {
		return 0
	}
	hi, lo := bits.Mul64(a, b)
	const denom = uint64(1_000_000)
	if hi >= denom {
		return math.MaxUint64
	}
	q, r := bits.Div64(hi, lo, denom)
	if r != 0 {
		if q == math.MaxUint64 {
			return math.MaxUint64
		}
		q++
	}
	return q
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

type decisionSlot struct {
	mu       sync.RWMutex
	decision Decision
	ok       bool
}

type slotKey struct{}
type decisionKey struct{}

// WithDecisionSlot attaches a mutable decision slot to ctx for downstream
// stages and audit hooks to populate and later read.
func WithDecisionSlot(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, slotKey{}, &decisionSlot{})
}

// SetDecision stores a decision in the context slot when present.
func SetDecision(ctx context.Context, decision Decision) bool {
	if ctx == nil {
		return false
	}
	slot, ok := ctx.Value(slotKey{}).(*decisionSlot)
	if !ok || slot == nil {
		return false
	}
	slot.mu.Lock()
	slot.decision = decision
	slot.ok = true
	slot.mu.Unlock()
	return true
}

// WithDecision returns a context carrying decision directly, or updates an
// existing mutable decision slot.
func WithDecision(ctx context.Context, decision Decision) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if SetDecision(ctx, decision) {
		return ctx
	}
	return context.WithValue(ctx, decisionKey{}, decision)
}

// DecisionFromContext retrieves the routed decision if present.
func DecisionFromContext(ctx context.Context) (Decision, bool) {
	if ctx == nil {
		return Decision{}, false
	}
	if slot, ok := ctx.Value(slotKey{}).(*decisionSlot); ok && slot != nil {
		slot.mu.RLock()
		decision := slot.decision
		ok := slot.ok
		slot.mu.RUnlock()
		return decision, ok
	}
	if decision, ok := ctx.Value(decisionKey{}).(Decision); ok {
		return decision, true
	}
	return Decision{}, false
}
