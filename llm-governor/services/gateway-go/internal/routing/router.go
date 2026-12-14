package routing

import (
	"context"
	"math"
	"math/bits"
	"sort"
	"sync"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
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
	Provider      string     `json:"provider"`
	Model         string     `json:"model"`
	Reason        string     `json:"reason"`
	PolicyVersion string     `json:"policy_version"`
	Fallbacks     []Fallback `json:"fallbacks,omitempty"`
}

// Router selects a model deterministically from candidates.
type Router interface {
	Route(ctx context.Context, meta metadata.RequestMeta, candidates Candidates) (Decision, error)
	PolicyVersion() string
}

// DeterministicRouter is a pure policy evaluator. Identical inputs always
// produce identical decisions.
type DeterministicRouter struct {
	policy *Policy
}

// NewRouter builds a deterministic router from a validated policy.
func NewRouter(policy *Policy) (*DeterministicRouter, error) {
	if policy == nil {
		return nil, &NoRouteError{Reason: "nil_policy"}
	}
	return &DeterministicRouter{policy: policy}, nil
}

// LoadRouterFromEnv loads policy from CONFIG_POLICY_PATH and builds a router.
func LoadRouterFromEnv() (*DeterministicRouter, error) {
	policy, err := LoadPolicyFromEnv()
	if err != nil {
		return nil, err
	}
	return NewRouter(policy)
}

// PolicyVersion returns the configured policy version.
func (r *DeterministicRouter) PolicyVersion() string {
	if r == nil || r.policy == nil {
		return ""
	}
	return r.policy.Version()
}

// Policy returns the router's policy.
func (r *DeterministicRouter) Policy() *Policy {
	if r == nil {
		return nil
	}
	return r.policy
}

// Route evaluates tenant allow-lists, context length, breaker availability,
// and the configured strategy. It has no mutable state.
func (r *DeterministicRouter) Route(ctx context.Context, meta metadata.RequestMeta, candidates Candidates) (Decision, error) {
	if ctx != nil && ctx.Err() != nil {
		return Decision{}, ctx.Err()
	}
	if r == nil || r.policy == nil {
		return Decision{}, &NoRouteError{Reason: "nil_policy"}
	}
	cfg := r.policy.cfg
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
	byModel := make(map[string]Candidate, len(sorted))
	openCount := 0
	filteredReasons := 0
	for _, candidate := range sorted {
		if candidate.Model == "" || candidate.Provider == "" {
			filteredReasons++
			continue
		}
		if _, exists := byModel[candidate.Model]; exists {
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
			contextWindow = r.policy.ContextWindow(candidate.Model)
		}
		if contextWindow > 0 && requiredContext > contextWindow {
			filteredReasons++
			continue
		}
		eligible = append(eligible, candidate)
		byModel[candidate.Model] = candidate
	}
	if len(eligible) == 0 {
		reason := "no_eligible_candidates"
		if openCount > 0 && filteredReasons == openCount {
			reason = "all_breakers_open"
		}
		return Decision{}, &NoRouteError{Reason: reason}
	}

	var primary Candidate
	reason := ""
	switch cfg.Strategy {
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
		primary = cheapest(eligible, meta)
		reason = "cheapest_eligible"
	default:
		return Decision{}, &NoRouteError{Reason: "unknown_strategy"}
	}

	remaining := make([]Candidate, 0, len(eligible)-1)
	for _, candidate := range eligible {
		if candidate.Model == primary.Model && candidate.Provider == primary.Provider {
			continue
		}
		remaining = append(remaining, candidate)
	}
	ordered := orderFallbacks(cfg, remaining, meta, cfg.Strategy == StrategyCheapestEligible)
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
	}, nil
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
