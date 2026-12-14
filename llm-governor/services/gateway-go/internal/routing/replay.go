package routing

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
)

// ReplayRequest is one recorded request in the replay fixture workload.
type ReplayRequest struct {
	Name                      string            `json:"name"`
	TenantID                  string            `json:"tenant_id"`
	Model                     string            `json:"model"`
	MaxTokens                 int               `json:"max_tokens,omitempty"`
	HasMaxTokens              bool              `json:"has_max_tokens,omitempty"`
	MessageCount              int               `json:"message_count,omitempty"`
	Stream                    bool              `json:"stream,omitempty"`
	EstimatedPromptTokens     int               `json:"estimated_prompt_tokens"`
	EstimatedCompletionTokens int               `json:"estimated_completion_tokens"`
	AllowedModels             []string          `json:"allowed_models,omitempty"`
	OpenBreakers              []string          `json:"open_breakers,omitempty"`
	Tags                      []string          `json:"tags,omitempty"`
	Features                  json.RawMessage   `json:"features,omitempty"`
	CandidateSet              []ReplayCandidate `json:"candidate_set,omitempty"`
	DeterministicChoice       *Decision         `json:"deterministic_choice,omitempty"`
}

// ReplayCandidate is one candidate in a recorded request's candidate_set.
type ReplayCandidate struct {
	Provider        string `json:"provider"`
	Model           string `json:"model"`
	EstCostMicroUSD int64  `json:"est_cost_micro_usd"`
	ContextLimit    uint32 `json:"context_limit"`
}

// Meta converts a recorded request into routing metadata.
func (r ReplayRequest) Meta() metadata.RequestMeta {
	return metadata.RequestMeta{
		TenantID:                  r.TenantID,
		Model:                     r.Model,
		MaxTokens:                 r.MaxTokens,
		HasMaxTokens:              r.HasMaxTokens,
		MessageCount:              r.MessageCount,
		Stream:                    r.Stream,
		EstimatedPromptTokens:     r.EstimatedPromptTokens,
		EstimatedCompletionTokens: r.EstimatedCompletionTokens,
		AllowedModels:             append([]string(nil), r.AllowedModels...),
		Tags:                      append([]string(nil), r.Tags...),
	}
}

// ReplayScenario pairs a policy and candidate set with expected decisions for
// the shared recorded request workload.
type ReplayScenario struct {
	Name       string       `json:"name"`
	Policy     PolicyConfig `json:"policy"`
	Candidates Candidates   `json:"candidates"`
	Expected   []Decision   `json:"expected"`
}

// ReplayFixture is a fixed workload plus strategy scenarios.
type ReplayFixture struct {
	Requests  []ReplayRequest  `json:"requests"`
	Scenarios []ReplayScenario `json:"scenarios"`
}

// LoadReplayFixture loads and validates a replay fixture JSON file.
func LoadReplayFixture(path string) (*ReplayFixture, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("routing: read replay fixture: %w", err)
	}
	var fixture ReplayFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		return nil, fmt.Errorf("routing: parse replay fixture: %w", err)
	}
	if len(fixture.Requests) == 0 || len(fixture.Scenarios) == 0 {
		return nil, fmt.Errorf("routing: replay fixture requires requests and scenarios")
	}
	for _, scenario := range fixture.Scenarios {
		if len(scenario.Expected) != len(fixture.Requests) {
			return nil, fmt.Errorf("routing: scenario %q expected %d decisions, got %d", scenario.Name, len(fixture.Requests), len(scenario.Expected))
		}
		if _, err := NewPolicy(scenario.Policy); err != nil {
			return nil, fmt.Errorf("routing: scenario %q: %w", scenario.Name, err)
		}
	}
	return &fixture, nil
}

// Decisions replays the workload for one scenario and returns decisions in
// request order.
func (f *ReplayFixture) Decisions(ctx context.Context, scenarioName string) ([]Decision, error) {
	if f == nil {
		return nil, fmt.Errorf("routing: nil replay fixture")
	}
	for _, scenario := range f.Scenarios {
		if scenario.Name != scenarioName {
			continue
		}
		policy, err := NewPolicy(scenario.Policy)
		if err != nil {
			return nil, err
		}
		router, err := NewRouter(policy)
		if err != nil {
			return nil, err
		}
		decisions := make([]Decision, 0, len(f.Requests))
		for _, request := range f.Requests {
			candidates := applyOpenBreakers(scenario.Candidates, request.OpenBreakers)
			decision, err := router.Route(ctx, request.Meta(), candidates)
			if err != nil {
				return nil, fmt.Errorf("routing: scenario %q request %q: %w", scenarioName, request.Name, err)
			}
			decisions = append(decisions, decision)
		}
		return decisions, nil
	}
	return nil, fmt.Errorf("routing: unknown replay scenario %q", scenarioName)
}

// Verify replays every scenario and compares decisions with expected fixtures.
func (f *ReplayFixture) Verify(ctx context.Context) error {
	if f == nil {
		return fmt.Errorf("routing: nil replay fixture")
	}
	for _, scenario := range f.Scenarios {
		decisions, err := f.Decisions(ctx, scenario.Name)
		if err != nil {
			return err
		}
		for i, got := range decisions {
			want := scenario.Expected[i]
			if !reflect.DeepEqual(got, want) {
				return fmt.Errorf("routing: replay scenario %q request %q mismatch: got %+v want %+v", scenario.Name, f.Requests[i].Name, got, want)
			}
		}
	}
	return nil
}

func applyOpenBreakers(candidates Candidates, open []string) Candidates {
	if len(open) == 0 {
		out := make(Candidates, len(candidates))
		copy(out, candidates)
		return out
	}
	openSet := make(map[string]bool, len(open))
	for _, entry := range open {
		entry = strings.TrimSpace(entry)
		if entry != "" {
			openSet[entry] = true
		}
	}
	out := make(Candidates, 0, len(candidates))
	for _, candidate := range candidates {
		c := candidate
		if openSet[c.Provider+"/"+c.Model] || openSet[c.Model] {
			c.Open = true
		}
		out = append(out, c)
	}
	return out
}
