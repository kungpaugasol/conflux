package routing

import (
	"context"
	"os"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

func shadowTestMeta() metadata.RequestMeta {
	return metadata.RequestMeta{
		TenantID: "a", Model: "standard",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 50,
		AllowedModels: []string{"*"},
	}
}

func shadowTestAdvisor(t *testing.T, candidateIndex uint32) *stubAdvisor {
	t.Helper()
	advisor := &stubAdvisor{}
	advisor.response = func(req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
		return &intelligencev1.RouteResponse{
			Recommendations: []*intelligencev1.Recommendation{{
				CandidateIndex: candidateIndex, Score: 0.95, Confidence: 0.91,
			}},
			ModelVersion:         &commonv1.ModelVersion{Name: "ml", Version: "ml-router-v1"},
			FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
			PolicyVersion:        req.GetPolicyVersion(),
		}, nil
	}
	return advisor
}

func TestAdvisorModeDefaultOffDoesNotCallAdvisor(t *testing.T) {
	advisor := shadowTestAdvisor(t, 2)
	router, candidates := mlTestRouter(t, 0.5, []string{"*"}, advisor)
	if err := router.SetAdvisorMode(AdvisorModeOff); err != nil {
		t.Fatal(err)
	}
	decision, err := router.Route(context.Background(), shadowTestMeta(), candidates)
	if err != nil {
		t.Fatal(err)
	}
	if len(advisor.requests) != 0 {
		t.Fatalf("off mode called advisor %d times", len(advisor.requests))
	}
	if decision.AdvisorMode != string(AdvisorModeOff) || decision.AdvisorUsed {
		t.Fatalf("unexpected off decision: %+v", decision)
	}
}

func TestShadowModeCannotChangeServedModel(t *testing.T) {
	advisor := shadowTestAdvisor(t, 0)
	router, candidates := mlTestRouter(t, 0.5, []string{"*"}, advisor)
	if err := router.SetAdvisorMode(AdvisorModeShadow); err != nil {
		t.Fatal(err)
	}
	meta := shadowTestMeta()
	served, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if len(advisor.requests) != 1 {
		t.Fatalf("shadow mode advisor calls = %d, want 1", len(advisor.requests))
	}
	// Deterministic base_strategy is cheapest_eligible => p2/cheap.
	if served.Provider != "p2" || served.Model != "cheap" || served.Reason != "cheapest_eligible" {
		t.Fatalf("shadow mode changed served model: %+v", served)
	}
	if served.AdvisorUsed {
		t.Fatalf("shadow mode must not mark advisor used: %+v", served)
	}
	if served.AdvisorMode != string(AdvisorModeShadow) ||
		served.AdvisorRecommendedProvider != "p1" ||
		served.AdvisorRecommendedModel != "big" ||
		served.Confidence != 0.91 ||
		served.CounterfactualCostMicros <= 0 ||
		served.ModelVersion != "ml/ml-router-v1" {
		t.Fatalf("shadow recommendation not recorded: %+v", served)
	}
}

func TestShadowModeWithNonMLStrategyRecordsCounterfactual(t *testing.T) {
	policy, err := NewPolicy(PolicyConfig{
		Version:       "policy-det-v1",
		Strategy:      StrategyCheapestEligible,
		FallbackChain: []string{"cheap", "big", "fast"},
		MLEligible:    []string{"*"},
	})
	if err != nil {
		t.Fatal(err)
	}
	router, err := NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	advisor := shadowTestAdvisor(t, 1)
	router.SetAdvisor(advisor)
	if err := router.SetAdvisorMode(AdvisorModeShadow); err != nil {
		t.Fatal(err)
	}
	candidates := Candidates{
		{Provider: "p1", Model: "fast", ContextWindow: 8192, InputMicrosPerMillionTokens: 1_000_000, OutputMicrosPerMillionTokens: 2_000_000},
		{Provider: "p2", Model: "cheap", ContextWindow: 4096, InputMicrosPerMillionTokens: 500_000, OutputMicrosPerMillionTokens: 1_000_000},
		{Provider: "p1", Model: "big", ContextWindow: 128_000, InputMicrosPerMillionTokens: 3_000_000, OutputMicrosPerMillionTokens: 6_000_000},
	}
	decision, err := router.Route(context.Background(), shadowTestMeta(), candidates)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Model != "cheap" || decision.Reason != "cheapest_eligible" || decision.AdvisorUsed {
		t.Fatalf("shadow changed deterministic decision: %+v", decision)
	}
	// advisor candidates are sorted by provider/model: p1/big, p1/fast, p2/cheap => index 1 is fast.
	if decision.AdvisorRecommendedModel != "fast" || decision.CounterfactualCostMicros <= 0 {
		t.Fatalf("shadow counterfactual not recorded: %+v", decision)
	}
}

func TestAdvisorModeEnvDefaultsOffAndRejectsInvalid(t *testing.T) {
	old, had := os.LookupEnv(EnvAdvisorMode)
	defer func() {
		if had {
			_ = os.Setenv(EnvAdvisorMode, old)
		} else {
			_ = os.Unsetenv(EnvAdvisorMode)
		}
	}()
	_ = os.Unsetenv(EnvAdvisorMode)
	mode, err := AdvisorModeFromEnv()
	if err != nil || mode != AdvisorModeOff {
		t.Fatalf("default mode = %q, %v; want off", mode, err)
	}
	_ = os.Setenv(EnvAdvisorMode, "shadow")
	mode, err = AdvisorModeFromEnv()
	if err != nil || mode != AdvisorModeShadow {
		t.Fatalf("shadow mode = %q, %v", mode, err)
	}
	_ = os.Setenv(EnvAdvisorMode, "bogus")
	if _, err := AdvisorModeFromEnv(); err == nil {
		t.Fatal("expected invalid ADVISOR_MODE error")
	}
}

func TestAdvisorModeActiveStillSwitchesWhenConfident(t *testing.T) {
	advisor := shadowTestAdvisor(t, 0)
	router, candidates := mlTestRouter(t, 0.5, []string{"*"}, advisor)
	decision, err := router.Route(context.Background(), shadowTestMeta(), candidates)
	if err != nil {
		t.Fatal(err)
	}
	if !decision.AdvisorUsed || decision.Model != "big" || decision.Reason != "ml_assisted" ||
		decision.AdvisorMode != string(AdvisorModeActive) || decision.CounterfactualCostMicros <= 0 {
		t.Fatalf("active mode did not apply advisor: %+v", decision)
	}
}
