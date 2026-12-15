package routing

import (
	"context"
	"errors"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

type stubAdvisor struct {
	requests []*intelligencev1.RouteRequest
	response func(*intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error)
}

func (s *stubAdvisor) RecommendRoute(_ context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
	s.requests = append(s.requests, req)
	return s.response(req)
}

func mlTestRouter(t *testing.T, threshold float64, eligible []string, advisor Advisor) (*DeterministicRouter, Candidates) {
	t.Helper()
	policy, err := NewPolicy(PolicyConfig{
		Version:               "policy-ml-v1",
		Strategy:              StrategyMLAssisted,
		BaseStrategy:          StrategyCheapestEligible,
		FallbackChain:         []string{"cheap", "big", "fast"},
		MLEligible:            eligible,
		MLConfidenceThreshold: threshold,
		TenantAllowLists:      map[string][]string{"limited": {"cheap", "big"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	router, err := NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	router.SetAdvisor(advisor)
	if err := router.SetAdvisorMode(AdvisorModeActive); err != nil {
		t.Fatal(err)
	}
	return router, Candidates{
		{Provider: "p1", Model: "fast", ContextWindow: 8192, InputMicrosPerMillionTokens: 1_000_000, OutputMicrosPerMillionTokens: 2_000_000},
		{Provider: "p2", Model: "cheap", ContextWindow: 4096, InputMicrosPerMillionTokens: 500_000, OutputMicrosPerMillionTokens: 1_000_000},
		{Provider: "p1", Model: "big", ContextWindow: 128_000, InputMicrosPerMillionTokens: 3_000_000, OutputMicrosPerMillionTokens: 6_000_000},
	}
}

func TestMLAssistedAcceptsConfidentPickFromEligibleSetOnly(t *testing.T) {
	advisor := &stubAdvisor{}
	advisor.response = func(req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
		return &intelligencev1.RouteResponse{
			Recommendations:      []*intelligencev1.Recommendation{{CandidateIndex: 0, Score: 0.9, Confidence: 0.8}},
			ModelVersion:         &commonv1.ModelVersion{Name: "heuristic", Version: "heuristic-v0"},
			FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
			PolicyVersion:        req.GetPolicyVersion(),
		}, nil
	}
	router, candidates := mlTestRouter(t, 0.5, []string{"big"}, advisor)
	meta := metadata.RequestMeta{
		TenantID: "limited", Model: "standard", RequestID: "req-1",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 50,
		AllowedModels: []string{"*"},
	}
	decision, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if !decision.AdvisorUsed || decision.Model != "big" || decision.Reason != "ml_assisted" ||
		decision.FallbackReason != "" || decision.ModelVersion != "heuristic/heuristic-v0" ||
		decision.FeatureSchemaVersion != 1 || decision.PolicyVersion != "policy-ml-v1" ||
		decision.Confidence != 0.8 {
		t.Fatalf("unexpected decision: %+v", decision)
	}
	if len(advisor.requests) != 1 {
		t.Fatalf("advisor calls = %d", len(advisor.requests))
	}
	req := advisor.requests[0]
	if len(req.GetCandidates()) != 1 || req.GetCandidates()[0].GetModel() != "big" {
		t.Fatalf("advisor did not receive ml_eligible eligible set: %+v", req.GetCandidates())
	}
	if req.GetCtx().GetRequestId() != "req-1" || req.GetCtx().GetTenantId() != "limited" {
		t.Fatalf("correlation missing: %+v", req.GetCtx())
	}
}

func TestMLAssistedFallsBackBelowThresholdAndOnError(t *testing.T) {
	meta := metadata.RequestMeta{
		TenantID: "a", Model: "standard",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 50,
		AllowedModels: []string{"*"},
	}
	t.Run("below threshold", func(t *testing.T) {
		advisor := &stubAdvisor{}
		advisor.response = func(req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			return &intelligencev1.RouteResponse{
				Recommendations:      []*intelligencev1.Recommendation{{CandidateIndex: 0, Score: 0.1, Confidence: 0.2}},
				ModelVersion:         &commonv1.ModelVersion{Name: "heuristic", Version: "heuristic-v0"},
				FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
				PolicyVersion:        req.GetPolicyVersion(),
			}, nil
		}
		router, candidates := mlTestRouter(t, 0.5, []string{"*"}, advisor)
		decision, err := router.Route(context.Background(), meta, candidates)
		if err != nil {
			t.Fatal(err)
		}
		if decision.AdvisorUsed || decision.FallbackReason != "below_threshold" || decision.Model != "cheap" ||
			decision.ModelVersion != "heuristic/heuristic-v0" || decision.Confidence != 0.2 ||
			decision.FeatureSchemaVersion != 1 || decision.PolicyVersion != "policy-ml-v1" {
			t.Fatalf("unexpected fallback decision: %+v", decision)
		}
	})
	t.Run("advisor error", func(t *testing.T) {
		advisor := &stubAdvisor{response: func(*intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			return nil, errors.New("boom")
		}}
		router, candidates := mlTestRouter(t, 0.5, []string{"*"}, advisor)
		decision, err := router.Route(context.Background(), meta, candidates)
		if err != nil {
			t.Fatal(err)
		}
		if decision.AdvisorUsed || decision.FallbackReason != "unavailable" || decision.Model != "cheap" {
			t.Fatalf("unexpected error fallback decision: %+v", decision)
		}
	})
	t.Run("no ml eligible", func(t *testing.T) {
		advisor := &stubAdvisor{response: func(*intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			t.Fatal("advisor should not be called")
			return nil, nil
		}}
		router, candidates := mlTestRouter(t, 0.5, nil, advisor)
		decision, err := router.Route(context.Background(), meta, candidates)
		if err != nil {
			t.Fatal(err)
		}
		if decision.AdvisorUsed || decision.FallbackReason != "no_ml_eligible_candidates" || len(advisor.requests) != 0 {
			t.Fatalf("unexpected no-eligible decision: %+v", decision)
		}
	})
}

func TestPolicyParsesFlexibleMLEligible(t *testing.T) {
	for _, raw := range []string{
		`{"version":"v1","strategy":"ml_assisted","ml_eligible":true}`,
		`{"version":"v1","strategy":"ml_assisted","ml_eligible":["*"]}`,
		`{"version":"v1","strategy":"ml_assisted","ml_eligible":{"fast":true}}`,
		`{"version":"v1","strategy":"ml_assisted","ml_eligible":{"all":true,"models":["fast"]}}`,
	} {
		policy, err := ParsePolicy([]byte(raw))
		if err != nil {
			t.Fatalf("parse %s: %v", raw, err)
		}
		if !policy.MLEligible("p1", "fast") {
			t.Fatalf("fast not eligible for %s", raw)
		}
	}
}
