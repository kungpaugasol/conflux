package routing

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
)

func testPolicy(t *testing.T, strategy string) (*Policy, Candidates) {
	t.Helper()
	policy, err := NewPolicy(PolicyConfig{
		Version:       "policy-test-v1",
		Strategy:      strategy,
		StaticMap:     map[string]string{"standard": "fast"},
		FallbackChain: []string{"cheap", "big", "fast"},
		TenantAllowLists: map[string][]string{
			"limited": {"cheap", "big"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return policy, Candidates{
		{Provider: "p1", Model: "fast", ContextWindow: 8192, InputMicrosPerMillionTokens: 1_000_000, OutputMicrosPerMillionTokens: 2_000_000},
		{Provider: "p2", Model: "cheap", ContextWindow: 4096, InputMicrosPerMillionTokens: 500_000, OutputMicrosPerMillionTokens: 1_000_000},
		{Provider: "p1", Model: "big", ContextWindow: 128_000, InputMicrosPerMillionTokens: 3_000_000, OutputMicrosPerMillionTokens: 6_000_000},
	}
}

func TestRouterDeterminism(t *testing.T) {
	policy, candidates := testPolicy(t, StrategyStatic)
	router, err := NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	meta := metadata.RequestMeta{
		TenantID: "t1", Model: "standard",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 200,
		AllowedModels: []string{"*"},
	}
	first, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if first.Model != "fast" || first.Provider != "p1" || first.Reason != "static_map" || first.PolicyVersion != "policy-test-v1" {
		t.Fatalf("unexpected decision: %+v", first)
	}
	shuffled := Candidates{candidates[2], candidates[0], candidates[1]}
	for i := 0; i < 50; i++ {
		got, err := router.Route(context.Background(), meta, shuffled)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, first) {
			t.Fatalf("non-deterministic decision: got %+v want %+v", got, first)
		}
	}
}

func TestRouterOpenBreakerFallback(t *testing.T) {
	policy, candidates := testPolicy(t, StrategyStatic)
	router, _ := NewRouter(policy)
	candidates[0].Open = true // fast open
	meta := metadata.RequestMeta{
		TenantID: "t1", Model: "standard",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 200,
		AllowedModels: []string{"*"},
	}
	decision, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Model != "cheap" || decision.Provider != "p2" {
		t.Fatalf("expected fallback cheap, got %+v", decision)
	}
	if len(decision.Fallbacks) != 1 || decision.Fallbacks[0].Model != "big" {
		t.Fatalf("unexpected fallbacks: %+v", decision.Fallbacks)
	}
	// All open -> 503 typed error.
	for i := range candidates {
		candidates[i].Open = true
	}
	_, err = router.Route(context.Background(), meta, candidates)
	var noRoute *NoRouteError
	if !errors.As(err, &noRoute) || noRoute.HTTPStatus() != 503 || noRoute.Code() != "no_available_model" {
		t.Fatalf("expected 503 no route error, got %v", err)
	}
}

func TestRouterTenantAllowList(t *testing.T) {
	policy, candidates := testPolicy(t, StrategyStatic)
	router, _ := NewRouter(policy)
	meta := metadata.RequestMeta{
		TenantID: "limited", Model: "fast",
		AllowedModels: []string{"*"},
	}
	decision, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Model != "cheap" {
		t.Fatalf("expected allowed fallback cheap, got %+v", decision)
	}
	// Metadata allow-list also filters candidates.
	meta = metadata.RequestMeta{
		TenantID: "t1", Model: "standard",
		AllowedModels: []string{"big"},
	}
	decision, err = router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Model != "big" {
		t.Fatalf("expected meta allow-list big, got %+v", decision)
	}
}

func TestRouterContextLengthFilter(t *testing.T) {
	policy, candidates := testPolicy(t, StrategyStatic)
	router, _ := NewRouter(policy)
	meta := metadata.RequestMeta{
		TenantID: "t1", Model: "standard",
		EstimatedPromptTokens: 5000, EstimatedCompletionTokens: 4000,
		AllowedModels: []string{"*"},
	}
	decision, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Model != "big" {
		t.Fatalf("expected big for 9000 tokens, got %+v", decision)
	}
}

func TestRouterCheapestEligible(t *testing.T) {
	policy, candidates := testPolicy(t, StrategyCheapestEligible)
	router, _ := NewRouter(policy)
	meta := metadata.RequestMeta{
		TenantID: "t1", Model: "standard",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 200,
		AllowedModels: []string{"*"},
	}
	decision, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Model != "cheap" || decision.Reason != "cheapest_eligible" {
		t.Fatalf("unexpected decision: %+v", decision)
	}
	if len(decision.Fallbacks) != 2 || decision.Fallbacks[0].Model != "fast" || decision.Fallbacks[1].Model != "big" {
		t.Fatalf("unexpected fallbacks: %+v", decision.Fallbacks)
	}
}

func TestRouterFixedFallbackChain(t *testing.T) {
	policy, candidates := testPolicy(t, StrategyFixedFallbackChain)
	router, _ := NewRouter(policy)
	meta := metadata.RequestMeta{
		TenantID: "t1", Model: "anything",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 200,
		AllowedModels: []string{"*"},
	}
	for i := range candidates {
		candidates[i].Open = candidates[i].Model == "cheap"
	}
	decision, err := router.Route(context.Background(), meta, candidates)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Model != "big" || decision.Reason != "fixed_fallback_chain" {
		t.Fatalf("unexpected decision: %+v", decision)
	}
}

func TestDecisionContext(t *testing.T) {
	decision := Decision{Provider: "p", Model: "m", PolicyVersion: "v1"}
	ctx := WithDecisionSlot(context.Background())
	if !SetDecision(ctx, decision) {
		t.Fatal("SetDecision returned false")
	}
	got, ok := DecisionFromContext(ctx)
	if !ok || !reflect.DeepEqual(got, decision) {
		t.Fatalf("got %+v ok=%v", got, ok)
	}
	ctx2 := WithDecision(context.Background(), decision)
	got, ok = DecisionFromContext(ctx2)
	if !ok || !reflect.DeepEqual(got, decision) {
		t.Fatalf("static decision round trip failed")
	}
}

func TestPolicyValidation(t *testing.T) {
	tests := []PolicyConfig{
		{Strategy: StrategyStatic},
		{Version: "v1", Strategy: "unknown"},
		{Version: "v1", Strategy: StrategyFixedFallbackChain},
		{Version: "v1", Strategy: StrategyStatic, StaticMap: map[string]string{"a": ""}},
		{Version: "v1", Strategy: StrategyStatic, ContextWindows: map[string]int{"m": -1}},
	}
	for i, cfg := range tests {
		if _, err := NewPolicy(cfg); err == nil {
			t.Fatalf("case %d expected policy validation error", i)
		}
	}
}

func TestReplayFixture(t *testing.T) {
	fixture, err := LoadReplayFixture("testdata/replay_requests.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.Verify(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Running twice yields identical decisions.
	for _, scenario := range fixture.Scenarios {
		a, err := fixture.Decisions(context.Background(), scenario.Name)
		if err != nil {
			t.Fatal(err)
		}
		b, err := fixture.Decisions(context.Background(), scenario.Name)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("scenario %q replay not deterministic", scenario.Name)
		}
	}
}

func BenchmarkRoute(b *testing.B) {
	policy, candidates := testPolicy(&testing.T{}, StrategyCheapestEligible)
	router, _ := NewRouter(policy)
	meta := metadata.RequestMeta{
		TenantID: "t1", Model: "standard",
		EstimatedPromptTokens: 100, EstimatedCompletionTokens: 200,
		AllowedModels: []string{"*"},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := router.Route(context.Background(), meta, candidates); err != nil {
			b.Fatal(err)
		}
	}
}
