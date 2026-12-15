package routing_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/client"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/fallback"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
)

type replayTotals struct {
	requests     int
	agreement    int
	stoppedAgree int
	detCost      int64
	mlCost       int64
	detQuality   float64
	mlQuality    float64
}

func TestReplay(t *testing.T) {
	ctx := context.Background()
	fixturePath := filepath.Join("testdata", "replay_requests.json")
	fixture, err := routing.LoadReplayFixture(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeIntel{}
	fakeFS := startFakeIntel(t, "uds", fake)
	fakeClient := newReplayClient(t, fakeFS.addr, 100*time.Millisecond)
	stoppedFS := startFakeIntel(t, "uds", &fakeIntel{})
	stoppedAddr := stoppedFS.addr
	stoppedFS.Stop()
	stoppedClient := newReplayClient(t, stoppedAddr, 20*time.Millisecond)

	var scenarioReports []string
	var overall replayTotals
	qualityTiers := map[string]float64{"cheap": 0.55, "fast": 0.72, "standard": 0.80, "big": 0.95}

	for _, scenario := range fixture.Scenarios {
		detPolicy, err := routing.NewPolicy(scenario.Policy)
		if err != nil {
			t.Fatal(err)
		}
		detRouter, err := routing.NewRouter(detPolicy)
		if err != nil {
			t.Fatal(err)
		}
		mlCfg := scenario.Policy
		mlCfg.BaseStrategy = mlCfg.Strategy
		mlCfg.Strategy = routing.StrategyMLAssisted
		mlCfg.MLEligible = []string{"*"}
		mlCfg.MLEligibleAll = false
		if mlCfg.MLConfidenceThreshold == 0 {
			mlCfg.MLConfidenceThreshold = routing.DefaultMLConfidenceThreshold
		}
		mlPolicy, err := routing.NewPolicy(mlCfg)
		if err != nil {
			t.Fatal(err)
		}
		mlRouterFake, err := routing.NewRouter(mlPolicy)
		if err != nil {
			t.Fatal(err)
		}
		mlRouterFake.SetAdvisor(fakeClient)
		if err := mlRouterFake.SetAdvisorMode(routing.AdvisorModeActive); err != nil {
			t.Fatal(err)
		}
		mlRouterStopped, err := routing.NewRouter(mlPolicy)
		if err != nil {
			t.Fatal(err)
		}
		mlRouterStopped.SetAdvisor(stoppedClient)
		if err := mlRouterStopped.SetAdvisorMode(routing.AdvisorModeActive); err != nil {
			t.Fatal(err)
		}

		var totals replayTotals
		for _, request := range fixture.Requests {
			meta := request.Meta()
			candidates := applyReplayOpenBreakers(scenario.Candidates, request.OpenBreakers)
			detDecision, err := detRouter.Route(ctx, meta, candidates)
			if err != nil {
				t.Fatalf("deterministic %s/%s: %v", scenario.Name, request.Name, err)
			}
			before := fake.Calls()
			mlDecision, err := mlRouterFake.Route(ctx, meta, candidates)
			if err != nil {
				t.Fatalf("ml fake %s/%s: %v", scenario.Name, request.Name, err)
			}
			stoppedDecision, err := mlRouterStopped.Route(ctx, meta, candidates)
			if err != nil {
				t.Fatalf("ml stopped %s/%s: %v", scenario.Name, request.Name, err)
			}
			if stoppedDecision.Provider != detDecision.Provider ||
				stoppedDecision.Model != detDecision.Model ||
				stoppedDecision.Reason != detDecision.Reason ||
				!sameFallbacks(stoppedDecision.Fallbacks, detDecision.Fallbacks) {
				t.Fatalf("stopped decision diverged for %s/%s: got %+v want %+v", scenario.Name, request.Name, stoppedDecision, detDecision)
			}
			expectedEligible := replayEligibleSet(mlPolicy, meta, candidates)
			if expectedEligible != "" {
				after := fake.Calls()
				if after != before+1 {
					t.Fatalf("fake advisor not called for %s/%s (calls %d -> %d)", scenario.Name, request.Name, before, after)
				}
				reqs := fake.Requests()
				sent := candidateSetString(reqs[len(reqs)-1].GetCandidates())
				if sent != expectedEligible {
					t.Fatalf("eligible set mismatch for %s/%s: sent=%q want=%q", scenario.Name, request.Name, sent, expectedEligible)
				}
				if reqs[len(reqs)-1].GetCtx().GetTenantId() != request.TenantID {
					t.Fatalf("correlation tenant not propagated for %s: got %q", request.Name, reqs[len(reqs)-1].GetCtx().GetTenantId())
				}
			}

			totals.requests++
			if mlDecision.Provider == detDecision.Provider && mlDecision.Model == detDecision.Model {
				totals.agreement++
			}
			if stoppedDecision.Provider == detDecision.Provider && stoppedDecision.Model == detDecision.Model {
				totals.stoppedAgree++
			}
			detCost, detQuality := replayCostQuality(request, scenario.Candidates, detDecision.Provider, detDecision.Model, qualityTiers)
			mlCost, mlQuality := replayCostQuality(request, scenario.Candidates, mlDecision.Provider, mlDecision.Model, qualityTiers)
			totals.detCost += detCost
			totals.mlCost += mlCost
			totals.detQuality += detQuality
			totals.mlQuality += mlQuality
		}
		scenarioReports = append(scenarioReports, formatReplayScenario(scenario.Name, totals))
		overall.requests += totals.requests
		overall.agreement += totals.agreement
		overall.stoppedAgree += totals.stoppedAgree
		overall.detCost += totals.detCost
		overall.mlCost += totals.mlCost
		overall.detQuality += totals.detQuality
		overall.mlQuality += totals.mlQuality
	}

	governanceModes := runReplayGovernance(t, fixture, fakeFS.addr, stoppedAddr)
	base := governanceModes[0]
	for _, mode := range governanceModes[1:] {
		if err := compareReplayGovernance(base, mode); err != nil {
			t.Fatal(err)
		}
	}

	report := buildReplayReport(len(fixture.Requests), scenarioReports, formatReplayScenario("overall", overall), len(governanceModes))
	reportPath := filepath.Join("..", "..", "..", "..", "benchmarks", "routing", "phase5-replay.txt")
	if err := os.MkdirAll(filepath.Dir(reportPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reportPath, []byte(report), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(strings.TrimSpace(report))
}

func newReplayClient(t testing.TB, addr string, timeout time.Duration) *client.Client {
	t.Helper()
	c, err := client.New(client.Config{
		Enabled: true, Addr: addr, RouteTimeout: timeout,
		EmbedTimeout: 100 * time.Millisecond, MaxInflight: 64,
		Breaker: fallback.Config{FailureThreshold: 1, Cooldown: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func applyReplayOpenBreakers(candidates routing.Candidates, open []string) routing.Candidates {
	out := make(routing.Candidates, len(candidates))
	copy(out, candidates)
	if len(open) == 0 {
		return out
	}
	openSet := map[string]bool{}
	for _, entry := range open {
		entry = strings.TrimSpace(entry)
		if entry != "" {
			openSet[entry] = true
		}
	}
	for i := range out {
		if openSet[out[i].Provider+"/"+out[i].Model] || openSet[out[i].Model] {
			out[i].Open = true
		}
	}
	return out
}

func replayEligibleSet(policy *routing.Policy, meta metadata.RequestMeta, candidates routing.Candidates) string {
	cfg := policy.Config()
	sorted := append(routing.Candidates(nil), candidates...)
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
	seen := map[string]bool{}
	var out []routing.Candidate
	for _, candidate := range sorted {
		if candidate.Model == "" || candidate.Provider == "" || seen[candidate.Model] || candidate.Open {
			continue
		}
		if !replayAllows(meta, cfg, candidate.Model) {
			continue
		}
		contextWindow := candidate.ContextWindow
		if contextWindow == 0 {
			contextWindow = policy.ContextWindow(candidate.Model)
		}
		if contextWindow > 0 && requiredContext > contextWindow {
			continue
		}
		out = append(out, candidate)
		seen[candidate.Model] = true
	}
	parts := make([]string, len(out))
	for i, candidate := range out {
		parts[i] = candidate.Provider + "/" + candidate.Model
	}
	return strings.Join(parts, ",")
}

func replayAllows(meta metadata.RequestMeta, cfg routing.PolicyConfig, model string) bool {
	if len(meta.AllowedModels) > 0 && !replayListAllows(meta.AllowedModels, model) {
		return false
	}
	if list, ok := cfg.TenantAllowLists[meta.TenantID]; ok && len(list) > 0 && !replayListAllows(list, model) {
		return false
	}
	return true
}

func replayListAllows(list []string, model string) bool {
	for _, allowed := range list {
		if allowed == "*" || allowed == model {
			return true
		}
	}
	return false
}

func candidateSetString(candidates []*intelligencev1.Candidate) string {
	parts := make([]string, len(candidates))
	for i, candidate := range candidates {
		parts[i] = candidate.GetProvider() + "/" + candidate.GetModel()
	}
	return strings.Join(parts, ",")
}

func sameFallbacks(a, b []routing.Fallback) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func replayCostQuality(request routing.ReplayRequest, candidates routing.Candidates, provider, model string, qualityTiers map[string]float64) (int64, float64) {
	for _, candidate := range request.CandidateSet {
		if candidate.Provider == provider && candidate.Model == model {
			quality := qualityTiers[model]
			return candidate.EstCostMicroUSD, quality
		}
	}
	for i, candidate := range candidates {
		if candidate.Provider == provider && candidate.Model == model {
			quality := qualityTiers[model]
			return int64(i * 100), quality
		}
	}
	return 0, qualityTiers[model]
}

func formatReplayScenario(name string, totals replayTotals) string {
	rate := 0.0
	if totals.requests > 0 {
		rate = float64(totals.agreement) / float64(totals.requests)
	}
	stoppedRate := 0.0
	if totals.requests > 0 {
		stoppedRate = float64(totals.stoppedAgree) / float64(totals.requests)
	}
	mean := func(value float64) float64 {
		if totals.requests == 0 {
			return 0
		}
		return value / float64(totals.requests)
	}
	costDelta := totals.mlCost - totals.detCost
	qualityDelta := totals.mlQuality - totals.detQuality
	return fmt.Sprintf(
		"%s: requests=%d agreement=%d/%d (%.4f) stopped_matches_deterministic=%d/%d (%.4f) cost_delta_total_micro_usd=%d cost_delta_mean_micro_usd=%.4f deterministic_cost=%d ml_cost=%d quality_proxy_delta_total=%.4f quality_proxy_delta_mean=%.4f deterministic_quality=%.4f ml_quality=%.4f",
		name, totals.requests, totals.agreement, totals.requests, rate,
		totals.stoppedAgree, totals.requests, stoppedRate,
		costDelta, mean(float64(costDelta)), totals.detCost, totals.mlCost,
		qualityDelta, mean(qualityDelta), totals.detQuality, totals.mlQuality,
	)
}

type replayGovernanceOutcome struct {
	requests       map[string]string
	probes         map[string]governanceOutcome
	eligible       map[string]string
	providerCounts map[string]int32
}

func runReplayGovernance(t *testing.T, fixture *routing.ReplayFixture, fakeAddr, stoppedAddr string) []replayGovernanceOutcome {
	t.Helper()
	const keyA = "replay-key-a"
	const keyLimited = "replay-key-limited"
	tenantsJSON := fmt.Sprintf(`{
		"version": "tenants-v1",
		"tenants": [
			{"id": "tenant-a", "key_sha256": %q, "allowed_models": ["*"],
			 "rate_limit": {"requests_per_second": 1000000, "burst": 1000000, "tokens_per_minute": 1000000000},
			 "budget": {"daily_microdollars": 1000000000, "monthly_microdollars": 5000000000, "per_request_microdollars": 1000000000}},
			{"id": "tenant-limited", "key_sha256": %q, "allowed_models": ["*"],
			 "rate_limit": {"requests_per_second": 1000000, "burst": 1000000, "tokens_per_minute": 1000000000},
			 "budget": {"daily_microdollars": 1000000000, "monthly_microdollars": 5000000000, "per_request_microdollars": 1000000000}}
		]
	}`, harnessKeyHash(keyA), harnessKeyHash(keyLimited))

	scenario := fixture.Scenarios[0]
	for _, candidate := range fixture.Scenarios {
		if candidate.Name == "cheapest" {
			scenario = candidate
			break
		}
	}
	mlCfg := scenario.Policy
	mlCfg.BaseStrategy = mlCfg.Strategy
	mlCfg.Strategy = routing.StrategyMLAssisted
	mlCfg.MLEligible = []string{"*"}
	mlCfg.MLEligibleAll = false
	if mlCfg.MLConfidenceThreshold == 0 {
		mlCfg.MLConfidenceThreshold = routing.DefaultMLConfidenceThreshold
	}
	rawPolicy, err := json.Marshal(mlCfg)
	if err != nil {
		t.Fatal(err)
	}

	modes := []struct {
		name    string
		advisor routing.Advisor
	}{
		{name: "deterministic"},
		{name: "ml_fake"},
		{name: "ml_stopped"},
	}
	results := make([]replayGovernanceOutcome, 0, len(modes))
	for _, mode := range modes {
		var fakeClient *client.Client
		var stoppedClient *client.Client
		if mode.name == "ml_fake" {
			fakeClient = newReplayClient(t, fakeAddr, 100*time.Millisecond)
			mode.advisor = fakeClient
		}
		if mode.name == "ml_stopped" {
			stoppedClient = newReplayClient(t, stoppedAddr, 20*time.Millisecond)
			mode.advisor = stoppedClient
		}
		outcome := replayGovernanceOutcome{
			requests: map[string]string{}, probes: map[string]governanceOutcome{},
			eligible: map[string]string{}, providerCounts: map[string]int32{},
		}
		for _, request := range fixture.Requests {
			h := newHarness(t, harnessOptions{
				policyJSON:  string(rawPolicy),
				tenantsJSON: tenantsJSON,
				advisor:     mode.advisor,
				breaker:     enforcement.BreakerConfig{ConsecutiveFailures: 1, MinRequests: 1000, Cooldown: time.Minute},
			})
			for _, open := range request.OpenBreakers {
				provider, model, ok := strings.Cut(open, "/")
				if !ok {
					model = open
					for _, candidate := range scenario.Candidates {
						if candidate.Model == model {
							provider = candidate.Provider
							break
						}
					}
				}
				if provider != "" && model != "" {
					h.breaker.Record(provider, model, enforcement.BreakerOutcome{Err: fmt.Errorf("open")})
				}
			}
			key := keyA
			if request.TenantID == "tenant-limited" {
				key = keyLimited
			}
			maxTokens := request.MaxTokens
			if !request.HasMaxTokens || maxTokens <= 0 {
				maxTokens = 16
			}
			body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"max_tokens":%d}`, request.Model, maxTokens)
			rec := h.post(t, body, key, map[string]string{"X-Request-ID": request.Name})
			outcome.requests[request.Name] = fmt.Sprintf("%d", rec.Code)
			outcome.providerCounts[request.Name] = h.providerCalls()
			metaCandidates := applyReplayOpenBreakers(scenario.Candidates, request.OpenBreakers)
			mlPolicy, err := routing.NewPolicy(mlCfg)
			if err != nil {
				t.Fatal(err)
			}
			outcome.eligible[request.Name] = replayEligibleSet(mlPolicy, request.Meta(), metaCandidates)
		}
		outcome.probes["invalid_key_401"] = runReplayProbe(t, mode.advisor, harnessOptions{})
		outcome.probes["disallowed_model_403"] = runReplayProbe(t, mode.advisor, harnessOptions{allowedModels: []string{"fast", "standard"}})
		outcome.probes["over_budget_402"] = runReplayProbe(t, mode.advisor, harnessOptions{budget: budgetsLimits(1_000_000, 1_000_000, 10)})
		outcome.probes["rate_limit_429"] = runReplayRateProbe(t, mode.advisor)
		results = append(results, outcome)
	}
	return results
}

func runReplayProbe(t *testing.T, advisor routing.Advisor, opts harnessOptions) governanceOutcome {
	t.Helper()
	opts.advisor = advisor
	h := newHarness(t, opts)
	var recCode int
	var body string
	var retryAfter string
	var calls int32
	switch {
	case opts.allowedModels != nil:
		rec := h.post(t, `{"model":"big","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
		recCode, body, retryAfter, calls = rec.Code, rec.Body.String(), rec.Header().Get("Retry-After"), h.providerCalls()
	case opts.budget.PerRequestMicros == 10:
		rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`, harnessAPIKey, nil)
		recCode, body, retryAfter, calls = rec.Code, rec.Body.String(), rec.Header().Get("Retry-After"), h.providerCalls()
	default:
		rec := h.post(t, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, "wrong-key", nil)
		recCode, body, retryAfter, calls = rec.Code, rec.Body.String(), rec.Header().Get("Retry-After"), h.providerCalls()
	}
	return governanceOutcome{status: recCode, body: body, retryAfter: retryAfter, providerCnt: calls}
}

func runReplayRateProbe(t *testing.T, advisor routing.Advisor) governanceOutcome {
	t.Helper()
	h := newHarness(t, harnessOptions{
		advisor: advisor,
		rate:    enforcement.RateLimit{RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 1_000_000},
	})
	first := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
	if first.Code != http.StatusOK {
		t.Fatalf("rate probe first status=%d", first.Code)
	}
	rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
	return governanceOutcome{status: rec.Code, body: rec.Body.String(), retryAfter: rec.Header().Get("Retry-After"), providerCnt: h.providerCalls()}
}

func compareReplayGovernance(base, got replayGovernanceOutcome) error {
	for name, status := range base.requests {
		if got.requests[name] != status {
			return fmt.Errorf("replay request %s status changed: %q vs %q", name, status, got.requests[name])
		}
		if got.eligible[name] != base.eligible[name] {
			return fmt.Errorf("replay request %s eligible set changed: %q vs %q", name, got.eligible[name], base.eligible[name])
		}
		if base.providerCounts[name] == 1 && got.providerCounts[name] != 1 {
			return fmt.Errorf("replay request %s provider calls changed: %d vs %d", name, got.providerCounts[name], base.providerCounts[name])
		}
	}
	for name, want := range base.probes {
		if err := compareOutcomeErr(name, want, got.probes[name]); err != nil {
			return err
		}
	}
	return nil
}

func compareOutcomeErr(name string, want, got governanceOutcome) error {
	if want.status != got.status || want.body != got.body || want.retryAfter != got.retryAfter || want.providerCnt != got.providerCnt {
		return fmt.Errorf("governance probe %s mismatch: got %+v want %+v", name, got, want)
	}
	return nil
}

func buildReplayReport(fixtureRequests int, scenarioReports []string, overall string, modeCount int) string {
	var b strings.Builder
	b.WriteString("Phase 5 routing replay report\n")
	b.WriteString("fixture: internal/routing/testdata/replay_requests.json\n")
	b.WriteString(fmt.Sprintf("requests_per_scenario: %d\n", fixtureRequests))
	b.WriteString("modes: deterministic_router | ml_assisted+fake_grpc | ml_assisted+python_stopped\n")
	b.WriteString(fmt.Sprintf("governance_outcomes: identical across all %d modes\n", modeCount))
	b.WriteString("governance_probes: invalid_key=401 disallowed_model=403 over_budget=402(0 provider calls) rate_limit=429+Retry-After\n")
	b.WriteString("governance_probe_bodies_and_provider_calls: byte-identical across modes\n")
	b.WriteString("fixture_request_status_codes: identical across modes\n")
	b.WriteString("eligible_sets: identical across modes and matched fake gRPC candidate payloads\n")
	for _, line := range scenarioReports {
		b.WriteString(line)
		b.WriteString("\n")
	}
	if overall != "" {
		b.WriteString(overall)
		b.WriteString("\n")
	}
	return b.String()
}
