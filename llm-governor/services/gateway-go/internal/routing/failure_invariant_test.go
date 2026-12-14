package routing_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/client"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/fallback"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

type pythonState struct {
	name     string
	behavior string
}

var invariantPythonStates = []pythonState{
	{name: "up", behavior: "up"},
	{name: "slow_beyond_deadline", behavior: "slow"},
	{name: "error", behavior: "error"},
	{name: "garbage_response", behavior: "garbage"},
	{name: "stopped", behavior: "stopped"},
}

func newStateClient(t testing.TB, behavior string) *client.Client {
	t.Helper()
	fake := &fakeIntel{}
	switch behavior {
	case "up":
	case "slow":
		fake.SetHandler(slowHandler(200 * time.Millisecond))
	case "error":
		fake.SetHandler(errorHandler(codes.Internal))
	case "garbage":
		fake.SetHandler(func(_ context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			return &intelligencev1.RouteResponse{
				Recommendations: []*intelligencev1.Recommendation{{
					CandidateIndex: 99,
					Score:          1,
					Confidence:     2,
				}},
				FeatureSchemaVersion: 99,
				PolicyVersion:        "wrong-version",
			}, nil
		})
	case "stopped":
	default:
		t.Fatalf("unknown behavior %q", behavior)
	}
	fs := startFakeIntel(t, "uds", fake)
	if behavior == "stopped" {
		fs.Stop()
	}
	c, err := client.New(client.Config{
		Enabled:      true,
		Addr:         fs.addr,
		RouteTimeout: 20 * time.Millisecond,
		EmbedTimeout: 100 * time.Millisecond,
		MaxInflight:  8,
		Breaker:      fallback.Config{FailureThreshold: 3, Cooldown: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

type governanceOutcome struct {
	status      int
	body        string
	retryAfter  string
	providerCnt int32
}

func compareOutcome(t *testing.T, label string, baseline, got governanceOutcome) {
	t.Helper()
	if baseline.status != got.status {
		t.Fatalf("%s status = %d, baseline(INTEL_ENABLED=false) = %d", label, got.status, baseline.status)
	}
	if baseline.body != got.body {
		t.Fatalf("%s body mismatch:\n got: %q\nbase: %q", label, got.body, baseline.body)
	}
	if baseline.retryAfter != got.retryAfter {
		t.Fatalf("%s Retry-After = %q, baseline = %q", label, got.retryAfter, baseline.retryAfter)
	}
	if baseline.providerCnt != got.providerCnt {
		t.Fatalf("%s provider calls = %d, baseline = %d", label, got.providerCnt, baseline.providerCnt)
	}
}

func TestFailurePolicyInvariantsAcrossPythonStates(t *testing.T) {
	for _, state := range invariantPythonStates {
		state := state
		t.Run(state.name, func(t *testing.T) {
			t.Run("invalid_key_401", func(t *testing.T) {
				baseline := newHarness(t, harnessOptions{})
				baseRec := baseline.post(t, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, "wrong-key", nil)
				base := harvest(baseRec, baseline)
				h := newHarness(t, harnessOptions{advisor: newStateClient(t, state.behavior)})
				rec := h.post(t, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, "wrong-key", nil)
				if rec.Code != http.StatusUnauthorized {
					t.Fatalf("status = %d want 401", rec.Code)
				}
				compareOutcome(t, state.name+"/invalid_key", base, harvest(rec, h))
			})
			t.Run("disallowed_model_403", func(t *testing.T) {
				opts := harnessOptions{allowedModels: []string{"fast", "standard"}}
				baseline := newHarness(t, opts)
				baseRec := baseline.post(t, `{"model":"big","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
				base := harvest(baseRec, baseline)
				opts.advisor = newStateClient(t, state.behavior)
				h := newHarness(t, opts)
				rec := h.post(t, `{"model":"big","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
				if rec.Code != http.StatusForbidden {
					t.Fatalf("status = %d want 403", rec.Code)
				}
				compareOutcome(t, state.name+"/disallowed_model", base, harvest(rec, h))
			})
			t.Run("over_budget_402_zero_provider", func(t *testing.T) {
				opts := harnessOptions{budget: budgetsLimits(1_000_000, 1_000_000, 10)}
				baseline := newHarness(t, opts)
				baseRec := baseline.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`, harnessAPIKey, nil)
				base := harvest(baseRec, baseline)
				opts.advisor = newStateClient(t, state.behavior)
				h := newHarness(t, opts)
				rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`, harnessAPIKey, nil)
				if rec.Code != http.StatusPaymentRequired {
					t.Fatalf("status = %d want 402 body=%s", rec.Code, rec.Body.String())
				}
				if got := harvest(rec, h); got.providerCnt != 0 || base.providerCnt != 0 {
					t.Fatalf("provider calls = %d baseline = %d, want 0", got.providerCnt, base.providerCnt)
				}
				compareOutcome(t, state.name+"/over_budget", base, harvest(rec, h))
			})
			t.Run("rate_limited_429_retry_after", func(t *testing.T) {
				opts := harnessOptions{rate: enforcement.RateLimit{RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 1_000_000}}
				baseline := newHarness(t, opts)
				baseFirst := baseline.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
				if baseFirst.Code != http.StatusOK {
					t.Fatalf("baseline first status = %d", baseFirst.Code)
				}
				baseRec := baseline.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
				base := harvest(baseRec, baseline)
				opts.advisor = newStateClient(t, state.behavior)
				h := newHarness(t, opts)
				first := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
				if first.Code != http.StatusOK {
					t.Fatalf("first status = %d body=%s", first.Code, first.Body.String())
				}
				rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
				if rec.Code != http.StatusTooManyRequests {
					t.Fatalf("status = %d want 429 body=%s", rec.Code, rec.Body.String())
				}
				if rec.Header().Get("Retry-After") == "" {
					t.Fatal("missing Retry-After")
				}
				compareOutcome(t, state.name+"/rate_limited", base, harvest(rec, h))
			})
		})
	}
}

func TestAdviceForIneligibleCandidatesIgnored(t *testing.T) {
	t.Run("unauthorized_candidate", func(t *testing.T) {
		fake := &fakeIntel{}
		fs := startFakeIntel(t, "uds", fake)
		advisor := newTestClient(t, fs.addr)
		fake.SetHandler(func(_ context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			for _, candidate := range req.GetCandidates() {
				if candidate.GetModel() == "big" {
					t.Errorf("unauthorized candidate %q was sent to Python", candidate.GetModel())
				}
			}
			return &intelligencev1.RouteResponse{
				Recommendations: []*intelligencev1.Recommendation{{
					CandidateIndex: uint32(len(req.GetCandidates())), Score: 1, Confidence: 0.9,
				}},
				ModelVersion:         modelVersion(),
				FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
				PolicyVersion:        req.GetPolicyVersion(),
			}, nil
		})
		h := newHarness(t, harnessOptions{advisor: advisor, allowedModels: []string{"fast", "cheap", "standard"}})
		rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
		}
		if h.big.execute.Load() != 0 || h.cheap.execute.Load() != 0 || h.fast.execute.Load() != 1 {
			t.Fatalf("calls fast=%d cheap=%d big=%d, want deterministic fast only", h.fast.execute.Load(), h.cheap.execute.Load(), h.big.execute.Load())
		}
		if len(fake.Requests()) != 1 {
			t.Fatalf("python calls = %d", len(fake.Requests()))
		}
		gotModels := map[string]bool{}
		for _, candidate := range fake.Requests()[0].GetCandidates() {
			gotModels[candidate.GetModel()] = true
		}
		if gotModels["big"] || !gotModels["fast"] || !gotModels["cheap"] {
			t.Fatalf("eligible set sent = %v", gotModels)
		}
	})

	t.Run("over_budget_candidate", func(t *testing.T) {
		fake := &fakeIntel{}
		fs := startFakeIntel(t, "uds", fake)
		advisor := newTestClient(t, fs.addr)
		fake.SetHandler(func(_ context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			for _, candidate := range req.GetCandidates() {
				if candidate.GetModel() != "cheap" {
					t.Errorf("over-budget candidate %q was sent to Python", candidate.GetModel())
				}
			}
			return &intelligencev1.RouteResponse{
				Recommendations: []*intelligencev1.Recommendation{{
					CandidateIndex: 0, Score: 1, Confidence: 0.9,
				}},
				ModelVersion:         modelVersion(),
				FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
				PolicyVersion:        req.GetPolicyVersion(),
			}, nil
		})
		h := newHarness(t, harnessOptions{advisor: advisor, budget: budgetsLimits(10_000, 10_000, 10)})
		rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
		}
		if h.cheap.execute.Load() != 1 || h.fast.execute.Load() != 0 || h.big.execute.Load() != 0 {
			t.Fatalf("calls fast=%d cheap=%d big=%d, want cheap only", h.fast.execute.Load(), h.cheap.execute.Load(), h.big.execute.Load())
		}
		if len(fake.Requests()) != 1 || len(fake.Requests()[0].GetCandidates()) != 1 || fake.Requests()[0].GetCandidates()[0].GetModel() != "cheap" {
			t.Fatalf("expected only cheap candidate sent, got %+v", fake.Requests())
		}
	})

	t.Run("open_breaker_candidate", func(t *testing.T) {
		fake := &fakeIntel{}
		fs := startFakeIntel(t, "uds", fake)
		advisor := newTestClient(t, fs.addr)
		fake.SetHandler(func(_ context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			for _, candidate := range req.GetCandidates() {
				if candidate.GetModel() == "fast" {
					t.Errorf("open-breaker candidate %q was sent to Python", candidate.GetModel())
				}
			}
			return &intelligencev1.RouteResponse{
				Recommendations: []*intelligencev1.Recommendation{{
					CandidateIndex: uint32(len(req.GetCandidates())), Score: 1, Confidence: 0.9,
				}},
				ModelVersion:         modelVersion(),
				FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
				PolicyVersion:        req.GetPolicyVersion(),
			}, nil
		})
		h := newHarness(t, harnessOptions{
			advisor: advisor,
			breaker: enforcement.BreakerConfig{ConsecutiveFailures: 1, MinRequests: 1000, Cooldown: time.Minute, HalfOpenMaxProbes: 1},
		})
		h.breaker.Record("p1", "fast", enforcement.BreakerOutcome{Err: errors.New("injected failure")})
		rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
		}
		if h.fast.execute.Load() != 0 || h.cheap.execute.Load() != 1 || h.big.execute.Load() != 0 {
			t.Fatalf("calls fast=%d cheap=%d big=%d, want cheap only", h.fast.execute.Load(), h.cheap.execute.Load(), h.big.execute.Load())
		}
		if len(fake.Requests()) != 1 {
			t.Fatalf("python calls = %d", len(fake.Requests()))
		}
		for _, candidate := range fake.Requests()[0].GetCandidates() {
			if candidate.GetModel() == "fast" {
				t.Fatal("open breaker candidate reached advisor")
			}
		}
	})
}

func TestMaxInflightExcessSkipsPythonImmediately(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	fake := &fakeIntel{}
	fake.SetHandler(func(ctx context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return heuristicRoute(req), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	fs := startFakeIntel(t, "uds", fake)
	advisor, err := client.New(client.Config{
		Enabled: true, Addr: fs.addr, RouteTimeout: 2 * time.Second,
		MaxInflight: 1, Breaker: fallback.Config{FailureThreshold: 5, Cooldown: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = advisor.Close() })
	h := newHarness(t, harnessOptions{advisor: advisor})
	var wg sync.WaitGroup
	wg.Add(1)
	firstStatus := 0
	go func() {
		defer wg.Done()
		rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
		firstStatus = rec.Code
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first advisory call did not reach Python")
	}
	start := time.Now()
	second := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, harnessAPIKey, nil)
	elapsed := time.Since(start)
	if second.Code != http.StatusOK {
		t.Fatalf("second status = %d body=%s", second.Code, second.Body.String())
	}
	if elapsed > 150*time.Millisecond {
		t.Fatalf("excess call queued for %s instead of skipping immediately", elapsed)
	}
	if fake.Calls() != 1 {
		t.Fatalf("Python calls = %d while one call was blocked, want 1", fake.Calls())
	}
	close(release)
	wg.Wait()
	if firstStatus != http.StatusOK {
		t.Fatalf("first status = %d", firstStatus)
	}
}

func newTestClient(t testing.TB, addr string) *client.Client {
	t.Helper()
	c, err := client.New(client.Config{
		Enabled: true, Addr: addr, RouteTimeout: 50 * time.Millisecond,
		EmbedTimeout: 100 * time.Millisecond, MaxInflight: 8,
		Breaker: fallback.Config{FailureThreshold: 5, Cooldown: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func modelVersion() *commonv1.ModelVersion {
	return &commonv1.ModelVersion{Name: "heuristic", Version: "heuristic-v0"}
}

func budgetsLimits(daily, monthly, perRequest int64) budgets.Limits {
	return budgets.Limits{DailyMicros: daily, MonthlyMicros: monthly, PerRequestMicros: perRequest}
}

func harvest(rec *httptest.ResponseRecorder, h *harness) governanceOutcome {
	return governanceOutcome{
		status:      rec.Code,
		body:        rec.Body.String(),
		retryAfter:  rec.Header().Get("Retry-After"),
		providerCnt: h.providerCalls(),
	}
}

var _ = routing.StrategyMLAssisted
