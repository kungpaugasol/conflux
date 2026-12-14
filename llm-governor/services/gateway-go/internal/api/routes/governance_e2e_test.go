package routes

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
)

const testAPIKey = "test-secret-key-123"

func keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

func testPricingJSON() string {
	return `{
		"version": "pricing-v1",
		"models": {
			"fast": {"provider": "p1", "input_microdollars_per_million_tokens": 1000000, "output_microdollars_per_million_tokens": 2000000},
			"cheap": {"provider": "p2", "input_microdollars_per_million_tokens": 100000, "output_microdollars_per_million_tokens": 200000},
			"big": {"provider": "p1", "input_microdollars_per_million_tokens": 2000000, "output_microdollars_per_million_tokens": 4000000}
		}
	}`
}

func testPolicyJSON() string {
	return `{
		"version": "policy-v1",
		"strategy": "static",
		"static_map": {"standard": "fast"},
		"fallback_chain": ["cheap", "big", "fast"],
		"context_windows": {"fast": 100000, "cheap": 100000, "big": 100000}
	}`
}

func testTenantJSON(allowed []string, rate enforcement.RateLimit, budget budgets.Limits) string {
	models, _ := json.Marshal(allowed)
	return fmt.Sprintf(`{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-a",
			"key_sha256": %q,
			"allowed_models": %s,
			"rate_limit": {"requests_per_second": %v, "burst": %d, "tokens_per_minute": %d},
			"budget": {"daily_microdollars": %d, "monthly_microdollars": %d, "per_request_microdollars": %d}
		}]
	}`, keyHash(testAPIKey), string(models), rate.RequestsPerSecond, rate.Burst, rate.TokensPerMinute,
		budget.DailyMicros, budget.MonthlyMicros, budget.PerRequestMicros)
}

type countingProvider struct {
	inner   interfaces.Provider
	execute atomic.Int32
	stream  atomic.Int32
	name    string
}

func (p *countingProvider) Name() string {
	if p.name != "" {
		return p.name
	}
	return p.inner.Name()
}

func (p *countingProvider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	p.execute.Add(1)
	return p.inner.Execute(ctx, req)
}

func (p *countingProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	p.stream.Add(1)
	return p.inner.Stream(ctx, req)
}

type panicProvider struct {
	calls atomic.Int32
}

func (p *panicProvider) Name() string { return "p1" }
func (p *panicProvider) Execute(context.Context, *interfaces.Request) (*interfaces.Response, error) {
	p.calls.Add(1)
	panic("provider panic")
}
func (p *panicProvider) Stream(context.Context, *interfaces.Request) (interfaces.StreamReader, error) {
	p.calls.Add(1)
	panic("provider stream panic")
}

type failingBudgetStore struct{ err error }

func (f failingBudgetStore) Reserve(string, int64) (budgets.ReservationID, error) {
	return "", f.err
}
func (f failingBudgetStore) Settle(budgets.ReservationID, int64) error { return nil }
func (f failingBudgetStore) Release(budgets.ReservationID) error       { return nil }

type harnessConfig struct {
	providers     map[string]interfaces.Provider
	allowedModels []string
	rate          enforcement.RateLimit
	budget        budgets.Limits
	breaker       enforcement.BreakerConfig
	budgetStore   budgets.BudgetStore
	sink          pipeline.DecisionSink
	logger        *slog.Logger
	maxBodyBytes  int64
}

type govHarness struct {
	handler http.Handler
	budget  *budgets.MemoryStore
	breaker *enforcement.MemoryBreaker
	pricing *pricing.Table
}

func defaultRate() enforcement.RateLimit {
	return enforcement.RateLimit{RequestsPerSecond: 1_000_000, Burst: 1_000_000, TokensPerMinute: 1_000_000_000}
}

func defaultBudget() budgets.Limits {
	return budgets.Limits{DailyMicros: 1_000_000_000, MonthlyMicros: 5_000_000_000, PerRequestMicros: 1_000_000_000}
}

func newGovHarness(t testing.TB, cfg harnessConfig) *govHarness {
	t.Helper()
	if cfg.rate.RequestsPerSecond == 0 && cfg.rate.Burst == 0 && cfg.rate.TokensPerMinute == 0 {
		cfg.rate = defaultRate()
	}
	if cfg.budget == (budgets.Limits{}) {
		cfg.budget = defaultBudget()
	}
	if cfg.allowedModels == nil {
		cfg.allowedModels = []string{"*"}
	}
	if cfg.breaker == (enforcement.BreakerConfig{}) {
		cfg.breaker = enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000}
	}
	if cfg.maxBodyBytes == 0 {
		cfg.maxBodyBytes = 1 << 20
	}
	tenantStore, err := authorization.Parse([]byte(testTenantJSON(cfg.allowedModels, cfg.rate, cfg.budget)), authorization.WithLogger(cfg.logger))
	if err != nil {
		t.Fatal(err)
	}
	priceTable, err := pricing.Parse([]byte(testPricingJSON()))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(testPolicyJSON()))
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	store, err := budgets.NewMemoryStore(map[string]budgets.Limits{"tenant-a": cfg.budget})
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := enforcement.NewMemoryRateLimiter(map[string]enforcement.RateLimit{"tenant-a": cfg.rate})
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(cfg.breaker)
	if err != nil {
		t.Fatal(err)
	}
	budgetStore := budgets.BudgetStore(store)
	if cfg.budgetStore != nil {
		budgetStore = cfg.budgetStore
	}
	sink := cfg.sink
	if sink == nil {
		sink = pipeline.SinkFunc(func(pipeline.PolicyDecision) {})
	}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants:     tenantStore,
		RateLimiter: limiter,
		Budgets:     budgetStore,
		Estimator:   tokens.NewEstimator(tokens.EstimatorConfig{}),
		Pricing:     priceTable,
		Router:      router,
		Breaker:     breaker,
		Sink:        sink,
		Logger:      cfg.logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := registry.New(cfg.providers, map[string]string{"fast": "p1", "cheap": "p2", "big": "p1"})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New(engine.Options{
		Resolver:         reg,
		RequestTimeout:   2 * time.Second,
		MaxInflight:      64,
		QueueWaitTimeout: time.Second,
		Governance:       pipe,
		Logger:           cfg.logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := New(Options{
		Logger:       cfg.logger,
		MaxBodyBytes: cfg.maxBodyBytes,
		Registry:     reg,
		Engine:       eng,
		Governance:   pipe,
	})
	return &govHarness{handler: handler, budget: store, breaker: breaker, pricing: priceTable}
}

func defaultProviders(fast, cheap, big interfaces.Provider) map[string]interfaces.Provider {
	if fast == nil {
		fast = &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "fast response"})}
	}
	if cheap == nil {
		cheap = &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "cheap response"})}
	}
	if big == nil {
		big = &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "big response"})}
	}
	return map[string]interfaces.Provider{"p1": fast, "p2": cheap}
}

func chatRequest(t *testing.T, handler http.Handler, body, apiKey string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func errorCode(t *testing.T, body []byte) (string, string) {
	t.Helper()
	var env struct {
		Error struct {
			Code string `json:"code"`
			Type string `json:"type"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("invalid error body: %v: %s", err, string(body))
	}
	return env.Error.Code, env.Error.Type
}

func assertNoLeak(t *testing.T, store *budgets.MemoryStore, tenant string) {
	t.Helper()
	if count, amount := store.Outstanding(tenant); count != 0 || amount != 0 {
		t.Fatalf("budget reservation leaked: count=%d amount=%d", count, amount)
	}
}

func TestGovernanceAuthAndAuthorizationMatrix(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "ok"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "ok"})}
	h := newGovHarness(t, harnessConfig{
		providers:     defaultProviders(fast, cheap, nil),
		allowedModels: []string{"fast", "standard"},
	})
	tests := []struct {
		name       string
		apiKey     string
		body       string
		wantStatus int
		wantCode   string
	}{
		{name: "missing auth", body: `{"model":"fast","messages":[{"role":"user","content":"hi"}]}`, wantStatus: http.StatusUnauthorized, wantCode: "invalid_api_key"},
		{name: "invalid key", apiKey: "wrong-key", body: `{"model":"fast","messages":[{"role":"user","content":"hi"}]}`, wantStatus: http.StatusUnauthorized, wantCode: "invalid_api_key"},
		{name: "disallowed model", apiKey: testAPIKey, body: `{"model":"big","messages":[{"role":"user","content":"hi"}]}`, wantStatus: http.StatusForbidden, wantCode: "model_not_allowed"},
		{name: "valid request", apiKey: testAPIKey, body: `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, wantStatus: http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := chatRequest(t, h.handler, tt.body, tt.apiKey, nil)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status=%d want=%d body=%s", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.wantCode != "" {
				code, _ := errorCode(t, rec.Body.Bytes())
				if code != tt.wantCode {
					t.Fatalf("code=%q want=%q", code, tt.wantCode)
				}
			}
			assertNoLeak(t, h.budget, "tenant-a")
		})
	}
	if fast.execute.Load() != 1 {
		t.Fatalf("provider calls = %d, want 1", fast.execute.Load())
	}
}

func TestGovernanceOverBudgetZeroProviderCalls(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "ok"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "ok"})}
	h := newGovHarness(t, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		budget:    budgets.Limits{DailyMicros: 1_000_000, MonthlyMicros: 1_000_000, PerRequestMicros: 10},
	})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`, testAPIKey, nil)
	if rec.Code != http.StatusPaymentRequired {
		t.Fatalf("status=%d want=402 body=%s", rec.Code, rec.Body.String())
	}
	code, errType := errorCode(t, rec.Body.Bytes())
	if code != "budget_exceeded" || errType != "insufficient_quota" {
		t.Fatalf("code=%q type=%q", code, errType)
	}
	if fast.execute.Load() != 0 || fast.stream.Load() != 0 || cheap.execute.Load() != 0 {
		t.Fatalf("provider was called on over-budget request: fast=%d cheap=%d", fast.execute.Load(), cheap.execute.Load())
	}
	assertNoLeak(t, h.budget, "tenant-a")
}

func TestGovernanceMaxCostHeaderRejects(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2"})}
	h := newGovHarness(t, harnessConfig{providers: defaultProviders(fast, cheap, nil)})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`, testAPIKey, map[string]string{"X-Governor-Max-Cost": "1"})
	if rec.Code != http.StatusPaymentRequired {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fast.execute.Load() != 0 {
		t.Fatal("provider called despite max cost rejection")
	}
	assertNoLeak(t, h.budget, "tenant-a")
}

func TestGovernanceRateLimited429RetryAfter(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "ok"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "ok"})}
	h := newGovHarness(t, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		rate:      enforcement.RateLimit{RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 1_000_000},
	})
	body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
	if rec := chatRequest(t, h.handler, body, testAPIKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("first request status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec := chatRequest(t, h.handler, body, testAPIKey, nil)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status=%d want=429 body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("missing Retry-After header")
	}
	code, _ := errorCode(t, rec.Body.Bytes())
	if code != "rate_limit_exceeded" {
		t.Fatalf("code=%q", code)
	}
	if fast.execute.Load() != 1 {
		t.Fatalf("provider calls=%d want=1", fast.execute.Load())
	}
	assertNoLeak(t, h.budget, "tenant-a")
}

func TestGovernanceFailClosedStoreError(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2"})}
	h := newGovHarness(t, harnessConfig{
		providers:   defaultProviders(fast, cheap, nil),
		budgetStore: failingBudgetStore{err: errors.New("injected store outage")},
	})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, testAPIKey, nil)
	if rec.Code == http.StatusOK {
		t.Fatalf("fail-closed request unexpectedly succeeded: %s", rec.Body.String())
	}
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d want=500 body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "injected store outage") {
		t.Fatal("internal store error leaked to client")
	}
	if fast.execute.Load() != 0 || fast.stream.Load() != 0 {
		t.Fatalf("provider called despite store error: %d", fast.execute.Load())
	}
}

func TestGovernanceBreakerOpensAndShiftsTraffic(t *testing.T) {
	failErr := 0
	failingFast := mock.New(mock.Config{
		Name: "p1", ErrorAfterChunks: &failErr,
		ErrorKind: interfaces.ErrorUpstream5xx, ErrorStatus: 500,
	})
	fast := &countingProvider{inner: failingFast}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "fallback ok"})}
	var decisions []pipeline.PolicyDecision
	h := newGovHarness(t, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		breaker:   enforcement.BreakerConfig{ConsecutiveFailures: 2, MinRequests: 100, Cooldown: time.Minute, HalfOpenMaxProbes: 1},
		sink:      pipeline.SinkFunc(func(d pipeline.PolicyDecision) { decisions = append(decisions, d) }),
	})
	body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
	for i := 0; i < 3; i++ {
		rec := chatRequest(t, h.handler, body, testAPIKey, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
		assertNoLeak(t, h.budget, "tenant-a")
	}
	if fast.execute.Load() != 2 {
		t.Fatalf("primary calls=%d want=2 (breaker should open and skip)", fast.execute.Load())
	}
	if cheap.execute.Load() != 3 {
		t.Fatalf("fallback calls=%d want=3", cheap.execute.Load())
	}
	if h.breaker.State("p1", "fast") != enforcement.BreakerOpen {
		t.Fatalf("breaker state=%s want=open", h.breaker.State("p1", "fast"))
	}
	foundRetryReserve := false
	for _, d := range decisions {
		if d.Stage == "reserve_budget" && d.Reason == "retry_reserved" && d.Model == "cheap" {
			if d.ReservedMicros <= 0 || d.ReservedMicros != d.EstimatedCostMicros {
				t.Fatalf("fallback reservation did not use fallback cost bound: %+v", d)
			}
			foundRetryReserve = true
		}
	}
	if !foundRetryReserve {
		t.Fatal("missing retry_reserved policy decision with fallback model cost bound")
	}
}

func TestGovernanceRetryMaxOnceBeforeFirstByte(t *testing.T) {
	failErr := 0
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", ErrorAfterChunks: &failErr, ErrorKind: interfaces.ErrorUpstream5xx, ErrorStatus: 500})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", ErrorAfterChunks: &failErr, ErrorKind: interfaces.ErrorUpstream5xx, ErrorStatus: 500})}
	big := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "should not be called"})}
	var bigCounter *countingProvider
	// big shares provider p1 with fast, so use a dispatcher by model instead.
	dispatcher := &modelDispatchProvider{
		fast: fast, cheap: cheap, big: big,
	}
	bigCounter = big
	h := newGovHarness(t, harnessConfig{
		providers: map[string]interfaces.Provider{"p1": dispatcher, "p2": dispatcher},
		breaker:   enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000},
	})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, testAPIKey, nil)
	if rec.Code == http.StatusOK {
		t.Fatalf("expected failure response, got %s", rec.Body.String())
	}
	if fast.execute.Load() != 1 || cheap.execute.Load() != 1 {
		t.Fatalf("calls fast=%d cheap=%d want 1/1", fast.execute.Load(), cheap.execute.Load())
	}
	if bigCounter.execute.Load() != 0 {
		t.Fatalf("third fallback called %d times; max one retry allowed", bigCounter.execute.Load())
	}
	assertNoLeak(t, h.budget, "tenant-a")
}

type modelDispatchProvider struct {
	fast, cheap, big interfaces.Provider
}

func (d *modelDispatchProvider) Name() string { return "p1" }
func (d *modelDispatchProvider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	switch req.Model {
	case "fast":
		return d.fast.Execute(ctx, req)
	case "cheap":
		return d.cheap.Execute(ctx, req)
	case "big":
		return d.big.Execute(ctx, req)
	default:
		return nil, fmt.Errorf("unknown model %s", req.Model)
	}
}
func (d *modelDispatchProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	switch req.Model {
	case "fast":
		return d.fast.Stream(ctx, req)
	case "cheap":
		return d.cheap.Stream(ctx, req)
	case "big":
		return d.big.Stream(ctx, req)
	default:
		return nil, fmt.Errorf("unknown model %s", req.Model)
	}
}

func TestGovernanceStreamRetryBeforeFirstByte(t *testing.T) {
	failErr := 0
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", ErrorAfterChunks: &failErr, ErrorKind: interfaces.ErrorUpstream5xx, ErrorStatus: 500})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "fallback stream", ChunkCount: 1})}
	h := newGovHarness(t, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		breaker:   enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000},
	})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":16}`, testAPIKey, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "fallback stream") || !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("stream did not fall back cleanly: %q", body)
	}
	if fast.stream.Load() != 1 || cheap.stream.Load() != 1 {
		t.Fatalf("stream calls fast=%d cheap=%d", fast.stream.Load(), cheap.stream.Load())
	}
	assertNoLeak(t, h.budget, "tenant-a")
}

func TestGovernanceNoRetryAfterStreamCommit(t *testing.T) {
	errAfter := 1
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "primary stream", ChunkCount: 3, ErrorAfterChunks: &errAfter, ErrorKind: interfaces.ErrorUpstream5xx, ErrorStatus: 500})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "should not stream"})}
	var settleRecord pipeline.PolicyDecision
	h := newGovHarness(t, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		breaker:   enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000},
		sink: pipeline.SinkFunc(func(d pipeline.PolicyDecision) {
			if d.Stage == "settle" {
				settleRecord = d
			}
		}),
	})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":16}`, testAPIKey, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if cheap.stream.Load() != 0 {
		t.Fatalf("fallback stream called after commit: %d", cheap.stream.Load())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "prima") || !strings.Contains(body, "error") {
		t.Fatalf("expected committed partial stream error, body=%q", body)
	}
	assertNoLeak(t, h.budget, "tenant-a")
	if settleRecord.Stage != "settle" || settleRecord.ActualCostMicros <= 0 || settleRecord.ActualCostMicros != settleRecord.ReservedMicros {
		t.Fatalf("partial stream should settle reserved amount when usage unknown: %+v", settleRecord)
	}
}

func TestGovernancePanicReleasesReservation(t *testing.T) {
	panicker := &panicProvider{}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2"})}
	h := newGovHarness(t, harnessConfig{providers: map[string]interfaces.Provider{"p1": panicker, "p2": cheap}})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, testAPIKey, nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d want=500 body=%s", rec.Code, rec.Body.String())
	}
	if panicker.calls.Load() != 1 {
		t.Fatalf("panicker calls=%d", panicker.calls.Load())
	}
	assertNoLeak(t, h.budget, "tenant-a")
	snap, err := h.budget.Snapshot("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if snap.DailySpent != 0 {
		t.Fatalf("panic path charged spend: %+v", snap)
	}
}

func TestGovernanceClientCancelSettlesNoLeak(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: strings.Repeat("chunk", 30), ChunkCount: 30, ChunkDelay: 5 * time.Millisecond})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2"})}
	h := newGovHarness(t, harnessConfig{providers: defaultProviders(fast, cheap, nil)})
	gateway := httptest.NewServer(h.handler)
	defer gateway.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":16}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read first event: %v", err)
	}
	if !strings.Contains(line, "chunk") {
		t.Fatalf("unexpected first line: %q", line)
	}
	cancel()
	_ = resp.Body.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		count, amount := h.budget.Outstanding("tenant-a")
		if count == 0 && amount == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reservation leaked after client cancel: count=%d amount=%d", count, amount)
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap, _ := h.budget.Snapshot("tenant-a")
	if snap.DailySpent <= 0 {
		t.Fatalf("cancel path did not settle usage: %+v", snap)
	}
}

func TestGovernancePolicyDecisionStages(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "ok"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "ok"})}
	var mu = make(chan struct{}, 1)
	mu <- struct{}{}
	var decisions []pipeline.PolicyDecision
	h := newGovHarness(t, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		sink: pipeline.SinkFunc(func(d pipeline.PolicyDecision) {
			<-mu
			decisions = append(decisions, d)
			mu <- struct{}{}
		}),
	})
	rec := chatRequest(t, h.handler, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, testAPIKey, map[string]string{"X-Request-ID": "req-stage-test"})
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertNoLeak(t, h.budget, "tenant-a")
	wantStages := []string{"authenticate", "authorize_model", "extract_meta", "rate_limit", "estimate", "route", "reserve_budget", "execute", "settle"}
	if len(decisions) != len(wantStages) {
		t.Fatalf("got %d decisions, want %d: %+v", len(decisions), len(wantStages), decisions)
	}
	for i, stage := range wantStages {
		if decisions[i].Stage != stage || !decisions[i].Allowed {
			t.Fatalf("decision[%d]=%+v, want stage %q allowed", i, decisions[i], stage)
		}
		if decisions[i].RequestID != "req-stage-test" && stage != "authenticate" && stage != "authorize_model" {
			t.Fatalf("decision[%d] missing request id: %+v", i, decisions[i])
		}
	}
	if decisions[6].Model != "fast" || decisions[6].ReservedMicros <= 0 {
		t.Fatalf("reserve decision wrong: %+v", decisions[6])
	}
	if decisions[8].ActualCostMicros <= 0 || decisions[8].Model != "fast" {
		t.Fatalf("settle decision wrong: %+v", decisions[8])
	}
}

func TestGovernanceDryRunEndpoint(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "ok"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "ok"})}
	h := newGovHarness(t, harnessConfig{providers: defaultProviders(fast, cheap, nil)})
	body := `{"model":"standard","messages":[{"role":"user","content":"hi"}],"max_tokens":32}`
	req := httptest.NewRequest(http.MethodPost, "/admin/policy/evaluate", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var eval pipeline.Evaluation
	if err := json.Unmarshal(rec.Body.Bytes(), &eval); err != nil {
		t.Fatal(err)
	}
	if eval.Routing.Model != "fast" || eval.Routing.Provider != "p1" || eval.Routing.Reason != "static_map" {
		t.Fatalf("unexpected routing: %+v", eval.Routing)
	}
	if eval.PolicyVersion != "policy-v1" || eval.PricingVersion != "pricing-v1" {
		t.Fatalf("missing versions: %+v", eval)
	}
	if eval.EstimatedPromptTokens <= 0 || eval.EstimatedCompletionTokens != 32 || eval.EstimatedCostMicros <= 0 {
		t.Fatalf("unexpected cost estimate: %+v", eval)
	}
	if fast.execute.Load() != 0 || fast.stream.Load() != 0 {
		t.Fatal("dry-run called provider")
	}
	assertNoLeak(t, h.budget, "tenant-a")

	// Unauthenticated dry-run rejected.
	req2 := httptest.NewRequest(http.MethodPost, "/admin/policy/evaluate", strings.NewReader(body))
	rec2 := httptest.NewRecorder()
	h.handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated dry-run status=%d", rec2.Code)
	}
	code, _ := errorCode(t, rec2.Body.Bytes())
	if code != "invalid_api_key" {
		t.Fatalf("unauth dry-run code=%q", code)
	}
}

func TestGovernanceKeyNeverInLogsOrErrors(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "ok"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "ok"})}
	h := newGovHarness(t, harnessConfig{providers: defaultProviders(fast, cheap, nil), logger: logger})
	const rawKey = "leaky-invalid-key-abcdef"
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}]}`, rawKey, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d", rec.Code)
	}
	if strings.Contains(logBuf.String(), rawKey) || strings.Contains(rec.Body.String(), rawKey) {
		t.Fatalf("api key leaked: logs=%s body=%s", logBuf.String(), rec.Body.String())
	}
	// Valid key must also never be logged.
	logBuf.Reset()
	if rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`, testAPIKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("valid request status=%d", rec.Code)
	}
	if strings.Contains(logBuf.String(), testAPIKey) {
		t.Fatalf("valid api key leaked into logs: %s", logBuf.String())
	}
}

func TestGovernanceStreamingSuccessSettlesActualUsage(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "streamed", ChunkCount: 2, Usage: &interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18}})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2"})}
	h := newGovHarness(t, harnessConfig{providers: defaultProviders(fast, cheap, nil)})
	rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":16}`, testAPIKey, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "data: [DONE]") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertNoLeak(t, h.budget, "tenant-a")
	want, err := h.pricing.CostTokens("fast", 10, 8)
	if err != nil {
		t.Fatal(err)
	}
	snap, _ := h.budget.Snapshot("tenant-a")
	if snap.DailySpent != want {
		t.Fatalf("daily spent=%d want actual usage cost=%d", snap.DailySpent, want)
	}
}

func TestGovernanceDryRunDoesNotConsumeBudgetOrRate(t *testing.T) {
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2"})}
	h := newGovHarness(t, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		rate:      enforcement.RateLimit{RequestsPerSecond: 1, Burst: 1, TokensPerMinute: 1_000_000},
	})
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/admin/policy/evaluate", strings.NewReader(`{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`))
		req.Header.Set("Authorization", "Bearer "+testAPIKey)
		rec := httptest.NewRecorder()
		h.handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("dry-run %d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
	}
	// Real request still has its full burst of 1.
	if rec := chatRequest(t, h.handler, `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`, testAPIKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("rate bucket consumed by dry-run: status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertNoLeak(t, h.budget, "tenant-a")
}

var _ io.Writer = (*bytes.Buffer)(nil)
