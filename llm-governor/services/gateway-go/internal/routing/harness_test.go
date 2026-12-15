package routing_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/routes"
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

const harnessAPIKey = "test-secret-key-123"

const harnessPricingJSON = `{
	"version": "pricing-v1",
	"models": {
		"fast": {"provider": "p1", "input_microdollars_per_million_tokens": 1000000, "output_microdollars_per_million_tokens": 2000000},
		"cheap": {"provider": "p2", "input_microdollars_per_million_tokens": 100000, "output_microdollars_per_million_tokens": 200000},
		"big": {"provider": "p1", "input_microdollars_per_million_tokens": 2000000, "output_microdollars_per_million_tokens": 4000000}
	}
}`

const harnessMLPolicyJSON = `{
	"version": "policy-ml-v1",
	"strategy": "ml_assisted",
	"base_strategy": "static",
	"static_map": {"standard": "fast"},
	"fallback_chain": ["cheap", "big", "fast"],
	"ml_eligible": ["*"],
	"ml_confidence_threshold": 0.5,
	"context_windows": {"fast": 100000, "cheap": 100000, "big": 100000}
}`

func harnessKeyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

type harnessCountingProvider struct {
	inner   interfaces.Provider
	execute atomic.Int32
	stream  atomic.Int32
}

func (p *harnessCountingProvider) Name() string { return p.inner.Name() }
func (p *harnessCountingProvider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	p.execute.Add(1)
	return p.inner.Execute(ctx, req)
}
func (p *harnessCountingProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	p.stream.Add(1)
	return p.inner.Stream(ctx, req)
}

type harnessOptions struct {
	policyJSON    string
	advisor       routing.Advisor
	allowedModels []string
	rate          enforcement.RateLimit
	budget        budgets.Limits
	breaker       enforcement.BreakerConfig
	sink          pipeline.DecisionSink
	logger        *slog.Logger
	budgetStore   budgets.BudgetStore
	tenantsJSON   string
}

type harness struct {
	handler http.Handler
	budget  *budgets.MemoryStore
	breaker *enforcement.MemoryBreaker
	pipe    *pipeline.Pipeline
	fast    *harnessCountingProvider
	cheap   *harnessCountingProvider
	big     *harnessCountingProvider
}

func newHarness(t testing.TB, opts harnessOptions) *harness {
	t.Helper()
	if opts.policyJSON == "" {
		opts.policyJSON = harnessMLPolicyJSON
	}
	if opts.allowedModels == nil {
		opts.allowedModels = []string{"*"}
	}
	if opts.rate == (enforcement.RateLimit{}) {
		opts.rate = enforcement.RateLimit{RequestsPerSecond: 1_000_000, Burst: 1_000_000, TokensPerMinute: 1_000_000_000}
	}
	if opts.budget == (budgets.Limits{}) {
		opts.budget = budgets.Limits{DailyMicros: 1_000_000_000, MonthlyMicros: 5_000_000_000, PerRequestMicros: 1_000_000_000}
	}
	if opts.breaker == (enforcement.BreakerConfig{}) {
		opts.breaker = enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000}
	}
	logger := opts.logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	models, _ := json.Marshal(opts.allowedModels)
	tenantJSON := opts.tenantsJSON
	if tenantJSON == "" {
		tenantJSON = fmt.Sprintf(`{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-a",
			"key_sha256": %q,
			"allowed_models": %s,
			"rate_limit": {"requests_per_second": %v, "burst": %d, "tokens_per_minute": %d},
			"budget": {"daily_microdollars": %d, "monthly_microdollars": %d, "per_request_microdollars": %d}
		}]
	}`, harnessKeyHash(harnessAPIKey), string(models),
			opts.rate.RequestsPerSecond, opts.rate.Burst, opts.rate.TokensPerMinute,
			opts.budget.DailyMicros, opts.budget.MonthlyMicros, opts.budget.PerRequestMicros)
	}
	tenantStore, err := authorization.Parse([]byte(tenantJSON))
	if err != nil {
		t.Fatal(err)
	}
	priceTable, err := pricing.Parse([]byte(harnessPricingJSON))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(opts.policyJSON))
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	if opts.advisor != nil || policy.Strategy() == routing.StrategyMLAssisted {
		if err := router.SetAdvisorMode(routing.AdvisorModeActive); err != nil {
			t.Fatal(err)
		}
	}
	limitsMap := map[string]budgets.Limits{"tenant-a": opts.budget}
	rateMap := map[string]enforcement.RateLimit{"tenant-a": opts.rate}
	if opts.tenantsJSON != "" {
		limitsMap["tenant-limited"] = opts.budget
		rateMap["tenant-limited"] = opts.rate
	}
	store, err := budgets.NewMemoryStore(limitsMap)
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := enforcement.NewMemoryRateLimiter(rateMap)
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(opts.breaker)
	if err != nil {
		t.Fatal(err)
	}
	budgetStore := budgets.BudgetStore(store)
	if opts.budgetStore != nil {
		budgetStore = opts.budgetStore
	}
	sink := opts.sink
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
		Advisor:     opts.advisor,
		Breaker:     breaker,
		Sink:        sink,
		Logger:      logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pipe.Close() })
	fast := &harnessCountingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "fast response"})}
	cheap := &harnessCountingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "cheap response"})}
	big := &harnessCountingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "big response"})}
	dispatcher := &harnessDispatcher{fast: fast, cheap: cheap, big: big}
	reg, err := registry.New(
		map[string]interfaces.Provider{"p1": dispatcher, "p2": dispatcher},
		map[string]string{"fast": "p1", "cheap": "p2", "big": "p1"},
	)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New(engine.Options{
		Resolver:         reg,
		RequestTimeout:   2 * time.Second,
		MaxInflight:      64,
		QueueWaitTimeout: time.Second,
		Governance:       pipe,
		Logger:           logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := routes.New(routes.Options{
		Logger:       logger,
		MaxBodyBytes: 1 << 20,
		Registry:     reg,
		Engine:       eng,
		Governance:   pipe,
	})
	return &harness{handler: handler, budget: store, breaker: breaker, pipe: pipe, fast: fast, cheap: cheap, big: big}
}

type harnessDispatcher struct {
	fast, cheap, big interfaces.Provider
}

func (d *harnessDispatcher) Name() string { return "p1" }
func (d *harnessDispatcher) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	switch req.Model {
	case "fast":
		return d.fast.Execute(ctx, req)
	case "cheap":
		return d.cheap.Execute(ctx, req)
	case "big":
		return d.big.Execute(ctx, req)
	default:
		return nil, fmt.Errorf("unknown model %q", req.Model)
	}
}
func (d *harnessDispatcher) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	switch req.Model {
	case "fast":
		return d.fast.Stream(ctx, req)
	case "cheap":
		return d.cheap.Stream(ctx, req)
	case "big":
		return d.big.Stream(ctx, req)
	default:
		return nil, fmt.Errorf("unknown model %q", req.Model)
	}
}

func (h *harness) post(t testing.TB, body, apiKey string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

func (h *harness) providerCalls() int32 {
	return h.fast.execute.Load() + h.cheap.execute.Load() + h.big.execute.Load() +
		h.fast.stream.Load() + h.cheap.stream.Load() + h.big.stream.Load()
}

type reusableJSONBody struct{ *bytes.Reader }

func (b *reusableJSONBody) Close() error { return nil }
