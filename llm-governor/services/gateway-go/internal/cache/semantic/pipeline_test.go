package semantic_test

import (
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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/routes"
	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/client"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
)

const semanticTestAPIKey = "test-secret-key-123"

const semanticPricingJSON = `{
	"version": "pricing-v1",
	"models": {
		"fast": {"provider": "p1", "input_microdollars_per_million_tokens": 1000000, "output_microdollars_per_million_tokens": 2000000}
	}
}`

const semanticPolicyJSON = `{
	"version": "policy-v1",
	"strategy": "static",
	"static_map": {"standard": "fast"},
	"fallback_chain": ["fast"],
	"context_windows": {"fast": 100000}
}`

func semanticKeyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

type semanticTestProvider struct {
	name    string
	execute atomic.Int32
	content atomic.Int32
}

func (p *semanticTestProvider) Name() string { return p.name }

func (p *semanticTestProvider) Execute(_ context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	p.execute.Add(1)
	call := p.content.Add(1)
	return &interfaces.Response{
		ID:           "chatcmpl-mock",
		Object:       "chat.completion",
		Created:      1700000000,
		Model:        req.Model,
		Role:         "assistant",
		Content:      fmt.Sprintf("response-%d", call),
		FinishReason: "stop",
		Usage:        interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, nil
}

func (p *semanticTestProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	return nil, fmt.Errorf("unexpected stream")
}

type semanticDecisionSink struct {
	mu    sync.Mutex
	items []pipeline.PolicyDecision
}

func (s *semanticDecisionSink) Record(decision pipeline.PolicyDecision) {
	s.mu.Lock()
	s.items = append(s.items, decision)
	s.mu.Unlock()
}

func (s *semanticDecisionSink) snapshot() []pipeline.PolicyDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]pipeline.PolicyDecision, len(s.items))
	copy(out, s.items)
	return out
}

type semanticHarness struct {
	handler      http.Handler
	exactRuntime *exactcache.Runtime
	semantic     *semantic.Runtime
	store        semantic.Store
	provider     *semanticTestProvider
	sink         *semanticDecisionSink
	cleanup      func()
}

func newSemanticHarness(t *testing.T, runtime *semantic.Runtime, store semantic.Store, provider *semanticTestProvider) *semanticHarness {
	t.Helper()
	if provider == nil {
		provider = &semanticTestProvider{name: "p1"}
	}
	tenantJSON := fmt.Sprintf(`{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-a",
			"key_sha256": %q,
			"allowed_models": ["standard", "fast"],
			"rate_limit": {"requests_per_second": 100000, "burst": 100000, "tokens_per_minute": 100000000},
			"budget": {"daily_microdollars": 1000000000, "monthly_microdollars": 5000000000, "per_request_microdollars": 1000000000},
			"cache_enabled": true,
			"cache_nondeterministic": false,
			"cache_tools": false,
			"cache_ttl_seconds": 0,
			"cache_semantic_enabled": true,
			"cache_semantic_threshold": 0.95
		}]
	}`, semanticKeyHash(semanticTestAPIKey))
	tenantStore, err := authorization.Parse([]byte(tenantJSON))
	if err != nil {
		t.Fatal(err)
	}
	priceTable, err := pricing.Parse([]byte(semanticPricingJSON))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(semanticPolicyJSON))
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	limit := budgets.Limits{DailyMicros: 1000000000, MonthlyMicros: 5000000000, PerRequestMicros: 1000000000}
	budgetStore, err := budgets.NewMemoryStore(map[string]budgets.Limits{"tenant-a": limit})
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := enforcement.NewMemoryRateLimiter(map[string]enforcement.RateLimit{
		"tenant-a": {RequestsPerSecond: 100000, Burst: 100000, TokensPerMinute: 100000000},
	})
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000})
	if err != nil {
		t.Fatal(err)
	}
	exactRuntime, err := exactcache.NewRuntime(exactcache.NewMemoryStore(0), exactcache.RuntimeOptions{
		MaxEntryBytes: 1 << 20,
		DefaultTTL:    time.Minute,
		Workers:       1,
		QueueCapacity: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	sink := &semanticDecisionSink{}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants:     tenantStore,
		RateLimiter: limiter,
		Budgets:     budgetStore,
		Estimator:   tokens.NewEstimator(tokens.EstimatorConfig{}),
		Pricing:     priceTable,
		Router:      router,
		Breaker:     breaker,
		Sink:        sink,
		Logger:      slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Cache:       exactRuntime,
		Semantic:    runtime,
		Epoch:       invalidation.NewMemoryEpoch("1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := registry.New(
		map[string]interfaces.Provider{"p1": provider},
		map[string]string{"fast": "p1"},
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
		Logger:           slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := routes.New(routes.Options{
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		MaxBodyBytes: 1 << 20,
		Registry:     reg,
		Engine:       eng,
		Governance:   pipe,
	})
	t.Cleanup(func() {
		_ = pipe.Close()
	})
	return &semanticHarness{
		handler:      handler,
		exactRuntime: exactRuntime,
		semantic:     runtime,
		store:        store,
		provider:     provider,
		sink:         sink,
	}
}

func (h *semanticHarness) post(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+semanticTestAPIKey)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

func (h *semanticHarness) wait(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := h.exactRuntime.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if h.semantic != nil {
		if err := h.semantic.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func semanticFindDecision(decisions []pipeline.PolicyDecision, stage, reason string) (pipeline.PolicyDecision, bool) {
	for i := len(decisions) - 1; i >= 0; i-- {
		if decisions[i].Stage == stage && (reason == "" || decisions[i].Reason == reason) {
			return decisions[i], true
		}
	}
	return pipeline.PolicyDecision{}, false
}

func TestSemanticPipelineIdenticalEmbeddingHit(t *testing.T) {
	store, _ := openTestStore(t)
	runtime := newTestRuntime(t, store, funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
		return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
	}))
	provider := &semanticTestProvider{name: "p1"}
	h := newSemanticHarness(t, runtime, store, provider)

	firstBody := `{"model":"standard","messages":[{"role":"user","content":"first phrasing"}],"temperature":0,"max_tokens":16}`
	secondBody := `{"model":"standard","messages":[{"role":"user","content":"different phrasing"}],"temperature":0,"max_tokens":16}`

	first := h.post(t, firstBody)
	if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), "response-1") {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	h.wait(t)
	if provider.execute.Load() != 1 {
		t.Fatalf("first execute=%d", provider.execute.Load())
	}

	second := h.post(t, secondBody)
	if second.Code != http.StatusOK || !strings.Contains(second.Body.String(), "response-1") {
		t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
	}
	if provider.execute.Load() != 1 {
		t.Fatalf("identical embedding did not hit: execute=%d", provider.execute.Load())
	}
	hit, ok := semanticFindDecision(h.sink.snapshot(), "cache_hit", "semantic_hit")
	if !ok {
		t.Fatalf("missing semantic cache_hit decision: %+v", h.sink.snapshot())
	}
	if hit.SemanticTotalLatencyUs <= 0 && hit.SemanticEmbedLatencyUs <= 0 {
		t.Fatalf("semantic latency fields missing: %+v", hit)
	}
}

func TestSemanticPipelineBelowThresholdMiss(t *testing.T) {
	store, _ := openTestStore(t)
	runtime := newTestRuntime(t, store, funcEmbedder(func(_ context.Context, text string) (semantic.Embedding, error) {
		if strings.Contains(text, "first") {
			return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
		}
		return semantic.Embedding{Values: unitVector(1), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
	}))
	provider := &semanticTestProvider{name: "p1"}
	h := newSemanticHarness(t, runtime, store, provider)

	first := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"first phrasing"}],"temperature":0,"max_tokens":16}`)
	if first.Code != http.StatusOK {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	h.wait(t)
	second := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"second phrasing"}],"temperature":0,"max_tokens":16}`)
	if second.Code != http.StatusOK || !strings.Contains(second.Body.String(), "response-2") {
		t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
	}
	if provider.execute.Load() != 2 {
		t.Fatalf("below threshold hit: execute=%d", provider.execute.Load())
	}
	if _, ok := semanticFindDecision(h.sink.snapshot(), "semantic_lookup", "below_threshold"); !ok {
		t.Fatalf("missing below_threshold reason: %+v", h.sink.snapshot())
	}
}

func TestSemanticPipelinePythonDownDegradesToMiss(t *testing.T) {
	store, _ := openTestStore(t)
	deadClient, err := client.New(client.Config{
		Enabled:      true,
		Addr:         "tcp://127.0.0.1:1",
		RouteTimeout: 20 * time.Millisecond,
		EmbedTimeout: 20 * time.Millisecond,
		MaxInflight:  4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer deadClient.Close()
	runtime := newTestRuntime(t, store, semantic.ClientEmbedder{Client: deadClient, Timeout: 20 * time.Millisecond})
	provider := &semanticTestProvider{name: "p1"}
	h := newSemanticHarness(t, runtime, store, provider)

	start := time.Now()
	rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":16}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "response-1") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("python down path took %s", elapsed)
	}
	if provider.execute.Load() != 1 {
		t.Fatalf("provider execute=%d, want 1", provider.execute.Load())
	}
	decision, ok := semanticFindDecision(h.sink.snapshot(), "semantic_lookup", "")
	if !ok {
		t.Fatalf("missing semantic miss decision: %+v", h.sink.snapshot())
	}
	if !strings.HasPrefix(decision.Reason, "embed_") {
		t.Fatalf("reason=%q, want embed_*", decision.Reason)
	}
}

func TestSemanticPipelinePostgresDownDegradesToMiss(t *testing.T) {
	store, err := semantic.NewPostgresStore(semantic.PostgresOptions{
		DSN:         "postgres://conflux:conflux@127.0.0.1:1/conflux?sslmode=disable",
		PoolSize:    1,
		OpTimeout:   20 * time.Millisecond,
		DialTimeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime := newTestRuntime(t, store, funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
		return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
	}))
	provider := &semanticTestProvider{name: "p1"}
	h := newSemanticHarness(t, runtime, store, provider)

	start := time.Now()
	rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":16}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "response-1") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("postgres down path took %s", elapsed)
	}
	if provider.execute.Load() != 1 {
		t.Fatalf("provider execute=%d, want 1", provider.execute.Load())
	}
	decision, ok := semanticFindDecision(h.sink.snapshot(), "semantic_lookup", "")
	if !ok {
		t.Fatalf("missing semantic miss decision: %+v", h.sink.snapshot())
	}
	if decision.Reason != "postgres_unavailable" && decision.Reason != "search_timeout" {
		t.Fatalf("reason=%q, want postgres_unavailable/search_timeout", decision.Reason)
	}
}

func TestSemanticPipelineStaleServedModelRecheckBlocksHit(t *testing.T) {
	store, _ := openTestStore(t)
	temp := 0.0
	maxTokens := 16
	req := &interfaces.Request{
		Model:    "standard",
		Messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}},
		Params:   interfaces.Params{Temperature: &temp, MaxTokens: &maxTokens},
	}
	insertEntryWithServed(t, store, "tenant-a", "1", "standard", req, unitVector(0), "fake-hash", "fake-v1", "stale-model", "stale response")
	runtime := newTestRuntime(t, store, funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
		return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
	}))
	provider := &semanticTestProvider{name: "p1"}
	h := newSemanticHarness(t, runtime, store, provider)

	rec := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":16}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "response-1") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if provider.execute.Load() != 1 {
		t.Fatalf("stale semantic hit skipped provider: execute=%d", provider.execute.Load())
	}
	if _, ok := semanticFindDecision(h.sink.snapshot(), "cache_hit", ""); ok {
		t.Fatalf("stale semantic entry emitted cache_hit: %+v", h.sink.snapshot())
	}
	if _, ok := semanticFindDecision(h.sink.snapshot(), "cache_recheck", "stale_model_not_allowed"); !ok {
		t.Fatalf("missing stale cache_recheck: %+v", h.sink.snapshot())
	}
}
