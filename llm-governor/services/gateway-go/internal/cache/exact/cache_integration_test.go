package exact_test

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

const cacheTestAPIKey = "test-secret-key-123"

const cachePricingJSON = `{
	"version": "pricing-v1",
	"models": {
		"fast": {"provider": "p1", "input_microdollars_per_million_tokens": 1000000, "output_microdollars_per_million_tokens": 2000000}
	}
}`

const cachePolicyJSON = `{
	"version": "policy-v1",
	"strategy": "static",
	"static_map": {"standard": "fast"},
	"fallback_chain": ["fast"],
	"context_windows": {"fast": 100000}
}`

const cacheRequestBody = `{"model":"standard","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":16}`

func cacheKeyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

type testProvider struct {
	name         string
	execute      atomic.Int32
	stream       atomic.Int32
	contentFn    func(call int32) string
	finishReason string
	err          error
}

func (p *testProvider) Name() string { return p.name }

func (p *testProvider) content(call int32) string {
	if p.contentFn != nil {
		return p.contentFn(call)
	}
	return "fast response"
}

func (p *testProvider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	call := p.execute.Add(1)
	if p.err != nil {
		return nil, p.err
	}
	finish := p.finishReason
	if finish == "" {
		finish = "stop"
	}
	return &interfaces.Response{
		ID:           "chatcmpl-mock",
		Object:       "chat.completion",
		Created:      1700000000,
		Model:        req.Model,
		Role:         "assistant",
		Content:      p.content(call),
		FinishReason: finish,
		Usage:        interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, nil
}

func (p *testProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	call := p.stream.Add(1)
	if p.err != nil {
		return nil, p.err
	}
	inner := mock.New(mock.Config{Name: p.name, Content: p.content(call), ChunkCount: 1})
	return inner.Stream(ctx, req)
}

type countingBudgetStore struct {
	inner   budgets.BudgetStore
	reserve atomic.Int32
	settle  atomic.Int32
	release atomic.Int32
}

func (c *countingBudgetStore) Reserve(tenant string, amount int64) (budgets.ReservationID, error) {
	c.reserve.Add(1)
	return c.inner.Reserve(tenant, amount)
}

func (c *countingBudgetStore) Settle(id budgets.ReservationID, actualCost int64) error {
	c.settle.Add(1)
	return c.inner.Settle(id, actualCost)
}

func (c *countingBudgetStore) Release(id budgets.ReservationID) error {
	c.release.Add(1)
	return c.inner.Release(id)
}

type decisionSink struct {
	mu    sync.Mutex
	items []pipeline.PolicyDecision
}

func (s *decisionSink) Record(decision pipeline.PolicyDecision) {
	s.mu.Lock()
	s.items = append(s.items, decision)
	s.mu.Unlock()
}

func (s *decisionSink) snapshot() []pipeline.PolicyDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]pipeline.PolicyDecision, len(s.items))
	copy(out, s.items)
	return out
}

type cacheHarnessOptions struct {
	allowedModels    []string
	nondeterministic bool
	allowTools       bool
	ttlSeconds       int
	runtime          *exactcache.Runtime
	store            *exactcache.MemoryStore
	maxEntryBytes    int
	queueCapacity    int
	workers          int
	provider         *testProvider
	contentFn        func(call int32) string
	finishReason     string
}

type cacheHarness struct {
	handler   http.Handler
	pipe      *pipeline.Pipeline
	runtime   *exactcache.Runtime
	store     *exactcache.MemoryStore
	budgetMem *budgets.MemoryStore
	budgets   *countingBudgetStore
	provider  *testProvider
	sink      *decisionSink
}

func newCacheHarness(t testing.TB, opts cacheHarnessOptions) *cacheHarness {
	t.Helper()
	if opts.allowedModels == nil {
		opts.allowedModels = []string{"standard", "fast"}
	}
	if opts.provider == nil {
		opts.provider = &testProvider{name: "p1", contentFn: opts.contentFn, finishReason: opts.finishReason}
	}
	modelsJSON, _ := json.Marshal(opts.allowedModels)
	tenantJSON := fmt.Sprintf(`{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-a",
			"key_sha256": %q,
			"allowed_models": %s,
			"rate_limit": {"requests_per_second": 100000, "burst": 100000, "tokens_per_minute": 100000000},
			"budget": {"daily_microdollars": 1000000000, "monthly_microdollars": 5000000000, "per_request_microdollars": 1000000000},
			"cache_enabled": true,
			"cache_nondeterministic": %t,
			"cache_tools": %t,
			"cache_ttl_seconds": %d
		}]
	}`, cacheKeyHash(cacheTestAPIKey), string(modelsJSON), opts.nondeterministic, opts.allowTools, opts.ttlSeconds)
	tenantStore, err := authorization.Parse([]byte(tenantJSON))
	if err != nil {
		t.Fatal(err)
	}
	priceTable, err := pricing.Parse([]byte(cachePricingJSON))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(cachePolicyJSON))
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	limit := budgets.Limits{DailyMicros: 1000000000, MonthlyMicros: 5000000000, PerRequestMicros: 1000000000}
	budgetMem, err := budgets.NewMemoryStore(map[string]budgets.Limits{"tenant-a": limit})
	if err != nil {
		t.Fatal(err)
	}
	countedBudget := &countingBudgetStore{inner: budgetMem}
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
	cacheRuntime := opts.runtime
	store := opts.store
	if cacheRuntime == nil {
		if store == nil {
			store = exactcache.NewMemoryStore(0)
		}
		maxBytes := opts.maxEntryBytes
		if maxBytes == 0 {
			maxBytes = 1 << 20
		}
		cacheRuntime, err = exactcache.NewRuntime(store, exactcache.RuntimeOptions{
			MaxEntryBytes: maxBytes,
			DefaultTTL:    time.Minute,
			Workers:       opts.workers,
			QueueCapacity: opts.queueCapacity,
		})
		if err != nil {
			t.Fatal(err)
		}
	} else if store == nil {
		if memory, ok := cacheRuntime.Store.(*exactcache.MemoryStore); ok {
			store = memory
		}
	}
	sink := &decisionSink{}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants:     tenantStore,
		RateLimiter: limiter,
		Budgets:     countedBudget,
		Estimator:   tokens.NewEstimator(tokens.EstimatorConfig{}),
		Pricing:     priceTable,
		Router:      router,
		Breaker:     breaker,
		Sink:        sink,
		Logger:      slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Cache:       cacheRuntime,
		Epoch:       invalidation.NewMemoryEpoch("1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := registry.New(
		map[string]interfaces.Provider{"p1": opts.provider},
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
	t.Cleanup(func() { _ = pipe.Close() })
	return &cacheHarness{
		handler: handler, pipe: pipe, runtime: cacheRuntime, store: store,
		budgetMem: budgetMem, budgets: countedBudget, provider: opts.provider, sink: sink,
	}
}

func (h *cacheHarness) post(t testing.TB, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+cacheTestAPIKey)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

func (h *cacheHarness) waitPopulate(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := h.runtime.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func findDecision(decisions []pipeline.PolicyDecision, stage string) (pipeline.PolicyDecision, bool) {
	for _, decision := range decisions {
		if decision.Stage == stage {
			return decision, true
		}
	}
	return pipeline.PolicyDecision{}, false
}

func TestExactCacheHitMissBypassRefresh(t *testing.T) {
	provider := &testProvider{name: "p1", contentFn: func(call int32) string {
		return fmt.Sprintf("response-%d", call)
	}}
	h := newCacheHarness(t, cacheHarnessOptions{provider: provider})

	first := h.post(t, cacheRequestBody, nil)
	if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), "response-1") {
		t.Fatalf("first response status=%d body=%s", first.Code, first.Body.String())
	}
	h.waitPopulate(t)
	if provider.execute.Load() != 1 {
		t.Fatalf("execute calls = %d, want 1", provider.execute.Load())
	}

	second := h.post(t, cacheRequestBody, nil)
	if second.Code != http.StatusOK || !strings.Contains(second.Body.String(), "response-1") {
		t.Fatalf("cached response status=%d body=%s", second.Code, second.Body.String())
	}
	if provider.execute.Load() != 1 {
		t.Fatalf("cache hit called provider: %d", provider.execute.Load())
	}

	bypass := h.post(t, cacheRequestBody, map[string]string{exactcache.CacheHeader: "bypass"})
	if bypass.Code != http.StatusOK || !strings.Contains(bypass.Body.String(), "response-2") {
		t.Fatalf("bypass response status=%d body=%s", bypass.Code, bypass.Body.String())
	}
	h.waitPopulate(t)
	afterBypass := h.post(t, cacheRequestBody, nil)
	if afterBypass.Code != http.StatusOK || !strings.Contains(afterBypass.Body.String(), "response-1") {
		t.Fatalf("bypass should not overwrite cache: %s", afterBypass.Body.String())
	}
	if provider.execute.Load() != 2 {
		t.Fatalf("execute after bypass = %d, want 2", provider.execute.Load())
	}

	refresh := h.post(t, cacheRequestBody, map[string]string{exactcache.CacheHeader: "refresh"})
	if refresh.Code != http.StatusOK || !strings.Contains(refresh.Body.String(), "response-3") {
		t.Fatalf("refresh response status=%d body=%s", refresh.Code, refresh.Body.String())
	}
	h.waitPopulate(t)
	afterRefresh := h.post(t, cacheRequestBody, nil)
	if afterRefresh.Code != http.StatusOK || !strings.Contains(afterRefresh.Body.String(), "response-3") {
		t.Fatalf("refresh did not replace cache: %s", afterRefresh.Body.String())
	}
	if provider.execute.Load() != 3 {
		t.Fatalf("execute after refresh = %d, want 3", provider.execute.Load())
	}
}

func TestExactCacheHitSkipsProviderAndBudget(t *testing.T) {
	provider := &testProvider{name: "p1"}
	h := newCacheHarness(t, cacheHarnessOptions{provider: provider})

	first := h.post(t, cacheRequestBody, nil)
	if first.Code != http.StatusOK {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	h.waitPopulate(t)
	if provider.execute.Load() != 1 {
		t.Fatalf("execute = %d, want 1", provider.execute.Load())
	}
	reserveBefore := h.budgets.reserve.Load()
	settleBefore := h.budgets.settle.Load()
	releaseBefore := h.budgets.release.Load()
	snapshotBefore, err := h.budgetMem.Snapshot("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	decisionsBefore := len(h.sink.snapshot())

	second := h.post(t, cacheRequestBody, nil)
	if second.Code != http.StatusOK {
		t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
	}
	if provider.execute.Load() != 1 {
		t.Fatalf("cache hit called provider: %d", provider.execute.Load())
	}
	if h.budgets.reserve.Load() != reserveBefore || h.budgets.settle.Load() != settleBefore || h.budgets.release.Load() != releaseBefore {
		t.Fatalf("cache hit touched budget: reserve=%d settle=%d release=%d",
			h.budgets.reserve.Load(), h.budgets.settle.Load(), h.budgets.release.Load())
	}
	snapshotAfter, err := h.budgetMem.Snapshot("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if snapshotAfter != snapshotBefore {
		t.Fatalf("cache hit changed budget snapshot: before=%+v after=%+v", snapshotBefore, snapshotAfter)
	}
	newDecisions := h.sink.snapshot()[decisionsBefore:]
	hitDecision, ok := findDecision(newDecisions, "cache_hit")
	if !ok {
		t.Fatalf("missing cache_hit decision: %+v", newDecisions)
	}
	if hitDecision.CostMicros != 0 || hitDecision.ActualCostMicros != 0 || hitDecision.SavedCostEstimateMicros <= 0 {
		t.Fatalf("cache_hit cost fields = %+v", hitDecision)
	}
	if _, hasReserve := findDecision(newDecisions, "reserve_budget"); hasReserve {
		t.Fatalf("cache hit emitted reserve_budget: %+v", newDecisions)
	}
	if _, hasExecute := findDecision(newDecisions, "execute"); hasExecute {
		t.Fatalf("cache hit emitted execute: %+v", newDecisions)
	}
}

func TestExactCacheStreamHitMatchesLiveFormat(t *testing.T) {
	provider := &testProvider{name: "p1", contentFn: func(int32) string { return "stream content" }}
	h := newCacheHarness(t, cacheHarnessOptions{provider: provider})
	body := `{"model":"standard","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":16,"stream":true}`

	first := h.post(t, body, nil)
	if first.Code != http.StatusOK {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	h.waitPopulate(t)
	if provider.stream.Load() != 1 || provider.execute.Load() != 0 {
		t.Fatalf("stream provider calls = %d execute = %d", provider.stream.Load(), provider.execute.Load())
	}
	firstBody := first.Body.String()
	if !strings.Contains(firstBody, "data: [DONE]") || !strings.Contains(firstBody, `"usage"`) {
		t.Fatalf("live stream missing DONE/usage: %s", firstBody)
	}

	second := h.post(t, body, nil)
	if second.Code != http.StatusOK {
		t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
	}
	if provider.stream.Load() != 1 {
		t.Fatalf("stream cache hit called provider: %d", provider.stream.Load())
	}
	if second.Body.String() != firstBody {
		t.Fatalf("stream hit format differs from live:\nlive=%q\nhit=%q", firstBody, second.Body.String())
	}
}

func TestExactCacheRedisDownDegradesToMiss(t *testing.T) {
	store := exactcache.NewRedisStore(exactcache.RedisOptions{
		Addr: "127.0.0.1:1", OpTimeout: 3 * time.Millisecond, PoolSize: 2,
	})
	runtime, err := exactcache.NewRuntime(store, exactcache.RuntimeOptions{
		MaxEntryBytes: 1 << 20, DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	provider := &testProvider{name: "p1"}
	h := newCacheHarness(t, cacheHarnessOptions{provider: provider, runtime: runtime})

	start := time.Now()
	first := h.post(t, cacheRequestBody, nil)
	if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), "fast response") {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	h.waitPopulate(t)
	second := h.post(t, cacheRequestBody, nil)
	if second.Code != http.StatusOK || !strings.Contains(second.Body.String(), "fast response") {
		t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("redis down path took %s", elapsed)
	}
	if provider.execute.Load() != 2 {
		t.Fatalf("execute calls = %d, want 2 misses", provider.execute.Load())
	}
}

func TestExactCacheStaleAuthorizationRecheckBlocksHit(t *testing.T) {
	provider := &testProvider{name: "p1", contentFn: func(int32) string { return "fresh" }}
	store := exactcache.NewMemoryStore(0)
	h := newCacheHarness(t, cacheHarnessOptions{provider: provider, store: store})
	req := &interfaces.Request{
		Model:    "standard",
		Messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}},
		Params:   interfaces.Params{Temperature: float64Ptr(0), MaxTokens: intPtr(16)},
	}
	key, err := exactcache.BuildKeyFromRequest("tenant-a", "1", "standard", "policy-v1", req)
	if err != nil {
		t.Fatal(err)
	}
	stale := exactcache.NewEntry(&interfaces.Response{
		ID: "chatcmpl-stale", Object: "chat.completion", Created: 1,
		Model: "stale-model", Role: "assistant", Content: "stale", FinishReason: "stop",
		Usage: interfaces.Usage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2},
	}, "stale-model", time.Now())
	if err := store.Set(context.Background(), key, stale, time.Minute); err != nil {
		t.Fatal(err)
	}

	rec := h.post(t, cacheRequestBody, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "stale") || !strings.Contains(rec.Body.String(), "fresh") {
		t.Fatalf("stale cached response leaked: %s", rec.Body.String())
	}
	if provider.execute.Load() != 1 {
		t.Fatalf("stale hit skipped provider: execute=%d", provider.execute.Load())
	}
	decisions := h.sink.snapshot()
	if _, ok := findDecision(decisions, "cache_hit"); ok {
		t.Fatalf("stale cache hit was emitted: %+v", decisions)
	}
	recheck, ok := findDecision(decisions, "cache_recheck")
	if !ok || recheck.Allowed || recheck.Reason != "stale_model_not_allowed" {
		t.Fatalf("missing stale cache_recheck decision: %+v", decisions)
	}
}

func float64Ptr(v float64) *float64 { return &v }
func intPtr(v int) *int             { return &v }

func TestExactCacheMaxEntryBytesSkipsLargeEntry(t *testing.T) {
	provider := &testProvider{name: "p1", contentFn: func(int32) string { return strings.Repeat("x", 512) }}
	store := exactcache.NewMemoryStore(0)
	h := newCacheHarness(t, cacheHarnessOptions{provider: provider, store: store, maxEntryBytes: 128})
	first := h.post(t, cacheRequestBody, nil)
	if first.Code != http.StatusOK {
		t.Fatalf("first status=%d", first.Code)
	}
	h.waitPopulate(t)
	second := h.post(t, cacheRequestBody, nil)
	if second.Code != http.StatusOK {
		t.Fatalf("second status=%d", second.Code)
	}
	if provider.execute.Load() != 2 {
		t.Fatalf("oversized entry cached: execute=%d", provider.execute.Load())
	}
	if store.Len() != 0 {
		t.Fatalf("store has %d entries, want 0", store.Len())
	}
}

func TestExactCacheSkipsNonCacheableFinishReasons(t *testing.T) {
	for _, reason := range []string{"length", "content_filter"} {
		t.Run(reason, func(t *testing.T) {
			provider := &testProvider{name: "p1", finishReason: reason}
			h := newCacheHarness(t, cacheHarnessOptions{provider: provider})
			first := h.post(t, cacheRequestBody, nil)
			if first.Code != http.StatusOK {
				t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
			}
			h.waitPopulate(t)
			second := h.post(t, cacheRequestBody, nil)
			if second.Code != http.StatusOK {
				t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
			}
			if provider.execute.Load() != 2 {
				t.Fatalf("finish reason %q was cached: execute=%d", reason, provider.execute.Load())
			}
		})
	}
}
