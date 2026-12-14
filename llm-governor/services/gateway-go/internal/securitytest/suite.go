// Package securitytest contains the Phase 6 cache security test suite. The
// suite has no testing dependency so it can be invoked from both the gateway
// module and the top-level tests/security suite.
package securitytest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/middleware"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/routes"
	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/testredis"
)

// TB is the subset of testing.T used by the security suite.
type TB interface {
	Helper()
	Cleanup(func())
	Fatalf(format string, args ...any)
	Errorf(format string, args ...any)
	Skipf(format string, args ...any)
	Logf(format string, args ...any)
}

// Case is one named security test case.
type Case struct {
	Name string
	Run  func(TB)
}

const (
	tenantAKey = "security-tenant-a-key"
	tenantBKey = "security-tenant-b-key"
	adminKey   = "security-admin-key-separate-scope"
)

func keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Cases returns the ordered security test cases.
func Cases() []Case {
	return []Case{
		{Name: "TenantBIdenticalPromptMisses", Run: testTenantBIdenticalPromptMisses},
		{Name: "ForgedTenantHeaderIgnored", Run: testForgedTenantHeaderIgnored},
		{Name: "EpochBumpMissesBothLayers", Run: testEpochBumpMissesBothLayers},
		{Name: "AdminRejectsTenantKeys", Run: testAdminRejectsTenantKeys},
		{Name: "KeyBuilderNoCrossTenantCollisions", Run: testKeyBuilderNoCrossTenantCollisions},
		{Name: "SentinelNotInStoresOrLogs", Run: testSentinelNotInStoresOrLogs},
	}
}

type countingProvider struct {
	name    string
	execute atomic.Int32
	stream  atomic.Int32
}

func (p *countingProvider) Name() string { return p.name }

func (p *countingProvider) Execute(_ context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	call := p.execute.Add(1)
	return &interfaces.Response{
		ID: "chatcmpl-security", Object: "chat.completion", Created: 1700000000,
		Model: req.Model, Role: "assistant", Content: fmt.Sprintf("response-%d", call),
		FinishReason: "stop",
		Usage:        interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, nil
}

func (p *countingProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	call := p.stream.Add(1)
	return mock.New(mock.Config{Name: p.name, Content: fmt.Sprintf("stream-%d", call), ChunkCount: 1}).Stream(ctx, req)
}

type decisionSink struct {
	mu    sync.Mutex
	items []pipeline.PolicyDecision
}

func (s *decisionSink) Record(d pipeline.PolicyDecision) {
	s.mu.Lock()
	s.items = append(s.items, d)
	s.mu.Unlock()
}

func (s *decisionSink) snapshot() []pipeline.PolicyDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]pipeline.PolicyDecision, len(s.items))
	copy(out, s.items)
	return out
}

type memSemanticStore struct {
	mu    sync.Mutex
	rows  []memSemanticRow
	next  int64
	nowFn func() time.Time
}

type memSemanticRow struct {
	id        int64
	tenant    string
	epoch     string
	partition string
	modelVer  string
	embedding []float32
	entry     *exactcache.Entry
	expires   time.Time
	hitCount  int64
}

func newMemSemanticStore() *memSemanticStore {
	return &memSemanticStore{nowFn: time.Now}
}

func (s *memSemanticStore) Lookup(_ context.Context, query semantic.Query) (*semantic.Match, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	bestIdx := -1
	bestSim := -1.0
	for i, row := range s.rows {
		if row.tenant != query.TenantID || row.epoch != query.CacheEpoch ||
			row.partition != query.PartitionHash || row.modelVer != query.EmbeddingModelVersion {
			continue
		}
		if !row.expires.IsZero() && !now.Before(row.expires) {
			continue
		}
		sim := cosine(row.embedding, query.Embedding)
		if sim >= query.Threshold && sim > bestSim {
			bestSim = sim
			bestIdx = i
		}
	}
	if bestIdx < 0 {
		return nil, semantic.ErrMiss
	}
	row := s.rows[bestIdx]
	return &semantic.Match{
		ID: row.id, Entry: row.entry, Distance: 1 - bestSim, Similarity: bestSim,
	}, nil
}

func (s *memSemanticStore) Insert(_ context.Context, input semantic.InsertInput) error {
	entry, err := exactcache.DecodeEntry(input.ResponseBlob)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	s.rows = append(s.rows, memSemanticRow{
		id: s.next, tenant: input.TenantID, epoch: input.CacheEpoch,
		partition: input.PartitionHash, modelVer: input.EmbeddingModelVersion,
		embedding: append([]float32(nil), input.Embedding...), entry: entry,
		expires: input.ExpiresAt,
	})
	return nil
}

func (s *memSemanticStore) IncrementHit(_ context.Context, tenantID string, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.rows {
		if s.rows[i].id == id && s.rows[i].tenant == tenantID {
			s.rows[i].hitCount++
		}
	}
	return nil
}

func (s *memSemanticStore) Close() {}

func (s *memSemanticStore) rowCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.rows)
}

func (s *memSemanticStore) epochCount(epoch string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, row := range s.rows {
		if row.epoch == epoch {
			count++
		}
	}
	return count
}

func (s *memSemanticStore) dumpForScan() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, _ := json.Marshal(s.rows)
	return string(data)
}

func cosine(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

type funcEmbedder func(context.Context, string) (semantic.Embedding, error)

func (f funcEmbedder) Embed(ctx context.Context, text string) (semantic.Embedding, error) {
	return f(ctx, text)
}

func fixedEmbedder(_ context.Context, _ string) (semantic.Embedding, error) {
	values := make([]float32, semantic.EmbeddingDim)
	values[0] = 1
	return semantic.Embedding{Values: values, ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
}

type securityHarness struct {
	handler         http.Handler
	pipe            *pipeline.Pipeline
	provider        *countingProvider
	sink            *decisionSink
	memStore        *memSemanticStore
	exactRuntime    *exactcache.Runtime
	semanticRuntime *semantic.Runtime
	redisServer     *testredis.Server
	redisPrefix     string
	redisClient     *redis.Client
	logBuf          *bytes.Buffer
	epochPrefix     string
	pgPool          *pgxpool.Pool
}

type harnessOptions struct {
	usePostgres    bool
	ownsStore      semantic.Store
	useMemoryExact bool
}

func newSecurityHarness(tb TB, opts harnessOptions) *securityHarness {
	tb.Helper()
	server, err := testredis.Start()
	if err != nil {
		tb.Fatalf("redis unavailable for security suite: %v", err)
	}
	tb.Cleanup(server.Stop)
	unique := fmt.Sprintf("%d:%d", time.Now().UnixNano(), seq())
	redisPrefix := "test:security:exact:" + unique + ":"
	epochPrefix := "test:security:epoch:" + unique + ":"
	rsv := redis.NewClient(&redis.Options{Addr: server.Addr})
	tb.Cleanup(func() { _ = rsv.Close() })

	tenantsJSON := fmt.Sprintf(`{
		"version": "tenants-security-v1",
		"tenants": [
			{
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
			},
			{
				"id": "tenant-b",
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
			}
		]
	}`, keyHash(tenantAKey), keyHash(tenantBKey))
	tenantStore, err := authorization.Parse([]byte(tenantsJSON))
	if err != nil {
		tb.Fatalf("parse tenants: %v", err)
	}
	priceTable, err := pricing.Parse([]byte(`{
		"version": "pricing-v1",
		"models": {"fast": {"provider": "p1", "input_microdollars_per_million_tokens": 1000000, "output_microdollars_per_million_tokens": 2000000}}
	}`))
	if err != nil {
		tb.Fatalf("parse pricing: %v", err)
	}
	policy, err := routing.ParsePolicy([]byte(`{
		"version": "policy-security-v1",
		"strategy": "static",
		"static_map": {"standard": "fast"},
		"fallback_chain": ["fast"],
		"context_windows": {"fast": 100000}
	}`))
	if err != nil {
		tb.Fatalf("parse policy: %v", err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		tb.Fatalf("router: %v", err)
	}
	limits := map[string]budgets.Limits{
		"tenant-a": {DailyMicros: 1000000000, MonthlyMicros: 5000000000, PerRequestMicros: 1000000000},
		"tenant-b": {DailyMicros: 1000000000, MonthlyMicros: 5000000000, PerRequestMicros: 1000000000},
	}
	budgetStore, err := budgets.NewMemoryStore(limits)
	if err != nil {
		tb.Fatalf("budgets: %v", err)
	}
	rateLimits := map[string]enforcement.RateLimit{
		"tenant-a": {RequestsPerSecond: 100000, Burst: 100000, TokensPerMinute: 100000000},
		"tenant-b": {RequestsPerSecond: 100000, Burst: 100000, TokensPerMinute: 100000000},
	}
	limiter, err := enforcement.NewMemoryRateLimiter(rateLimits)
	if err != nil {
		tb.Fatalf("ratelimiter: %v", err)
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000})
	if err != nil {
		tb.Fatalf("breaker: %v", err)
	}
	epochTracker := invalidation.NewRedisEpoch(invalidation.RedisEpochOptions{
		Addr: server.Addr, Prefix: epochPrefix, OpTimeout: time.Second, PoolSize: 4,
	})
	tb.Cleanup(func() { _ = epochTracker.Close() })

	var exactStore exactcache.Store
	if opts.useMemoryExact {
		exactStore = exactcache.NewMemoryStore(0)
	} else {
		exactStore = exactcache.NewRedisStoreWithClient(rsv, redisPrefix, time.Second)
	}
	exactRuntime, err := exactcache.NewRuntime(exactStore, exactcache.RuntimeOptions{
		MaxEntryBytes: 1 << 20, DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 64,
	})
	if err != nil {
		tb.Fatalf("exact runtime: %v", err)
	}

	var semStore semantic.Store
	var semRuntime *semantic.Runtime
	var memStore *memSemanticStore
	var pgPool *pgxpool.Pool
	if opts.usePostgres {
		pgStore, pool, cleanupPG := openTempPostgres(tb)
		tb.Cleanup(cleanupPG)
		pgPool = pool
		semStore = pgStore
	} else if opts.ownsStore != nil {
		semStore = opts.ownsStore
	} else {
		memStore = newMemSemanticStore()
		semStore = memStore
	}
	semRuntime, err = semantic.NewRuntime(semantic.Options{
		Store: semStore, Embedder: funcEmbedder(fixedEmbedder),
		Threshold: 0.95, EmbedTimeout: 50 * time.Millisecond, SearchTimeout: time.Second,
		DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 64,
	})
	if err != nil {
		tb.Fatalf("semantic runtime: %v", err)
	}

	sink := &decisionSink{}
	logBuf := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logBuf, nil))
	pipe, err := pipeline.New(pipeline.Options{
		Tenants: tenantStore, RateLimiter: limiter, Budgets: budgetStore,
		Estimator: tokens.NewEstimator(tokens.EstimatorConfig{}), Pricing: priceTable,
		Router: router, Breaker: breaker, Sink: sink, Logger: logger,
		Cache: exactRuntime, Semantic: semRuntime, Epoch: epochTracker,
		Metrics: metrics.NewMemoryRegistry(),
	})
	if err != nil {
		tb.Fatalf("pipeline: %v", err)
	}
	provider := &countingProvider{name: "p1"}
	reg, err := registry.New(map[string]interfaces.Provider{"p1": provider}, map[string]string{"fast": "p1"})
	if err != nil {
		tb.Fatalf("registry: %v", err)
	}
	eng, err := engine.New(engine.Options{
		Resolver: reg, RequestTimeout: 2 * time.Second, MaxInflight: 64,
		QueueWaitTimeout: time.Second, Governance: pipe, Logger: logger,
	})
	if err != nil {
		tb.Fatalf("engine: %v", err)
	}
	adminAuth := middleware.NewAdminAuthenticator([][32]byte{sha256.Sum256([]byte(adminKey))})
	handler := routes.New(routes.Options{
		Logger: logger, MaxBodyBytes: 1 << 20, Registry: reg, Engine: eng,
		Governance: pipe, AdminAuth: adminAuth,
	})
	tb.Cleanup(func() { _ = pipe.Close() })
	return &securityHarness{
		handler: handler, pipe: pipe, provider: provider, sink: sink,
		memStore: memStore, exactRuntime: exactRuntime, semanticRuntime: semRuntime,
		redisServer: server, redisPrefix: redisPrefix, redisClient: rsv,
		logBuf: logBuf, epochPrefix: epochPrefix, pgPool: pgPool,
	}
}

func (h *securityHarness) post(tb TB, body, apiKey string, headers map[string]string) *httptest.ResponseRecorder {
	tb.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

func (h *securityHarness) wait(tb TB) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := h.exactRuntime.Wait(ctx); err != nil {
		tb.Fatalf("wait exact: %v", err)
	}
	if err := h.semanticRuntime.Wait(ctx); err != nil {
		tb.Fatalf("wait semantic: %v", err)
	}
}

func (h *securityHarness) admin(tb TB, method, path, apiKey, body string) *httptest.ResponseRecorder {
	tb.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

func chatBody(prompt string) string {
	encoded, _ := json.Marshal(prompt)
	return fmt.Sprintf(`{"model":"standard","messages":[{"role":"user","content":%s}],"temperature":0,"max_tokens":16}`, encoded)
}

func testTenantBIdenticalPromptMisses(tb TB) {
	h := newSecurityHarness(tb, harnessOptions{})
	body := chatBody("identical prompt across tenants")
	first := h.post(tb, body, tenantAKey, nil)
	if first.Code != http.StatusOK {
		tb.Fatalf("tenant A status=%d body=%s", first.Code, first.Body.String())
	}
	h.wait(tb)
	if h.provider.execute.Load() != 1 {
		tb.Fatalf("tenant A execute=%d want 1", h.provider.execute.Load())
	}
	hit := h.post(tb, body, tenantAKey, nil)
	if hit.Code != http.StatusOK || h.provider.execute.Load() != 1 {
		tb.Fatalf("tenant A should hit cache: status=%d execute=%d", hit.Code, h.provider.execute.Load())
	}
	other := h.post(tb, body, tenantBKey, nil)
	if other.Code != http.StatusOK {
		tb.Fatalf("tenant B status=%d body=%s", other.Code, other.Body.String())
	}
	if h.provider.execute.Load() != 2 {
		tb.Fatalf("tenant B identical prompt must miss: execute=%d", h.provider.execute.Load())
	}
	if strings.Contains(other.Body.String(), "response-1") {
		tb.Fatalf("tenant B received tenant A cached response: %s", other.Body.String())
	}
}

func testForgedTenantHeaderIgnored(tb TB) {
	h := newSecurityHarness(tb, harnessOptions{})
	body := chatBody("forged header prompt")
	warmB := h.post(tb, body, tenantBKey, nil)
	if warmB.Code != http.StatusOK {
		tb.Fatalf("tenant B warm status=%d body=%s", warmB.Code, warmB.Body.String())
	}
	h.wait(tb)
	if h.provider.execute.Load() != 1 {
		tb.Fatalf("tenant B execute=%d want 1", h.provider.execute.Load())
	}
	headers := map[string]string{
		"X-Tenant-ID":       "tenant-b",
		"X-Tenant-Id":       "tenant-b",
		"X-Governor-Tenant": "tenant-b",
	}
	rec := h.post(tb, body, tenantAKey, headers)
	if rec.Code != http.StatusOK {
		tb.Fatalf("tenant A status=%d body=%s", rec.Code, rec.Body.String())
	}
	if h.provider.execute.Load() != 2 {
		tb.Fatalf("forged tenant header caused cross-tenant hit: execute=%d", h.provider.execute.Load())
	}
	if strings.Contains(rec.Body.String(), "response-1") {
		tb.Fatalf("tenant A received tenant B cached response: %s", rec.Body.String())
	}
}

func testEpochBumpMissesBothLayers(tb TB) {
	h := newSecurityHarness(tb, harnessOptions{})
	body := chatBody("epoch invalidation prompt")
	first := h.post(tb, body, tenantAKey, nil)
	if first.Code != http.StatusOK {
		tb.Fatalf("warm status=%d body=%s", first.Code, first.Body.String())
	}
	h.wait(tb)
	if h.memStore.rowCount() != 1 {
		tb.Fatalf("semantic rows=%d want 1", h.memStore.rowCount())
	}
	hit := h.post(tb, body, tenantAKey, nil)
	if hit.Code != http.StatusOK || h.provider.execute.Load() != 1 {
		tb.Fatalf("warm cache hit failed: status=%d execute=%d", hit.Code, h.provider.execute.Load())
	}
	rec := h.admin(tb, http.MethodPost, "/admin/cache/invalidate", adminKey,
		`{"tenant":"tenant-a","scope":"all"}`)
	if rec.Code != http.StatusOK {
		tb.Fatalf("invalidate status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Epoch string `json:"epoch"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || resp.Epoch == "" || resp.Epoch == "1" {
		tb.Fatalf("unexpected invalidate response: %s err=%v", rec.Body.String(), err)
	}
	after := h.post(tb, body, tenantAKey, nil)
	if after.Code != http.StatusOK {
		tb.Fatalf("after bump status=%d body=%s", after.Code, after.Body.String())
	}
	if h.provider.execute.Load() != 2 {
		tb.Fatalf("epoch bump did not miss both layers: execute=%d", h.provider.execute.Load())
	}
	if strings.Contains(after.Body.String(), "response-1") {
		tb.Fatalf("stale response served after epoch bump: %s", after.Body.String())
	}
	h.wait(tb)
	if h.memStore.rowCount() != 2 || h.memStore.epochCount(resp.Epoch) != 1 {
		tb.Fatalf("semantic epoch rows not updated: rows=%d newEpochRows=%d epoch=%s",
			h.memStore.rowCount(), h.memStore.epochCount(resp.Epoch), resp.Epoch)
	}
	// The old exact key is no longer addressable by current epoch, and the
	// semantic filter requires the new epoch.
	foundAudit := false
	for _, decision := range h.sink.snapshot() {
		if decision.Stage == "admin_cache_invalidate" && decision.TenantID == "tenant-a" && decision.Allowed {
			foundAudit = true
			break
		}
	}
	if !foundAudit {
		tb.Fatalf("missing admin invalidate audit event: %+v", h.sink.snapshot())
	}
}

func testAdminRejectsTenantKeys(tb TB) {
	h := newSecurityHarness(tb, harnessOptions{useMemoryExact: true})
	body := `{"tenant":"tenant-a","scope":"all"}`
	for _, key := range []string{tenantAKey, tenantBKey, "", "forged-admin-key"} {
		rec := h.admin(tb, http.MethodPost, "/admin/cache/invalidate", key, body)
		if rec.Code == http.StatusOK {
			tb.Fatalf("admin invalidate accepted key %q: %d %s", key, rec.Code, rec.Body.String())
		}
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusForbidden {
			tb.Fatalf("admin invalidate key %q status=%d want 401/403", key, rec.Code)
		}
	}
	stats := h.admin(tb, http.MethodGet, "/admin/cache/stats?tenant=tenant-a", tenantAKey, "")
	if stats.Code == http.StatusOK {
		tb.Fatalf("admin stats accepted tenant key: %d %s", stats.Code, stats.Body.String())
	}
	okStats := h.admin(tb, http.MethodGet, "/admin/cache/stats?tenant=tenant-a", adminKey, "")
	if okStats.Code != http.StatusOK {
		tb.Fatalf("admin stats with admin key status=%d body=%s", okStats.Code, okStats.Body.String())
	}
	var statsBody map[string]any
	if err := json.Unmarshal(okStats.Body.Bytes(), &statsBody); err != nil {
		tb.Fatalf("stats json: %v", err)
	}
	for _, field := range []string{"hits", "misses", "bypass", "skip_reasons", "saved_cost_estimate"} {
		if _, ok := statsBody[field]; !ok {
			tb.Fatalf("stats missing field %q: %s", field, okStats.Body.String())
		}
	}
	okInv := h.admin(tb, http.MethodPost, "/admin/cache/invalidate", adminKey, body)
	if okInv.Code != http.StatusOK {
		tb.Fatalf("admin invalidate with admin key status=%d body=%s", okInv.Code, okInv.Body.String())
	}
}

func testKeyBuilderNoCrossTenantCollisions(tb TB) {
	params := map[string]json.RawMessage{"temperature": json.RawMessage(`0`), "max_tokens": json.RawMessage(`16`)}
	messages := []exactcache.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}}
	tenants := []string{"tenant-a", "tenant-b", "tenant-ab", "a", "", "tenant\u0000b", "tenant:b"}
	seen := make(map[string]string)
	for _, tenant := range tenants {
		for _, model := range []string{"standard", "fast", "standard\u0000fast", ""} {
			for _, epoch := range []string{"1", "1-1", "1|m:fast:1", ""} {
				for _, policy := range []string{"policy-v1", "policy-v2", ""} {
					key, err := exactcache.BuildKey(exactcache.KeyInput{
						TenantID: tenant, CacheEpoch: epoch, RequestedModel: model,
						PolicyVersion: policy, Params: params, Messages: messages,
					})
					if err != nil {
						tb.Fatalf("build key: %v", err)
					}
					if previous, ok := seen[key]; ok && !sameKeyIdentity(previous, tenant, model, epoch, policy) {
						tb.Fatalf("cross-tenant/input key collision: %q vs %q key=%s", previous, tenant, key)
					}
					seen[key] = fmt.Sprintf("%s|%s|%s|%s", tenant, model, epoch, policy)
				}
			}
		}
	}
	// Distinct tenant pairs must never collide even with identical inputs.
	for i, a := range tenants {
		for _, b := range tenants[i+1:] {
			ka, _ := exactcache.BuildKey(exactcache.KeyInput{TenantID: a, CacheEpoch: "1", RequestedModel: "standard", PolicyVersion: "p", Params: params, Messages: messages})
			kb, _ := exactcache.BuildKey(exactcache.KeyInput{TenantID: b, CacheEpoch: "1", RequestedModel: "standard", PolicyVersion: "p", Params: params, Messages: messages})
			if a != b && ka == kb {
				tb.Fatalf("tenants %q and %q collided", a, b)
			}
		}
	}
}

func sameKeyIdentity(encoded, tenant, model, epoch, policy string) bool {
	return encoded == fmt.Sprintf("%s|%s|%s|%s", tenant, model, epoch, policy)
}

func testSentinelNotInStoresOrLogs(tb TB) {
	const sentinel = "SENTINEL_PROMPT_TEXT_DO_NOT_LEAK_9f3c2a"
	h := newSecurityHarness(tb, harnessOptions{})
	body := chatBody("please process this " + sentinel + " secret prompt")
	rec := h.post(tb, body, tenantAKey, nil)
	if rec.Code != http.StatusOK {
		tb.Fatalf("sentinel request status=%d body=%s", rec.Code, rec.Body.String())
	}
	h.wait(tb)
	// Even a cache hit must not log or store prompt text.
	hit := h.post(tb, body, tenantAKey, nil)
	if hit.Code != http.StatusOK {
		tb.Fatalf("sentinel hit status=%d body=%s", hit.Code, hit.Body.String())
	}
	// Scan Redis values and keys under this test's prefix.
	ctx := context.Background()
	pattern := h.redisPrefix + "*"
	keys, err := h.redisClient.Keys(ctx, pattern).Result()
	if err != nil {
		tb.Fatalf("redis keys: %v", err)
	}
	allEpochKeys, err := h.redisClient.Keys(ctx, h.epochPrefix+"*").Result()
	if err != nil {
		tb.Fatalf("redis epoch keys: %v", err)
	}
	keys = append(keys, allEpochKeys...)
	if len(keys) == 0 {
		tb.Fatalf("no redis keys found for sentinel scan")
	}
	for _, key := range keys {
		if strings.Contains(key, sentinel) {
			tb.Fatalf("sentinel leaked into redis key %q", key)
		}
		val, err := h.redisClient.Get(ctx, key).Result()
		if err == nil && strings.Contains(val, sentinel) {
			tb.Fatalf("sentinel leaked into redis value for key %q", key)
		}
		if err != nil && err != redis.Nil {
			// Non-string types (e.g. hashes) are scanned via DUMP-like fallback.
			raw, dumpErr := h.redisClient.Dump(ctx, key).Result()
			if dumpErr == nil && bytes.Contains([]byte(raw), []byte(sentinel)) {
				tb.Fatalf("sentinel leaked into redis raw value for key %q", key)
			}
		}
	}
	if h.memStore != nil && strings.Contains(h.memStore.dumpForScan(), sentinel) {
		tb.Fatalf("sentinel leaked into semantic store rows")
	}
	if strings.Contains(h.logBuf.String(), sentinel) {
		tb.Fatalf("sentinel leaked into logs: %s", h.logBuf.String())
	}
	decisions, _ := json.Marshal(h.sink.snapshot())
	if strings.Contains(string(decisions), sentinel) {
		tb.Fatalf("sentinel leaked into decision/audit events")
	}
	if req, err := json.Marshal(rec.Body.String()); err == nil && strings.Contains(string(req), sentinel) {
		// Response may contain provider output; mock does not echo prompt. Assert no echo.
		tb.Fatalf("sentinel leaked into response")
	}
	// Scan Postgres rows when a test database is reachable.
	postgresSentinelScan(tb, sentinel)
}

func postgresSentinelScan(tb TB, sentinel string) {
	dsn := strings.TrimSpace(os.Getenv("SEMANTIC_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = "postgres://conflux:conflux@127.0.0.1:5432/conflux?sslmode=disable"
	}
	adminPool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		tb.Logf("postgres unavailable for sentinel scan: %v", err)
		return
	}
	defer adminPool.Close()
	pingCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	err = adminPool.Ping(pingCtx)
	cancel()
	if err != nil {
		tb.Logf("postgres unavailable for sentinel scan: %v", err)
		return
	}
	h := newSecurityHarness(tb, harnessOptions{usePostgres: true})
	body := chatBody("postgres sentinel " + sentinel)
	rec := h.post(tb, body, tenantAKey, nil)
	if rec.Code != http.StatusOK {
		tb.Fatalf("postgres sentinel request status=%d body=%s", rec.Code, rec.Body.String())
	}
	h.wait(tb)
	if h.pgPool == nil {
		tb.Skipf("postgres sentinel scan skipped: temp pool unavailable")
	}
	rows, err := h.pgPool.Query(context.Background(), `
SELECT coalesce(tenant_id,''), coalesce(cache_epoch,''), coalesce(partition_hash,''),
       coalesce(embedding_model_name,''), coalesce(embedding_model_version,''),
       coalesce(served_model,''), coalesce(response_blob::text,''), coalesce(usage::text,'')
FROM semantic_cache_entries`)
	if err != nil {
		tb.Skipf("postgres sentinel row scan skipped: %v", err)
	}
	defer rows.Close()
	rowCount := 0
	for rows.Next() {
		rowCount++
		var cols [8]string
		if err := rows.Scan(&cols[0], &cols[1], &cols[2], &cols[3], &cols[4], &cols[5], &cols[6], &cols[7]); err != nil {
			tb.Fatalf("scan row: %v", err)
		}
		for _, col := range cols {
			if strings.Contains(col, sentinel) {
				tb.Fatalf("sentinel leaked into postgres row column: %q", col)
			}
		}
	}
	if rowCount == 0 {
		tb.Fatalf("postgres sentinel scan found no semantic rows")
	}
}

func openTempPostgres(tb TB) (*semantic.PostgresStore, *pgxpool.Pool, func()) {
	tb.Helper()
	dsn := strings.TrimSpace(os.Getenv("SEMANTIC_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = "postgres://conflux:conflux@127.0.0.1:5432/conflux?sslmode=disable"
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		tb.Skipf("postgres unavailable: %v", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	err = admin.Ping(pingCtx)
	cancel()
	if err != nil {
		admin.Close()
		tb.Skipf("postgres unavailable: %v", err)
	}
	dbName := fmt.Sprintf("security_cache_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+pgxQuoteIdent(dbName)); err != nil {
		admin.Close()
		tb.Skipf("postgres create temp db unavailable: %v", err)
	}
	cleanup := func() {
		_, _ = admin.Exec(context.Background(), `DROP DATABASE IF EXISTS `+pgxQuoteIdent(dbName)+` WITH (FORCE)`)
		admin.Close()
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		cleanup()
		tb.Skipf("postgres parse: %v", err)
	}
	cfg.ConnConfig.Database = dbName
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		cleanup()
		tb.Skipf("postgres temp pool: %v", err)
	}
	dir, err := findMigrationsDir()
	if err != nil {
		pool.Close()
		cleanup()
		tb.Skipf("postgres migrations unavailable: %v", err)
	}
	if err := semantic.ApplyMigrations(ctx, pool, dir); err != nil {
		pool.Close()
		cleanup()
		tb.Skipf("postgres migrations unavailable: %v", err)
	}
	store, err := semantic.NewPostgresStore(semantic.PostgresOptions{
		DSN: withDatabase(dsn, dbName), PoolSize: 4, OpTimeout: time.Second, DialTimeout: time.Second,
	})
	if err != nil {
		pool.Close()
		cleanup()
		tb.Skipf("postgres store: %v", err)
	}
	return store, pool, func() {
		store.Close()
		cleanup()
	}
}

func findMigrationsDir() (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := cwd
	for i := 0; i < 8; i++ {
		candidate := filepath.Join(dir, "database", "migrations")
		if info, statErr := os.Stat(candidate); statErr == nil && info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", fmt.Errorf("database/migrations not found from %s", cwd)
}

func pgxQuoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func withDatabase(dsn, dbName string) string {
	idx := strings.LastIndex(dsn, "/")
	if idx < 0 {
		return dsn
	}
	rest := dsn[idx+1:]
	query := ""
	if q := strings.Index(rest, "?"); q >= 0 {
		query = rest[q:]
	}
	return dsn[:idx+1] + dbName + query
}

var seqCounter atomic.Uint64

func seq() uint64 { return seqCounter.Add(1) }

// Keep unused imports stable while suite grows.
var _ = io.Discard
var _ = sort.Strings
