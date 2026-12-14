package semantic_test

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
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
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
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
)

const p6WorkloadBody = `{"model":"fast","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"max_tokens":16}`
const p6WorkloadStreamBody = `{"model":"fast","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"max_tokens":16,"stream":true}`

type p6Provider struct {
	name    string
	execute atomic.Int32
	stream  atomic.Int32
}

func (p *p6Provider) Name() string { return p.name }
func (p *p6Provider) Execute(_ context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	call := p.execute.Add(1)
	return &interfaces.Response{
		ID: "chatcmpl-p6", Object: "chat.completion", Created: 1700000000,
		Model: req.Model, Role: "assistant", Content: fmt.Sprintf("response-%d", call),
		FinishReason: "stop", Usage: interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, nil
}
func (p *p6Provider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	call := p.stream.Add(1)
	return mock.New(mock.Config{Name: p.name, Content: fmt.Sprintf("stream-%d", call), ChunkCount: 2}).Stream(ctx, req)
}

type p6Tenant struct {
	id  string
	key string
}

type p6MemStore struct {
	mu    sync.Mutex
	rows  []p6Row
	next  int64
	nowFn func() time.Time
}

type p6Row struct {
	id        int64
	tenant    string
	epoch     string
	partition string
	modelVer  string
	embedding []float32
	entry     *exactcache.Entry
	expires   time.Time
}

func newP6MemStore() *p6MemStore { return &p6MemStore{nowFn: time.Now} }

func (s *p6MemStore) Lookup(_ context.Context, query semantic.Query) (*semantic.Match, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	best := -1
	bestSim := -1.0
	for i, row := range s.rows {
		if row.tenant != query.TenantID || row.epoch != query.CacheEpoch || row.partition != query.PartitionHash || row.modelVer != query.EmbeddingModelVersion {
			continue
		}
		if !row.expires.IsZero() && !now.Before(row.expires) {
			continue
		}
		sim := p6Cosine(row.embedding, query.Embedding)
		if sim >= query.Threshold && sim > bestSim {
			bestSim = sim
			best = i
		}
	}
	if best < 0 {
		return nil, semantic.ErrMiss
	}
	row := s.rows[best]
	return &semantic.Match{ID: row.id, Entry: row.entry, Distance: 1 - bestSim, Similarity: bestSim}, nil
}

func (s *p6MemStore) Insert(_ context.Context, input semantic.InsertInput) error {
	entry, err := exactcache.DecodeEntry(input.ResponseBlob)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	s.rows = append(s.rows, p6Row{
		id: s.next, tenant: input.TenantID, epoch: input.CacheEpoch, partition: input.PartitionHash,
		modelVer: input.EmbeddingModelVersion, embedding: append([]float32(nil), input.Embedding...),
		entry: entry, expires: input.ExpiresAt,
	})
	return nil
}

func (s *p6MemStore) IncrementHit(_ context.Context, _ string, _ int64) error { return nil }
func (s *p6MemStore) Close()                                                  {}

func p6Cosine(a, b []float32) float64 {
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

type p6AlwaysMissStore struct{}

func (p6AlwaysMissStore) Get(context.Context, string) (*exactcache.Entry, error) {
	return nil, exactcache.ErrMiss
}
func (p6AlwaysMissStore) Set(context.Context, string, *exactcache.Entry, time.Duration) error {
	return nil
}

type p6Harness struct {
	handler      http.Handler
	pipe         *pipeline.Pipeline
	provider     *p6Provider
	keys         map[string]string
	exactRuntime *exactcache.Runtime
	semRuntime   *semantic.Runtime
}

type p6Options struct {
	tenants          []p6Tenant
	cacheEnabled     bool
	semanticEnabled  bool
	nondeterministic bool
	exactStore       exactcache.Store
	embedder         semantic.Embedder
	semStore         semantic.Store
}

func newP6Harness(t *testing.T, opts p6Options) *p6Harness {
	t.Helper()
	if len(opts.tenants) == 0 {
		opts.tenants = []p6Tenant{{id: "tenant-a", key: "p6-tenant-a-key"}}
	}
	type fileKey struct {
		id     string
		digest [32]byte
		tenant string
	}
	var keys []fileKey
	for i, tenant := range opts.tenants {
		keys = append(keys, fileKey{id: fmt.Sprintf("k%d", i), digest: sha256.Sum256([]byte(tenant.key)), tenant: tenant.id})
	}
	_ = keys
	var tenantsJSON strings.Builder
	tenantsJSON.WriteString(`{"version":"tenants-p6-v1","tenants":[`)
	for i, tenant := range opts.tenants {
		if i > 0 {
			tenantsJSON.WriteByte(',')
		}
		sum := sha256.Sum256([]byte(tenant.key))
		fmt.Fprintf(&tenantsJSON, `{
			"id": %q,
			"key_sha256": %q,
			"allowed_models": ["*"],
			"rate_limit": {"requests_per_second": 1000000, "burst": 1000000, "tokens_per_minute": 1000000000},
			"budget": {"daily_microdollars": 10000000000, "monthly_microdollars": 50000000000, "per_request_microdollars": 10000000000},
			"cache_enabled": true,
			"cache_nondeterministic": %t,
			"cache_tools": false,
			"cache_ttl_seconds": 0,
			"cache_semantic_enabled": %t,
			"cache_semantic_threshold": 0.95
		}`, tenant.id, hex.EncodeToString(sum[:]), opts.nondeterministic, opts.semanticEnabled)
	}
	tenantsJSON.WriteString(`]}`)
	tenantStore, err := authorization.Parse([]byte(tenantsJSON.String()))
	if err != nil {
		t.Fatal(err)
	}
	priceTable, err := pricing.Parse([]byte(`{
		"version": "pricing-v1",
		"models": {
			"fast": {"provider": "p1", "input_microdollars_per_million_tokens": 1000000, "output_microdollars_per_million_tokens": 2000000},
			"cheap": {"provider": "p1", "input_microdollars_per_million_tokens": 100000, "output_microdollars_per_million_tokens": 200000},
			"big": {"provider": "p1", "input_microdollars_per_million_tokens": 2000000, "output_microdollars_per_million_tokens": 4000000}
		}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(`{
		"version": "policy-p6-v1",
		"strategy": "static",
		"static_map": {"standard": "fast"},
		"fallback_chain": ["cheap", "big", "fast"],
		"context_windows": {"fast": 100000, "cheap": 100000, "big": 100000}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	budgetLimits := make(map[string]budgets.Limits, len(opts.tenants))
	rateLimits := make(map[string]enforcement.RateLimit, len(opts.tenants))
	keysMap := make(map[string]string, len(opts.tenants))
	for _, tenant := range opts.tenants {
		budgetLimits[tenant.id] = budgets.Limits{DailyMicros: 10000000000, MonthlyMicros: 50000000000, PerRequestMicros: 10000000000}
		rateLimits[tenant.id] = enforcement.RateLimit{RequestsPerSecond: 1000000, Burst: 1000000, TokensPerMinute: 1000000000}
		keysMap[tenant.id] = tenant.key
	}
	budgetStore, err := budgets.NewMemoryStore(budgetLimits)
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := enforcement.NewMemoryRateLimiter(rateLimits)
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000})
	if err != nil {
		t.Fatal(err)
	}
	var exactRuntime *exactcache.Runtime
	if opts.cacheEnabled {
		store := opts.exactStore
		if store == nil {
			store = exactcache.NewMemoryStore(0)
		}
		exactRuntime, err = exactcache.NewRuntime(store, exactcache.RuntimeOptions{
			MaxEntryBytes: 1 << 20, DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 4096,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	var semRuntime *semantic.Runtime
	if opts.semanticEnabled {
		if opts.embedder == nil {
			opts.embedder = funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
				return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
			})
		}
		if opts.semStore == nil {
			opts.semStore = newP6MemStore()
		}
		semRuntime, err = semantic.NewRuntime(semantic.Options{
			Store: opts.semStore, Embedder: opts.embedder, Threshold: 0.95,
			EmbedTimeout: 100 * time.Millisecond, SearchTimeout: time.Second,
			DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 4096,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants: tenantStore, RateLimiter: limiter, Budgets: budgetStore,
		Estimator: tokens.NewEstimator(tokens.EstimatorConfig{}), Pricing: priceTable,
		Router: router, Breaker: breaker, Sink: pipeline.SinkFunc(func(pipeline.PolicyDecision) {}),
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Cache:  exactRuntime, Semantic: semRuntime, Epoch: invalidation.NewMemoryEpoch("1"),
		Metrics: metrics.NewMemoryRegistry(),
	})
	if err != nil {
		t.Fatal(err)
	}
	provider := &p6Provider{name: "p1"}
	reg, err := registry.New(map[string]interfaces.Provider{"p1": provider}, map[string]string{"fast": "p1", "cheap": "p1", "big": "p1"})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New(engine.Options{
		Resolver: reg, RequestTimeout: 5 * time.Second, MaxInflight: 128,
		QueueWaitTimeout: time.Second, Governance: pipe, Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := routes.New(routes.Options{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), MaxBodyBytes: 1 << 20,
		Registry: reg, Engine: eng, Governance: pipe,
	})
	t.Cleanup(func() { _ = pipe.Close() })
	return &p6Harness{handler: handler, pipe: pipe, provider: provider, keys: keysMap, exactRuntime: exactRuntime, semRuntime: semRuntime}
}

type p6Writer struct {
	header    http.Header
	status    int
	firstByte time.Time
	started   time.Time
}

func (w *p6Writer) Header() http.Header        { return w.header }
func (w *p6Writer) WriteHeader(statusCode int) { w.status = statusCode }
func (w *p6Writer) Write(p []byte) (int, error) {
	if w.firstByte.IsZero() {
		w.firstByte = time.Now()
	}
	return len(p), nil
}
func (w *p6Writer) Flush() {}

type p6Body struct{ *bytes.Reader }

func (b *p6Body) Close() error { return nil }

type p6Runner struct {
	h       *p6Harness
	key     string
	body    *p6Body
	req     *http.Request
	writer  *p6Writer
	payload []byte
}

func newP6Runner(t *testing.T, h *p6Harness, key string, payload []byte) *p6Runner {
	r := &p6Runner{h: h, key: key, writer: &p6Writer{header: make(http.Header)}, payload: payload}
	r.body = &p6Body{Reader: bytes.NewReader(nil)}
	r.req = &http.Request{
		Method: http.MethodPost, URL: &url.URL{Path: "/v1/chat/completions"},
		Header: make(http.Header), Body: r.body, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
	r.req.Header.Set("Authorization", "Bearer "+key)
	r.req.Header.Set("Content-Type", "application/json")
	return r
}

func (r *p6Runner) run(t testing.TB) time.Duration {
	r.body.Reset(r.payload)
	r.req.ContentLength = int64(len(r.payload))
	r.writer.status = 0
	r.writer.firstByte = time.Time{}
	r.writer.started = time.Now()
	start := r.writer.started
	r.h.handler.ServeHTTP(r.writer, r.req)
	elapsed := time.Since(start)
	if r.writer.status != http.StatusOK {
		t.Fatalf("unexpected status %d", r.writer.status)
	}
	return elapsed
}

func (r *p6Runner) runStreamTTFC(t testing.TB) time.Duration {
	r.body.Reset(r.payload)
	r.req.ContentLength = int64(len(r.payload))
	r.writer.status = 0
	r.writer.firstByte = time.Time{}
	start := time.Now()
	r.handler().ServeHTTP(r.writer, r.req)
	if r.writer.status != http.StatusOK {
		t.Fatalf("unexpected stream status %d", r.writer.status)
	}
	ttfc := r.writer.firstByte.Sub(start)
	if ttfc <= 0 {
		ttfc = time.Since(start)
	}
	return ttfc
}

func (r *p6Runner) handler() http.Handler { return r.h.handler }

func (h *p6Harness) wait(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if h.exactRuntime != nil {
		if err := h.exactRuntime.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if h.semRuntime != nil {
		if err := h.semRuntime.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func (h *p6Harness) post(t testing.TB, key, body string) *httptest.ResponseRecorder {
	return h.postHeaders(t, key, body, nil)
}

func (h *p6Harness) postHeaders(t testing.TB, key, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

type p6Result struct {
	name     string
	p50      time.Duration
	p99      time.Duration
	nsPerOp  float64
	allocsOp float64
}

func p6Measure(t *testing.T, name string, runner *p6Runner, warmup, iterations int) p6Result {
	t.Helper()
	for i := 0; i < warmup; i++ {
		runner.run(t)
	}
	runtime.GC()
	durations := make([]time.Duration, iterations)
	var total time.Duration
	for i := 0; i < iterations; i++ {
		d := runner.run(t)
		durations[i] = d
		total += d
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	allocs := testing.AllocsPerRun(100, func() { runner.run(t) })
	return p6Result{name: name, p50: durations[len(durations)*50/100], p99: durations[len(durations)*99/100],
		nsPerOp: float64(total.Nanoseconds()) / float64(iterations), allocsOp: allocs}
}

func p6MeasureTTFC(t *testing.T, name string, runner *p6Runner, warmup, iterations int) p6Result {
	t.Helper()
	for i := 0; i < warmup; i++ {
		runner.runStreamTTFC(t)
	}
	runtime.GC()
	durations := make([]time.Duration, iterations)
	var total time.Duration
	for i := 0; i < iterations; i++ {
		d := runner.runStreamTTFC(t)
		durations[i] = d
		total += d
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	allocs := testing.AllocsPerRun(100, func() { runner.runStreamTTFC(t) })
	return p6Result{name: name, p50: durations[len(durations)*50/100], p99: durations[len(durations)*99/100],
		nsPerOp: float64(total.Nanoseconds()) / float64(iterations), allocsOp: allocs}
}

func p6Percentile(samples []time.Duration, pct float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * pct)
	return sorted[idx]
}

func p6CPUModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			if _, value, ok := strings.Cut(line, ":"); ok {
				return strings.TrimSpace(value)
			}
		}
	}
	return "unknown"
}

func p6Phase5Reference() string {
	path := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "baseline", "phase5.txt")
	data, err := os.ReadFile(path)
	if err != nil {
		return "unavailable"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "config=INTEL_ENABLED=false") {
			return line
		}
	}
	return "unavailable"
}

func TestPhase6CacheReport(t *testing.T) {
	if os.Getenv("WRITE_PHASE6_BASELINE") != "1" {
		t.Skip("set WRITE_PHASE6_BASELINE=1 to regenerate benchmarks/baseline/phase6.txt")
	}
	key := "p6-tenant-a-key"

	// a) no cache
	noCache := newP6Harness(t, p6Options{})
	noCacheRunner := newP6Runner(t, noCache, key, []byte(p6WorkloadBody))
	a := p6Measure(t, "no_cache", noCacheRunner, 200, 5000)

	// b) exact cache hit
	exactHit := newP6Harness(t, p6Options{cacheEnabled: true, nondeterministic: true})
	exactWarm := exactHit.post(t, key, p6WorkloadBody)
	if exactWarm.Code != http.StatusOK {
		t.Fatalf("exact warm status=%d body=%s", exactWarm.Code, exactWarm.Body.String())
	}
	exactHit.wait(t)
	exactRunner := newP6Runner(t, exactHit, key, []byte(p6WorkloadBody))
	b := p6Measure(t, "exact_hit", exactRunner, 200, 5000)
	if exactHit.provider.execute.Load() != 1 {
		t.Fatalf("exact hit called provider: execute=%d", exactHit.provider.execute.Load())
	}

	// c) semantic hit (HTTP + runtime breakdown)
	semHit := newP6Harness(t, p6Options{cacheEnabled: true, semanticEnabled: true, nondeterministic: true})
	semWarmBody := `{"model":"fast","messages":[{"role":"user","content":"semantic warm prompt"}],"temperature":0.2,"max_tokens":16}`
	semWarm := semHit.post(t, key, semWarmBody)
	if semWarm.Code != http.StatusOK {
		t.Fatalf("semantic warm status=%d body=%s", semWarm.Code, semWarm.Body.String())
	}
	semHit.wait(t)
	const semIters = 500
	semBodies := make([][]byte, semIters)
	for i := 0; i < semIters; i++ {
		semBodies[i] = []byte(fmt.Sprintf(`{"model":"fast","messages":[{"role":"user","content":"paraphrase unique %d"}],"temperature":0.2,"max_tokens":16}`, i))
	}
	// Warm runner/body machinery with first body (exact miss + semantic hit).
	semRunner := newP6Runner(t, semHit, key, semBodies[0])
	for i := 0; i < 50; i++ {
		semRunner.payload = semBodies[i%semIters]
		semRunner.run(t)
	}
	runtime.GC()
	semDurations := make([]time.Duration, semIters)
	var semTotal time.Duration
	for i := 0; i < semIters; i++ {
		semRunner.payload = semBodies[i]
		d := semRunner.run(t)
		semDurations[i] = d
		semTotal += d
	}
	semAllocIdx := 0
	semAllocs := testing.AllocsPerRun(50, func() {
		semRunner.payload = semBodies[semAllocIdx]
		semAllocIdx = (semAllocIdx + 1) % semIters
		semRunner.run(t)
	})
	c := p6Result{name: "semantic_hit_http", p50: p6Percentile(semDurations, 0.50),
		p99: p6Percentile(semDurations, 0.99), nsPerOp: float64(semTotal.Nanoseconds()) / float64(semIters), allocsOp: semAllocs}
	if semHit.provider.execute.Load() != 1 {
		t.Fatalf("semantic hit called provider: execute=%d", semHit.provider.execute.Load())
	}

	// Semantic runtime lookup breakdown (embed / search / total).
	temp := 0.2
	maxTokens := 16
	req := &interfaces.Request{
		Model: "fast", Messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"paraphrase unique 1"`)}},
		Params: interfaces.Params{Temperature: &temp, MaxTokens: &maxTokens},
	}
	input, ok, err := semantic.BuildRequestInput("tenant-a", "1", "fast", req)
	if err != nil || !ok {
		t.Fatalf("semantic breakdown input ok=%v err=%v", ok, err)
	}
	lookup := semantic.LookupInput{
		TenantID: "tenant-a", CacheEpoch: "1", RequestedModel: "fast",
		PartitionHash: input.Partition.Hash(), FinalUserText: input.FinalUserText, Threshold: 0.95,
	}
	const breakdownIters = 500
	var embedSamples, searchSamples, totalSamples []time.Duration
	for i := 0; i < 50; i++ {
		res := semHit.semRuntime.Lookup(context.Background(), lookup)
		if !res.Hit {
			t.Fatalf("breakdown warmup miss reason=%s", res.Reason)
		}
	}
	for i := 0; i < breakdownIters; i++ {
		res := semHit.semRuntime.Lookup(context.Background(), lookup)
		if !res.Hit {
			t.Fatalf("breakdown miss reason=%s", res.Reason)
		}
		embedSamples = append(embedSamples, res.EmbedLatency)
		searchSamples = append(searchSamples, res.SearchLatency)
		totalSamples = append(totalSamples, res.TotalLatency)
	}

	// d) miss with caching on (overhead vs a)
	missHarness := newP6Harness(t, p6Options{
		cacheEnabled: true, nondeterministic: true,
		exactStore: p6AlwaysMissStore{},
	})
	missRunner := newP6Runner(t, missHarness, key, []byte(p6WorkloadBody))
	d := p6Measure(t, "miss_caching_on", missRunner, 200, 5000)
	missHarness.wait(t)

	// e) stream hit time to first chunk
	streamHarness := newP6Harness(t, p6Options{cacheEnabled: true, nondeterministic: true})
	streamWarm := streamHarness.post(t, key, p6WorkloadStreamBody)
	if streamWarm.Code != http.StatusOK {
		t.Fatalf("stream warm status=%d body=%s", streamWarm.Code, streamWarm.Body.String())
	}
	streamHarness.wait(t)
	streamRunner := newP6Runner(t, streamHarness, key, []byte(p6WorkloadStreamBody))
	e := p6MeasureTTFC(t, "stream_hit_ttfc", streamRunner, 100, 1000)
	if streamHarness.provider.stream.Load() != 1 || streamHarness.provider.execute.Load() != 0 {
		t.Fatalf("stream hit called provider: stream=%d execute=%d",
			streamHarness.provider.stream.Load(), streamHarness.provider.execute.Load())
	}

	// Hit rate and saved cost on the replay fixture (two passes: warm + repeat).
	replayKeys := []p6Tenant{{id: "tenant-a", key: "p6-replay-a"}, {id: "tenant-limited", key: "p6-replay-limited"}}
	replayHarness := newP6Harness(t, p6Options{
		tenants: replayKeys, cacheEnabled: true, semanticEnabled: true, nondeterministic: true,
		embedder: funcEmbedder(func(_ context.Context, text string) (semantic.Embedding, error) {
			return semantic.Embedding{Values: evalEmbed(text), ModelName: "eval-bow", ModelVersion: "eval-v1"}, nil
		}),
	})
	replay := loadReplayFixture(t)
	type replayReq struct {
		tenant string
		key    string
		body   string
	}
	replayReqs := make([]replayReq, 0, len(replay.Requests))
	for _, r := range replay.Requests {
		text := fmt.Sprintf("%s %s %s messages %d tokens %d %d tags %s",
			r.Name, r.TenantID, r.Model, r.MessageCount, r.EstimatedPromptTokens,
			r.EstimatedCompletionTokens, strings.Join(r.Tags, " "))
		content, _ := json.Marshal(text)
		messages := []map[string]string{{"role": "user", "content": string(content)}}
		encodedMessages, _ := json.Marshal(messages)
		body := fmt.Sprintf(`{"model":%q,"messages":%s,"temperature":0,"max_tokens":16}`, r.Model, encodedMessages)
		key := replayHarness.keys[r.TenantID]
		replayReqs = append(replayReqs, replayReq{tenant: r.TenantID, key: key, body: body})
	}
	replayHitTotal := int64(0)
	replayMissTotal := int64(0)
	replaySaved := int64(0)
	replaySecondHits := int64(0)
	prevHits := map[string]int64{}
	prevMiss := map[string]int64{}
	prevSaved := map[string]int64{}
	for pass := 0; pass < 2; pass++ {
		for _, rr := range replayReqs {
			rec := replayHarness.post(t, rr.key, rr.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("replay pass=%d status=%d body=%s", pass, rec.Code, rec.Body.String())
			}
		}
		replayHarness.wait(t)
		passHits := int64(0)
		for _, tenant := range replayKeys {
			s := replayHarness.pipe.CacheStats(tenant.id)
			passHits += s.Hits - prevHits[tenant.id]
			replayHitTotal += s.Hits - prevHits[tenant.id]
			replayMissTotal += s.Misses - prevMiss[tenant.id]
			replaySaved += s.SavedCostEstimate - prevSaved[tenant.id]
			prevHits[tenant.id] = s.Hits
			prevMiss[tenant.id] = s.Misses
			prevSaved[tenant.id] = s.SavedCostEstimate
		}
		if pass == 1 {
			replaySecondHits = passHits
		}
	}
	totalReplay := int64(len(replayReqs) * 2)
	overallReplayHitRate := float64(replayHitTotal) / float64(totalReplay)
	secondPassHitRate := float64(replaySecondHits) / float64(len(replayReqs))

	// Hit rate and saved cost on the paraphrase set.
	paraHarness := newP6Harness(t, p6Options{
		cacheEnabled: true, semanticEnabled: true, nondeterministic: true,
		embedder: funcEmbedder(func(_ context.Context, text string) (semantic.Embedding, error) {
			return semantic.Embedding{Values: evalEmbed(text), ModelName: "eval-bow", ModelVersion: "eval-v1"}, nil
		}),
	})
	dataset := loadParaphraseDataset(t)
	paraKey := paraHarness.keys["tenant-a"]
	for _, pair := range dataset.Pairs {
		content, _ := json.Marshal(pair.Base)
		body := fmt.Sprintf(`{"model":"fast","messages":[{"role":"user","content":%s}],"temperature":0,"max_tokens":16}`, content)
		rec := paraHarness.postHeaders(t, paraKey, body, map[string]string{exactcache.CacheHeader: "refresh"})
		if rec.Code != http.StatusOK {
			t.Fatalf("paraphrase base %s status=%d body=%s", pair.ID, rec.Code, rec.Body.String())
		}
	}
	paraHarness.wait(t)
	beforeStats := paraHarness.pipe.CacheStats("tenant-a")
	paraHits := int64(0)
	paraMisses := int64(0)
	paraSaved := int64(0)
	for _, pair := range dataset.Pairs {
		content, _ := json.Marshal(pair.Paraphrase)
		body := fmt.Sprintf(`{"model":"fast","messages":[{"role":"user","content":%s}],"temperature":0,"max_tokens":16}`, content)
		rec := paraHarness.post(t, paraKey, body)
		if rec.Code != http.StatusOK {
			t.Fatalf("paraphrase query %s status=%d body=%s", pair.ID, rec.Code, rec.Body.String())
		}
	}
	paraHarness.wait(t)
	afterStats := paraHarness.pipe.CacheStats("tenant-a")
	paraHits = afterStats.Hits - beforeStats.Hits
	paraMisses = afterStats.Misses - beforeStats.Misses
	paraSaved = afterStats.SavedCostEstimate - beforeStats.SavedCostEstimate
	paraHitRate := float64(paraHits) / float64(len(dataset.Pairs))

	overheadNs := d.nsPerOp - a.nsPerOp
	overheadPct := 0.0
	if a.nsPerOp > 0 {
		overheadPct = overheadNs / a.nsPerOp * 100
	}
	var out strings.Builder
	out.WriteString("Phase 6 cache benchmark\n")
	out.WriteString("host_cpu: " + p6CPUModel() + "\n")
	out.WriteString("workload: POST /v1/chat/completions model=fast max_tokens=16 temperature=0.2 messages=[user:hi] (mock provider, full governance pipeline; same request as phase5.txt)\n")
	out.WriteString("stores: exact=in-memory, semantic=in-memory cosine scan, embed=in-process deterministic fake\n")
	out.WriteString("iterations: no_cache=5000 exact_hit=5000 miss_caching_on=5000 semantic_hit=500 stream_hit=1000; warmup=100-200; allocs via testing.AllocsPerRun(50-100)\n")
	out.WriteString("phase5_reference: " + p6Phase5Reference() + "\n")
	out.WriteString(fmt.Sprintf("a=no_cache p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f\n",
		a.p50.Nanoseconds(), a.p99.Nanoseconds(), float64(a.p50.Nanoseconds())/1000, float64(a.p99.Nanoseconds())/1000, a.nsPerOp, a.allocsOp))
	out.WriteString(fmt.Sprintf("b=exact_hit p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f provider_calls=%d\n",
		b.p50.Nanoseconds(), b.p99.Nanoseconds(), float64(b.p50.Nanoseconds())/1000, float64(b.p99.Nanoseconds())/1000, b.nsPerOp, b.allocsOp, exactHit.provider.execute.Load()))
	out.WriteString(fmt.Sprintf("c=semantic_hit_http p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f provider_calls=%d\n",
		c.p50.Nanoseconds(), c.p99.Nanoseconds(), float64(c.p50.Nanoseconds())/1000, float64(c.p99.Nanoseconds())/1000, c.nsPerOp, c.allocsOp, semHit.provider.execute.Load()))
	out.WriteString(fmt.Sprintf("c_breakdown_embed p50_us=%.2f p99_us=%.2f samples=%d\n",
		float64(p6Percentile(embedSamples, 0.50))/1000, float64(p6Percentile(embedSamples, 0.99))/1000, breakdownIters))
	out.WriteString(fmt.Sprintf("c_breakdown_search p50_us=%.2f p99_us=%.2f samples=%d\n",
		float64(p6Percentile(searchSamples, 0.50))/1000, float64(p6Percentile(searchSamples, 0.99))/1000, breakdownIters))
	out.WriteString(fmt.Sprintf("c_breakdown_total p50_us=%.2f p99_us=%.2f samples=%d\n",
		float64(p6Percentile(totalSamples, 0.50))/1000, float64(p6Percentile(totalSamples, 0.99))/1000, breakdownIters))
	out.WriteString(fmt.Sprintf("d=miss_caching_on p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f\n",
		d.p50.Nanoseconds(), d.p99.Nanoseconds(), float64(d.p50.Nanoseconds())/1000, float64(d.p99.Nanoseconds())/1000, d.nsPerOp, d.allocsOp))
	out.WriteString(fmt.Sprintf("d_overhead_vs_a: delta_ns_per_op=%.1f delta_pct=%.2f allocs_delta=%.1f\n",
		overheadNs, overheadPct, d.allocsOp-a.allocsOp))
	out.WriteString(fmt.Sprintf("e=stream_hit_ttfc p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f provider_calls=%d\n",
		e.p50.Nanoseconds(), e.p99.Nanoseconds(), float64(e.p50.Nanoseconds())/1000, float64(e.p99.Nanoseconds())/1000, e.nsPerOp, e.allocsOp, streamHarness.provider.stream.Load()+streamHarness.provider.execute.Load()))
	out.WriteString(fmt.Sprintf("hit_rate_replay_fixture: requests=%d passes=2 cache_hits=%d cache_misses=%d overall_hit_rate=%.4f second_pass_hit_rate=%.4f saved_cost_estimate_micros=%d\n",
		len(replayReqs), replayHitTotal, replayMissTotal, overallReplayHitRate, secondPassHitRate, replaySaved))
	out.WriteString(fmt.Sprintf("hit_rate_paraphrase_set: queries=%d cache_hits=%d cache_misses=%d hit_rate=%.4f saved_cost_estimate_micros=%d\n",
		len(dataset.Pairs), paraHits, paraMisses, paraHitRate, paraSaved))
	out.WriteString("targets: none claimed; report-only data\n")

	reportPath := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "baseline", "phase6.txt")
	if err := os.MkdirAll(filepath.Dir(reportPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reportPath, []byte(out.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log("\n" + out.String())
}
