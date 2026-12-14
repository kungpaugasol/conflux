package routes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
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
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
)

const (
	telKeyMain     = "tel-key-main"
	telKeyLimited  = "tel-key-limited"
	telKeyRate     = "tel-key-rate"
	telKeyBudget   = "tel-key-budget"
	telKeySentinel = "sk-SENTINEL-API-KEY-4d2e8a"
)

type auditFailSink struct{}

func (auditFailSink) Record(pipeline.PolicyDecision) {}

func (auditFailSink) PreflightAudit() error { return errors.New("audit unavailable") }

type telHarness struct {
	handler      http.Handler
	cacheRuntime *exactcache.Runtime
}

func telTenantJSON(sentinelKey string) string {
	type tenant struct {
		id      string
		key     string
		allowed []string
		rps     float64
		burst   int
		tpm     int
		daily   int64
		monthly int64
		perReq  int64
	}
	tenants := []tenant{
		{id: "tenant-a", key: telKeyMain, allowed: []string{"*"}, rps: 100000, burst: 100000, tpm: 1000000000, daily: 1000000000, monthly: 5000000000, perReq: 1000000000},
		{id: "tenant-limited", key: telKeyLimited, allowed: []string{"fast"}, rps: 100000, burst: 100000, tpm: 1000000000, daily: 1000000000, monthly: 5000000000, perReq: 1000000000},
		{id: "tenant-rate", key: telKeyRate, allowed: []string{"*"}, rps: 1, burst: 1, tpm: 1000000000, daily: 1000000000, monthly: 5000000000, perReq: 1000000000},
		{id: "tenant-budget", key: telKeyBudget, allowed: []string{"*"}, rps: 100000, burst: 100000, tpm: 1000000000, daily: 1, monthly: 1, perReq: 1},
	}
	if sentinelKey != "" {
		tenants = append(tenants, tenant{id: "tenant-sentinel", key: sentinelKey, allowed: []string{"*"}, rps: 100000, burst: 100000, tpm: 1000000000, daily: 1000000000, monthly: 5000000000, perReq: 1000000000})
	}
	var b strings.Builder
	b.WriteString(`{"version":"tenants-tel-v1","tenants":[`)
	for i, tn := range tenants {
		if i > 0 {
			b.WriteByte(',')
		}
		allowed, _ := json.Marshal(tn.allowed)
		fmt.Fprintf(&b, `{"id":%q,"key_sha256":%q,"allowed_models":%s,`+
			`"rate_limit":{"requests_per_second":%v,"burst":%d,"tokens_per_minute":%d},`+
			`"budget":{"daily_microdollars":%d,"monthly_microdollars":%d,"per_request_microdollars":%d},`+
			`"cache_enabled":true,"cache_nondeterministic":false,"cache_tools":false,"cache_ttl_seconds":0}`,
			tn.id, keyHash(tn.key), string(allowed), tn.rps, tn.burst, tn.tpm, tn.daily, tn.monthly, tn.perReq)
	}
	b.WriteString(`]}`)
	return b.String()
}

func newTelHarness(t *testing.T, tel *metrics.Telemetry, tracer *traces.Tracer, sentinelKey string, sink pipeline.DecisionSink, useCache bool) *telHarness {
	t.Helper()
	tenantStore, err := authorization.Parse([]byte(telTenantJSON(sentinelKey)))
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
	tenants := tenantStore.Tenants()
	limits := make(map[string]budgets.Limits, len(tenants))
	rateLimits := make(map[string]enforcement.RateLimit, len(tenants))
	for _, tn := range tenants {
		limits[tn.ID] = budgets.Limits{DailyMicros: tn.Budget.DailyMicros, MonthlyMicros: tn.Budget.MonthlyMicros, PerRequestMicros: tn.Budget.PerRequestMicros}
		rateLimits[tn.ID] = enforcement.RateLimit{RequestsPerSecond: tn.RateLimit.RequestsPerSecond, Burst: tn.RateLimit.Burst, TokensPerMinute: tn.RateLimit.TokensPerMinute}
	}
	budgetStore, err := budgets.NewMemoryStore(limits)
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := enforcement.NewMemoryRateLimiter(rateLimits)
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{ConsecutiveFailures: 1000, MinRequests: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if sink == nil {
		sink = pipeline.SinkFunc(func(pipeline.PolicyDecision) {})
	}
	var cacheRuntime *exactcache.Runtime
	if useCache {
		cacheRuntime, err = exactcache.NewRuntime(exactcache.NewMemoryStore(0), exactcache.RuntimeOptions{
			MaxEntryBytes: 1 << 20, DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 64,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants: tenantStore, RateLimiter: limiter, Budgets: budgetStore,
		Estimator: tokens.NewEstimator(tokens.EstimatorConfig{}), Pricing: priceTable,
		Router: router, Breaker: breaker, Sink: sink,
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Metrics: tel, Tracer: tracer,
		Cache: cacheRuntime, Epoch: invalidation.NewMemoryEpoch("1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	mockProvider := mock.New(mock.Config{Name: "p1", Content: "mock response", ChunkCount: 2})
	providers := map[string]interfaces.Provider{"p1": mockProvider, "p2": mock.New(mock.Config{Name: "p2", Content: "mock cheap", ChunkCount: 2})}
	reg, err := registry.New(providers, map[string]string{"fast": "p1", "cheap": "p2", "big": "p1"})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New(engine.Options{
		Resolver: reg, RequestTimeout: 2 * time.Second, MaxInflight: 64, QueueWaitTimeout: time.Second,
		Observer: &metrics.EngineObserver{Telemetry: tel}, ProviderDuration: metrics.RecordProviderDuration,
		Governance: pipe, Tracer: tracer, Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := New(Options{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), MaxBodyBytes: 1 << 20,
		Registry: reg, Engine: eng, Governance: pipe, Telemetry: tel, Tracer: tracer,
	})
	t.Cleanup(func() { _ = pipe.Close() })
	return &telHarness{handler: handler, cacheRuntime: cacheRuntime}
}

func (h *telHarness) chat(t *testing.T, key, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

func TestMetricsExpositionMixedWorkload(t *testing.T) {
	tel, err := metrics.New(metrics.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())
	h := newTelHarness(t, tel, nil, "", nil, true)

	bodyHi := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":16}`
	if rec := h.chat(t, telKeyMain, bodyHi, nil); rec.Code != http.StatusOK {
		t.Fatalf("first status=%d body=%s", rec.Code, rec.Body.String())
	}
	if h.cacheRuntime != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = h.cacheRuntime.Wait(ctx)
		cancel()
	}
	if rec := h.chat(t, telKeyMain, bodyHi, nil); rec.Code != http.StatusOK {
		t.Fatalf("cached status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := h.chat(t, telKeyMain, `{"model":"fast","messages":[{"role":"user","content":"stream me"}],"stream":true}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("stream status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := h.chat(t, "", bodyHi, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("auth status=%d", rec.Code)
	}
	if rec := h.chat(t, telKeyLimited, `{"model":"big","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("authz status=%d body=%s", rec.Code, rec.Body.String())
	}
	rateBody := `{"model":"fast","messages":[{"role":"user","content":"rate"}],"max_tokens":16}`
	_ = h.chat(t, telKeyRate, rateBody, nil)
	if rec := h.chat(t, telKeyRate, rateBody, nil); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("rate status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := h.chat(t, telKeyBudget, `{"model":"fast","messages":[{"role":"user","content":"budget"}],"max_tokens":16}`, nil); rec.Code != http.StatusPaymentRequired {
		t.Fatalf("budget status=%d body=%s", rec.Code, rec.Body.String())
	}
	failHarness := newTelHarness(t, tel, nil, "", auditFailSink{}, false)
	if rec := failHarness.chat(t, telKeyMain, bodyHi, nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("audit unavailable status=%d body=%s", rec.Code, rec.Body.String())
	}
	tel.IntelligenceCall("RecommendRoute", "ok", "", 0.002)
	tel.IntelligenceCall("RecommendRoute", "fallback", "timeout", 0.02)
	tel.AuditEventDropped("queue_full")
	tel.AuditGap(1)
	tel.SetEventQueueDepth(3)
	tel.SetWALBytes(1024)
	tel.SetShipperLag(1.5)
	tel.ObserveLedgerAppend(0.004)
	tel.SetAnchorAge(2.5)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status=%d", rec.Code)
	}
	text := rec.Body.String()
	expected := []string{
		"requests_total", "request_duration_seconds", "gateway_overhead_seconds",
		"ttft_seconds", "inflight", "governance_rejections_total",
		"budget_reserved_micro_usd_total", "budget_settled_micro_usd_total",
		"breaker_state", "intelligence_call_duration_seconds", "intelligence_fallbacks_total",
		"cache_hits_total", "cache_misses_total", "cache_skips_total", "cache_saved_micro_usd_total",
		"event_queue_depth", "wal_bytes", "audit_events_dropped_total", "audit_gap_total",
		"shipper_lag_seconds", "ledger_append_seconds", "anchor_age_seconds",
	}
	for _, name := range expected {
		if !strings.Contains(text, name) {
			t.Errorf("metrics missing %q", name)
		}
	}
	for _, code := range []string{"401", "402", "403", "429", "503", "audit_unavailable"} {
		want := fmt.Sprintf(`governance_rejections_total{code=%q}`, code)
		if !strings.Contains(text, want) {
			t.Errorf("metrics missing %s", want)
		}
	}
	if !strings.Contains(text, `provider="p1"`) || !strings.Contains(text, `model="fast"`) {
		t.Errorf("metrics missing request provider/model labels")
	}
	if !strings.Contains(text, `cache="hit_exact"`) {
		t.Errorf("metrics missing cache hit label: %s", text)
	}
}

func TestSentinelScanSpansAndMetrics(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	defer tp.Shutdown(context.Background())
	traceProvider := traces.NewFromTracerProvider(tp, true)
	tel, err := metrics.New(metrics.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())
	h := newTelHarness(t, tel, traceProvider.Tracer(), telKeySentinel, nil, false)
	const promptSentinel = "SENTINEL_PROMPT_DO_NOT_LEAK_7a1c"
	body := fmt.Sprintf(`{"model":"fast","messages":[{"role":"user","content":"please %s secret"}],"temperature":0,"max_tokens":16}`, promptSentinel)
	if rec := h.chat(t, telKeySentinel, body, nil); rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := tp.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	spans := exporter.GetSpans()
	if len(spans) == 0 {
		t.Fatal("expected exported spans")
	}
	var spanDump strings.Builder
	names := map[string]bool{}
	for _, span := range spans {
		names[span.Name] = true
		spanDump.WriteString(span.Name)
		for _, attr := range span.Attributes {
			key := string(attr.Key)
			if key == "authorization" || key == "api_key" || strings.EqualFold(key, "Authorization") {
				t.Fatalf("span recorded sensitive attribute key %q", key)
			}
			spanDump.WriteString(key)
			spanDump.WriteString(attr.Value.AsString())
		}
		for _, ev := range span.Events {
			spanDump.WriteString(ev.Name)
			for _, attr := range ev.Attributes {
				spanDump.WriteString(string(attr.Key))
				spanDump.WriteString(attr.Value.AsString())
			}
		}
	}
	if strings.Contains(spanDump.String(), promptSentinel) || strings.Contains(spanDump.String(), telKeySentinel) {
		t.Fatalf("sentinel leaked into spans: %s", spanDump.String())
	}
	for _, want := range []string{"http.request", "stage.authn", "stage.route", "stage.cache_lookup", "stage.reserve", "stage.execute", "stage.settle", "stage.event_enqueue"} {
		if !names[want] {
			t.Errorf("missing span %q; got %v", want, names)
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	if strings.Contains(rec.Body.String(), promptSentinel) || strings.Contains(rec.Body.String(), telKeySentinel) {
		t.Fatal("sentinel leaked into metrics")
	}
}
