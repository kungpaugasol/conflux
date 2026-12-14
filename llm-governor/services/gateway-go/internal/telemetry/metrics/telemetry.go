package metrics

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// EnvTenantLabel toggles the optional tenant_id metric label.
const EnvTenantLabel = "METRICS_TENANT_LABEL"

// Config controls Prometheus telemetry behavior.
type Config struct {
	TenantLabel bool
}

// LoadConfigFromEnv reads metrics configuration from the environment.
func LoadConfigFromEnv() (Config, error) {
	cfg := Config{TenantLabel: false}
	if raw := strings.TrimSpace(os.Getenv(EnvTenantLabel)); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("invalid %s %q: %w", EnvTenantLabel, raw, err)
		}
		cfg.TenantLabel = value
	}
	return cfg, nil
}

// Telemetry owns OpenTelemetry metric instruments exported through the
// Prometheus exporter and served at GET /metrics.
type Telemetry struct {
	tenantLabel bool
	registry    *prometheus.Registry
	handler     http.Handler
	mp          *sdkmetric.MeterProvider
	inflight    atomic.Int64

	requestsTotal        metric.Int64Counter
	requestDuration      metric.Float64Histogram
	gatewayOverhead      metric.Float64Histogram
	ttft                 metric.Float64Histogram
	inflightGauge        metric.Int64Gauge
	governanceRejections metric.Int64Counter
	budgetReserved       metric.Int64Counter
	budgetSettled        metric.Int64Counter
	breakerState         metric.Int64Gauge
	intelCallDuration    metric.Float64Histogram
	intelFallbacks       metric.Int64Counter
	cacheHits            metric.Int64Counter
	cacheMisses          metric.Int64Counter
	cacheSkips           metric.Int64Counter
	cacheSaved           metric.Int64Counter
	eventQueueDepth      metric.Int64Gauge
	walBytes             metric.Int64Gauge
	auditEventsDropped   metric.Int64Counter
	auditGap             metric.Int64Counter
	shipperLag           metric.Float64Gauge
	ledgerAppend         metric.Float64Histogram
	anchorAge            metric.Float64Gauge
}

// New builds a Prometheus-backed telemetry surface.
func New(cfg Config) (*Telemetry, error) {
	reg := prometheus.NewRegistry()
	exporter, err := otelprom.New(
		otelprom.WithRegisterer(reg),
		otelprom.WithoutTargetInfo(),
		otelprom.WithoutScopeInfo(),
	)
	if err != nil {
		return nil, fmt.Errorf("metrics: create prometheus exporter: %w", err)
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter))
	meter := mp.Meter("github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics")
	t := &Telemetry{
		tenantLabel: cfg.TenantLabel,
		registry:    reg,
		mp:          mp,
	}
	if t.requestsTotal, err = meter.Int64Counter("requests_total"); err != nil {
		return nil, err
	}
	if t.requestDuration, err = meter.Float64Histogram("request_duration_seconds", metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30)); err != nil {
		return nil, err
	}
	if t.gatewayOverhead, err = meter.Float64Histogram("gateway_overhead_seconds", metric.WithExplicitBucketBoundaries(0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1)); err != nil {
		return nil, err
	}
	if t.ttft, err = meter.Float64Histogram("ttft_seconds", metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5)); err != nil {
		return nil, err
	}
	if t.inflightGauge, err = meter.Int64Gauge("inflight"); err != nil {
		return nil, err
	}
	if t.governanceRejections, err = meter.Int64Counter("governance_rejections_total"); err != nil {
		return nil, err
	}
	if t.budgetReserved, err = meter.Int64Counter("budget_reserved_micro_usd_total"); err != nil {
		return nil, err
	}
	if t.budgetSettled, err = meter.Int64Counter("budget_settled_micro_usd_total"); err != nil {
		return nil, err
	}
	if t.breakerState, err = meter.Int64Gauge("breaker_state"); err != nil {
		return nil, err
	}
	if t.intelCallDuration, err = meter.Float64Histogram("intelligence_call_duration_seconds", metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1)); err != nil {
		return nil, err
	}
	if t.intelFallbacks, err = meter.Int64Counter("intelligence_fallbacks_total"); err != nil {
		return nil, err
	}
	if t.cacheHits, err = meter.Int64Counter("cache_hits_total"); err != nil {
		return nil, err
	}
	if t.cacheMisses, err = meter.Int64Counter("cache_misses_total"); err != nil {
		return nil, err
	}
	if t.cacheSkips, err = meter.Int64Counter("cache_skips_total"); err != nil {
		return nil, err
	}
	if t.cacheSaved, err = meter.Int64Counter("cache_saved_micro_usd_total"); err != nil {
		return nil, err
	}
	if t.eventQueueDepth, err = meter.Int64Gauge("event_queue_depth"); err != nil {
		return nil, err
	}
	if t.walBytes, err = meter.Int64Gauge("wal_bytes"); err != nil {
		return nil, err
	}
	if t.auditEventsDropped, err = meter.Int64Counter("audit_events_dropped_total"); err != nil {
		return nil, err
	}
	if t.auditGap, err = meter.Int64Counter("audit_gap_total"); err != nil {
		return nil, err
	}
	if t.shipperLag, err = meter.Float64Gauge("shipper_lag_seconds"); err != nil {
		return nil, err
	}
	if t.ledgerAppend, err = meter.Float64Histogram("ledger_append_seconds", metric.WithExplicitBucketBoundaries(0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1)); err != nil {
		return nil, err
	}
	if t.anchorAge, err = meter.Float64Gauge("anchor_age_seconds"); err != nil {
		return nil, err
	}
	t.handler = promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
	t.initZeroSeries()
	return t, nil
}

func (t *Telemetry) initZeroSeries() {
	ctx := context.Background()
	t.inflightGauge.Record(ctx, 0)
	t.eventQueueDepth.Record(ctx, 0)
	t.walBytes.Record(ctx, 0)
	t.shipperLag.Record(ctx, 0)
	t.anchorAge.Record(ctx, 0)
	t.auditGap.Add(ctx, 0)
	t.budgetReserved.Add(ctx, 0)
	t.budgetSettled.Add(ctx, 0)
	t.cacheSaved.Add(ctx, 0)
	t.auditEventsDropped.Add(ctx, 0, metric.WithAttributeSet(attribute.NewSet(attribute.String("reason", "none"))))
	t.intelFallbacks.Add(ctx, 0, metric.WithAttributeSet(attribute.NewSet(attribute.String("reason", "none"))))
	t.ledgerAppend.Record(ctx, 0)
}

// Handler returns the Prometheus HTTP handler.
func (t *Telemetry) Handler() http.Handler {
	if t == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			w.WriteHeader(http.StatusOK)
		})
	}
	return t.handler
}

// Registry returns the Prometheus registry (for tests and diagnostics).
func (t *Telemetry) Registry() *prometheus.Registry {
	if t == nil {
		return nil
	}
	return t.registry
}

// Shutdown flushes and closes the meter provider.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if t == nil || t.mp == nil {
		return nil
	}
	return t.mp.Shutdown(ctx)
}

// Snapshot implements the Phase 3 Registry interface.
func (t *Telemetry) Snapshot() map[string]int64 {
	return map[string]int64{}
}

// RecordRequest records per-request counters and latency histograms.
func (t *Telemetry) RecordRequest(ctx context.Context, status int, duration time.Duration) {
	if t == nil {
		return
	}
	state := RequestStateFromContext(ctx)
	provider, model, cache, outcome, tenant := "unknown", "unknown", "none", outcomeForStatus(status), ""
	overhead := duration
	if state != nil {
		if state.Provider != "" {
			provider = boundedLabel(state.Provider)
		}
		if state.Model != "" {
			model = boundedLabel(state.Model)
		}
		if state.CacheOutcome != "" {
			cache = sanitizeCache(state.CacheOutcome)
		}
		if state.TenantID != "" {
			tenant = state.TenantID
		}
		overhead = duration - state.ProviderDuration()
		if overhead < 0 {
			overhead = 0
		}
	}
	measureCtx := context.Background()
	if ctx != nil {
		measureCtx = ctx
	}
	reqKVs := []attribute.KeyValue{
		attribute.String("provider", provider),
		attribute.String("model", model),
		attribute.String("outcome", outcome),
		attribute.String("cache", cache),
	}
	if t.tenantLabel && tenant != "" {
		reqKVs = append(reqKVs, attribute.String("tenant_id", tenant))
	}
	t.requestsTotal.Add(measureCtx, 1, metric.WithAttributeSet(attribute.NewSet(reqKVs...)))
	durKVs := []attribute.KeyValue{
		attribute.String("provider", provider),
		attribute.String("model", model),
		attribute.String("outcome", outcome),
	}
	t.requestDuration.Record(measureCtx, duration.Seconds(), metric.WithAttributeSet(attribute.NewSet(durKVs...)))
	overKVs := []attribute.KeyValue{
		attribute.String("provider", provider),
		attribute.String("model", model),
	}
	t.gatewayOverhead.Record(measureCtx, overhead.Seconds(), metric.WithAttributeSet(attribute.NewSet(overKVs...)))
	if isGovernanceRejectionStatus(status) {
		t.GovernanceRejection(strconv.Itoa(status))
	}
}

// ObserveTTFT records streaming time to first token.
func (t *Telemetry) ObserveTTFT(ctx context.Context, provider, model string, seconds float64) {
	if t == nil || seconds < 0 {
		return
	}
	if provider == "" {
		provider = "unknown"
	}
	if model == "" {
		model = "unknown"
	}
	t.ttft.Record(context.Background(), seconds, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("provider", boundedLabel(provider)),
		attribute.String("model", boundedLabel(model)),
	)))
}

// InflightAdd updates the inflight gauge.
func (t *Telemetry) InflightAdd(delta int64) {
	if t == nil {
		return
	}
	for {
		old := t.inflight.Load()
		next := old + delta
		if next < 0 {
			next = 0
		}
		if t.inflight.CompareAndSwap(old, next) {
			t.inflightGauge.Record(context.Background(), next)
			return
		}
	}
}

// GovernanceRejection increments governance rejections for a bounded code.
func (t *Telemetry) GovernanceRejection(code string) {
	if t == nil {
		return
	}
	code = sanitizeRejectionCode(code)
	t.governanceRejections.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("code", code),
	)))
}

// BudgetReserved adds micro-USD reserved.
func (t *Telemetry) BudgetReserved(micros int64) {
	if t == nil || micros <= 0 {
		return
	}
	t.budgetReserved.Add(context.Background(), micros)
}

// BudgetSettled adds micro-USD settled.
func (t *Telemetry) BudgetSettled(micros int64) {
	if t == nil || micros <= 0 {
		return
	}
	t.budgetSettled.Add(context.Background(), micros)
}

// SetBreakerState sets breaker_state for provider+model (0 closed, 1 half_open, 2 open).
func (t *Telemetry) SetBreakerState(provider, model, state string) {
	if t == nil {
		return
	}
	if provider == "" {
		provider = "unknown"
	}
	if model == "" {
		model = "unknown"
	}
	value := int64(0)
	switch strings.ToLower(state) {
	case "open":
		value = 2
	case "half_open":
		value = 1
	}
	t.breakerState.Record(context.Background(), value, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("provider", boundedLabel(provider)),
		attribute.String("model", boundedLabel(model)),
	)))
}

// IntelligenceCall records one advisory call and optional fallback reason.
func (t *Telemetry) IntelligenceCall(method, outcome, fallbackReason string, seconds float64) {
	if t == nil {
		return
	}
	if method == "" {
		method = "unknown"
	}
	outcome = sanitizeIntelOutcome(outcome)
	if fallbackReason != "" {
		t.IntelligenceFallback(fallbackReason)
	}
	t.intelCallDuration.Record(context.Background(), math.Max(0, seconds), metric.WithAttributeSet(attribute.NewSet(
		attribute.String("method", boundedLabel(method)),
		attribute.String("outcome", outcome),
	)))
}

// IntelligenceFallback increments intelligence fallback reasons.
func (t *Telemetry) IntelligenceFallback(reason string) {
	if t == nil {
		return
	}
	reason = sanitizeFallbackReason(reason)
	t.intelFallbacks.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("reason", reason),
	)))
}

// Add maps Phase 3 Counter calls from cache metrics to Prometheus instruments.
func (t *Telemetry) Add(name string, labels Labels, delta int64) {
	if t == nil || delta == 0 {
		return
	}
	ctx := context.Background()
	switch name {
	case "cache.hits":
		layer := sanitizeLayer(labels["layer"])
		kvs := []attribute.KeyValue{attribute.String("layer", layer)}
		if t.tenantLabel && labels["tenant"] != "" {
			kvs = append(kvs, attribute.String("tenant_id", labels["tenant"]))
		}
		t.cacheHits.Add(ctx, delta, metric.WithAttributeSet(attribute.NewSet(kvs...)))
	case "cache.misses":
		layer := sanitizeLayer(labels["layer"])
		kvs := []attribute.KeyValue{attribute.String("layer", layer)}
		if t.tenantLabel && labels["tenant"] != "" {
			kvs = append(kvs, attribute.String("tenant_id", labels["tenant"]))
		}
		t.cacheMisses.Add(ctx, delta, metric.WithAttributeSet(attribute.NewSet(kvs...)))
	case "cache.skips", "cache.bypass":
		reason := sanitizeCacheReason(labels["reason"])
		kvs := []attribute.KeyValue{
			attribute.String("layer", "all"),
			attribute.String("reason", reason),
		}
		if t.tenantLabel && labels["tenant"] != "" {
			kvs = append(kvs, attribute.String("tenant_id", labels["tenant"]))
		}
		t.cacheSkips.Add(ctx, delta, metric.WithAttributeSet(attribute.NewSet(kvs...)))
	case "cache.saved_cost_micros":
		t.cacheSaved.Add(ctx, delta)
	case "audit_gap_total":
		t.AuditGap(delta)
	case "audit_events_dropped_total":
		reason := sanitizeAuditReason(labels["reason"])
		for i := int64(0); i < delta; i++ {
			t.auditEventsDropped.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
				attribute.String("reason", reason),
			)))
		}
	}
}

// AuditEventDropped increments the audit drop counter for a bounded reason.
func (t *Telemetry) AuditEventDropped(reason string) {
	if t == nil {
		return
	}
	reason = sanitizeAuditReason(reason)
	t.auditEventsDropped.Add(context.Background(), 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("reason", reason),
	)))
}

// AuditGap increments the audit gap counter.
func (t *Telemetry) AuditGap(delta int64) {
	if t == nil || delta <= 0 {
		return
	}
	t.auditGap.Add(context.Background(), delta)
}

// SetEventQueueDepth sets audit event pipeline queue depth.
func (t *Telemetry) SetEventQueueDepth(depth int64) {
	if t == nil {
		return
	}
	if depth < 0 {
		depth = 0
	}
	t.eventQueueDepth.Record(context.Background(), depth)
}

// SetWALBytes sets WAL bytes on disk.
func (t *Telemetry) SetWALBytes(bytes int64) {
	if t == nil {
		return
	}
	if bytes < 0 {
		bytes = 0
	}
	t.walBytes.Record(context.Background(), bytes)
}

// SetShipperLag sets shipper lag in seconds.
func (t *Telemetry) SetShipperLag(seconds float64) {
	if t == nil {
		return
	}
	t.shipperLag.Record(context.Background(), math.Max(0, seconds))
}

// ObserveLedgerAppend records audit ledger append latency.
func (t *Telemetry) ObserveLedgerAppend(seconds float64) {
	if t == nil {
		return
	}
	t.ledgerAppend.Record(context.Background(), math.Max(0, seconds))
}

// SetAnchorAge sets audit anchor age in seconds.
func (t *Telemetry) SetAnchorAge(seconds float64) {
	if t == nil {
		return
	}
	t.anchorAge.Record(context.Background(), math.Max(0, seconds))
}

func outcomeForStatus(status int) string {
	switch {
	case status >= 200 && status < 300:
		return "ok"
	case status == 401 || status == 402 || status == 403 || status == 429 || status == 503:
		return "rejected"
	case status == 499:
		return "canceled"
	case status >= 400 && status < 500:
		return "client_error"
	case status >= 500:
		return "error"
	default:
		return "unknown"
	}
}

func isGovernanceRejectionStatus(status int) bool {
	switch status {
	case 401, 402, 403, 429, 503:
		return true
	default:
		return false
	}
}

func boundedLabel(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	if len(value) > 128 || strings.ContainsAny(value, "\r\n\x00") {
		return "other"
	}
	return value
}

func sanitizeLayer(layer string) string {
	switch strings.ToLower(strings.TrimSpace(layer)) {
	case "exact":
		return "exact"
	case "semantic":
		return "semantic"
	case "all":
		return "all"
	default:
		return "other"
	}
}

func sanitizeCache(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "hit_exact", "hit_semantic", "miss_exact", "miss_semantic", "miss", "hit", "skip", "bypass", "none":
		return strings.ToLower(strings.TrimSpace(value))
	default:
		return "other"
	}
}

var cacheReasonAllowlist = map[string]struct{}{
	"cache_disabled": {}, "epoch_unavailable": {}, "key_error": {},
	"tenant_cache_disabled": {}, "nondeterministic": {}, "tools_present": {},
	"n_gt_1": {}, "invalid_temperature": {}, "invalid_ttl": {},
	"invalid_max_entry_bytes": {}, "header_bypass": {}, "header_refresh": {},
	"miss": {}, "missing_model": {}, "stale_model_not_allowed": {},
	"embedder_unavailable": {}, "empty_text": {}, "embed_timeout": {},
	"embed_error": {}, "embed_invalid": {}, "store_unavailable": {},
	"disabled": {}, "timeout": {}, "other": {}, "none": {},
}

func sanitizeCacheReason(reason string) string {
	reason = strings.ToLower(strings.TrimSpace(reason))
	if _, ok := cacheReasonAllowlist[reason]; ok {
		return reason
	}
	return "other"
}

var auditReasonAllowlist = map[string]struct{}{
	"queue_full": {}, "closed": {}, "write_error": {}, "encode_error": {},
	"io_error": {}, "wal_full": {}, "wal_error": {}, "fsync_error": {},
	"gap_queue_full": {}, "timeout": {}, "disk_full": {},
	"serialize_error": {}, "unsupported": {}, "other": {}, "none": {},
}

func sanitizeAuditReason(reason string) string {
	reason = strings.ToLower(strings.TrimSpace(reason))
	if _, ok := auditReasonAllowlist[reason]; ok {
		return reason
	}
	return "other"
}

var fallbackReasonAllowlist = map[string]struct{}{
	"disabled": {}, "invalid_request": {}, "max_inflight": {},
	"breaker_open": {}, "timeout": {}, "canceled": {}, "error": {},
	"invalid_response": {}, "unavailable": {}, "none": {}, "other": {},
}

func sanitizeFallbackReason(reason string) string {
	reason = strings.ToLower(strings.TrimSpace(reason))
	if _, ok := fallbackReasonAllowlist[reason]; ok {
		return reason
	}
	return "other"
}

func sanitizeRejectionCode(code string) string {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "401", "402", "403", "429", "503", "audit_unavailable":
		return strings.ToLower(strings.TrimSpace(code))
	default:
		return "other"
	}
}

func sanitizeIntelOutcome(outcome string) string {
	switch strings.ToLower(strings.TrimSpace(outcome)) {
	case "ok", "fallback", "error", "timeout", "canceled":
		return strings.ToLower(strings.TrimSpace(outcome))
	default:
		return "other"
	}
}
