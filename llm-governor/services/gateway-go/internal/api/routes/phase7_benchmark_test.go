package routes

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
)

const p7WorkloadBody = `{"model":"fast","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"max_tokens":16}`

type p7Provider struct {
	name    string
	execute atomic.Int32
}

func (p *p7Provider) Name() string { return p.name }
func (p *p7Provider) Execute(_ context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	call := p.execute.Add(1)
	return &interfaces.Response{
		ID: "chatcmpl-p7", Object: "chat.completion", Created: 1700000000,
		Model: req.Model, Role: "assistant", Content: fmt.Sprintf("response-%d", call),
		FinishReason: "stop", Usage: interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, nil
}
func (p *p7Provider) Stream(context.Context, *interfaces.Request) (interfaces.StreamReader, error) {
	return nil, fmt.Errorf("stream not used")
}

type p7Mode struct {
	name        string
	metricsOnly bool
	traceRatio  float64
}

type p7BenchHarness struct {
	handler http.Handler
	cleanup func()
}

func newP7Harness(b testing.TB, mode p7Mode) *p7BenchHarness {
	b.Helper()
	keySum := sha256.Sum256([]byte("p6-tenant-a-key"))
	tenantsJSON := fmt.Sprintf(`{"version":"tenants-p7-v1","tenants":[{
		"id":"tenant-a","key_sha256":%q,"allowed_models":["*"],
		"rate_limit":{"requests_per_second":1000000,"burst":1000000,"tokens_per_minute":1000000000},
		"budget":{"daily_microdollars":10000000000,"monthly_microdollars":50000000000,"per_request_microdollars":10000000000},
		"cache_enabled":false,"cache_nondeterministic":false,"cache_tools":false,"cache_ttl_seconds":0
	}]}`, hex.EncodeToString(keySum[:]))
	tenantStore, err := authorization.Parse([]byte(tenantsJSON))
	if err != nil {
		b.Fatal(err)
	}
	priceTable, err := pricing.Parse([]byte(`{"version":"pricing-v1","models":{
		"fast":{"provider":"p1","input_microdollars_per_million_tokens":1000000,"output_microdollars_per_million_tokens":2000000},
		"cheap":{"provider":"p1","input_microdollars_per_million_tokens":100000,"output_microdollars_per_million_tokens":200000},
		"big":{"provider":"p1","input_microdollars_per_million_tokens":2000000,"output_microdollars_per_million_tokens":4000000}}}`))
	if err != nil {
		b.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(`{"version":"policy-p6-v1","strategy":"static","static_map":{"standard":"fast"},"fallback_chain":["cheap","big","fast"],"context_windows":{"fast":100000,"cheap":100000,"big":100000}}`))
	if err != nil {
		b.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		b.Fatal(err)
	}
	limits := map[string]budgets.Limits{"tenant-a": {DailyMicros: 10000000000, MonthlyMicros: 50000000000, PerRequestMicros: 10000000000}}
	budgetStore, err := budgets.NewMemoryStore(limits)
	if err != nil {
		b.Fatal(err)
	}
	rateLimits := map[string]enforcement.RateLimit{"tenant-a": {RequestsPerSecond: 1000000, Burst: 1000000, TokensPerMinute: 1000000000}}
	limiter, err := enforcement.NewMemoryRateLimiter(rateLimits)
	if err != nil {
		b.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{ConsecutiveFailures: 1000, MinRequests: 100000})
	if err != nil {
		b.Fatal(err)
	}
	var (
		tel      *metrics.Telemetry
		tracer   *traces.Tracer
		tp       *sdktrace.TracerProvider
		cleanups []func()
	)
	if mode.metricsOnly || mode.traceRatio > 0 {
		tel, err = metrics.New(metrics.Config{})
		if err != nil {
			b.Fatal(err)
		}
		cleanups = append(cleanups, func() { _ = tel.Shutdown(context.Background()) })
	}
	if mode.traceRatio > 0 {
		tp = sdktrace.NewTracerProvider(
			sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(mode.traceRatio))),
			sdktrace.WithBatcher(discardSpanExporter{}, sdktrace.WithMaxQueueSize(100000)),
		)
		tracer = traces.NewFromTracerProvider(tp, true).Tracer()
		cleanups = append(cleanups, func() { _ = tp.Shutdown(context.Background()) })
	}
	var metricsRegistry metrics.Registry
	if tel != nil {
		metricsRegistry = tel
	} else {
		metricsRegistry = metrics.NewMemoryRegistry()
	}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants: tenantStore, RateLimiter: limiter, Budgets: budgetStore,
		Estimator: tokens.NewEstimator(tokens.EstimatorConfig{}), Pricing: priceTable,
		Router: router, Breaker: breaker,
		Logger:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Metrics: metricsRegistry, Tracer: tracer,
	})
	if err != nil {
		b.Fatal(err)
	}
	cleanups = append(cleanups, func() { _ = pipe.Close() })
	provider := &p7Provider{name: "p1"}
	reg, err := registry.New(map[string]interfaces.Provider{"p1": provider}, map[string]string{"fast": "p1", "cheap": "p1", "big": "p1"})
	if err != nil {
		b.Fatal(err)
	}
	engOpts := engine.Options{
		Resolver: reg, RequestTimeout: 5 * time.Second, MaxInflight: 128,
		QueueWaitTimeout: time.Second, Governance: pipe, Tracer: tracer,
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}
	if tel != nil {
		engOpts.Observer = &metrics.EngineObserver{Telemetry: tel}
		engOpts.ProviderDuration = metrics.RecordProviderDuration
	}
	eng, err := engine.New(engOpts)
	if err != nil {
		b.Fatal(err)
	}
	handler := New(Options{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), MaxBodyBytes: 1 << 20,
		Registry: reg, Engine: eng, Governance: pipe, Telemetry: tel, Tracer: tracer,
	})
	return &p7BenchHarness{
		handler: handler,
		cleanup: func() {
			for _, fn := range cleanups {
				fn()
			}
		},
	}
}

type discardSpanExporter struct{}

func (discardSpanExporter) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error { return nil }
func (discardSpanExporter) Shutdown(context.Context) error                             { return nil }

type p7Writer struct {
	header http.Header
	status int
}

func (w *p7Writer) Header() http.Header         { return w.header }
func (w *p7Writer) WriteHeader(statusCode int)  { w.status = statusCode }
func (w *p7Writer) Write(p []byte) (int, error) { return len(p), nil }
func (w *p7Writer) Flush()                      {}

type p7Body struct{ *bytes.Reader }

func (b *p7Body) Close() error { return nil }

type p7Runner struct {
	handler http.Handler
	body    *p7Body
	req     *http.Request
	writer  *p7Writer
	payload []byte
}

func newP7Runner(h http.Handler) *p7Runner {
	payload := []byte(p7WorkloadBody)
	r := &p7Runner{handler: h, writer: &p7Writer{header: make(http.Header)}, payload: payload}
	r.body = &p7Body{Reader: bytes.NewReader(nil)}
	r.req = &http.Request{
		Method: http.MethodPost, URL: &url.URL{Path: "/v1/chat/completions"},
		Header: make(http.Header), Body: r.body, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
	r.req.Header.Set("Authorization", "Bearer p6-tenant-a-key")
	r.req.Header.Set("Content-Type", "application/json")
	return r
}

func (r *p7Runner) run(tb testing.TB) time.Duration {
	r.body.Reset(r.payload)
	r.req.ContentLength = int64(len(r.payload))
	r.writer.status = 0
	start := time.Now()
	r.handler.ServeHTTP(r.writer, r.req)
	elapsed := time.Since(start)
	if r.writer.status != http.StatusOK {
		tb.Fatalf("unexpected status %d", r.writer.status)
	}
	return elapsed
}

type p7Result struct {
	name     string
	p50, p99 time.Duration
	nsPerOp  float64
	allocsOp float64
}

func measureP7(tb testing.TB, name string, runner *p7Runner, warmup, iterations int) p7Result {
	tb.Helper()
	for i := 0; i < warmup; i++ {
		runner.run(tb)
	}
	runtime.GC()
	durations := make([]time.Duration, iterations)
	var total time.Duration
	for i := 0; i < iterations; i++ {
		d := runner.run(tb)
		durations[i] = d
		total += d
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	allocs := testing.AllocsPerRun(100, func() { runner.run(tb) })
	return p7Result{
		name: name, p50: durations[len(durations)*50/100], p99: durations[len(durations)*99/100],
		nsPerOp: float64(total.Nanoseconds()) / float64(iterations), allocsOp: allocs,
	}
}

func cpuModelP7() string {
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

func phase6ReferenceP7() string {
	path := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "baseline", "phase6.txt")
	data, err := os.ReadFile(path)
	if err != nil {
		return "unavailable"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "a=no_cache") {
			return line
		}
	}
	return "unavailable"
}

func parsePhase6Reference(line string) (p50, p99, nsPerOp, allocs float64, ok bool) {
	re := regexp.MustCompile(`p50_ns=([0-9]+) p99_ns=([0-9]+) p50_us=[0-9.]+ p99_us=[0-9.]+ ns_per_op=([0-9.]+) allocs_per_op=([0-9.]+)`)
	m := re.FindStringSubmatch(line)
	if len(m) != 5 {
		return 0, 0, 0, 0, false
	}
	p50, _ = strconv.ParseFloat(m[1], 64)
	p99, _ = strconv.ParseFloat(m[2], 64)
	nsPerOp, _ = strconv.ParseFloat(m[3], 64)
	allocs, _ = strconv.ParseFloat(m[4], 64)
	return p50, p99, nsPerOp, allocs, true
}

func TestPhase7TelemetryBenchmark(t *testing.T) {
	if os.Getenv("WRITE_PHASE7_TELEMETRY_BENCH") != "1" {
		t.Skip("set WRITE_PHASE7_TELEMETRY_BENCH=1 to regenerate benchmarks/gateway/phase7-telemetry.txt")
	}
	const warmup = 200
	const iterations = 5000
	modes := []p7Mode{
		{name: "telemetry_off"},
		{name: "metrics_only", metricsOnly: true},
		{name: "metrics_traces_1pct", metricsOnly: true, traceRatio: 0.01},
		{name: "metrics_traces_100pct", metricsOnly: true, traceRatio: 1.0},
	}
	results := make(map[string]p7Result, len(modes))
	for _, mode := range modes {
		bh := newP7Harness(t, mode)
		runner := newP7Runner(bh.handler)
		results[mode.name] = measureP7(t, mode.name, runner, warmup, iterations)
		bh.cleanup()
	}
	labels := map[string]string{
		"telemetry_off":         "a",
		"metrics_only":          "b",
		"metrics_traces_1pct":   "c",
		"metrics_traces_100pct": "d",
	}
	var out strings.Builder
	out.WriteString("Phase 7 telemetry overhead benchmark\n")
	out.WriteString("host_cpu: " + cpuModelP7() + "\n")
	out.WriteString("workload: POST /v1/chat/completions model=fast max_tokens=16 temperature=0.2 messages=[user:hi] (mock provider, full governance pipeline; same request as phase6.txt)\n")
	out.WriteString(fmt.Sprintf("iterations: warmup=%d iterations=%d; allocs via testing.AllocsPerRun(100)\n", warmup, iterations))
	phase6Line := phase6ReferenceP7()
	out.WriteString("phase6_reference: " + phase6Line + "\n")
	out.WriteString("configs: a=telemetry off (phase6 metrics registry only); b=prometheus metrics only; c=metrics + sdk traces ratio=0.01; d=metrics + sdk traces ratio=1.00 (async discard OTLP-style exporter)\n")
	order := []string{"telemetry_off", "metrics_only", "metrics_traces_1pct", "metrics_traces_100pct"}
	for _, key := range order {
		r := results[key]
		out.WriteString(fmt.Sprintf("%s=%s p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f\n",
			labels[key], key, r.p50.Nanoseconds(), r.p99.Nanoseconds(),
			float64(r.p50.Nanoseconds())/1000, float64(r.p99.Nanoseconds())/1000,
			r.nsPerOp, r.allocsOp))
	}
	base := results["telemetry_off"]
	for _, key := range []string{"metrics_only", "metrics_traces_1pct", "metrics_traces_100pct"} {
		r := results[key]
		deltaPct := 0.0
		if base.nsPerOp > 0 {
			deltaPct = (r.nsPerOp - base.nsPerOp) / base.nsPerOp * 100
		}
		out.WriteString(fmt.Sprintf("%s_delta_vs_a: delta_ns_per_op=%.1f delta_pct=%.2f allocs_delta=%.1f p50_delta_ns=%d p99_delta_ns=%d\n",
			labels[key], r.nsPerOp-base.nsPerOp, deltaPct, r.allocsOp-base.allocsOp,
			r.p50.Nanoseconds()-base.p50.Nanoseconds(), r.p99.Nanoseconds()-base.p99.Nanoseconds()))
	}
	if refP50, refP99, refNs, refAllocs, ok := parsePhase6Reference(phase6Line); ok {
		deltaPct := 0.0
		if refNs > 0 {
			deltaPct = (base.nsPerOp - refNs) / refNs * 100
		}
		out.WriteString(fmt.Sprintf("a_delta_vs_phase6: p50_delta_ns=%d p99_delta_ns=%d delta_ns_per_op=%.1f delta_pct=%.2f allocs_delta=%.1f\n",
			base.p50.Nanoseconds()-int64(refP50), base.p99.Nanoseconds()-int64(refP99),
			base.nsPerOp-refNs, deltaPct, base.allocsOp-refAllocs))
	}
	out.WriteString("targets: none claimed; report-only data\n")

	path := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "gateway", "phase7-telemetry.txt")
	if err := os.WriteFile(path, []byte(out.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(out.String())
}
