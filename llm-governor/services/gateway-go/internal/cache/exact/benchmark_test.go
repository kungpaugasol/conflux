package exact_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

type phase6Writer struct {
	header http.Header
	status int
}

func (w *phase6Writer) Header() http.Header         { return w.header }
func (w *phase6Writer) WriteHeader(statusCode int)  { w.status = statusCode }
func (w *phase6Writer) Write(p []byte) (int, error) { return len(p), nil }
func (w *phase6Writer) Flush()                      {}

type phase6Runner struct {
	h       *cacheHarness
	body    *reusableBody
	req     *http.Request
	writer  *phase6Writer
	payload []byte
}

type reusableBody struct{ *bytes.Reader }

func (b *reusableBody) Close() error { return nil }

func newPhase6Runner(t testing.TB, h *cacheHarness, payload []byte) *phase6Runner {
	t.Helper()
	r := &phase6Runner{h: h, writer: &phase6Writer{header: make(http.Header)}, payload: payload}
	r.body = &reusableBody{Reader: bytes.NewReader(nil)}
	r.req = &http.Request{
		Method: http.MethodPost, URL: &url.URL{Path: "/v1/chat/completions"},
		Header: make(http.Header), Body: r.body, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
	r.req.Header.Set("Authorization", "Bearer "+cacheTestAPIKey)
	r.req.Header.Set("Content-Type", "application/json")
	return r
}

func (r *phase6Runner) run(t testing.TB) time.Duration {
	r.body.Reset(r.payload)
	r.req.ContentLength = int64(len(r.payload))
	r.writer.status = 0
	start := time.Now()
	r.h.handler.ServeHTTP(r.writer, r.req)
	elapsed := time.Since(start)
	if r.writer.status != http.StatusOK {
		t.Fatalf("unexpected status %d", r.writer.status)
	}
	return elapsed
}

type phase6Metrics struct {
	name     string
	p50      time.Duration
	p99      time.Duration
	nsPerOp  float64
	allocsOp float64
}

func measurePhase6(t *testing.T, name string, runner *phase6Runner, warmup, iterations int) phase6Metrics {
	t.Helper()
	for i := 0; i < warmup; i++ {
		runner.run(t)
	}
	runtime.GC()
	durations := make([]time.Duration, iterations)
	var total time.Duration
	for i := 0; i < iterations; i++ {
		elapsed := runner.run(t)
		durations[i] = elapsed
		total += elapsed
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	allocs := testing.AllocsPerRun(200, func() { runner.run(t) })
	return phase6Metrics{
		name: name, p50: durations[len(durations)*50/100], p99: durations[len(durations)*99/100],
		nsPerOp: float64(total.Nanoseconds()) / float64(iterations), allocsOp: allocs,
	}
}

type alwaysMissStore struct{}

func (alwaysMissStore) Get(context.Context, string) (*exactcache.Entry, error) {
	return nil, exactcache.ErrMiss
}
func (alwaysMissStore) Set(context.Context, string, *exactcache.Entry, time.Duration) error {
	return nil
}

func phase6CPUModel() string {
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

func phase6Phase5Baseline() (float64, float64) {
	path := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "baseline", "phase5.txt")
	data, err := os.ReadFile(path)
	if err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "config=INTEL_ENABLED=false") {
				var p50, p99, nsOp, allocs float64
				_, _ = fmt.Sscanf(line, "config=INTEL_ENABLED=false p50_ns=%f p99_ns=%f p50_us=%f p99_us=%f ns_per_op=%f allocs_per_op=%f",
					&p50, &p99, new(float64), new(float64), &nsOp, &allocs)
				if nsOp > 0 {
					return nsOp, allocs
				}
			}
		}
	}
	return 105068.4, 84.0
}

func TestPhase6ExactCacheReport(t *testing.T) {
	if os.Getenv("WRITE_PHASE6_BENCH") != "1" {
		t.Skip("set WRITE_PHASE6_BENCH=1 to regenerate benchmarks/caching/phase6-exact.txt")
	}
	payload := []byte(cacheRequestBody)

	hitProvider := &testProvider{name: "p1"}
	hitHarness := newCacheHarness(t, cacheHarnessOptions{provider: hitProvider})
	warm := hitHarness.post(t, cacheRequestBody, nil)
	if warm.Code != http.StatusOK {
		t.Fatalf("warm status=%d", warm.Code)
	}
	hitHarness.waitPopulate(t)
	hitRunner := newPhase6Runner(t, hitHarness, payload)
	hitMetrics := measurePhase6(t, "exact_hit", hitRunner, 200, 10000)
	if hitProvider.execute.Load() != 1 || hitProvider.stream.Load() != 0 {
		t.Fatalf("hit benchmark called provider: execute=%d stream=%d", hitProvider.execute.Load(), hitProvider.stream.Load())
	}

	missProvider := &testProvider{name: "p1"}
	missRuntime, err := exactcache.NewRuntime(alwaysMissStore{}, exactcache.RuntimeOptions{
		MaxEntryBytes: 1 << 20, DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	missHarness := newCacheHarness(t, cacheHarnessOptions{provider: missProvider, runtime: missRuntime})
	t.Cleanup(func() { _ = missRuntime.Close() })
	missRunner := newPhase6Runner(t, missHarness, payload)
	missMetrics := measurePhase6(t, "cache_miss", missRunner, 200, 5000)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = missRuntime.Wait(ctx)

	phase5NsOp, phase5Allocs := phase6Phase5Baseline()
	overheadNs := missMetrics.nsPerOp - phase5NsOp
	overheadPct := 0.0
	if phase5NsOp > 0 {
		overheadPct = overheadNs / phase5NsOp * 100
	}
	var b strings.Builder
	b.WriteString("Phase 6 exact cache benchmark\n")
	b.WriteString("host_cpu: " + phase6CPUModel() + "\n")
	b.WriteString("request: POST /v1/chat/completions model=standard temperature=0 max_tokens=16 (mock provider, full governance pipeline)\n")
	b.WriteString("iterations: hit=10000 warmup=200; miss=5000 warmup=200; allocs via testing.AllocsPerRun(200)\n")
	b.WriteString(fmt.Sprintf("phase5_reference: ns_per_op=%.1f allocs_per_op=%.1f (benchmarks/baseline/phase5.txt INTEL_ENABLED=false)\n", phase5NsOp, phase5Allocs))
	b.WriteString(fmt.Sprintf(
		"config=exact_hit p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f provider_calls=0\n",
		hitMetrics.p50.Nanoseconds(), hitMetrics.p99.Nanoseconds(),
		float64(hitMetrics.p50.Nanoseconds())/1000, float64(hitMetrics.p99.Nanoseconds())/1000,
		hitMetrics.nsPerOp, hitMetrics.allocsOp,
	))
	b.WriteString(fmt.Sprintf(
		"config=cache_miss p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f\n",
		missMetrics.p50.Nanoseconds(), missMetrics.p99.Nanoseconds(),
		float64(missMetrics.p50.Nanoseconds())/1000, float64(missMetrics.p99.Nanoseconds())/1000,
		missMetrics.nsPerOp, missMetrics.allocsOp,
	))
	b.WriteString(fmt.Sprintf(
		"miss_overhead_vs_phase5: delta_ns_per_op=%.1f delta_pct=%.2f allocs_delta=%.1f\n",
		overheadNs, overheadPct, missMetrics.allocsOp-phase5Allocs,
	))
	reportPath := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "caching", "phase6-exact.txt")
	if err := os.MkdirAll(filepath.Dir(reportPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reportPath, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log("\n" + b.String())
}

func BenchmarkPhase6ExactCacheHit(b *testing.B) {
	provider := &testProvider{name: "p1"}
	h := newCacheHarness(b, cacheHarnessOptions{provider: provider})
	payload := []byte(cacheRequestBody)
	if rec := h.post(b, cacheRequestBody, nil); rec.Code != http.StatusOK {
		b.Fatalf("warm status=%d", rec.Code)
	}
	h.waitPopulate(b)
	runner := newPhase6Runner(b, h, payload)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runner.run(b)
	}
}

func BenchmarkPhase6ExactCacheMiss(b *testing.B) {
	provider := &testProvider{name: "p1"}
	runtime, err := exactcache.NewRuntime(alwaysMissStore{}, exactcache.RuntimeOptions{
		MaxEntryBytes: 1 << 20, DefaultTTL: time.Minute, Workers: 1, QueueCapacity: 4096,
	})
	if err != nil {
		b.Fatal(err)
	}
	h := newCacheHarness(b, cacheHarnessOptions{provider: provider, runtime: runtime})
	runner := newPhase6Runner(b, h, []byte(cacheRequestBody))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runner.run(b)
	}
}

var _ interfaces.Provider = (*testProvider)(nil)
