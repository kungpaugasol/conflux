package routing_test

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

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/client"
	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/fallback"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
)

const phase5StaticPolicyJSON = `{
	"version": "policy-v1",
	"strategy": "static",
	"static_map": {"standard": "fast"},
	"fallback_chain": ["cheap", "big", "fast"],
	"context_windows": {"fast": 100000, "cheap": 100000, "big": 100000}
}`

const phase5MLPolicyJSON = `{
	"version": "policy-ml-v1",
	"strategy": "ml_assisted",
	"base_strategy": "static",
	"static_map": {"standard": "fast"},
	"fallback_chain": ["cheap", "big", "fast"],
	"ml_eligible": ["*"],
	"ml_confidence_threshold": 0.5,
	"context_windows": {"fast": 100000, "cheap": 100000, "big": 100000}
}`

type phase5Writer struct {
	header http.Header
	status int
}

func (w *phase5Writer) Header() http.Header         { return w.header }
func (w *phase5Writer) WriteHeader(statusCode int)  { w.status = statusCode }
func (w *phase5Writer) Write(p []byte) (int, error) { return len(p), nil }
func (w *phase5Writer) Flush()                      {}

type phase5Runner struct {
	h       *harness
	body    *reusableJSONBody
	req     *http.Request
	writer  *phase5Writer
	payload []byte
}

func newPhase5Runner(t *testing.T, policyJSON string, advisor routing.Advisor) *phase5Runner {
	t.Helper()
	h := newHarness(t, harnessOptions{policyJSON: policyJSON, advisor: advisor})
	r := &phase5Runner{h: h, writer: &phase5Writer{header: make(http.Header)}}
	r.payload = []byte(`{"model":"fast","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"max_tokens":16}`)
	r.body = &reusableJSONBody{Reader: bytes.NewReader(nil)}
	r.req = &http.Request{
		Method: http.MethodPost, URL: &url.URL{Path: "/v1/chat/completions"},
		Header: make(http.Header), Body: r.body, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
	r.req.Header.Set("Authorization", "Bearer "+harnessAPIKey)
	r.req.Header.Set("Content-Type", "application/json")
	return r
}

func (r *phase5Runner) run(t testing.TB) time.Duration {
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

type phase5Metrics struct {
	name     string
	p50      time.Duration
	p99      time.Duration
	nsPerOp  float64
	allocsOp float64
}

func measurePhase5(t *testing.T, name string, runner *phase5Runner, warmup, iterations int) phase5Metrics {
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
	return phase5Metrics{
		name: name, p50: durations[len(durations)*50/100], p99: durations[len(durations)*99/100],
		nsPerOp: float64(total.Nanoseconds()) / float64(iterations), allocsOp: allocs,
	}
}

func TestPhase5OverheadReport(t *testing.T) {
	if os.Getenv("WRITE_PHASE5_BENCH") != "1" {
		t.Skip("set WRITE_PHASE5_BENCH=1 to regenerate benchmarks/baseline/phase5.txt")
	}
	falseRunner := newPhase5Runner(t, phase5StaticPolicyJSON, nil)
	falseMetric := measurePhase5(t, "INTEL_ENABLED=false", falseRunner, 500, 15000)

	fake := &fakeIntel{}
	udsServer := startFakeIntel(t, "uds", fake)
	tcpServer := startFakeIntel(t, "tcp", fake)
	downServer := startFakeIntel(t, "uds", &fakeIntel{})
	downAddr := downServer.addr
	downServer.Stop()

	udsClient, err := client.New(client.Config{
		Enabled: true, Addr: udsServer.addr, RouteTimeout: 20 * time.Millisecond,
		MaxInflight: 128, Breaker: fallback.Config{FailureThreshold: 5, Cooldown: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = udsClient.Close() })
	tcpClient, err := client.New(client.Config{
		Enabled: true, Addr: tcpServer.addr, RouteTimeout: 20 * time.Millisecond,
		MaxInflight: 128, Breaker: fallback.Config{FailureThreshold: 5, Cooldown: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tcpClient.Close() })
	downClient, err := client.New(client.Config{
		Enabled: true, Addr: downAddr, RouteTimeout: 20 * time.Millisecond,
		MaxInflight: 128, Breaker: fallback.Config{FailureThreshold: 1, Cooldown: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = downClient.Close() })
	ctx := client.WithCorrelation(context.Background(), "warm", "tenant-a")
	_, _ = downClient.RecommendRoute(ctx, &intelligencev1.RouteRequest{
		Features:      &intelligencev1.Features{FeatureSchemaVersion: 1},
		Candidates:    []*intelligencev1.Candidate{{Provider: "p1", Model: "fast"}},
		PolicyVersion: "policy-ml-v1",
	})
	if downClient.BreakerState() != fallback.Open {
		t.Fatalf("down breaker state = %s, want open", downClient.BreakerState())
	}

	configs := []struct {
		name    string
		policy  string
		advisor routing.Advisor
	}{
		{name: "advisor_over_UDS", policy: phase5MLPolicyJSON, advisor: udsClient},
		{name: "advisor_over_TCP", policy: phase5MLPolicyJSON, advisor: tcpClient},
		{name: "python_down_breaker_open", policy: phase5MLPolicyJSON, advisor: downClient},
	}
	metrics := []phase5Metrics{falseMetric}
	for _, cfg := range configs {
		runner := newPhase5Runner(t, cfg.policy, cfg.advisor)
		metrics = append(metrics, measurePhase5(t, cfg.name, runner, 500, 5000))
	}
	var b strings.Builder
	b.WriteString("Phase 5 gateway overhead benchmark\n")
	b.WriteString("host_cpu: " + readCPUModel() + "\n")
	b.WriteString("request: POST /v1/chat/completions model=fast max_tokens=16 (mock provider, full governance pipeline)\n")
	b.WriteString("iterations: 15000 for INTEL_ENABLED=false, 5000 for advisory configs; warmup: 500; allocs via testing.AllocsPerRun(200)\n")
	b.WriteString("phase4_reference: BenchmarkGovernancePipelineNonStreamOverhead 92098 ns/op 6511 B/op 84 allocs/op\n")
	for _, m := range metrics {
		b.WriteString(fmt.Sprintf(
			"config=%s p50_ns=%d p99_ns=%d p50_us=%.2f p99_us=%.2f ns_per_op=%.1f allocs_per_op=%.1f\n",
			m.name, m.p50.Nanoseconds(), m.p99.Nanoseconds(),
			float64(m.p50.Nanoseconds())/1000, float64(m.p99.Nanoseconds())/1000,
			m.nsPerOp, m.allocsOp,
		))
	}
	reportPath := filepath.Join("..", "..", "..", "..", "benchmarks", "baseline", "phase5.txt")
	if err := os.MkdirAll(filepath.Dir(reportPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reportPath, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log("\n" + b.String())
}

func readCPUModel() string {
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
