package routes

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/ingestion"
)

func wfBenchEvent(i int, ts time.Time) ingestion.Event {
	return ingestion.Event{
		EventID:     fmt.Sprintf("evt-%d", i),
		EventType:   "execution.start",
		WorkflowID:  "wf-bench-ingest",
		ExecutionID: fmt.Sprintf("exec-%d", i),
		TaskID:      fmt.Sprintf("task-%d", i%32),
		AgentID:     fmt.Sprintf("agent-%d", i%8),
		Model:       "fast",
		Provider:    "p1",
		Status:      "running",
		Timestamp:   ts,
		StartedAt:   ts,
		MessageHashes: []ingestion.MessageHash{{
			Hash:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Tokens: 10,
		}},
	}
}

func wfPercentile(durations []time.Duration, p int) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	idx := len(durations) * p / 100
	if idx >= len(durations) {
		idx = len(durations) - 1
	}
	return durations[idx]
}

type wfBenchWriter struct {
	header http.Header
	status int
}

func (w *wfBenchWriter) Header() http.Header         { return w.header }
func (w *wfBenchWriter) WriteHeader(statusCode int)  { w.status = statusCode }
func (w *wfBenchWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *wfBenchWriter) Flush()                      {}

type wfBenchBody struct{ *bytes.Reader }

func (b *wfBenchBody) Close() error { return nil }

type wfBenchRunner struct {
	handler http.Handler
	body    *wfBenchBody
	req     *http.Request
	writer  *wfBenchWriter
	payload []byte
	withHdr bool
	iter    int
}

func newWFBenchRunner(handler http.Handler, withHeaders bool) *wfBenchRunner {
	payload := []byte(`{"model":"fast","messages":[{"role":"user","content":"benchmark prompt content"}],"temperature":0.2,"max_tokens":16}`)
	r := &wfBenchRunner{handler: handler, writer: &wfBenchWriter{header: make(http.Header)}, payload: payload, withHdr: withHeaders}
	r.body = &wfBenchBody{Reader: bytes.NewReader(nil)}
	r.req = &http.Request{
		Method: http.MethodPost, URL: &url.URL{Path: "/v1/chat/completions"},
		Header: make(http.Header), Body: r.body, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
	r.req.Header.Set("Authorization", "Bearer "+wfKeyA)
	r.req.Header.Set("Content-Type", "application/json")
	return r
}

func (r *wfBenchRunner) run(tb testing.TB) time.Duration {
	r.iter++
	if r.withHdr {
		r.req.Header.Set(metadata.HeaderWorkflowID, "wf-gateway-bench")
		r.req.Header.Set(metadata.HeaderTaskID, fmt.Sprintf("task-%d", r.iter%64))
		r.req.Header.Set(metadata.HeaderAgentID, "agent-bench")
		r.req.Header.Set(metadata.HeaderExecutionID, fmt.Sprintf("exec-%d", r.iter))
	}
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

func wfBenchStats(tb testing.TB, runner *wfBenchRunner, warmup, iterations int) (time.Duration, time.Duration, float64, float64) {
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
	allocs := testing.AllocsPerRun(50, func() { runner.run(tb) })
	return wfPercentile(durations, 50), wfPercentile(durations, 99),
		float64(total.Nanoseconds()) / float64(iterations), allocs
}

func TestPhase10WorkflowBenchmark(t *testing.T) {
	if os.Getenv("WRITE_PHASE10_BENCH") != "1" {
		t.Skip("set WRITE_PHASE10_BENCH=1 to regenerate benchmarks/workflow/phase10-ingest.txt")
	}
	fixedNow := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	var out bytes.Buffer
	fmt.Fprintf(&out, "Phase 10 workflow intelligence benchmark\n")
	fmt.Fprintf(&out, "go_version: %s host_arch: %s cpus=%d\n", runtime.Version(), runtime.GOARCH, runtime.NumCPU())

	// Ingestion throughput and p99 (service ingestion path, validated batches).
	const totalEvents = 5000
	const batchSize = 100
	svc := workflow.NewService(workflow.Options{Now: func() time.Time { return fixedNow }, MaxInMemoryWorkflows: 100})
	batchDurations := make([]time.Duration, 0, totalEvents/batchSize)
	start := time.Now()
	for b := 0; b < totalEvents/batchSize; b++ {
		batch := ingestion.Batch{Events: make([]ingestion.Event, 0, batchSize)}
		for i := 0; i < batchSize; i++ {
			batch.Events = append(batch.Events, wfBenchEvent(b*batchSize+i+1, fixedNow.Add(time.Duration(b*batchSize+i+1)*time.Millisecond)))
		}
		batchStart := time.Now()
		if _, err := svc.IngestBatch(context.Background(), "tenant-bench", "wf-bench-ingest", batch); err != nil {
			t.Fatalf("ingest batch: %v", err)
		}
		batchDurations = append(batchDurations, time.Since(batchStart))
	}
	elapsed := time.Since(start)
	sort.Slice(batchDurations, func(i, j int) bool { return batchDurations[i] < batchDurations[j] })
	fmt.Fprintf(&out, "ingestion_events=%d batch_size=%d elapsed_ms=%.2f events_per_sec=%.1f batch_p99_ms=%.3f batch_p50_ms=%.3f\n",
		totalEvents, batchSize, float64(elapsed.Microseconds())/1000.0,
		float64(totalEvents)/elapsed.Seconds(),
		float64(wfPercentile(batchDurations, 99).Microseconds())/1000.0,
		float64(wfPercentile(batchDurations, 50).Microseconds())/1000.0)

	// Single-event ingestion p99 across fresh workflows.
	singleSvc := workflow.NewService(workflow.Options{Now: func() time.Time { return fixedNow }, MaxInMemoryWorkflows: 2000})
	singleDurations := make([]time.Duration, 0, 300)
	for i := 0; i < 300; i++ {
		wfID := fmt.Sprintf("wf-single-%d", i)
		ev := wfBenchEvent(i+1, fixedNow.Add(time.Duration(i)*time.Millisecond))
		ev.WorkflowID = wfID
		ev.ExecutionID = fmt.Sprintf("exec-single-%d", i)
		s := time.Now()
		if _, err := singleSvc.IngestBatch(context.Background(), "tenant-bench", wfID, ingestion.Batch{Events: []ingestion.Event{ev}}); err != nil {
			t.Fatalf("single ingest: %v", err)
		}
		singleDurations = append(singleDurations, time.Since(s))
	}
	sort.Slice(singleDurations, func(i, j int) bool { return singleDurations[i] < singleDurations[j] })
	fmt.Fprintf(&out, "single_event_n=300 single_event_p99_us=%.1f single_event_p50_us=%.1f\n",
		float64(wfPercentile(singleDurations, 99).Microseconds()),
		float64(wfPercentile(singleDurations, 50).Microseconds()))

	// Memory per active workflow.
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	memSvc := workflow.NewService(workflow.Options{Now: func() time.Time { return fixedNow }, MaxInMemoryWorkflows: 10000})
	const activeWorkflows = 500
	for i := 0; i < activeWorkflows; i++ {
		wfID := fmt.Sprintf("wf-mem-%d", i)
		ev := wfBenchEvent(i+1, fixedNow.Add(time.Second))
		ev.WorkflowID = wfID
		ev.ExecutionID = fmt.Sprintf("exec-mem-%d", i)
		if _, err := memSvc.IngestBatch(context.Background(), "tenant-bench", wfID, ingestion.Batch{Events: []ingestion.Event{ev}}); err != nil {
			t.Fatalf("mem ingest: %v", err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	heapDelta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	allocated := int64(after.TotalAlloc - before.TotalAlloc)
	perWorkflow := allocated / activeWorkflows
	if heapDelta > 0 && heapDelta/activeWorkflows > 0 {
		perWorkflow = heapDelta / activeWorkflows
	}
	_ = memSvc
	fmt.Fprintf(&out, "active_workflows=%d memory_bytes_per_active_workflow=%d heap_delta_bytes=%d allocated_bytes_per_active_workflow=%d\n",
		activeWorkflows, perWorkflow, heapDelta, allocated/activeWorkflows)

	// Gateway overhead: workflow headers off (phase8 baseline behavior) vs on.
	const warmup = 20
	const iterations = 300
	offHarness := newWFHarness(t, workflow.Options{}, nil, true)
	offRunner := newWFBenchRunner(offHarness.handler, false)
	offP50, offP99, offNs, offAllocs := wfBenchStats(t, offRunner, warmup, iterations)
	onHarness := newWFHarness(t, workflow.Options{}, nil, true)
	onRunner := newWFBenchRunner(onHarness.handler, true)
	onP50, onP99, onNs, onAllocs := wfBenchStats(t, onRunner, warmup, iterations)
	deltaPct := 0.0
	if offNs > 0 {
		deltaPct = (onNs - offNs) / offNs * 100
	}
	fmt.Fprintf(&out, "gateway_workload: POST /v1/chat/completions model=fast max_tokens=16 messages=[user:benchmark prompt content] full governance + workflow service\n")
	fmt.Fprintf(&out, "phase8_baseline_headers_off: p50_ns=%d p99_ns=%d ns_per_op=%.1f allocs_per_op=%.1f\n",
		offP50.Nanoseconds(), offP99.Nanoseconds(), offNs, offAllocs)
	fmt.Fprintf(&out, "headers_on: p50_ns=%d p99_ns=%d ns_per_op=%.1f allocs_per_op=%.1f\n",
		onP50.Nanoseconds(), onP99.Nanoseconds(), onNs, onAllocs)
	fmt.Fprintf(&out, "headers_on_delta_vs_phase8_baseline_off: delta_ns_per_op=%.1f delta_pct=%.2f allocs_delta=%.1f p50_delta_ns=%d p99_delta_ns=%d\n",
		onNs-offNs, deltaPct, onAllocs-offAllocs,
		onP50.Nanoseconds()-offP50.Nanoseconds(), onP99.Nanoseconds()-offP99.Nanoseconds())

	path := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "workflow", "phase10-ingest.txt")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(out.String())
}

var _ = io.Discard
