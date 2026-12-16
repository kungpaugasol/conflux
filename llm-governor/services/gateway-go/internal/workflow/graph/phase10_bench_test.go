package graph

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func benchGraphInput(n int) Input {
	base := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	execs := make([]Execution, 0, n)
	for i := 0; i < n; i++ {
		var deps []string
		if i > 0 {
			deps = []string{fmt.Sprintf("exec-%d", i-1)}
		}
		start := base.Add(time.Duration(i) * time.Millisecond)
		execs = append(execs, Execution{
			ExecutionID:  fmt.Sprintf("exec-%d", i),
			WorkflowID:   "wf-bench-graph",
			AgentID:      fmt.Sprintf("agent-%d", i%8),
			TaskID:       fmt.Sprintf("task-%d", i%32),
			DependsOn:    deps,
			Status:       ExecutionCompleted,
			CostMicroUSD: int64(i + 1),
			InputTokens:  int64(10 + i%7),
			OutputTokens: int64(5 + i%3),
			LatencyMS:    int64(1 + i%10),
			StartedAt:    start,
			EndedAt:      start.Add(time.Duration(1+i%10) * time.Millisecond),
		})
	}
	return Input{
		Workflow:   Workflow{TenantID: "tenant-bench", WorkflowID: "wf-bench-graph", Status: WorkflowCompleted},
		Executions: execs,
	}
}

func TestPhase10GraphBenchmark(t *testing.T) {
	if os.Getenv("WRITE_PHASE10_GRAPH_BENCH") != "1" {
		t.Skip("set WRITE_PHASE10_GRAPH_BENCH=1 to regenerate benchmarks/workflow/phase10-graph.txt")
	}
	var out bytes.Buffer
	fmt.Fprintf(&out, "Phase 10 workflow graph benchmark\n")
	fmt.Fprintf(&out, "go_version: %s host_arch: %s cpus=%d\n", runtime.Version(), runtime.GOARCH, runtime.NumCPU())
	sizes := []int{100, 1000, 10000}
	for _, n := range sizes {
		in := benchGraphInput(n)
		iters := 100
		if n == 1000 {
			iters = 30
		} else if n == 10000 {
			iters = 5
		}
		// Warmup.
		g, err := Build(in)
		if err != nil {
			t.Fatal(err)
		}
		buildStart := time.Now()
		for i := 0; i < iters; i++ {
			g, err = Build(in)
			if err != nil {
				t.Fatal(err)
			}
		}
		buildElapsed := time.Since(buildStart)
		buildPerOp := buildElapsed.Nanoseconds() / int64(iters)

		var traversalTotal time.Duration
		traversalIters := 50
		if n == 10000 {
			traversalIters = 5
		}
		for i := 0; i < traversalIters; i++ {
			start := time.Now()
			_, _ = TopologicalOrder(g)
			_, _ = CriticalPath(g)
			_ = ConcurrencyWidth(g)
			_ = DependencyClosure(g, g.Executions[n-1].ExecutionID)
			traversalTotal += time.Since(start)
		}
		traversalPerOp := traversalTotal.Nanoseconds() / int64(traversalIters)
		fmt.Fprintf(&out, "nodes=%d edges=%d build_ns_per_op=%d build_ms_per_op=%.3f traversal_ns_per_op=%d traversal_ms_per_op=%.3f\n",
			n, len(g.Edges), buildPerOp, float64(buildPerOp)/1e6,
			traversalPerOp, float64(traversalPerOp)/1e6)
	}
	path := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "workflow", "phase10-graph.txt")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(out.String())
}
