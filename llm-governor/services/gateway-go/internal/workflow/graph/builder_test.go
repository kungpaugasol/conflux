package graph

import (
	"errors"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

func gt(ms int) time.Time {
	return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).Add(time.Duration(ms) * time.Millisecond)
}

func gex(id string, start, end int, f func(*Execution)) Execution {
	e := Execution{
		ExecutionID: id, WorkflowID: "wf-test", AgentID: "agent-1", TaskID: "task-" + id,
		Status: ExecutionCompleted, StartedAt: gt(start), EndedAt: gt(end),
		LatencyMS: int64(end - start),
	}
	if f != nil {
		f(&e)
	}
	return e
}

func findEdge(edges []Edge, from, to string, typ EdgeType, inferred bool) bool {
	for _, e := range edges {
		if e.From == from && e.To == to && e.Type == typ && e.Inferred == inferred &&
			(e.Origin == OriginDeclared) != inferred {
			return true
		}
	}
	return false
}

func TestBuildTableDrivenStructures(t *testing.T) {
	tests := []struct {
		name    string
		input   Input
		check   func(t *testing.T, g Graph)
		wantErr bool
	}{
		{
			name: "sequential",
			input: Input{
				Workflow: Workflow{WorkflowID: "wf-test", Status: WorkflowCompleted},
				Executions: []Execution{
					gex("e1", 0, 10, func(e *Execution) { e.CostMicroUSD = 100 }),
					gex("e2", 10, 25, func(e *Execution) { e.DependsOn = []string{"e1"}; e.CostMicroUSD = 200 }),
				},
			},
			check: func(t *testing.T, g Graph) {
				if !findEdge(g.Edges, "e1", "e2", EdgeDependency, false) {
					t.Fatalf("missing declared dependency edge: %+v", g.Edges)
				}
				if !findEdge(g.Edges, "e1", "e2", EdgeTemporal, true) {
					t.Fatalf("missing inferred temporal edge: %+v", g.Edges)
				}
				if ExecutionsOverlap(g.Executions[0], g.Executions[1]) {
					t.Fatal("sequential executions must not overlap")
				}
				if got := ConcurrencyWidth(g); got != 1 {
					t.Fatalf("concurrency width=%d want 1", got)
				}
				path, total := CriticalPath(g)
				if !reflect.DeepEqual(path, []string{"e1", "e2"}) || total != 25 {
					t.Fatalf("critical path=%v total=%d", path, total)
				}
			},
		},
		{
			name: "parallel overlap",
			input: Input{
				Workflow: Workflow{WorkflowID: "wf-test", Status: WorkflowCompleted},
				Executions: []Execution{
					gex("e1", 0, 20, nil),
					gex("e2", 5, 30, nil),
					gex("e3", 25, 40, nil),
				},
			},
			check: func(t *testing.T, g Graph) {
				if !ExecutionsOverlap(g.Executions[0], g.Executions[1]) {
					t.Fatal("expected overlap between e1 and e2")
				}
				if ExecutionsOverlap(g.Executions[0], g.Executions[2]) {
					t.Fatal("e1 and e3 must not overlap")
				}
				if got := ConcurrencyWidth(g); got != 2 {
					t.Fatalf("concurrency width=%d want 2", got)
				}
				if len(DeclaredEdges(g)) != 0 {
					t.Fatalf("parallel graph should have no declared edges: %+v", DeclaredEdges(g))
				}
				// Temporal inference exists but must not count as dependency proof.
				if len(InferredEdges(g)) != 2 {
					t.Fatalf("inferred edges=%d want 2", len(InferredEdges(g)))
				}
				if got := Ancestors(g, "e2"); len(got) != 0 {
					t.Fatalf("inferred edge became a dependency: %v", got)
				}
			},
		},
		{
			name: "nested delegation",
			input: Input{
				Workflow: Workflow{WorkflowID: "wf-test", Status: WorkflowCompleted},
				Executions: []Execution{
					gex("root", 0, 40, nil),
					gex("child", 5, 25, func(e *Execution) { e.ParentExecutionID = "root"; e.AgentID = "agent-2" }),
					gex("grandchild", 10, 15, func(e *Execution) { e.ParentExecutionID = "child"; e.AgentID = "agent-3" }),
				},
			},
			check: func(t *testing.T, g Graph) {
				if !findEdge(g.Edges, "root", "child", EdgeDelegation, false) ||
					!findEdge(g.Edges, "child", "grandchild", EdgeDelegation, false) {
					t.Fatalf("missing delegated parent edges: %+v", g.Edges)
				}
				if got := Ancestors(g, "grandchild"); !reflect.DeepEqual(got, []string{"child", "root"}) {
					t.Fatalf("ancestors=%v", got)
				}
				if got := Descendants(g, "root"); !reflect.DeepEqual(got, []string{"child", "grandchild"}) {
					t.Fatalf("descendants=%v", got)
				}
				in, out := FanCounts(g)
				if in["grandchild"] != 1 || out["root"] != 1 || in["root"] != 0 {
					t.Fatalf("fan counts in=%v out=%v", in, out)
				}
			},
		},
		{
			name: "retries no cycles",
			input: Input{
				Workflow: Workflow{WorkflowID: "wf-test", Status: WorkflowFailed},
				Executions: []Execution{
					gex("orig", 0, 10, func(e *Execution) { e.TaskID = "task-a"; e.Status = ExecutionFailed; e.CostMicroUSD = 100 }),
					gex("retry", 10, 20, func(e *Execution) {
						e.TaskID = "task-a"
						e.RetryOf = "orig"
						e.Status = ExecutionCompleted
						e.CostMicroUSD = 60
					}),
				},
			},
			check: func(t *testing.T, g Graph) {
				if !findEdge(g.Edges, "orig", "retry", EdgeRetryOf, false) {
					t.Fatalf("missing retry_of edge: %+v", g.Edges)
				}
				order, err := TopologicalOrder(g)
				if err != nil || !reflect.DeepEqual(order, []string{"orig", "retry"}) {
					t.Fatalf("topological order=%v err=%v", order, err)
				}
			},
		},
		{
			name: "failed tasks",
			input: Input{
				Workflow: Workflow{WorkflowID: "wf-test", Status: WorkflowFailed},
				Executions: []Execution{
					gex("e1", 0, 10, func(e *Execution) {
						e.Status = ExecutionFailed
						e.CostMicroUSD = 333
						e.LatencyMS = 10
					}),
				},
			},
			check: func(t *testing.T, g Graph) {
				found := false
				for _, f := range g.Findings {
					if f.Code == "execution_failed" && f.SubjectID == "e1" && f.EvidenceCost == 333 {
						found = true
					}
				}
				if !found {
					t.Fatalf("failed finding missing: %+v", g.Findings)
				}
				if g.Nodes[0].Status != ExecutionFailed || g.Nodes[0].CostMicroUSD != 333 {
					t.Fatalf("failed node metrics missing: %+v", g.Nodes[0])
				}
			},
		},
		{
			name: "conditional skipped branches",
			input: Input{
				Workflow: Workflow{WorkflowID: "wf-test", Status: WorkflowCompleted},
				Executions: []Execution{
					gex("e1", 0, 10, nil),
					gex("skipped", 10, 10, func(e *Execution) { e.Status = ExecutionSkipped; e.DependsOn = []string{"e1"} }),
					gex("conditional", 10, 10, func(e *Execution) {
						e.Status = ExecutionConditional
						e.DependsOn = []string{"e1"}
						e.ParentExecutionID = "e1"
					}),
				},
			},
			check: func(t *testing.T, g Graph) {
				skippedFindings := 0
				for _, f := range g.Findings {
					if f.Code == "execution_skipped" {
						skippedFindings++
					}
				}
				if skippedFindings != 2 {
					t.Fatalf("skipped findings=%d want 2", skippedFindings)
				}
				if !findEdge(g.Edges, "e1", "skipped", EdgeDependency, false) ||
					!findEdge(g.Edges, "e1", "conditional", EdgeDependency, false) ||
					!findEdge(g.Edges, "e1", "conditional", EdgeDelegation, false) {
					t.Fatalf("conditional branch edges missing: %+v", g.Edges)
				}
			},
		},
		{
			name: "cycle detection",
			input: Input{
				Workflow: Workflow{WorkflowID: "wf-cycle", Status: WorkflowRunning},
				Executions: []Execution{
					gex("a", 0, 10, func(e *Execution) { e.DependsOn = []string{"b"} }),
					gex("b", 10, 20, func(e *Execution) { e.DependsOn = []string{"a"} }),
				},
			},
			wantErr: true,
			check: func(t *testing.T, g Graph) {
				if !g.GraphInvalid || !g.Workflow.GraphInvalid || g.GraphError == "" {
					t.Fatalf("graph not marked invalid: %+v", g)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g, err := Build(tc.input)
			if tc.wantErr {
				var cycleErr *CycleError
				if !errors.Is(err, ErrCycleDetected) || !errors.As(err, &cycleErr) {
					t.Fatalf("expected typed cycle error, got %v", err)
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.check != nil {
				tc.check(t, g)
			}
		})
	}
}

func TestBuildOrderIndependenceProperty(t *testing.T) {
	workflow := Workflow{
		TenantID: "tenant-a", WorkflowID: "wf-order", Status: WorkflowCompleted,
		CreatedAt: gt(0), UpdatedAt: gt(100),
	}
	executions := []Execution{
		gex("e1", 0, 10, func(e *Execution) { e.CostMicroUSD = 10 }),
		gex("e2", 5, 20, func(e *Execution) { e.DependsOn = []string{"e1"}; e.ParentExecutionID = "e1"; e.AgentID = "agent-2" }),
		gex("e3", 20, 30, func(e *Execution) { e.DependsOn = []string{"e2"}; e.RetryOf = "e2" }),
		gex("e4", 7, 12, func(e *Execution) { e.ParentExecutionID = "e1"; e.AgentID = "agent-3" }),
	}
	edges := []Edge{
		{From: "e1", To: "e2", Type: EdgeHandoff, Origin: OriginDeclared, TransferredTokens: 42},
		{From: "e3", To: "e4", Type: EdgeConditional, Origin: OriginDeclared},
	}
	events := []Event{
		{EventID: "ev1", EventType: EventHandoff, ExecutionID: "e2", Edge: &Edge{From: "e1", To: "e2", Type: EdgeHandoff, Origin: OriginDeclared, TransferredTokens: 42}},
		{EventID: "ev2", EventType: EventDependsOn, ExecutionID: "e3", DependsOn: []string{"e2"}, Timestamp: gt(20)},
	}
	base, err := Build(Input{Workflow: workflow, Executions: executions, Edges: edges, Events: events})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < 50; i++ {
		ex := append([]Execution(nil), executions...)
		ed := append([]Edge(nil), edges...)
		ev := append([]Event(nil), events...)
		rng.Shuffle(len(ex), func(a, b int) { ex[a], ex[b] = ex[b], ex[a] })
		rng.Shuffle(len(ed), func(a, b int) { ed[a], ed[b] = ed[b], ed[a] })
		rng.Shuffle(len(ev), func(a, b int) { ev[a], ev[b] = ev[b], ev[a] })
		got, err := Build(Input{Workflow: workflow, Executions: ex, Edges: ed, Events: ev})
		if err != nil {
			t.Fatal(err)
		}
		if got.InputGraphHash != base.InputGraphHash {
			t.Fatalf("iteration %d hash mismatch: %s != %s", i, got.InputGraphHash, base.InputGraphHash)
		}
		if !reflect.DeepEqual(got, base) {
			t.Fatalf("iteration %d graph mismatch", i)
		}
	}
}

func TestBuildOnlyEventSet(t *testing.T) {
	g, err := Build(Input{
		Workflow: Workflow{WorkflowID: "wf-events", Status: WorkflowCompleted, CreatedAt: gt(0)},
		Events: []Event{
			{EventID: "1", EventType: EventExecutionStart, ExecutionID: "e1", Timestamp: gt(0), Status: ExecutionRunning},
			{EventID: "2", EventType: EventExecutionEnd, ExecutionID: "e1", Timestamp: gt(10), Status: ExecutionCompleted, CostMicroUSD: 5},
			{EventID: "3", EventType: EventExecutionStart, ExecutionID: "e2", ParentExecutionID: "e1", Timestamp: gt(10), Status: ExecutionRunning},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Executions) != 2 || !findEdge(g.Edges, "e1", "e2", EdgeDelegation, false) {
		t.Fatalf("event-only build failed: execs=%+v edges=%+v", g.Executions, g.Edges)
	}
}

func TestTraversalTopologicalAncestorsCriticalConcurrency(t *testing.T) {
	g, err := Build(Input{
		Workflow: Workflow{WorkflowID: "wf-trav", Status: WorkflowCompleted},
		Executions: []Execution{
			gex("a", 0, 10, func(e *Execution) { e.LatencyMS = 10 }),
			gex("b", 10, 20, func(e *Execution) { e.DependsOn = []string{"a"}; e.LatencyMS = 20 }),
			gex("c", 10, 15, func(e *Execution) { e.DependsOn = []string{"a"}; e.LatencyMS = 5 }),
			gex("d", 20, 25, func(e *Execution) { e.DependsOn = []string{"b", "c"}; e.LatencyMS = 5 }),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	order, err := TopologicalOrder(g)
	if err != nil {
		t.Fatal(err)
	}
	pos := map[string]int{}
	for i, id := range order {
		pos[id] = i
	}
	for _, pair := range [][2]string{{"a", "b"}, {"a", "c"}, {"b", "d"}, {"c", "d"}} {
		if pos[pair[0]] > pos[pair[1]] {
			t.Fatalf("topological order invalid: %v", order)
		}
	}
	if got := Ancestors(g, "d"); !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("ancestors=%v", got)
	}
	if got := Descendants(g, "a"); !reflect.DeepEqual(got, []string{"b", "c", "d"}) {
		t.Fatalf("descendants=%v", got)
	}
	path, total := CriticalPath(g)
	if !reflect.DeepEqual(path, []string{"a", "b", "d"}) || total != 35 {
		t.Fatalf("critical path=%v total=%d", path, total)
	}
	flagged := map[string]bool{}
	for _, node := range g.Nodes {
		flagged[node.ID] = node.CriticalPath
	}
	if !flagged["a"] || !flagged["b"] || !flagged["d"] || flagged["c"] {
		t.Fatalf("critical flags=%v", flagged)
	}
	if width := ConcurrencyWidth(g); width != 2 {
		t.Fatalf("concurrency width=%d want 2", width)
	}
	if FanIn(g, "d") != 2 || FanOut(g, "a") != 2 {
		t.Fatalf("fan-in/out d=%d a=%d", FanIn(g, "d"), FanOut(g, "a"))
	}
	if mermaid := Mermaid(g); mermaid == "" || !contains(mermaid, "flowchart TD") {
		t.Fatalf("bad mermaid: %s", mermaid)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
