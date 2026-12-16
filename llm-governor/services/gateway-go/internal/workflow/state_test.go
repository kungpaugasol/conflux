package workflow

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/ingestion"
)

type sloppyEvictor struct {
	snaps []Snapshot
	err   error
}

func (s *sloppyEvictor) PersistWorkflow(_ context.Context, snap Snapshot) error {
	s.snaps = append(s.snaps, snap)
	return s.err
}

func baseTime() time.Time { return time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC) }

func ev(id, typ, execID string, ts time.Time, extra func(*ingestion.Event)) ingestion.Event {
	e := ingestion.Event{
		EventID:     id,
		EventType:   typ,
		ExecutionID: execID,
		TaskID:      "task-" + execID,
		AgentID:     "agent-1",
		Model:       "fast",
		Provider:    "p1",
		Timestamp:   ts,
		StartedAt:   ts,
	}
	if extra != nil {
		extra(&e)
	}
	return e
}

func batch(events ...ingestion.Event) ingestion.Batch { return ingestion.Batch{Events: events} }

func TestLifecycleTransitionsAndIllegalTransitionCounting(t *testing.T) {
	now := baseTime()
	clock := func() time.Time { return now }
	svc := NewService(Options{Now: clock})
	ctx := context.Background()
	if _, err := svc.CreateWorkflow(ctx, "tenant-a", "wf-1"); err != nil {
		t.Fatal(err)
	}
	wf, err := svc.GetWorkflow(ctx, "tenant-a", "wf-1")
	if err != nil || wf.Status != WorkflowCreated {
		t.Fatalf("created status = %+v err=%v", wf, err)
	}
	res, err := svc.IngestBatch(ctx, "tenant-a", "wf-1", batch(
		ev("e1", "execution.start", "exec-1", now.Add(time.Second), nil),
	))
	if err != nil || res.Accepted != 1 {
		t.Fatalf("ingest start: %+v err=%v", res, err)
	}
	wf, _ = svc.GetWorkflow(ctx, "tenant-a", "wf-1")
	if wf.Status != WorkflowRunning {
		t.Fatalf("status after start = %s", wf.Status)
	}
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-1", batch(
		ev("e2", "execution.end", "exec-1", now.Add(2*time.Second), nil),
	)); err != nil {
		t.Fatal(err)
	}
	wf, _ = svc.GetWorkflow(ctx, "tenant-a", "wf-1")
	if wf.Status != WorkflowCompleted {
		t.Fatalf("status after end = %s", wf.Status)
	}
	// Late start for an already completed execution is an illegal transition.
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-1", batch(
		ev("e3", "execution.start", "exec-1", now.Add(3*time.Second), nil),
	)); err != nil {
		t.Fatal(err)
	}
	if got := svc.IllegalTransitions(); got != 1 {
		t.Fatalf("illegal transitions = %d, want 1", got)
	}
	wf, _ = svc.GetWorkflow(ctx, "tenant-a", "wf-1")
	if wf.Status != WorkflowCompleted {
		t.Fatalf("late event corrupted state: %s", wf.Status)
	}

	// Failed execution transitions the workflow to failed.
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-2", batch(
		ev("f1", "execution.start", "exec-2", now.Add(time.Second), nil),
		ev("f2", "execution.end", "exec-2", now.Add(2*time.Second), func(e *ingestion.Event) { e.Status = "failed" }),
	)); err != nil {
		t.Fatal(err)
	}
	failed, err := svc.GetWorkflow(ctx, "tenant-a", "wf-2")
	if err != nil || failed.Status != WorkflowFailed {
		t.Fatalf("failed workflow = %+v err=%v", failed, err)
	}
	// Explicit cancellation.
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-3", batch(
		ev("c1", "workflow.cancel", "", now.Add(time.Second), nil),
	)); err != nil {
		t.Fatal(err)
	}
	cancelled, _ := svc.GetWorkflow(ctx, "tenant-a", "wf-3")
	if cancelled.Status != WorkflowCancelled {
		t.Fatalf("cancelled workflow = %s", cancelled.Status)
	}
}

func TestIdempotentReplayAndShuffledDuplicateEventsIdenticalState(t *testing.T) {
	now := baseTime()
	events := []ingestion.Event{
		ev("evt-1", "execution.start", "exec-1", now.Add(time.Second), func(e *ingestion.Event) {
			e.MessageHashes = []ingestion.MessageHash{{Hash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Tokens: 10}}
			e.InputHash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		}),
		ev("evt-2", "execution.end", "exec-1", now.Add(2*time.Second), func(e *ingestion.Event) {
			e.Status = "completed"
			e.InputTokens = 12
			e.OutputTokens = 8
			e.CostMicroUSD = 250
			e.LatencyMS = 40
			e.EndedAt = now.Add(2 * time.Second)
		}),
		ev("evt-3", "depends_on", "exec-2", now.Add(3*time.Second), func(e *ingestion.Event) {
			e.DependsOn = []string{"exec-1"}
			e.ParentExecutionID = "exec-1"
		}),
		ev("evt-4", "handoff", "exec-2", now.Add(4*time.Second), func(e *ingestion.Event) {
			e.Edge = &ingestion.Edge{From: "exec-1", To: "exec-2", Type: "handoff", Origin: "declared", TransferredTokens: 77}
			e.Status = "running"
		}),
		ev("evt-5", "execution.end", "exec-2", now.Add(5*time.Second), func(e *ingestion.Event) {
			e.Status = "completed"
			e.CostMicroUSD = 100
			e.LatencyMS = 15
			e.EndedAt = now.Add(5 * time.Second)
		}),
	}
	svcA := NewService(Options{Now: func() time.Time { return now }})
	svcB := NewService(Options{Now: func() time.Time { return now }})
	ctx := context.Background()
	if _, err := svcA.IngestBatch(ctx, "tenant-a", "wf-1", batch(events...)); err != nil {
		t.Fatal(err)
	}
	// Replay all events: idempotent duplicates.
	replay, err := svcA.IngestBatch(ctx, "tenant-a", "wf-1", batch(events...))
	if err != nil {
		t.Fatal(err)
	}
	if replay.Duplicates != len(events) || replay.Accepted != 0 {
		t.Fatalf("replay result = %+v", replay)
	}
	shuffled := make([]ingestion.Event, 0, len(events)*2)
	for i := len(events) - 1; i >= 0; i-- {
		shuffled = append(shuffled, events[i], events[i])
	}
	shuffled = append([]ingestion.Event{events[2], events[4]}, shuffled...)
	if _, err := svcB.IngestBatch(ctx, "tenant-a", "wf-1", batch(shuffled...)); err != nil {
		t.Fatal(err)
	}
	graphA, err := svcA.Graph(ctx, "tenant-a", "wf-1")
	if err != nil {
		t.Fatal(err)
	}
	graphB, err := svcB.Graph(ctx, "tenant-a", "wf-1")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(graphA, graphB) {
		t.Fatalf("shuffled state mismatch:\nA=%+v\nB=%+v", graphA, graphB)
	}
	if len(graphA.Executions) != 2 {
		t.Fatalf("executions = %d, want 2", len(graphA.Executions))
	}
	if graphA.Workflow.Status != WorkflowCompleted {
		t.Fatalf("workflow status = %s", graphA.Workflow.Status)
	}
	exec1 := graphA.Executions[0]
	if exec1.TaskID != "task-exec-1" || exec1.CostMicroUSD != 250 || exec1.OutputTokens != 8 {
		t.Fatalf("execution attribution wrong: %+v", exec1)
	}
	foundDependency := false
	foundDelegation := false
	foundTemporal := false
	for _, edge := range graphA.Edges {
		if edge.From == "exec-1" && edge.To == "exec-2" && edge.Type == EdgeDependency && edge.Origin == OriginDeclared && !edge.Inferred {
			foundDependency = true
		}
		if edge.From == "exec-1" && edge.To == "exec-2" && edge.Type == EdgeDelegation && edge.Origin == OriginDeclared && !edge.Inferred {
			foundDelegation = true
		}
		if edge.From == "exec-1" && edge.To == "exec-2" && edge.Type == EdgeTemporal && edge.Origin == OriginInferred && edge.Inferred {
			foundTemporal = true
		}
	}
	if !foundDependency || !foundDelegation || !foundTemporal {
		t.Fatalf("missing declared/inferred edges: %+v", graphA.Edges)
	}
	if len(graphA.Findings) == 0 {
		t.Fatal("expected telemetry findings")
	}
}

func TestTenantIsolation(t *testing.T) {
	now := baseTime()
	svc := NewService(Options{Now: func() time.Time { return now }})
	ctx := context.Background()
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-shared", batch(
		ev("e1", "execution.start", "exec-a", now.Add(time.Second), nil),
	)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.GetWorkflow(ctx, "tenant-b", "wf-shared"); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("cross-tenant get err = %v", err)
	}
	if _, err := svc.ListExecutions(ctx, "tenant-b", "wf-shared", 10, ""); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("cross-tenant executions err = %v", err)
	}
	if _, err := svc.Graph(ctx, "tenant-b", "wf-shared"); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("cross-tenant graph err = %v", err)
	}
	// Tenant B writing the same workflow id is denied without touching tenant A.
	if _, err := svc.IngestBatch(ctx, "tenant-b", "wf-shared", batch(
		ev("e1", "execution.start", "exec-b", now.Add(time.Second), nil),
	)); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("cross-tenant write err = %v, want not found", err)
	}
	graphA, _ := svc.Graph(ctx, "tenant-a", "wf-shared")
	if len(graphA.Executions) != 1 || graphA.Executions[0].ExecutionID != "exec-a" {
		t.Fatalf("tenant A corrupted: %+v", graphA.Executions)
	}
	// Tenant B can use distinct workflow ids without seeing tenant A.
	if _, err := svc.IngestBatch(ctx, "tenant-b", "wf-b", batch(
		ev("e1", "execution.start", "exec-b", now.Add(time.Second), nil),
	)); err != nil {
		t.Fatal(err)
	}
	listB, _ := svc.ListWorkflows(ctx, "tenant-b", 10, "")
	if len(listB.Workflows) != 1 || listB.Workflows[0].TenantID != "tenant-b" || listB.Workflows[0].WorkflowID != "wf-b" {
		t.Fatalf("tenant B list leaked: %+v", listB.Workflows)
	}
}

func TestAbandonedWorkflowTimesOutAndLateEventsDoNotCorrupt(t *testing.T) {
	now := baseTime()
	clock := func() time.Time { return now }
	svc := NewService(Options{Now: clock, IdleTimeout: 10 * time.Second})
	ctx := context.Background()
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-idle", batch(
		ev("e1", "execution.start", "exec-1", now, nil),
	)); err != nil {
		t.Fatal(err)
	}
	now = now.Add(11 * time.Second)
	wf, err := svc.GetWorkflow(ctx, "tenant-a", "wf-idle")
	if err != nil || wf.Status != WorkflowTimedOut {
		t.Fatalf("timed out workflow = %+v err=%v", wf, err)
	}
	res, err := svc.IngestBatch(ctx, "tenant-a", "wf-idle", batch(
		ev("e2", "execution.end", "exec-1", now, nil),
	))
	if err != nil || res.Truncated == 0 {
		t.Fatalf("late event result = %+v err=%v", res, err)
	}
	wf, _ = svc.GetWorkflow(ctx, "tenant-a", "wf-idle")
	if wf.Status != WorkflowTimedOut {
		t.Fatalf("late event corrupted timed out state: %s", wf.Status)
	}
}

func TestCapsTruncateWithoutErrors(t *testing.T) {
	now := baseTime()
	svc := NewService(Options{
		Now:  func() time.Time { return now },
		Caps: Caps{MaxNodesPerWorkflow: 1, MaxActiveWorkflows: 1},
	})
	ctx := context.Background()
	res, err := svc.IngestBatch(ctx, "tenant-a", "wf-1", batch(
		ev("e1", "execution.start", "exec-1", now.Add(time.Second), nil),
		ev("e2", "execution.start", "exec-2", now.Add(2*time.Second), nil),
	))
	if err != nil {
		t.Fatalf("cap caused error: %v", err)
	}
	if res.Truncated == 0 || !res.Workflow.Truncated {
		t.Fatalf("expected truncation flag: %+v", res)
	}
	graph, _ := svc.Graph(ctx, "tenant-a", "wf-1")
	if len(graph.Executions) != 1 || !graph.Workflow.Truncated {
		t.Fatalf("node cap not enforced: %+v", graph)
	}
	res2, err := svc.IngestBatch(ctx, "tenant-a", "wf-2", batch(
		ev("e3", "execution.start", "exec-3", now.Add(3*time.Second), nil),
	))
	if err != nil {
		t.Fatalf("active cap caused error: %v", err)
	}
	if res2.Truncated == 0 {
		t.Fatalf("active cap not truncated: %+v", res2)
	}
	if _, err := svc.GetWorkflow(ctx, "tenant-a", "wf-2"); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("workflow over active cap should not exist: %v", err)
	}
	if svc.TruncatedCount() == 0 {
		t.Fatal("truncated counter not incremented")
	}
}

func TestAutoRegisterDisableEnforced(t *testing.T) {
	now := baseTime()
	svc := NewService(Options{Now: func() time.Time { return now }, Caps: Caps{DisableAutoRegister: true}})
	ctx := context.Background()
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-x", batch(
		ev("e1", "execution.start", "exec-1", now, nil),
	)); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("expected auto-register disabled error, got %v", err)
	}
	if _, err := svc.CreateWorkflow(ctx, "tenant-a", "wf-x"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-x", batch(
		ev("e1", "execution.start", "exec-1", now, nil),
	)); err != nil {
		t.Fatalf("explicit workflow ingest failed: %v", err)
	}
}

func TestBoundedMemoryEvictsToSink(t *testing.T) {
	now := baseTime()
	evictor := &sloppyEvictor{}
	svc := NewService(Options{Now: func() time.Time { return now }, MaxInMemoryWorkflows: 2, Evictor: evictor})
	ctx := context.Background()
	for _, wfID := range []string{"wf-1", "wf-2", "wf-3"} {
		if _, err := svc.IngestBatch(ctx, "tenant-a", wfID, batch(
			ev("e1-"+wfID, "execution.start", "exec-"+wfID, now.Add(time.Second), nil),
		)); err != nil {
			t.Fatal(err)
		}
	}
	if svc.InMemoryWorkflows() > 2 {
		t.Fatalf("in-memory workflows = %d, want <= 2", svc.InMemoryWorkflows())
	}
	if svc.EvictedCount() == 0 || len(evictor.snaps) == 0 {
		t.Fatalf("eviction did not happen: evicted=%d snaps=%d", svc.EvictedCount(), len(evictor.snaps))
	}
	if evictor.snaps[0].Workflow.TenantID != "tenant-a" || len(evictor.snaps[0].Executions) != 1 {
		t.Fatalf("bad eviction snapshot: %+v", evictor.snaps[0])
	}
}

func TestPagination(t *testing.T) {
	now := baseTime()
	svc := NewService(Options{Now: func() time.Time { return now }})
	ctx := context.Background()
	for _, id := range []string{"wf-1", "wf-2", "wf-3"} {
		if _, err := svc.CreateWorkflow(ctx, "tenant-a", id); err != nil {
			t.Fatal(err)
		}
	}
	page1, err := svc.ListWorkflows(ctx, "tenant-a", 2, "")
	if err != nil || len(page1.Workflows) != 2 || page1.NextCursor == "" {
		t.Fatalf("page1 = %+v err=%v", page1, err)
	}
	page2, err := svc.ListWorkflows(ctx, "tenant-a", 2, page1.NextCursor)
	if err != nil || len(page2.Workflows) != 1 || page2.Workflows[0].WorkflowID != "wf-3" {
		t.Fatalf("page2 = %+v err=%v", page2, err)
	}
}
