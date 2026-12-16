package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
)

type recordingSink struct{ decisions []pipeline.PolicyDecision }

func (r *recordingSink) Record(d pipeline.PolicyDecision) { r.decisions = append(r.decisions, d) }

func TestPublisherImplementsDecisionSinkAndIngestsExecutions(t *testing.T) {
	now := baseTime()
	svc := NewService(Options{Now: func() time.Time { return now }})
	next := &recordingSink{}
	pub := NewPublisher(svc, next, nil)
	var _ pipeline.DecisionSink = pub
	var _ pipeline.StrictDecisionSink = pub
	hash := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	pub.Record(pipeline.PolicyDecision{
		Stage: "route", Allowed: true, TenantID: "tenant-a", RequestID: "req-1",
		WorkflowID: "wf-1", TaskID: "task-1", AgentID: "agent-1", ExecutionID: "exec-1",
		Model: "fast", Provider: "p1", EstimatedPromptTokens: 21,
		InputHash: hash, MessageHashes: []pipeline.WorkflowMessageHash{{Hash: hash, Tokens: 7}},
		Timestamp: now.Add(time.Second),
	})
	pub.RecordStrict(pipeline.PolicyDecision{
		Stage: "settle", Allowed: true, TenantID: "tenant-a", RequestID: "req-1",
		WorkflowID: "wf-1", TaskID: "task-1", AgentID: "agent-1", ExecutionID: "exec-1",
		Model: "fast", Provider: "p1", ActualPromptTokens: 20, ActualCompletionTokens: 9,
		ActualCostMicros: 320, LatencyTotal: 45 * time.Millisecond,
		Timestamp: now.Add(2 * time.Second),
	})
	if len(next.decisions) != 2 {
		t.Fatalf("next sink got %d decisions", len(next.decisions))
	}
	graph, err := svc.Graph(context.Background(), "tenant-a", "wf-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(graph.Executions) != 1 {
		t.Fatalf("executions = %d", len(graph.Executions))
	}
	exec := graph.Executions[0]
	if exec.TaskID != "task-1" || exec.WorkflowID != "wf-1" || exec.CostMicroUSD != 320 ||
		exec.InputTokens != 20 || exec.OutputTokens != 9 || exec.LatencyMS != 45 {
		t.Fatalf("execution attribution wrong: %+v", exec)
	}
	if len(exec.MessageHashes) != 1 || exec.MessageHashes[0].Hash != hash || exec.InputHash != hash {
		t.Fatalf("message hashes not attached: %+v", exec)
	}
	if graph.Workflow.Status != WorkflowCompleted {
		t.Fatalf("workflow status = %s", graph.Workflow.Status)
	}
}
