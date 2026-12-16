package telemetry

import (
	"errors"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/graph"
)

func TestCostAttributionConservationFailedRetryCache(t *testing.T) {
	g, err := graph.Build(graph.Input{
		Workflow: graph.Workflow{TenantID: "tenant-a", WorkflowID: "wf-cost", Status: graph.WorkflowFailed},
		Executions: []graph.Execution{
			{ExecutionID: "e1", AgentID: "agent-a", TaskID: "task-a", Status: graph.ExecutionFailed, CostMicroUSD: 100, InputTokens: 10, OutputTokens: 5, LatencyMS: 10},
			{ExecutionID: "e2", AgentID: "agent-a2", TaskID: "task-retry", RetryOf: "e1", Status: graph.ExecutionCompleted, CostMicroUSD: 40, InputTokens: 8, OutputTokens: 2, LatencyMS: 5},
			{ExecutionID: "e3", AgentID: "agent-b", TaskID: "task-b", Status: graph.ExecutionCompleted, CostMicroUSD: 250, InputTokens: 20, OutputTokens: 10, LatencyMS: 20},
			{ExecutionID: "e4", AgentID: "agent-c", TaskID: "task-c", Status: graph.ExecutionFailed, CostMicroUSD: 75, InputTokens: 3, OutputTokens: 1, LatencyMS: 7},
			{ExecutionID: "e5", AgentID: "agent-d", TaskID: "task-d", Status: graph.ExecutionCompleted, CostMicroUSD: 0, SavedCostMicroUSD: 90, CacheHit: true, InputTokens: 4, OutputTokens: 0, LatencyMS: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	attr := AttributeCost(g)
	if attr.Workflow.CostMicroUSD != 465 {
		t.Fatalf("workflow cost=%d want 465", attr.Workflow.CostMicroUSD)
	}
	if attr.Workflow.SavedCostMicroUSD != 90 || attr.Workflow.CacheHits != 1 {
		t.Fatalf("cache attribution=%+v", attr.Workflow)
	}
	if attr.Workflow.RetryCostMicroUSD != 40 || attr.Workflow.Retries != 1 {
		t.Fatalf("retry attribution=%+v", attr.Workflow)
	}
	if attr.Workflow.FailedExecutions != 2 {
		t.Fatalf("failed executions=%d want 2", attr.Workflow.FailedExecutions)
	}
	var taskA, taskRetry *TaskAttribution
	for i := range attr.Tasks {
		switch attr.Tasks[i].TaskID {
		case "task-a":
			taskA = &attr.Tasks[i]
		case "task-retry":
			taskRetry = &attr.Tasks[i]
		}
	}
	if taskA == nil || taskA.CostMicroUSD != 140 || taskA.RetryCostMicroUSD != 40 {
		t.Fatalf("originating task attribution=%+v", taskA)
	}
	if taskRetry != nil {
		t.Fatalf("retry cost was not attributed to originating task: %+v", taskRetry)
	}
	records := []UsageRecord{
		{RequestID: "r1", WorkflowID: "wf-cost", CostMicroUSD: 100},
		{RequestID: "r2", WorkflowID: "wf-cost", CostMicroUSD: 40},
		{RequestID: "r3", WorkflowID: "wf-cost", CostMicroUSD: 250},
		{RequestID: "r4", WorkflowID: "wf-cost", CostMicroUSD: 75},
		{RequestID: "r5", WorkflowID: "wf-cost", CostMicroUSD: 0, SavedCostMicroUSD: 90},
	}
	if err := CheckConservation(g, records); err != nil {
		t.Fatalf("conservation failed: %v", err)
	}
	records[0].CostMicroUSD = 101
	if err := CheckConservation(g, records); !errors.Is(err, ErrConservation) {
		t.Fatalf("expected conservation error, got %v", err)
	}
}
