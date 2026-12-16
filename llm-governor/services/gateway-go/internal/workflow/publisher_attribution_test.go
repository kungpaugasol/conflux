package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	workflowtelemetry "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/telemetry"
)

func TestPublisherCacheHitAndFailedCostAttribution(t *testing.T) {
	now := baseTime()
	svc := NewService(Options{Now: func() time.Time { return now }})
	pub := NewPublisher(svc, nil, nil)
	common := pipeline.PolicyDecision{
		TenantID: "tenant-a", WorkflowID: "wf-cf", TaskID: "task-1", AgentID: "agent-1",
		Model: "fast", Provider: "p1",
	}
	hitStart := common
	hitStart.Stage = "route"
	hitStart.Allowed = true
	hitStart.RequestID = "req-hit"
	hitStart.ExecutionID = "exec-hit"
	hitStart.Timestamp = now.Add(time.Second)
	pub.Record(hitStart)
	hitSettle := common
	hitSettle.Stage = "settle"
	hitSettle.Allowed = true
	hitSettle.RequestID = "req-hit"
	hitSettle.ExecutionID = "exec-hit"
	hitSettle.ActualCostMicros = 0
	hitSettle.SavedCostEstimateMicros = 90
	hitSettle.CacheOutcome = "exact"
	hitSettle.Reason = "cache_hit_settled"
	hitSettle.ActualPromptTokens = 5
	hitSettle.LatencyTotal = 2 * time.Millisecond
	hitSettle.Timestamp = now.Add(2 * time.Second)
	pub.Record(hitSettle)

	failStart := common
	failStart.Stage = "route"
	failStart.Allowed = true
	failStart.RequestID = "req-fail"
	failStart.ExecutionID = "exec-fail"
	failStart.Timestamp = now.Add(3 * time.Second)
	pub.Record(failStart)
	failSettle := common
	failSettle.Stage = "settle"
	failSettle.Allowed = false
	failSettle.RequestID = "req-fail"
	failSettle.ExecutionID = "exec-fail"
	failSettle.ActualCostMicros = 42
	failSettle.Reason = "settled_with_error"
	failSettle.ErrorKind = "provider_error"
	failSettle.Timestamp = now.Add(4 * time.Second)
	pub.Record(failSettle)

	g, err := svc.Graph(context.Background(), "tenant-a", "wf-cf")
	if err != nil {
		t.Fatal(err)
	}
	attr := workflowtelemetry.AttributeCost(g)
	if attr.Workflow.CostMicroUSD != 42 || attr.Workflow.SavedCostMicroUSD != 90 ||
		attr.Workflow.CacheHits != 1 || attr.Workflow.FailedExecutions != 1 {
		t.Fatalf("attribution=%+v", attr.Workflow)
	}
	var hit, failed bool
	for _, exec := range g.Executions {
		if exec.ExecutionID == "exec-hit" {
			hit = exec.CostMicroUSD == 0 && exec.SavedCostMicroUSD == 90 && exec.CacheHit
		}
		if exec.ExecutionID == "exec-fail" {
			failed = exec.Status == ExecutionFailed && exec.CostMicroUSD == 42
		}
	}
	if !hit || !failed {
		t.Fatalf("executions missing cache/failed attribution: %+v", g.Executions)
	}
}
