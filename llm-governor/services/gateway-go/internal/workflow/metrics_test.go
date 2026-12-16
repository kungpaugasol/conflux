package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/ingestion"
	workflowtelemetry "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/telemetry"
)

func TestServiceEmitsWorkflowMetricsWithoutWorkflowID(t *testing.T) {
	now := baseTime()
	metrics := workflowtelemetry.NewWorkflowMetrics(nil)
	svc := NewService(Options{Now: func() time.Time { return now }, Metrics: metrics})
	ctx := context.Background()
	if _, err := svc.IngestBatch(ctx, "tenant-a", "wf-metrics", batch(
		ev("m1", "execution.start", "e1", now.Add(-time.Second), nil),
		ev("m2", "execution.end", "e1", now.Add(-500*time.Millisecond), func(e *ingestion.Event) {
			e.Status = "completed"
			e.CostMicroUSD = 12
		}),
	)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Graph(ctx, "tenant-a", "wf-metrics"); err != nil {
		t.Fatal(err)
	}
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, family := range families {
		seen[family.GetName()] = true
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "workflow_id" {
					t.Fatalf("workflow_id label leaked into %s", family.GetName())
				}
			}
		}
		if family.GetName() == "executions_total" {
			total := 0.0
			for _, m := range family.GetMetric() {
				total += m.GetCounter().GetValue()
			}
			if total < 1 {
				t.Fatalf("executions_total=%v", total)
			}
		}
	}
	for _, want := range []string{"workflows_active", "workflow_duration_seconds", "executions_total", "attribution_lag_seconds"} {
		if !seen[want] {
			t.Fatalf("missing metric %s", want)
		}
	}
}
