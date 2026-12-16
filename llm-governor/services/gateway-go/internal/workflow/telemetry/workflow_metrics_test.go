package telemetry

import (
	"strings"
	"testing"
	"time"
)

func TestWorkflowMetricsLowCardinalityNoWorkflowID(t *testing.T) {
	m := NewWorkflowMetrics(nil)
	m.SetActive(3)
	m.RecordWorkflowDuration("completed", 2*time.Second)
	m.ObserveWorkflowDuration("SENTINEL-status", 1)
	m.IncExecution("failed")
	m.IncExecution("SENTINEL-outcome")
	m.ObserveAttributionLag(0.05)
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	series := 0
	for _, family := range families {
		names[family.GetName()] = true
		for _, metric := range family.GetMetric() {
			series++
			for _, label := range metric.GetLabel() {
				if label.GetName() == "workflow_id" || label.GetName() == "tenant_id" {
					t.Fatalf("forbidden high-cardinality label %s in %s", label.GetName(), family.GetName())
				}
				if strings.Contains(label.GetValue(), "SENTINEL") {
					t.Fatalf("unbounded label value %s=%s in %s", label.GetName(), label.GetValue(), family.GetName())
				}
				if label.GetName() == "status" {
					switch label.GetValue() {
					case "created", "running", "completed", "failed", "cancelled", "timed_out", "other":
					default:
						t.Fatalf("unbounded status %q", label.GetValue())
					}
				}
				if label.GetName() == "outcome" {
					switch label.GetValue() {
					case "pending", "running", "completed", "failed", "skipped", "conditional", "retried", "cancelled", "timed_out", "other":
					default:
						t.Fatalf("unbounded outcome %q", label.GetValue())
					}
				}
			}
		}
	}
	for _, want := range []string{"workflows_active", "workflow_duration_seconds", "executions_total", "attribution_lag_seconds"} {
		if !names[want] {
			t.Fatalf("missing metric %s in %v", want, names)
		}
	}
	if series > 20 {
		t.Fatalf("series count %d exceeds bounded limit", series)
	}
}
