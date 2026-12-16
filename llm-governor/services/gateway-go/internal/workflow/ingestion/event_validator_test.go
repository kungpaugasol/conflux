package ingestion

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func validEvent() Event {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	return Event{
		EventID:     "evt-1",
		EventType:   "execution.start",
		ExecutionID: "exec-1",
		TaskID:      "task-1",
		AgentID:     "agent-1",
		Model:       "fast",
		Provider:    "p1",
		Status:      "running",
		InputHash:   strings.Repeat("a", 64),
		MessageHashes: []MessageHash{
			{Hash: strings.Repeat("b", 64), Tokens: 12},
		},
		Timestamp: now,
		StartedAt: now,
	}
}

func TestValidateEventAcceptsAndSanitizes(t *testing.T) {
	ev := validEvent()
	ev.TaskID = "  task-1  "
	ev.Model = "  fast  "
	if err := ValidateEvent(&ev, "wf-1"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev.WorkflowID != "wf-1" || ev.TaskID != "task-1" || ev.Model != "fast" {
		t.Fatalf("not normalized: %+v", ev)
	}
}

func TestValidateEventRejectsInvalidAndOversizedMetadata(t *testing.T) {
	cases := []struct {
		name string
		mod  func(*Event)
	}{
		{"missing event id", func(e *Event) { e.EventID = "" }},
		{"oversized task id", func(e *Event) { e.TaskID = strings.Repeat("a", MaxIdentifierLen+1) }},
		{"control chars agent", func(e *Event) { e.AgentID = "agent\nX-Injected: 1" }},
		{"bad model chars", func(e *Event) { e.Model = "fast; rm -rf /" }},
		{"oversized model", func(e *Event) { e.Model = strings.Repeat("m", MaxModelLen+1) }},
		{"bad hash", func(e *Event) { e.InputHash = "not-a-hash" }},
		{"non-hex message hash", func(e *Event) { e.MessageHashes[0].Hash = strings.Repeat("z", 64) }},
		{"negative tokens", func(e *Event) { e.MessageHashes[0].Tokens = -1 }},
		{"negative cost", func(e *Event) { e.CostMicroUSD = -5 }},
		{"bad status", func(e *Event) { e.Status = "bogus" }},
		{"unsupported type", func(e *Event) { e.EventType = "prompt.inject" }},
		{"missing execution id", func(e *Event) { e.ExecutionID = "" }},
		{"ended before started", func(e *Event) { e.StartedAt = time.Now(); e.EndedAt = time.Now().Add(-time.Second) }},
		{"too many depends_on", func(e *Event) {
			e.EventType = "depends_on"
			e.DependsOn = make([]string, MaxDependsOn+1)
			for i := range e.DependsOn {
				e.DependsOn[i] = "dep"
			}
		}},
		{"handoff missing edge and parent", func(e *Event) {
			e.EventType = "handoff"
			e.Edge = nil
			e.ParentExecutionID = ""
		}},
		{"edge missing edge", func(e *Event) { e.EventType = "edge" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := validEvent()
			tc.mod(&ev)
			err := ValidateEvent(&ev, "wf-1")
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if !errors.Is(err, ErrInvalidEvent) {
				t.Fatalf("error = %v, want ErrInvalidEvent", err)
			}
		})
	}
}

func TestValidateEventRejectsCrossWorkflowBody(t *testing.T) {
	ev := validEvent()
	ev.WorkflowID = "other-wf"
	if err := ValidateEvent(&ev, "wf-1"); err == nil {
		t.Fatal("expected workflow mismatch error")
	}
}

func TestValidateBatchSizeLimit(t *testing.T) {
	events := make([]Event, MaxBatchEvents+1)
	for i := range events {
		events[i] = validEvent()
		events[i].EventID = "evt-" + strings.Repeat("x", i%8)
		events[i].EventID += string(rune('a' + i%26))
	}
	if err := ValidateBatch(&Batch{Events: events}, "wf-1"); err == nil {
		t.Fatal("expected oversized batch error")
	}
	if err := ValidateBatch(&Batch{}, "wf-1"); err == nil {
		t.Fatal("expected empty batch error")
	}
}
