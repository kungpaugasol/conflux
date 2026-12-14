package events

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func validRoutingEvent() Event {
	return Event{
		EventType:        EventTypeRoutingDecision,
		RequestID:        "req-1",
		TenantID:         "tenant-a",
		Timestamp:        time.Now().UTC(),
		RequestedModel:   "standard",
		SelectedProvider: "p1",
		SelectedModel:    "fast",
		RoutingInputs: &RoutingInputs{
			RequestedModel: "standard",
			MLEligible:     true,
			Candidates: []RoutingCandidate{
				{Provider: "p1", Model: "fast", EstCostMicros: 10, BreakerState: "closed"},
			},
			Features:              Features{FeatureSchemaVersion: 1, PromptTokensLowerBound: 5, PromptTokensUpperBound: 5, CompletionTokensLowerBound: 5, CompletionTokensUpperBound: 5, MessageCount: 1},
			AdvisorRecommendation: AdvisorRecommendation{Provider: "p1", Model: "fast", Confidence: 0.8, AdvisorModelVersion: "model-v1"},
			PolicyVersion:         "policy-v1",
			PricingVersion:        "pricing-v1",
			FeatureSchemaVersion:  1,
			RouterConfigVersion:   "router-v1",
			PolicyConfigSHA256:    strings.Repeat("a", 64),
			PricingConfigSHA256:   strings.Repeat("b", 64),
		},
	}
}

func TestNewEventAssignsUUIDv7AndSnowflakeVersion(t *testing.T) {
	ev, err := NewEvent(validRoutingEvent())
	if err != nil {
		t.Fatalf("NewEvent: %v", err)
	}
	if ev.EventSchemaVersion != EventSchemaVersion {
		t.Fatalf("schema version = %d", ev.EventSchemaVersion)
	}
	if len(ev.EventID) != 36 || ev.EventID[14] != '7' {
		t.Fatalf("event_id %q is not uuidv7", ev.EventID)
	}
	if ev.EventID[19] != '8' && ev.EventID[19] != '9' && ev.EventID[19] != 'a' && ev.EventID[19] != 'b' {
		t.Fatalf("uuidv7 variant nibble invalid: %q", ev.EventID)
	}
	ev2, err := NewEvent(validRoutingEvent())
	if err != nil {
		t.Fatal(err)
	}
	if ev2.EventID == ev.EventID {
		t.Fatalf("duplicate generated event id %q", ev.EventID)
	}
	if ev.Versions.PolicyVersion != "policy-v1" || ev.FeatureSchemaVersion != 1 {
		t.Fatalf("versions not populated: %+v", ev.Versions)
	}
}

func TestRoutingEventMissingVersionFailsConstructor(t *testing.T) {
	cases := []struct {
		name string
		drop func(*RoutingInputs)
	}{
		{"policy_version", func(r *RoutingInputs) { r.PolicyVersion = "" }},
		{"pricing_version", func(r *RoutingInputs) { r.PricingVersion = "" }},
		{"feature_schema_version", func(r *RoutingInputs) { r.FeatureSchemaVersion = 0 }},
		{"router_config_version", func(r *RoutingInputs) { r.RouterConfigVersion = "" }},
		{"policy_config_sha256", func(r *RoutingInputs) { r.PolicyConfigSHA256 = "" }},
		{"pricing_config_sha256", func(r *RoutingInputs) { r.PricingConfigSHA256 = "" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := validRoutingEvent()
			tc.drop(ev.RoutingInputs)
			if _, err := NewEvent(ev); !errors.Is(err, ErrMissingRouting) {
				t.Fatalf("expected ErrMissingRouting for missing %s, got %v", tc.name, err)
			}
		})
	}
	ev := validRoutingEvent()
	ev.RoutingInputs = nil
	if _, err := NewEvent(ev); !errors.Is(err, ErrMissingRouting) {
		t.Fatalf("expected ErrMissingRouting for nil routing_inputs, got %v", err)
	}
}

func TestClassifyAuditAndTelemetry(t *testing.T) {
	audit := []string{EventTypePolicyDecision, EventTypeRoutingDecision, EventTypeUsage, EventTypeAdminCache, EventTypeAdminRetention, EventTypeAuditGap}
	for _, typ := range audit {
		if !IsAudit(typ) || Classify(typ) != ClassAudit {
			t.Fatalf("%s should be audit", typ)
		}
	}
	telemetry := []string{EventTypeCacheOutcome, EventTypeProviderOutcome, EventTypeTelemetry}
	for _, typ := range telemetry {
		if IsAudit(typ) || Classify(typ) != ClassTelemetry {
			t.Fatalf("%s should be telemetry", typ)
		}
	}
}
