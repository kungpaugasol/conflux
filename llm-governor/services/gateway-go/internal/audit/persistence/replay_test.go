package persistence_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/integrity"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

const replayPolicyBody = `{"version":"policy-v1","strategy":"static","static_map":{"standard":"fast"},"fallback_chain":["cheap"],"context_windows":{"fast":100000,"cheap":100000}}`
const replayPricingBody = `{"version":"pricing-v1","models":{"fast":{"provider":"p1","input_microdollars_per_million_tokens":1000000,"output_microdollars_per_million_tokens":2000000},"cheap":{"provider":"p2","input_microdollars_per_million_tokens":100000,"output_microdollars_per_million_tokens":200000}}}`

func replayRoutingFixture(t *testing.T, store *persistence.PostgresStore, overrideProvider, overrideModel, overridePolicySHA string) events.Event {
	t.Helper()
	ctx := context.Background()
	policySHA, err := store.SnapshotConfig(ctx, "policy", []byte(replayPolicyBody))
	if err != nil {
		t.Fatal(err)
	}
	pricingSHA, err := store.SnapshotConfig(ctx, "pricing", []byte(replayPricingBody))
	if err != nil {
		t.Fatal(err)
	}
	if overridePolicySHA != "" {
		policySHA = overridePolicySHA
	}
	provider := "p1"
	model := "fast"
	if overrideProvider != "" {
		provider = overrideProvider
	}
	if overrideModel != "" {
		model = overrideModel
	}
	ev, err := events.NewEvent(events.Event{
		EventSchemaVersion: events.EventSchemaVersion,
		EventID:            "01930000-0000-7000-8000-000000000001",
		RequestID:          "req-replay-1",
		TenantID:           "tenant-a",
		Timestamp:          time.Now().UTC(),
		EventType:          events.EventTypeRoutingDecision,
		RequestedModel:     "standard",
		SelectedProvider:   provider,
		SelectedModel:      model,
		RoutingDecision: events.RoutingDecisionSummary{
			Strategy: "static", Reason: "static_map", FallbackChain: []string{"cheap"},
		},
		Versions: events.Versions{PolicyVersion: "policy-v1", PricingVersion: "pricing-v1", FeatureSchemaVersion: 1},
		RoutingInputs: &events.RoutingInputs{
			RequestedModel: "standard",
			Candidates: []events.RoutingCandidate{
				{Provider: "p1", Model: "fast", EstCostMicros: 50, BreakerState: "closed"},
				{Provider: "p2", Model: "cheap", EstCostMicros: 10, BreakerState: "closed"},
			},
			Features:             events.Features{FeatureSchemaVersion: 1, PromptTokensLowerBound: 5, PromptTokensUpperBound: 5, CompletionTokensLowerBound: 5, CompletionTokensUpperBound: 5, MessageCount: 1},
			PolicyVersion:        "policy-v1",
			PricingVersion:       "pricing-v1",
			FeatureSchemaVersion: 1,
			RouterConfigVersion:  "router-v1",
			PolicyConfigSHA256:   policySHA,
			PricingConfigSHA256:  pricingSHA,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestReplayDecisionsClean(t *testing.T) {
	_, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ev := replayRoutingFixture(t, store, "", "", "")
	if err := store.InsertEvents(ctx, []events.Event{ev}); err != nil {
		t.Fatal(err)
	}
	report, err := integrity.ReplayDecisions(ctx, store, integrity.ReplayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Matched != 1 || report.Mismatched != 0 || report.Unreplayable != 0 {
		t.Fatalf("clean replay = %+v", report)
	}
}

func TestReplayDecisionsAlteredDecisionAndSnapshot(t *testing.T) {
	t.Run("altered_recorded_decision", func(t *testing.T) {
		_, dsn := openTestPG(t)
		ctx := context.Background()
		store, err := persistence.NewPostgresStore(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		ev := replayRoutingFixture(t, store, "p2", "cheap", "")
		if err := store.InsertEvents(ctx, []events.Event{ev}); err != nil {
			t.Fatal(err)
		}
		report, err := integrity.ReplayDecisions(ctx, store, integrity.ReplayOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.Mismatched != 1 || report.Matched != 0 || report.FirstMismatch == "" {
			t.Fatalf("altered decision replay = %+v", report)
		}
	})
	t.Run("altered_snapshot_body_hash_failure", func(t *testing.T) {
		pool, dsn := openTestPG(t)
		ctx := context.Background()
		store, err := persistence.NewPostgresStore(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		ev := replayRoutingFixture(t, store, "", "", "")
		if err := store.InsertEvents(ctx, []events.Event{ev}); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE config_snapshots SET body = body || ' ' WHERE kind = 'policy'`); err != nil {
			t.Fatal(err)
		}
		report, err := integrity.ReplayDecisions(ctx, store, integrity.ReplayOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.Mismatched != 1 || !strings.Contains(report.FirstMismatch, "snapshot_hash_mismatch") {
			t.Fatalf("altered snapshot replay = %+v", report)
		}
	})
	t.Run("missing_snapshot_unreplayable", func(t *testing.T) {
		_, dsn := openTestPG(t)
		ctx := context.Background()
		store, err := persistence.NewPostgresStore(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		ev := replayRoutingFixture(t, store, "", "", strings.Repeat("c", 64))
		if err := store.InsertEvents(ctx, []events.Event{ev}); err != nil {
			t.Fatal(err)
		}
		report, err := integrity.ReplayDecisions(ctx, store, integrity.ReplayOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.Unreplayable != 1 || report.Matched != 0 || !strings.Contains(report.FirstUnreplay, "missing_snapshot:policy") {
			t.Fatalf("missing snapshot replay = %+v", report)
		}
	})
}

func TestReplayDecisionsUsesRecordedAdvisorRecommendation(t *testing.T) {
	_, dsn := openTestPG(t)
	ctx := context.Background()
	store, err := persistence.NewPostgresStore(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	policyBody := `{"version":"policy-ml","strategy":"ml_assisted","base_strategy":"static","static_map":{"standard":"fast"},"fallback_chain":["cheap"],"context_windows":{"fast":100000,"cheap":100000},"ml_eligible":["fast"],"ml_confidence_threshold":0.5}`
	policySHA, err := store.SnapshotConfig(ctx, "policy", []byte(policyBody))
	if err != nil {
		t.Fatal(err)
	}
	pricingSHA, err := store.SnapshotConfig(ctx, "pricing", []byte(replayPricingBody))
	if err != nil {
		t.Fatal(err)
	}
	ev, err := events.NewEvent(events.Event{
		EventSchemaVersion: events.EventSchemaVersion,
		EventID:            "01930000-0000-7000-8000-000000000002",
		RequestID:          "req-replay-ml",
		TenantID:           "tenant-a",
		Timestamp:          time.Now().UTC(),
		EventType:          events.EventTypeRoutingDecision,
		RequestedModel:     "standard",
		SelectedProvider:   "p1",
		SelectedModel:      "fast",
		RoutingDecision: events.RoutingDecisionSummary{
			Strategy: "ml_assisted", Reason: "ml_assisted", FallbackChain: []string{"cheap"},
			AdvisorUsed: true, AdvisorModelVersion: "advisor/v1", Confidence: 0.9,
		},
		Versions: events.Versions{
			PolicyVersion: "policy-ml", PricingVersion: "pricing-v1",
			FeatureSchemaVersion: 1, AdvisorModelVersion: "advisor/v1",
		},
		RoutingInputs: &events.RoutingInputs{
			RequestedModel: "standard", MLEligible: true,
			Candidates: []events.RoutingCandidate{
				{Provider: "p1", Model: "fast", EstCostMicros: 50, BreakerState: "closed"},
				{Provider: "p2", Model: "cheap", EstCostMicros: 10, BreakerState: "closed"},
			},
			Features: events.Features{FeatureSchemaVersion: 1, PromptTokensLowerBound: 5, PromptTokensUpperBound: 5, CompletionTokensLowerBound: 5, CompletionTokensUpperBound: 5, MessageCount: 1},
			AdvisorRecommendation: events.AdvisorRecommendation{
				Provider: "p1", Model: "fast", Confidence: 0.9,
				AdvisorModelVersion: "advisor/v1", AdvisorUsed: true,
			},
			PolicyVersion:        "policy-ml",
			PricingVersion:       "pricing-v1",
			FeatureSchemaVersion: 1,
			RouterConfigVersion:  "router-v1",
			PolicyConfigSHA256:   policySHA,
			PricingConfigSHA256:  pricingSHA,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.InsertEvents(ctx, []events.Event{ev}); err != nil {
		t.Fatal(err)
	}
	report, err := integrity.ReplayDecisions(ctx, store, integrity.ReplayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Matched != 1 || report.Mismatched != 0 || report.Unreplayable != 0 {
		t.Fatalf("advisor replay = %+v", report)
	}
}
