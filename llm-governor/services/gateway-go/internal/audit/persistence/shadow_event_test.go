package persistence_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

func TestRecorderRecordsShadowRecommendationInEvent(t *testing.T) {
	dir := t.TempDir()
	wal, err := events.OpenWAL(events.WALOptions{Dir: dir, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	sink, err := events.NewSink(events.SinkOptions{
		WAL: wal, QueueSize: 8, FailureMode: events.FailureDegrade,
		FsyncInterval: 5 * time.Millisecond, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	recorder := persistence.NewRecorder(persistence.RecorderOptions{Sink: sink, GatewayBuild: "test", Logger: logger})
	decision := pipeline.PolicyDecision{
		RequestID: "req-shadow", TenantID: "tenant-a", KeyID: "key-a",
		Stage: "route", Allowed: true, Provider: "p2", Model: "cheap",
		PolicyVersion: "policy-v1", PricingVersion: "pricing-v1",
		Reason: "cheapest_eligible", Strategy: "ml_assisted",
		AdvisorUsed: false, AdvisorMode: "shadow",
		AdvisorRecommendedProvider: "p1", AdvisorRecommendedModel: "big",
		CounterfactualCostMicros: 4200, Confidence: 0.91,
		ModelVersion: "ml/ml-router-v1", FeatureSchemaVersion: 1,
		Timestamp: time.Now().UTC(),
		RoutingInputs: &pipeline.RoutingInputs{
			RequestedModel: "standard", MLEligible: true,
			Features: pipeline.FeatureSnapshot{
				FeatureSchemaVersion: 1, PromptTokensLowerBound: 10,
				PromptTokensUpperBound: 10, CompletionTokensLowerBound: 20,
				CompletionTokensUpperBound: 20, MessageCount: 1,
				LengthBucket: "SHORT",
			},
			AdvisorRecommendation: pipeline.AdvisorRecommendationInput{
				Provider: "p1", Model: "big", Confidence: 0.91,
				AdvisorModelVersion: "ml/ml-router-v1", AdvisorUsed: false,
				AdvisorMode: "shadow", CounterfactualCostMicros: 4200,
			},
			PolicyVersion: "policy-v1", PricingVersion: "pricing-v1",
			FeatureSchemaVersion: 1, RouterConfigVersion: "router-policy-v1",
			PolicyConfigSHA256:  strings.Repeat("a", 64),
			PricingConfigSHA256: strings.Repeat("b", 64),
		},
	}
	if err := recorder.RecordStrict(decision); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sink.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	_ = sink.Close()
	records, err := events.ReadWALRecords(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) == 0 {
		t.Fatal("no WAL records written")
	}
	var ev events.Event
	if err := json.Unmarshal(records[0].Payload, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.SelectedProvider != "p2" || ev.SelectedModel != "cheap" {
		t.Fatalf("served model changed in event: %+v", ev)
	}
	if ev.RoutingDecision.AdvisorMode != "shadow" ||
		ev.RoutingDecision.AdvisorRecommendedModel != "big" ||
		ev.RoutingDecision.Confidence != 0.91 ||
		ev.RoutingDecision.CounterfactualCostMicros != 4200 ||
		ev.RoutingDecision.AdvisorUsed {
		t.Fatalf("shadow decision fields missing: %+v", ev.RoutingDecision)
	}
	rec := ev.RoutingInputs.AdvisorRecommendation
	if rec.Provider != "p1" || rec.Model != "big" || rec.AdvisorMode != "shadow" ||
		rec.CounterfactualCostMicros != 4200 || rec.AdvisorUsed || rec.Confidence != 0.91 {
		t.Fatalf("shadow recommendation fields missing: %+v", rec)
	}
}
