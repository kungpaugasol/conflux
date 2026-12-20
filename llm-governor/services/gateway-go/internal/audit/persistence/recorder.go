package persistence

import (
	"log/slog"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

// Recorder adapts the Phase 4/5/6 PolicyDecision sink to durable events. It
// also implements the strict sink, audit gate, and audit-gap reporting hooks.
type Recorder struct {
	sink         *events.Sink
	gatewayBuild string
	logger       *slog.Logger
}

// RecorderOptions configures the decision-to-event recorder.
type RecorderOptions struct {
	Sink         *events.Sink
	GatewayBuild string
	Logger       *slog.Logger
}

// NewRecorder builds a Recorder.
func NewRecorder(opts RecorderOptions) *Recorder {
	build := opts.GatewayBuild
	if build == "" {
		build = "dev"
	}
	return &Recorder{sink: opts.Sink, gatewayBuild: build, logger: opts.Logger}
}

// Record implements pipeline.DecisionSink.
func (r *Recorder) Record(decision pipeline.PolicyDecision) {
	_ = r.RecordStrict(decision)
}

// RecordStrict implements pipeline.StrictDecisionSink.
func (r *Recorder) RecordStrict(decision pipeline.PolicyDecision) error {
	if r == nil || r.sink == nil {
		return nil
	}
	ev := r.toEvent(decision)
	normalized, err := events.NewEvent(ev)
	if err != nil {
		if r.logger != nil {
			r.logger.Warn("event rejected by schema validation", "stage", decision.Stage, "err", err)
		}
		return nil
	}
	if err := r.sink.Enqueue(normalized); err != nil {
		return err
	}
	return nil
}

// PreflightAudit implements pipeline.AuditGate.
func (r *Recorder) PreflightAudit() error {
	if r == nil || r.sink == nil {
		return nil
	}
	return r.sink.PreflightAudit()
}

// RecordAuditGap implements pipeline.AuditGapReporter.
func (r *Recorder) RecordAuditGap(requestID, tenantID string) {
	if r == nil || r.sink == nil {
		return
	}
	r.sink.RecordAuditGap(requestID, tenantID)
}

// EmitEvent enqueues an arbitrary audit-class event into the Phase 7 ledger
// pipeline (used by workflow recommendation lifecycle events).
func (r *Recorder) EmitEvent(ev events.Event) error {
	if r == nil || r.sink == nil {
		return nil
	}
	normalized, err := events.NewEvent(ev)
	if err != nil {
		return err
	}
	return r.sink.Enqueue(normalized)
}

func (r *Recorder) toEvent(d pipeline.PolicyDecision) events.Event {
	eventType := eventTypeForStage(d.Stage)
	ev := events.Event{
		EventSchemaVersion: events.EventSchemaVersion,
		RequestID:          d.RequestID,
		TenantID:           d.TenantID,
		KeyID:              d.KeyID,
		Timestamp:          d.Timestamp,
		EventType:          eventType,
		RequestedModel:     d.Model,
		SelectedProvider:   d.Provider,
		SelectedModel:      d.Model,
		PolicyDecisions: []events.PolicyDecisionRecord{{
			Stage:   d.Stage,
			Allowed: d.Allowed,
			Code:    policyCode(d),
		}},
		EstimatedUsage: events.Usage{
			PromptTokens:     d.EstimatedPromptTokens,
			CompletionTokens: d.EstimatedCompletionTokens,
			CostMicros:       d.EstimatedCostMicros,
		},
		ActualUsage: events.Usage{
			PromptTokens:     d.ActualPromptTokens,
			CompletionTokens: d.ActualCompletionTokens,
			CostMicros:       d.ActualCostMicros,
		},
		ReservedCostMicros: d.ReservedMicros,
		SettledCostMicros:  d.ActualCostMicros,
		SavedCostMicros:    d.SavedCostEstimateMicros,
		ProviderOutcome: events.ProviderOutcome{
			Status:    d.ProviderStatus,
			ErrorKind: d.ErrorKind,
			Retries:   d.Retries,
		},
		Versions: events.Versions{
			PolicyVersion:        d.PolicyVersion,
			PricingVersion:       d.PricingVersion,
			FeatureSchemaVersion: d.FeatureSchemaVersion,
			AdvisorModelVersion:  d.ModelVersion,
			GatewayBuild:         r.gatewayBuild,
		},
		FeatureSchemaVersion: d.FeatureSchemaVersion,
		WorkflowID:           d.WorkflowID,
		TaskID:               d.TaskID,
		AgentID:              d.AgentID,
		ExecutionID:          d.ExecutionID,
		ParentExecutionID:    d.ParentExecutionID,
	}
	for _, h := range d.MessageHashes {
		ev.MessageHashes = append(ev.MessageHashes, events.MessageHash{Hash: h.Hash, Tokens: h.Tokens})
	}
	ev.RoutingDecision = events.RoutingDecisionSummary{
		Strategy:                   d.Strategy,
		Reason:                     d.Reason,
		FallbackChain:              append([]string(nil), d.FallbackChain...),
		AdvisorUsed:                d.AdvisorUsed,
		AdvisorMode:                d.AdvisorMode,
		AdvisorRecommendedProvider: d.AdvisorRecommendedProvider,
		AdvisorRecommendedModel:    d.AdvisorRecommendedModel,
		CounterfactualCostMicros:   d.CounterfactualCostMicros,
		AdvisorModelVersion:        d.ModelVersion,
		Confidence:                 d.Confidence,
	}
	if d.Stage == "settle" {
		ev.SettledCostMicros = d.ActualCostMicros
	}
	ev.Latency = events.Latency{
		TotalMicros:    d.LatencyTotal.Microseconds(),
		ProviderMicros: d.LatencyProvider.Microseconds(),
	}
	outcome, skipReason := deriveCacheOutcome(d)
	ev.CacheOutcome = events.CacheOutcome{Outcome: outcome, SkipReason: skipReason}
	if d.RoutingInputs != nil {
		ev.RequestedModel = d.RoutingInputs.RequestedModel
		ri := &events.RoutingInputs{
			RequestedModel: d.RoutingInputs.RequestedModel,
			MLEligible:     d.RoutingInputs.MLEligible,
			Features:       mapFeatures(d.RoutingInputs.Features),
			AdvisorRecommendation: events.AdvisorRecommendation{
				Provider:                 d.RoutingInputs.AdvisorRecommendation.Provider,
				Model:                    d.RoutingInputs.AdvisorRecommendation.Model,
				Confidence:               d.RoutingInputs.AdvisorRecommendation.Confidence,
				AdvisorModelVersion:      d.RoutingInputs.AdvisorRecommendation.AdvisorModelVersion,
				AdvisorUsed:              d.RoutingInputs.AdvisorRecommendation.AdvisorUsed,
				AdvisorMode:              d.RoutingInputs.AdvisorRecommendation.AdvisorMode,
				CounterfactualCostMicros: d.RoutingInputs.AdvisorRecommendation.CounterfactualCostMicros,
			},
			PolicyVersion:        d.RoutingInputs.PolicyVersion,
			PricingVersion:       d.RoutingInputs.PricingVersion,
			FeatureSchemaVersion: d.RoutingInputs.FeatureSchemaVersion,
			RouterConfigVersion:  d.RoutingInputs.RouterConfigVersion,
			PolicyConfigSHA256:   d.RoutingInputs.PolicyConfigSHA256,
			PricingConfigSHA256:  d.RoutingInputs.PricingConfigSHA256,
		}
		for _, candidate := range d.RoutingInputs.Candidates {
			ri.Candidates = append(ri.Candidates, events.RoutingCandidate{
				Provider:      candidate.Provider,
				Model:         candidate.Model,
				EstCostMicros: candidate.EstCostMicros,
				BreakerState:  candidate.BreakerState,
			})
		}
		ev.RoutingInputs = ri
		ev.Features = ri.Features
		if ev.Versions.FeatureSchemaVersion == 0 {
			ev.Versions.FeatureSchemaVersion = ri.FeatureSchemaVersion
		}
		if ev.Versions.PolicyVersion == "" {
			ev.Versions.PolicyVersion = ri.PolicyVersion
		}
		if ev.Versions.PricingVersion == "" {
			ev.Versions.PricingVersion = ri.PricingVersion
		}
		if ev.FeatureSchemaVersion == 0 {
			ev.FeatureSchemaVersion = ri.FeatureSchemaVersion
		}
	}
	if ev.Features.FeatureSchemaVersion == 0 && ev.FeatureSchemaVersion != 0 {
		ev.Features.FeatureSchemaVersion = ev.FeatureSchemaVersion
	}
	if eventType == events.EventTypeAdminCache {
		ev.Admin = &events.AdminAction{
			Action: "cache_invalidate",
			Actor:  "admin",
			Scope:  d.CacheScope,
			Target: d.CacheTarget,
		}
	}
	return ev
}

func eventTypeForStage(stage string) string {
	switch stage {
	case "admin_cache_invalidate", "cache_epoch_auto_bump":
		return events.EventTypeAdminCache
	case "route":
		return events.EventTypeRoutingDecision
	case "cache_hit", "semantic_lookup", "cache_recheck":
		return events.EventTypeCacheOutcome
	case "settle":
		return events.EventTypeUsage
	default:
		return events.EventTypePolicyDecision
	}
}

func policyCode(d pipeline.PolicyDecision) string {
	if d.ErrorCode != "" {
		return d.ErrorCode
	}
	if !d.Allowed {
		return d.Reason
	}
	return ""
}

func deriveCacheOutcome(d pipeline.PolicyDecision) (string, string) {
	if d.CacheOutcome != "" {
		return d.CacheOutcome, d.CacheSkipReason
	}
	switch d.Stage {
	case "cache_hit":
		if strings.Contains(d.Reason, "semantic") {
			return events.CacheSemantic, ""
		}
		return events.CacheExact, ""
	case "semantic_lookup":
		if d.Reason == "" {
			return events.CacheMiss, ""
		}
		return events.CacheMiss, d.Reason
	case "cache_recheck":
		return events.CacheMiss, d.Reason
	}
	return "", ""
}

func mapFeatures(f pipeline.FeatureSnapshot) events.Features {
	return events.Features{
		FeatureSchemaVersion:       f.FeatureSchemaVersion,
		PromptTokensLowerBound:     f.PromptTokensLowerBound,
		PromptTokensUpperBound:     f.PromptTokensUpperBound,
		CompletionTokensLowerBound: f.CompletionTokensLowerBound,
		CompletionTokensUpperBound: f.CompletionTokensUpperBound,
		MessageCount:               f.MessageCount,
		LengthBucket:               f.LengthBucket,
		TenantTags:                 append([]string(nil), f.TenantTags...),
	}
}

var _ pipeline.DecisionSink = (*Recorder)(nil)
var _ pipeline.StrictDecisionSink = (*Recorder)(nil)
var _ pipeline.AuditGate = (*Recorder)(nil)
var _ pipeline.AuditGapReporter = (*Recorder)(nil)

var _ = time.Microsecond
