package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
)

// Publisher implements the existing pipeline DecisionSink interface and
// ingests workflow executions from Phase 7 policy decision events. It forwards
// every decision to an optional next sink (for example the audit recorder).
type Publisher struct {
	Service *Service
	Next    pipeline.DecisionSink
	Logger  *slog.Logger
}

// NewPublisher builds an execution event publisher.
func NewPublisher(service *Service, next pipeline.DecisionSink, logger *slog.Logger) *Publisher {
	return &Publisher{Service: service, Next: next, Logger: logger}
}

// Record implements pipeline.DecisionSink.
func (p *Publisher) Record(decision pipeline.PolicyDecision) {
	_ = p.RecordStrict(decision)
}

// RecordStrict implements pipeline.StrictDecisionSink. Workflow ingestion is
// best-effort and never affects the LLM request path.
func (p *Publisher) RecordStrict(decision pipeline.PolicyDecision) error {
	if p != nil {
		p.publish(decision)
	}
	if p == nil || p.Next == nil {
		return nil
	}
	if strict, ok := p.Next.(pipeline.StrictDecisionSink); ok {
		return strict.RecordStrict(decision)
	}
	p.Next.Record(decision)
	return nil
}

// PreflightAudit implements pipeline.AuditGate by forwarding to Next.
func (p *Publisher) PreflightAudit() error {
	if p != nil {
		if gate, ok := p.Next.(pipeline.AuditGate); ok {
			return gate.PreflightAudit()
		}
	}
	return nil
}

// RecordAuditGap implements pipeline.AuditGapReporter by forwarding to Next.
func (p *Publisher) RecordAuditGap(requestID, tenantID string) {
	if p != nil {
		if reporter, ok := p.Next.(pipeline.AuditGapReporter); ok {
			reporter.RecordAuditGap(requestID, tenantID)
		}
	}
}

func (p *Publisher) publish(decision pipeline.PolicyDecision) {
	if p == nil || p.Service == nil || decision.WorkflowID == "" || decision.TenantID == "" {
		return
	}
	executionID := decision.ExecutionID
	if executionID == "" {
		executionID = decision.RequestID
	}
	if executionID == "" {
		return
	}
	timestamp := decision.Timestamp
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}
	hashes := make([]MessageHash, 0, len(decision.MessageHashes))
	for _, h := range decision.MessageHashes {
		hashes = append(hashes, MessageHash{Hash: h.Hash, Tokens: int64(h.Tokens)})
	}
	base := Event{
		WorkflowID:        decision.WorkflowID,
		TaskID:            decision.TaskID,
		AgentID:           decision.AgentID,
		ExecutionID:       executionID,
		ParentExecutionID: decision.ParentExecutionID,
		Model:             decision.Model,
		Provider:          decision.Provider,
		MessageHashes:     hashes,
		InputHash:         decision.InputHash,
		Timestamp:         timestamp,
	}
	var events []Event
	switch decision.Stage {
	case "route":
		if !decision.Allowed {
			return
		}
		ev := base
		ev.EventID = pipelineEventID(decision.WorkflowID, executionID, "start")
		ev.EventType = EventExecutionStart
		ev.Status = ExecutionRunning
		if decision.EstimatedPromptTokens > 0 {
			ev.InputTokens = int64(decision.EstimatedPromptTokens)
		}
		ev.StartedAt = timestamp
		events = append(events, ev)
	case "settle":
		ev := base
		ev.EventID = pipelineEventID(decision.WorkflowID, executionID, "end")
		ev.EventType = EventExecutionEnd
		ev.Status = ExecutionCompleted
		if !decision.Allowed || decision.ErrorCode != "" ||
			decision.Reason == "settled_with_error" ||
			(decision.ProviderStatus == 0 && decision.ErrorKind != "") {
			ev.Status = ExecutionFailed
		}
		if decision.ActualPromptTokens > 0 {
			ev.InputTokens = int64(decision.ActualPromptTokens)
		} else if decision.EstimatedPromptTokens > 0 {
			ev.InputTokens = int64(decision.EstimatedPromptTokens)
		}
		if decision.ActualCompletionTokens > 0 {
			ev.OutputTokens = int64(decision.ActualCompletionTokens)
		}
		if decision.ActualCostMicros > 0 {
			ev.CostMicroUSD = decision.ActualCostMicros
		}
		if decision.SavedCostEstimateMicros > 0 {
			ev.SavedCostMicroUSD = decision.SavedCostEstimateMicros
		}
		if decision.Reason == "cache_hit_settled" || decision.CacheOutcome == "exact" || decision.CacheOutcome == "semantic" {
			ev.CacheHit = true
			ev.CostMicroUSD = 0
		}
		if decision.LatencyTotal > 0 {
			ev.LatencyMS = decision.LatencyTotal.Milliseconds()
		}
		ev.EndedAt = timestamp
		events = append(events, ev)
	default:
		return
	}
	if err := p.Service.IngestInternalAs(decision.TenantID, decision.WorkflowID, decision.KeyID, events); err != nil && p.Logger != nil {
		p.Logger.Debug("workflow pipeline ingestion skipped", "err", err)
	}
}

func pipelineEventID(workflowID, executionID, phase string) string {
	sum := sha256.Sum256([]byte(workflowID + "\x00" + executionID + "\x00" + phase))
	return "pipe-" + hex.EncodeToString(sum[:16])
}

var _ pipeline.DecisionSink = (*Publisher)(nil)
var _ pipeline.StrictDecisionSink = (*Publisher)(nil)
var _ pipeline.AuditGate = (*Publisher)(nil)
var _ pipeline.AuditGapReporter = (*Publisher)(nil)
