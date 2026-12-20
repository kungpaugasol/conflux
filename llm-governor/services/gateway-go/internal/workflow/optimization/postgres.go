package optimization

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	if pool == nil {
		return nil
	}
	return &PostgresStore{pool: pool}
}

func (s *PostgresStore) SnapshotConfig(ctx context.Context, kind string, body []byte) (string, error) {
	if s == nil || s.pool == nil {
		return "", nil
	}
	if strings.TrimSpace(kind) == "" || len(body) == 0 {
		return "", fmt.Errorf("workflow optimization snapshot: kind and body are required")
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	_, err := s.pool.Exec(ctx, `INSERT INTO config_snapshots (sha256, kind, body) VALUES ($1,$2,$3) ON CONFLICT (sha256) DO NOTHING`, digest, kind, string(body))
	if err != nil {
		return "", err
	}
	return digest, nil
}

func nullableTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

func (s *PostgresStore) SaveRecommendation(ctx context.Context, rec Record) error {
	if s == nil || s.pool == nil {
		return nil
	}
	var proposedGraph any
	if rec.ProposedGraph != nil {
		if raw, err := json.Marshal(rec.ProposedGraph); err == nil {
			proposedGraph = string(raw)
		}
	} else {
		proposedGraph = nil
	}
	evidence, _ := json.Marshal(rec.Evidence)
	_, err := s.pool.Exec(ctx, `
INSERT INTO recommendations (
  tenant_id, workflow_id, recommendation_id, original_strategy, proposed_strategy,
  expected_cost_delta_micro_usd, expected_cost_delta_low_micro_usd, expected_cost_delta_high_micro_usd,
  expected_latency_delta_ms, expected_latency_delta_low_ms, expected_latency_delta_high_ms,
  quality_risk, quality_impact_note, confidence, confidence_kind, explanation, evidence,
  approval_level, execution_mode, analyzer_version, rule_set_version, input_graph_hash,
  type, target_agent_id, target_task_type, target_model, directive, affected_executions, proposed_graph,
  status, decision, actor, decision_reason, refusal_reason,
  policy_version, policy_snapshot_sha256, previous_policy_version, previous_policy_snapshot_sha256,
  holdout, directive_id, approved_by, decided_at, applied_at, rolled_back_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17::jsonb,$18,$19,$20,$21,$22,
  $23,$24,$25,$26,$27,$28,$29::jsonb,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40,$41,$42,$43,$44)
ON CONFLICT (tenant_id, workflow_id, recommendation_id) DO UPDATE SET
  original_strategy=EXCLUDED.original_strategy, proposed_strategy=EXCLUDED.proposed_strategy,
  expected_cost_delta_micro_usd=EXCLUDED.expected_cost_delta_micro_usd,
  expected_cost_delta_low_micro_usd=EXCLUDED.expected_cost_delta_low_micro_usd,
  expected_cost_delta_high_micro_usd=EXCLUDED.expected_cost_delta_high_micro_usd,
  expected_latency_delta_ms=EXCLUDED.expected_latency_delta_ms,
  expected_latency_delta_low_ms=EXCLUDED.expected_latency_delta_low_ms,
  expected_latency_delta_high_ms=EXCLUDED.expected_latency_delta_high_ms,
  quality_risk=EXCLUDED.quality_risk, quality_impact_note=EXCLUDED.quality_impact_note,
  confidence=EXCLUDED.confidence, confidence_kind=EXCLUDED.confidence_kind,
  explanation=EXCLUDED.explanation, evidence=EXCLUDED.evidence,
  approval_level=EXCLUDED.approval_level, execution_mode=EXCLUDED.execution_mode,
  analyzer_version=EXCLUDED.analyzer_version, rule_set_version=EXCLUDED.rule_set_version,
  input_graph_hash=EXCLUDED.input_graph_hash, type=EXCLUDED.type,
  target_agent_id=EXCLUDED.target_agent_id, target_task_type=EXCLUDED.target_task_type,
  target_model=EXCLUDED.target_model, directive=EXCLUDED.directive,
  affected_executions=EXCLUDED.affected_executions, proposed_graph=EXCLUDED.proposed_graph,
  status=EXCLUDED.status, decision=EXCLUDED.decision, actor=EXCLUDED.actor,
  decision_reason=EXCLUDED.decision_reason, refusal_reason=EXCLUDED.refusal_reason,
  policy_version=EXCLUDED.policy_version, policy_snapshot_sha256=EXCLUDED.policy_snapshot_sha256,
  previous_policy_version=EXCLUDED.previous_policy_version,
  previous_policy_snapshot_sha256=EXCLUDED.previous_policy_snapshot_sha256,
  holdout=EXCLUDED.holdout, directive_id=EXCLUDED.directive_id, approved_by=EXCLUDED.approved_by,
  decided_at=EXCLUDED.decided_at, applied_at=EXCLUDED.applied_at, rolled_back_at=EXCLUDED.rolled_back_at`,
		rec.TenantID, rec.WorkflowID, rec.RecommendationID,
		rec.OriginalStrategy, rec.ProposedStrategy,
		rec.ExpectedCostDeltaMicroUSD, rec.ExpectedCostDeltaInterval.Low, rec.ExpectedCostDeltaInterval.High,
		rec.ExpectedLatencyDeltaMS, rec.ExpectedLatencyDeltaInterval.Low, rec.ExpectedLatencyDeltaInterval.High,
		rec.QualityRisk, rec.QualityImpactNote, rec.Confidence, rec.ConfidenceKind,
		rec.Explanation, string(evidence), rec.ApprovalLevel, rec.ExecutionMode,
		rec.AnalyzerVersion, rec.RuleSetVersion, rec.InputGraphHash,
		rec.Type, rec.TargetAgentID, rec.TargetTaskType, rec.TargetModel, rec.Directive,
		rec.AffectedExecutions, proposedGraph,
		rec.Status, rec.Decision, rec.Actor, rec.Reason, rec.RefusalReason,
		rec.PolicyVersion, rec.PolicySnapshotSHA, rec.PreviousPolicyVersion, rec.PreviousPolicySnapshotSHA,
		rec.Holdout, rec.DirectiveID, rec.ApprovedBy,
		nullableTime(rec.DecidedAt), nullableTime(rec.AppliedAt), nullableTime(rec.RolledBackAt),
	)
	return err
}

func (s *PostgresStore) SaveDecision(ctx context.Context, dec DecisionRecord) error {
	if s == nil || s.pool == nil {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
INSERT INTO recommendation_decisions (
  tenant_id, decision_id, workflow_id, recommendation_id, decision, actor, reason, created_at,
  actor_key_id, via, analyzer_version, rule_set_version, input_graph_hash, policy_version, policy_snapshot_sha256
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
ON CONFLICT (tenant_id, decision_id) DO NOTHING`,
		dec.TenantID, dec.DecisionID, dec.WorkflowID, dec.RecommendationID, dec.Decision,
		dec.Actor, dec.Reason, dec.CreatedAt, dec.ActorKeyID, dec.Via,
		dec.AnalyzerVersion, dec.RuleSetVersion, dec.InputGraphHash,
		dec.PolicyVersion, dec.PolicySnapshotSHA,
	)
	return err
}

func (s *PostgresStore) SaveDirective(ctx context.Context, directive Directive) error {
	if s == nil || s.pool == nil {
		return nil
	}
	evidence, _ := json.Marshal(directive.Evidence)
	details, _ := json.Marshal(directive.Details)
	_, err := s.pool.Exec(ctx, `
INSERT INTO workflow_directives (
  tenant_id, workflow_id, directive_id, recommendation_id, type, summary, status,
  policy_version, policy_snapshot_sha256, evidence, details, created_at, rolled_back_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb,$12,$13)
ON CONFLICT (tenant_id, workflow_id, directive_id) DO UPDATE SET
  status=EXCLUDED.status, summary=EXCLUDED.summary, policy_version=EXCLUDED.policy_version,
  policy_snapshot_sha256=EXCLUDED.policy_snapshot_sha256, rolled_back_at=EXCLUDED.rolled_back_at`,
		directive.TenantID, directive.WorkflowID, directive.DirectiveID, directive.RecommendationID,
		directive.Type, directive.Summary, directive.Status, directive.PolicyVersion,
		directive.PolicySnapshotSHA, string(evidence), string(details),
		directive.CreatedAt, nullableTime(directive.RolledBackAt),
	)
	return err
}
