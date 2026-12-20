package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresEvictor persists evicted workflow snapshots and evaluation results
// to the Phase 10 Postgres tables.
type PostgresEvictor struct {
	pool *pgxpool.Pool
}

// NewPostgresEvictor opens a bounded Postgres pool.
func NewPostgresEvictor(dsn string) (*PostgresEvictor, error) {
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		return nil, fmt.Errorf("workflow postgres: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("workflow postgres: ping: %w", err)
	}
	return &PostgresEvictor{pool: pool}, nil
}

// Close closes the Postgres pool.
func (p *PostgresEvictor) Close() {
	if p != nil && p.pool != nil {
		p.pool.Close()
	}
}

// Pool exposes the underlying connection pool for optional persistence adapters.
func (p *PostgresEvictor) Pool() *pgxpool.Pool {
	if p == nil {
		return nil
	}
	return p.pool
}

// PersistWorkflow upserts a workflow snapshot within one transaction.
func (p *PostgresEvictor) PersistWorkflow(ctx context.Context, snap Snapshot) error {
	if p == nil || p.pool == nil {
		return nil
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	wf := snap.Workflow
	if _, err := tx.Exec(ctx, `
INSERT INTO workflows (tenant_id, workflow_id, status, truncated, graph_invalid, graph_error, created_at, updated_at, last_event_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8)
ON CONFLICT (tenant_id, workflow_id) DO UPDATE SET
  status = EXCLUDED.status,
  truncated = workflows.truncated OR EXCLUDED.truncated,
  graph_invalid = EXCLUDED.graph_invalid,
  graph_error = EXCLUDED.graph_error,
  updated_at = GREATEST(workflows.updated_at, EXCLUDED.updated_at),
  last_event_at = GREATEST(workflows.last_event_at, EXCLUDED.last_event_at)`,
		wf.TenantID, wf.WorkflowID, string(wf.Status), wf.Truncated, wf.GraphInvalid, wf.GraphError, wf.CreatedAt, wf.UpdatedAt); err != nil {
		return err
	}
	for _, exec := range snap.Executions {
		if exec.AgentID != "" {
			if _, err := tx.Exec(ctx, `
INSERT INTO agents (tenant_id, workflow_id, agent_id, last_seen_at)
VALUES ($1,$2,$3,now())
ON CONFLICT (tenant_id, workflow_id, agent_id) DO UPDATE SET last_seen_at = now()`,
				wf.TenantID, wf.WorkflowID, exec.AgentID); err != nil {
				return err
			}
		}
		if exec.AgentID != "" && exec.TaskID != "" {
			if _, err := tx.Exec(ctx, `
INSERT INTO tasks (tenant_id, workflow_id, task_id, last_seen_at)
VALUES ($1,$2,$3,now())
ON CONFLICT (tenant_id, workflow_id, task_id) DO UPDATE SET last_seen_at = now()`,
				wf.TenantID, wf.WorkflowID, exec.TaskID); err != nil {
				return err
			}
		}
		dependsOn, _ := json.Marshal(exec.DependsOn)
		hashes, _ := json.Marshal(exec.MessageHashes)
		var startedAt, endedAt any
		if !exec.StartedAt.IsZero() {
			startedAt = exec.StartedAt
		}
		if !exec.EndedAt.IsZero() {
			endedAt = exec.EndedAt
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO executions (
  tenant_id, execution_id, workflow_id, agent_id, task_id, parent_execution_id,
  depends_on, retry_of, model, provider, input_tokens, output_tokens, cost_micro_usd,
  saved_cost_micro_usd, cache_hit, latency_ms, queue_wait_ms, status, message_hashes, input_hash, output_hash,
  started_at, ended_at, updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,now())
ON CONFLICT (tenant_id, execution_id) DO UPDATE SET
  workflow_id = EXCLUDED.workflow_id,
  agent_id = EXCLUDED.agent_id,
  task_id = EXCLUDED.task_id,
  parent_execution_id = EXCLUDED.parent_execution_id,
  depends_on = EXCLUDED.depends_on,
  retry_of = EXCLUDED.retry_of,
  model = EXCLUDED.model,
  provider = EXCLUDED.provider,
  input_tokens = EXCLUDED.input_tokens,
  output_tokens = EXCLUDED.output_tokens,
  cost_micro_usd = EXCLUDED.cost_micro_usd,
  saved_cost_micro_usd = EXCLUDED.saved_cost_micro_usd,
  cache_hit = EXCLUDED.cache_hit,
  latency_ms = EXCLUDED.latency_ms,
  queue_wait_ms = EXCLUDED.queue_wait_ms,
  status = EXCLUDED.status,
  message_hashes = EXCLUDED.message_hashes,
  input_hash = EXCLUDED.input_hash,
  output_hash = EXCLUDED.output_hash,
  started_at = EXCLUDED.started_at,
  ended_at = EXCLUDED.ended_at,
  updated_at = now()`,
			wf.TenantID, exec.ExecutionID, wf.WorkflowID, exec.AgentID, exec.TaskID,
			exec.ParentExecutionID, dependsOn, exec.RetryOf, exec.Model, exec.Provider,
			exec.InputTokens, exec.OutputTokens, exec.CostMicroUSD, exec.SavedCostMicroUSD, exec.CacheHit, exec.LatencyMS,
			exec.QueueWaitMS, string(exec.Status), hashes, exec.InputHash, exec.OutputHash,
			startedAt, endedAt); err != nil {
			return err
		}
	}
	for _, edge := range snap.Edges {
		if _, err := tx.Exec(ctx, `
INSERT INTO workflow_edges (tenant_id, workflow_id, from_node, to_node, edge_type, origin, transferred_tokens)
VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (tenant_id, workflow_id, from_node, to_node, edge_type, origin) DO UPDATE SET
  transferred_tokens = GREATEST(workflow_edges.transferred_tokens, EXCLUDED.transferred_tokens)`,
			wf.TenantID, wf.WorkflowID, edge.From, edge.To, string(edge.Type), string(edge.Origin), edge.TransferredTokens); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// SaveEvaluation persists an evaluation result and its recommendations.
func (p *PostgresEvictor) SaveEvaluation(ctx context.Context, result EvaluationResult) error {
	if p == nil || p.pool == nil {
		return nil
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	findingsJSON, _ := json.Marshal(result.Findings)
	resultJSON, _ := json.Marshal(result)
	if _, err := tx.Exec(ctx, `
INSERT INTO evaluations (
  tenant_id, evaluation_id, workflow_id, input_graph_hash, analyzer_version,
  rule_set_version, findings, result, total_cost_micro_usd, total_latency_ms, created_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT (tenant_id, evaluation_id) DO NOTHING`,
		result.TenantID, result.EvaluationID, result.WorkflowID, result.InputGraphHash,
		result.AnalyzerVersion, result.RuleSetVersion, findingsJSON, resultJSON,
		result.TotalCostMicroUSD, result.TotalLatencyMS, result.CreatedAt); err != nil {
		return err
	}
	for _, rec := range result.Recommendations {
		evidence, _ := json.Marshal(rec.Evidence)
		if _, err := tx.Exec(ctx, `
INSERT INTO recommendations (
  tenant_id, workflow_id, recommendation_id, original_strategy, proposed_strategy,
  expected_cost_delta_micro_usd, expected_cost_delta_low_micro_usd, expected_cost_delta_high_micro_usd,
  expected_latency_delta_ms, expected_latency_delta_low_ms, expected_latency_delta_high_ms,
  quality_risk, quality_impact_note, confidence, confidence_kind, explanation, evidence,
  approval_level, execution_mode, analyzer_version, rule_set_version, input_graph_hash
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)
ON CONFLICT (tenant_id, workflow_id, recommendation_id) DO UPDATE SET
  original_strategy = EXCLUDED.original_strategy,
  proposed_strategy = EXCLUDED.proposed_strategy,
  expected_cost_delta_micro_usd = EXCLUDED.expected_cost_delta_micro_usd,
  expected_cost_delta_low_micro_usd = EXCLUDED.expected_cost_delta_low_micro_usd,
  expected_cost_delta_high_micro_usd = EXCLUDED.expected_cost_delta_high_micro_usd,
  expected_latency_delta_ms = EXCLUDED.expected_latency_delta_ms,
  expected_latency_delta_low_ms = EXCLUDED.expected_latency_delta_low_ms,
  expected_latency_delta_high_ms = EXCLUDED.expected_latency_delta_high_ms,
  quality_risk = EXCLUDED.quality_risk,
  quality_impact_note = EXCLUDED.quality_impact_note,
  confidence = EXCLUDED.confidence,
  confidence_kind = EXCLUDED.confidence_kind,
  explanation = EXCLUDED.explanation,
  evidence = EXCLUDED.evidence,
  approval_level = EXCLUDED.approval_level,
  execution_mode = EXCLUDED.execution_mode,
  analyzer_version = EXCLUDED.analyzer_version,
  rule_set_version = EXCLUDED.rule_set_version,
  input_graph_hash = EXCLUDED.input_graph_hash`,
			result.TenantID, result.WorkflowID, rec.RecommendationID, rec.OriginalStrategy,
			rec.ProposedStrategy, rec.ExpectedCostDeltaMicroUSD, rec.ExpectedCostDeltaInterval.Low,
			rec.ExpectedCostDeltaInterval.High, rec.ExpectedLatencyDeltaMS,
			rec.ExpectedLatencyDeltaInterval.Low, rec.ExpectedLatencyDeltaInterval.High,
			rec.QualityRisk, rec.QualityImpactNote, rec.Confidence, rec.ConfidenceKind,
			rec.Explanation, evidence, rec.ApprovalLevel, rec.ExecutionMode,
			rec.AnalyzerVersion, rec.RuleSetVersion, rec.InputGraphHash); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
