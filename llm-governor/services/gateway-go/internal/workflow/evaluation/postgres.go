package evaluation

import (
	"context"
	"encoding/json"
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

func (s *PostgresStore) SaveEvaluationRecord(ctx context.Context, record Record) error {
	if s == nil || s.pool == nil {
		return nil
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	evidence, err := json.Marshal(record.EvidenceLinks)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
INSERT INTO evaluations (
  tenant_id, evaluation_id, workflow_id, input_graph_hash, analyzer_version,
  rule_set_version, findings, result, total_cost_micro_usd, total_latency_ms,
  created_at, kind, recommendation_id, regression, evidence_links
) VALUES ($1,$2,$3,$4,$5,$6,'[]'::jsonb,$7::jsonb,0,0,$8,'workflow_evaluation',$9,$10,$11::jsonb)
ON CONFLICT (tenant_id, evaluation_id) DO UPDATE SET
  workflow_id = EXCLUDED.workflow_id,
  input_graph_hash = EXCLUDED.input_graph_hash,
  analyzer_version = EXCLUDED.analyzer_version,
  rule_set_version = EXCLUDED.rule_set_version,
  result = EXCLUDED.result,
  kind = EXCLUDED.kind,
  recommendation_id = EXCLUDED.recommendation_id,
  regression = EXCLUDED.regression,
  evidence_links = EXCLUDED.evidence_links`,
		record.TenantID, record.EvaluationID, record.WorkflowID,
		record.InputGraphHash, record.AnalyzerVersion, record.RuleSetVersion,
		string(payload), record.CreatedAt.UTC(), record.RecommendationID,
		record.Regression, string(evidence))
	return err
}

func (s *PostgresStore) ListEvaluationRecords(ctx context.Context, tenantID, workflowID, recommendationID string) ([]Record, error) {
	if s == nil || s.pool == nil {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
SELECT result, created_at
FROM evaluations
WHERE tenant_id = $1
  AND workflow_id = $2
  AND kind = 'workflow_evaluation'
  AND ($3 = '' OR recommendation_id = $3)
ORDER BY created_at ASC, evaluation_id ASC`, tenantID, workflowID, recommendationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	records := make([]Record, 0)
	for rows.Next() {
		var raw []byte
		var createdAt time.Time
		if err := rows.Scan(&raw, &createdAt); err != nil {
			return nil, err
		}
		var record Record
		if err := json.Unmarshal(raw, &record); err != nil {
			return nil, err
		}
		if record.TenantID == "" {
			record.TenantID = tenantID
		}
		if record.WorkflowID == "" {
			record.WorkflowID = workflowID
		}
		if record.CreatedAt.IsZero() {
			record.CreatedAt = createdAt.UTC()
		}
		records = append(records, record)
	}
	if rows.Err() != nil {
		return nil, rows.Err()
	}
	return records, nil
}
