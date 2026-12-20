package evaluation

import (
	"context"
	"encoding/json"
	"time"
)

type Interval struct {
	Low  int64 `json:"low"`
	High int64 `json:"high"`
}

type Predicted struct {
	CostDeltaMicroUSD    int64     `json:"cost_delta_micro_usd"`
	CostDeltaInterval    *Interval `json:"cost_delta_interval,omitempty"`
	LatencyDeltaMS       int64     `json:"latency_delta_ms"`
	LatencyDeltaInterval *Interval `json:"latency_delta_interval,omitempty"`
	QualityRisk          string    `json:"quality_risk"`
	QualityImpactNote    string    `json:"quality_impact_note"`
	Confidence           float64   `json:"confidence"`
	ConfidenceKind       string    `json:"confidence_kind"`
}

type Measured struct {
	TokensBaseline          int64    `json:"tokens_baseline"`
	TokensOptimized         int64    `json:"tokens_optimized"`
	TokensDelta             int64    `json:"tokens_delta"`
	CostBaselineMicroUSD    int64    `json:"cost_baseline_micro_usd"`
	CostOptimizedMicroUSD   int64    `json:"cost_optimized_micro_usd"`
	CostDeltaMicroUSD       int64    `json:"cost_delta_micro_usd"`
	CostDeltaCILowMicroUSD  *int64   `json:"cost_delta_ci_low_micro_usd,omitempty"`
	CostDeltaCIHighMicroUSD *int64   `json:"cost_delta_ci_high_micro_usd,omitempty"`
	LatencyBaselineMS       float64  `json:"latency_baseline_ms"`
	LatencyOptimizedMS      float64  `json:"latency_optimized_ms"`
	LatencyDeltaMS          float64  `json:"latency_delta_ms"`
	LatencyDeltaCILowMS     *float64 `json:"latency_delta_ci_low_ms,omitempty"`
	LatencyDeltaCIHighMS    *float64 `json:"latency_delta_ci_high_ms,omitempty"`
	QualityBaselineRate     float64  `json:"quality_baseline_rate"`
	QualityOptimizedRate    float64  `json:"quality_optimized_rate"`
	QualityDelta            float64  `json:"quality_delta"`
	QualityDeltaCILow       *float64 `json:"quality_delta_ci_low,omitempty"`
	QualityDeltaCIHigh      *float64 `json:"quality_delta_ci_high,omitempty"`
	NonInferiorityMargin    float64  `json:"non_inferiority_margin"`
	NonInferiorityPass      bool     `json:"non_inferiority_pass"`
	McNemarPValue           *float64 `json:"mcnemar_p_value,omitempty"`
	JudgedProxy             bool     `json:"judged_proxy,omitempty"`
	QualityEvalVersion      string   `json:"quality_eval_version,omitempty"`
}

type Record struct {
	TenantID             string          `json:"tenant_id"`
	EvaluationID         string          `json:"evaluation_id"`
	WorkflowID           string          `json:"workflow_id"`
	RecommendationID     string          `json:"recommendation_id,omitempty"`
	Strategy             string          `json:"strategy,omitempty"`
	BaselineWorkflowID   string          `json:"baseline_workflow_id,omitempty"`
	OptimizedWorkflowID  string          `json:"optimized_workflow_id,omitempty"`
	QualityEvalVersion   string          `json:"quality_eval_version,omitempty"`
	NonInferiorityMargin float64         `json:"non_inferiority_margin"`
	Predicted            json.RawMessage `json:"predicted,omitempty"`
	Measured             json.RawMessage `json:"measured,omitempty"`
	Regression           bool            `json:"regression"`
	RegressionFlag       bool            `json:"regression_flag"`
	RegressionSignals    []string        `json:"regression_signals,omitempty"`
	EvidenceLinks        []string        `json:"evidence_links,omitempty"`
	Evidence             []string        `json:"evidence,omitempty"`
	PairedComparison     json.RawMessage `json:"paired_comparison,omitempty"`
	Metadata             json.RawMessage `json:"metadata,omitempty"`
	Rollback             json.RawMessage `json:"rollback,omitempty"`
	InputGraphHash       string          `json:"input_graph_hash,omitempty"`
	AnalyzerVersion      string          `json:"analyzer_version,omitempty"`
	RuleSetVersion       string          `json:"rule_set_version,omitempty"`
	CreatedAt            time.Time       `json:"created_at"`
}

type PersistentStore interface {
	SaveEvaluationRecord(ctx context.Context, record Record) error
	ListEvaluationRecords(ctx context.Context, tenantID, workflowID, recommendationID string) ([]Record, error)
}
