// Package workflow owns workflow state, graph construction, ingestion, and
// advisory analysis orchestration.
package workflow

import (
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/graph"
)

// Core workflow graph model aliases shared with the graph subpackage.
type (
	WorkflowStatus  = graph.WorkflowStatus
	ExecutionStatus = graph.ExecutionStatus
	EdgeType        = graph.EdgeType
	EdgeOrigin      = graph.EdgeOrigin
	MessageHash     = graph.MessageHash
	Workflow        = graph.Workflow
	Execution       = graph.Execution
	Edge            = graph.Edge
	Finding         = graph.Finding
	Graph           = graph.Graph
	Node            = graph.Node
	NodeMetrics     = graph.NodeMetrics
	Event           = graph.Event
	CycleError      = graph.CycleError
)

// Workflow lifecycle states.
const (
	WorkflowCreated   WorkflowStatus = graph.WorkflowCreated
	WorkflowRunning   WorkflowStatus = graph.WorkflowRunning
	WorkflowCompleted WorkflowStatus = graph.WorkflowCompleted
	WorkflowFailed    WorkflowStatus = graph.WorkflowFailed
	WorkflowCancelled WorkflowStatus = graph.WorkflowCancelled
	WorkflowTimedOut  WorkflowStatus = graph.WorkflowTimedOut
)

// Execution lifecycle states.
const (
	ExecutionPending     ExecutionStatus = graph.ExecutionPending
	ExecutionRunning     ExecutionStatus = graph.ExecutionRunning
	ExecutionCompleted   ExecutionStatus = graph.ExecutionCompleted
	ExecutionFailed      ExecutionStatus = graph.ExecutionFailed
	ExecutionSkipped     ExecutionStatus = graph.ExecutionSkipped
	ExecutionConditional ExecutionStatus = graph.ExecutionConditional
	ExecutionRetried     ExecutionStatus = graph.ExecutionRetried
	ExecutionCancelled   ExecutionStatus = graph.ExecutionCancelled
	ExecutionTimedOut    ExecutionStatus = graph.ExecutionTimedOut
)

// EdgeType values.
const (
	EdgeDelegation   EdgeType = graph.EdgeDelegation
	EdgeDependency   EdgeType = graph.EdgeDependency
	EdgeHandoff      EdgeType = graph.EdgeHandoff
	EdgeInfoTransfer EdgeType = graph.EdgeInfoTransfer
	EdgeRetryOf      EdgeType = graph.EdgeRetryOf
	EdgeConditional  EdgeType = graph.EdgeConditional
	EdgeTemporal     EdgeType = graph.EdgeTemporal
)

// EdgeOrigin values.
const (
	OriginDeclared EdgeOrigin = graph.OriginDeclared
	OriginInferred EdgeOrigin = graph.OriginInferred
)

// Event type constants.
const (
	EventExecutionStart = graph.EventExecutionStart
	EventExecutionEnd   = graph.EventExecutionEnd
	EventTaskStart      = graph.EventTaskStart
	EventTaskEnd        = graph.EventTaskEnd
	EventHandoff        = graph.EventHandoff
	EventDependsOn      = graph.EventDependsOn
	EventEdge           = graph.EventEdge
	EventWorkflowCompl  = graph.EventWorkflowCompl
	EventWorkflowFail   = graph.EventWorkflowFail
	EventWorkflowCancel = graph.EventWorkflowCancel
)

// WorkflowEventTypes lists accepted explicit ingestion event types.
var WorkflowEventTypes = graph.WorkflowEventTypes

// ErrCycleDetected is the typed cycle error alias.
var ErrCycleDetected = graph.ErrCycleDetected

// Recommendation quality risk levels.
const (
	QualityRiskLow    = "low"
	QualityRiskMedium = "medium"
	QualityRiskHigh   = "high"
)

// Approval levels.
const (
	ApprovalAdvisoryOnly    = "ADVISORY_ONLY"
	ApprovalTenant          = "TENANT_APPROVAL"
	ApprovalPolicyAutomated = "POLICY_AUTOMATED"
)

// Execution modes.
const (
	ModeAdvisory              = "ADVISORY"
	ModeGatewayEnforced       = "GATEWAY_ENFORCED"
	ModeOrchestratorDirective = "ORCHESTRATOR_DIRECTIVE"
)

// Confidence kinds.
const (
	ConfidenceRule       = "rule"
	ConfidenceCalibrated = "calibrated"
)

// Interval is an inclusive integer interval.
type Interval struct {
	Low  int64 `json:"low"`
	High int64 `json:"high"`
}

// Recommendation is one advisory workflow optimization proposal.
type Recommendation struct {
	RecommendationID             string   `json:"recommendation_id"`
	OriginalStrategy             string   `json:"original_strategy"`
	ProposedStrategy             string   `json:"proposed_strategy"`
	ExpectedCostDeltaMicroUSD    int64    `json:"expected_cost_delta_micro_usd"`
	ExpectedCostDeltaInterval    Interval `json:"expected_cost_delta_interval"`
	ExpectedLatencyDeltaMS       int64    `json:"expected_latency_delta_ms"`
	ExpectedLatencyDeltaInterval Interval `json:"expected_latency_delta_interval"`
	QualityRisk                  string   `json:"quality_risk"`
	QualityImpactNote            string   `json:"quality_impact_note"`
	Confidence                   float64  `json:"confidence"`
	ConfidenceKind               string   `json:"confidence_kind"`
	Explanation                  string   `json:"explanation"`
	Evidence                     []string `json:"evidence"`
	ApprovalLevel                string   `json:"approval_level"`
	ExecutionMode                string   `json:"execution_mode"`
	AnalyzerVersion              string   `json:"analyzer_version"`
	RuleSetVersion               string   `json:"rule_set_version"`
	InputGraphHash               string   `json:"input_graph_hash"`

	Type               string `json:"type,omitempty"`
	TargetAgentID      string `json:"target_agent_id,omitempty"`
	TargetTaskType     string `json:"target_task_type,omitempty"`
	TargetModel        string `json:"target_model,omitempty"`
	Directive          string `json:"directive,omitempty"`
	ProposedGraph      *Graph `json:"proposed_graph,omitempty"`
	AffectedExecutions int64  `json:"affected_executions,omitempty"`
}

// EvaluationResult is the advisory analysis result.
type EvaluationResult struct {
	TenantID          string           `json:"tenant_id"`
	WorkflowID        string           `json:"workflow_id"`
	EvaluationID      string           `json:"evaluation_id"`
	Recommendations   []Recommendation `json:"recommendations"`
	Findings          []Finding        `json:"findings"`
	InputGraphHash    string           `json:"input_graph_hash"`
	AnalyzerVersion   string           `json:"analyzer_version"`
	RuleSetVersion    string           `json:"rule_set_version"`
	CreatedAt         time.Time        `json:"created_at"`
	TotalCostMicroUSD int64            `json:"total_cost_micro_usd"`
	TotalLatencyMS    int64            `json:"total_latency_ms"`
}
