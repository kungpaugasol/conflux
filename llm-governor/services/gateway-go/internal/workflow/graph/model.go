// Package graph provides a pure, deterministic workflow graph builder,
// traversal primitives, and dependency-preservation checks.
package graph

import "time"

// WorkflowStatus is the workflow lifecycle state.
type WorkflowStatus string

const (
	WorkflowCreated   WorkflowStatus = "created"
	WorkflowRunning   WorkflowStatus = "running"
	WorkflowCompleted WorkflowStatus = "completed"
	WorkflowFailed    WorkflowStatus = "failed"
	WorkflowCancelled WorkflowStatus = "cancelled"
	WorkflowTimedOut  WorkflowStatus = "timed_out"
)

// ExecutionStatus is the execution lifecycle state.
type ExecutionStatus string

const (
	ExecutionPending     ExecutionStatus = "pending"
	ExecutionRunning     ExecutionStatus = "running"
	ExecutionCompleted   ExecutionStatus = "completed"
	ExecutionFailed      ExecutionStatus = "failed"
	ExecutionSkipped     ExecutionStatus = "skipped"
	ExecutionConditional ExecutionStatus = "conditional"
	ExecutionRetried     ExecutionStatus = "retried"
	ExecutionCancelled   ExecutionStatus = "cancelled"
	ExecutionTimedOut    ExecutionStatus = "timed_out"
)

// EdgeType classifies a workflow graph edge.
type EdgeType string

const (
	EdgeDelegation   EdgeType = "delegation"
	EdgeDependency   EdgeType = "dependency"
	EdgeHandoff      EdgeType = "handoff"
	EdgeInfoTransfer EdgeType = "info_transfer"
	EdgeRetryOf      EdgeType = "retry_of"
	EdgeConditional  EdgeType = "conditional"
	EdgeTemporal     EdgeType = "temporal"
)

// EdgeOrigin records whether an edge was declared or inferred.
type EdgeOrigin string

const (
	OriginDeclared EdgeOrigin = "declared"
	OriginInferred EdgeOrigin = "inferred"
)

// MessageHash is a per-tenant HMAC hash and token estimate.
type MessageHash struct {
	Hash   string `json:"hash"`
	Tokens int64  `json:"tokens"`
}

// Workflow is the workflow summary record.
type Workflow struct {
	TenantID     string         `json:"tenant_id"`
	WorkflowID   string         `json:"workflow_id"`
	Status       WorkflowStatus `json:"status"`
	Truncated    bool           `json:"truncated"`
	GraphInvalid bool           `json:"graph_invalid,omitempty"`
	GraphError   string         `json:"graph_error,omitempty"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
}

// Execution is one attributable agent execution.
type Execution struct {
	ExecutionID       string          `json:"execution_id"`
	WorkflowID        string          `json:"workflow_id"`
	AgentID           string          `json:"agent_id"`
	TaskID            string          `json:"task_id"`
	ParentExecutionID string          `json:"parent_execution_id,omitempty"`
	DependsOn         []string        `json:"depends_on,omitempty"`
	RetryOf           string          `json:"retry_of,omitempty"`
	Model             string          `json:"model,omitempty"`
	Provider          string          `json:"provider,omitempty"`
	InputTokens       int64           `json:"input_tokens"`
	OutputTokens      int64           `json:"output_tokens"`
	CostMicroUSD      int64           `json:"cost_micro_usd"`
	SavedCostMicroUSD int64           `json:"saved_cost_micro_usd,omitempty"`
	CacheHit          bool            `json:"cache_hit,omitempty"`
	LatencyMS         int64           `json:"latency_ms"`
	QueueWaitMS       int64           `json:"queue_wait_ms"`
	Status            ExecutionStatus `json:"status"`
	MessageHashes     []MessageHash   `json:"message_hashes,omitempty"`
	InputHash         string          `json:"input_hash,omitempty"`
	OutputHash        string          `json:"output_hash,omitempty"`
	StartedAt         time.Time       `json:"started_at"`
	EndedAt           time.Time       `json:"ended_at"`
}

// Edge is one directed relationship in a workflow graph.
type Edge struct {
	From              string     `json:"from"`
	To                string     `json:"to"`
	Type              EdgeType   `json:"type"`
	Origin            EdgeOrigin `json:"origin"`
	Inferred          bool       `json:"inferred"`
	TransferredTokens int64      `json:"transferred_tokens"`
}

// Finding is a telemetry-derived observation.
type Finding struct {
	FindingID         string `json:"finding_id"`
	Code              string `json:"code"`
	Severity          string `json:"severity"`
	SubjectID         string `json:"subject_id"`
	Message           string `json:"message"`
	EvidenceCost      int64  `json:"evidence_cost_micro_usd"`
	EvidenceLatencyMS int64  `json:"evidence_latency_ms"`
}

// NodeMetrics are per-node integer metrics derived from execution telemetry.
type NodeMetrics struct {
	CostMicroUSD      int64 `json:"cost_micro_usd"`
	SavedCostMicroUSD int64 `json:"saved_cost_micro_usd,omitempty"`
	RetryCostMicroUSD int64 `json:"retry_cost_micro_usd,omitempty"`
	InputTokens       int64 `json:"input_tokens"`
	OutputTokens      int64 `json:"output_tokens"`
	TotalTokens       int64 `json:"total_tokens"`
	LatencyMS         int64 `json:"latency_ms"`
	QueueWaitMS       int64 `json:"queue_wait_ms"`
}

// Node is one graph node with flattened identity, metrics, and topology flags.
type Node struct {
	ID                string          `json:"id"`
	ExecutionID       string          `json:"execution_id"`
	AgentID           string          `json:"agent_id"`
	TaskID            string          `json:"task_id"`
	Model             string          `json:"model,omitempty"`
	Provider          string          `json:"provider,omitempty"`
	Status            ExecutionStatus `json:"status"`
	RetryOf           string          `json:"retry_of,omitempty"`
	IsRetry           bool            `json:"is_retry,omitempty"`
	CostMicroUSD      int64           `json:"cost_micro_usd"`
	SavedCostMicroUSD int64           `json:"saved_cost_micro_usd,omitempty"`
	RetryCostMicroUSD int64           `json:"retry_cost_micro_usd,omitempty"`
	InputTokens       int64           `json:"input_tokens"`
	OutputTokens      int64           `json:"output_tokens"`
	TotalTokens       int64           `json:"total_tokens"`
	LatencyMS         int64           `json:"latency_ms"`
	QueueWaitMS       int64           `json:"queue_wait_ms"`
	CriticalPath      bool            `json:"critical_path"`
	FanIn             int             `json:"fan_in"`
	FanOut            int             `json:"fan_out"`
	Metrics           NodeMetrics     `json:"metrics"`
}

// Graph is a telemetry-derived workflow graph.
type Graph struct {
	Workflow              Workflow    `json:"workflow"`
	Executions            []Execution `json:"executions"`
	Edges                 []Edge      `json:"edges"`
	Nodes                 []Node      `json:"nodes"`
	CriticalPath          []string    `json:"critical_path,omitempty"`
	CriticalPathLatencyMS int64       `json:"critical_path_latency_ms,omitempty"`
	Findings              []Finding   `json:"findings,omitempty"`
	GraphInvalid          bool        `json:"graph_invalid"`
	GraphError            string      `json:"graph_error,omitempty"`
	InputGraphHash        string      `json:"input_graph_hash"`
}

// Event is a validated workflow ingestion event.
type Event struct {
	EventID           string            `json:"event_id"`
	EventType         string            `json:"event_type"`
	WorkflowID        string            `json:"workflow_id,omitempty"`
	TaskID            string            `json:"task_id,omitempty"`
	AgentID           string            `json:"agent_id,omitempty"`
	ExecutionID       string            `json:"execution_id,omitempty"`
	ParentExecutionID string            `json:"parent_execution_id,omitempty"`
	RetryOf           string            `json:"retry_of,omitempty"`
	DependsOn         []string          `json:"depends_on,omitempty"`
	Model             string            `json:"model,omitempty"`
	Provider          string            `json:"provider,omitempty"`
	InputTokens       int64             `json:"input_tokens,omitempty"`
	OutputTokens      int64             `json:"output_tokens,omitempty"`
	CostMicroUSD      int64             `json:"cost_micro_usd,omitempty"`
	SavedCostMicroUSD int64             `json:"saved_cost_micro_usd,omitempty"`
	CacheHit          bool              `json:"cache_hit,omitempty"`
	LatencyMS         int64             `json:"latency_ms,omitempty"`
	QueueWaitMS       int64             `json:"queue_wait_ms,omitempty"`
	Status            ExecutionStatus   `json:"status,omitempty"`
	MessageHashes     []MessageHash     `json:"message_hashes,omitempty"`
	InputHash         string            `json:"input_hash,omitempty"`
	OutputHash        string            `json:"output_hash,omitempty"`
	Edge              *Edge             `json:"edge,omitempty"`
	Metadata          map[string]string `json:"metadata,omitempty"`
	Timestamp         time.Time         `json:"timestamp,omitempty"`
	StartedAt         time.Time         `json:"started_at,omitempty"`
	EndedAt           time.Time         `json:"ended_at,omitempty"`
}

// Event type constants.
const (
	EventExecutionStart = "execution.start"
	EventExecutionEnd   = "execution.end"
	EventTaskStart      = "task.start"
	EventTaskEnd        = "task.end"
	EventHandoff        = "handoff"
	EventDependsOn      = "depends_on"
	EventEdge           = "edge"
	EventWorkflowCompl  = "workflow.complete"
	EventWorkflowFail   = "workflow.fail"
	EventWorkflowCancel = "workflow.cancel"
)

// WorkflowEventTypes lists accepted explicit ingestion event types.
var WorkflowEventTypes = map[string]struct{}{
	EventExecutionStart: {},
	EventExecutionEnd:   {},
	EventTaskStart:      {},
	EventTaskEnd:        {},
	EventHandoff:        {},
	EventDependsOn:      {},
	EventEdge:           {},
	EventWorkflowCompl:  {},
	EventWorkflowFail:   {},
	EventWorkflowCancel: {},
}
