package workflow

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	workflowv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/contracts"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

// ErrAnalyzerUnavailable indicates the optional Python analyzer is unavailable.
var ErrAnalyzerUnavailable = errors.New("workflow: analyzer unavailable")

// Analyzer is the advisory workflow analysis interface.
type Analyzer interface {
	AnalyzeWorkflow(ctx context.Context, tenantID string, graph Graph) (EvaluationResult, error)
	CompareRuns(ctx context.Context, tenantID string, baseline, candidate Graph) (EvaluationResult, error)
	Health(ctx context.Context) error
}

// AnalyzerConfig configures the workflow gRPC analyzer client.
type AnalyzerConfig struct {
	Enabled bool
	Addr    string
	Timeout time.Duration
}

// GRPCAnalyzer calls the optional Python WorkflowService over gRPC.
type GRPCAnalyzer struct {
	stub    workflowv1.WorkflowServiceClient
	conn    *grpc.ClientConn
	timeout time.Duration
}

// NewGRPCAnalyzer builds a workflow analyzer client. Disabled configs return
// (nil, nil) so callers expose 503 for analyze/evaluate.
func NewGRPCAnalyzer(cfg AnalyzerConfig) (*GRPCAnalyzer, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		addr = "localhost:50051"
	}
	target := addr
	if strings.HasPrefix(addr, "unix://") {
		target = addr
	} else if strings.HasPrefix(addr, "tcp://") {
		target = "passthrough:///" + strings.TrimPrefix(addr, "tcp://")
	} else if strings.Contains(addr, ":") {
		target = "passthrough:///" + addr
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("workflow analyzer: dial %q: %w", addr, err)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}
	return &GRPCAnalyzer{
		stub:    workflowv1.NewWorkflowServiceClient(conn),
		conn:    conn,
		timeout: timeout,
	}, nil
}

// NewGRPCAnalyzerFromEnv builds a client from INTEL_ENABLED/INTEL_ADDR.
func NewGRPCAnalyzerFromEnv() (*GRPCAnalyzer, error) {
	enabled := false
	if raw, ok := os.LookupEnv("INTEL_ENABLED"); ok && strings.TrimSpace(raw) != "" {
		enabled = strings.EqualFold(strings.TrimSpace(raw), "true") || strings.TrimSpace(raw) == "1"
	}
	addr := os.Getenv("INTEL_ADDR")
	if addr == "" {
		for _, entry := range os.Environ() {
			if strings.HasPrefix(entry, "GATEWAY_INTELLIGENCE_GRPC_ADDR=") {
				addr = strings.TrimPrefix(entry, "GATEWAY_INTELLIGENCE_GRPC_ADDR=")
				break
			}
		}
	}
	timeout := 500 * time.Millisecond
	if raw := strings.TrimSpace(os.Getenv("INTEL_WORKFLOW_TIMEOUT")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			timeout = parsed
		}
	}
	return NewGRPCAnalyzer(AnalyzerConfig{Enabled: enabled, Addr: addr, Timeout: timeout})
}

// Close releases the gRPC connection.
func (a *GRPCAnalyzer) Close() error {
	if a == nil || a.conn == nil {
		return nil
	}
	return a.conn.Close()
}

// AnalyzeWorkflow calls WorkflowService.AnalyzeWorkflow.
func (a *GRPCAnalyzer) AnalyzeWorkflow(ctx context.Context, tenantID string, graph Graph) (EvaluationResult, error) {
	if a == nil || a.stub == nil {
		return EvaluationResult{}, ErrAnalyzerUnavailable
	}
	callCtx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	resp, err := a.stub.AnalyzeWorkflow(callCtx, &workflowv1.AnalyzeWorkflowRequest{
		Ctx:   &commonv1.CorrelationContext{TenantId: tenantID},
		Graph: graphToProto(graph),
	})
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("%w: %v", ErrAnalyzerUnavailable, err)
	}
	if resp == nil || resp.Result == nil {
		return EvaluationResult{}, fmt.Errorf("%w: empty response", ErrAnalyzerUnavailable)
	}
	return resultFromProto(resp.Result), nil
}

// CompareRuns calls WorkflowService.CompareRuns.
func (a *GRPCAnalyzer) CompareRuns(ctx context.Context, tenantID string, baseline, candidate Graph) (EvaluationResult, error) {
	if a == nil || a.stub == nil {
		return EvaluationResult{}, ErrAnalyzerUnavailable
	}
	callCtx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	resp, err := a.stub.CompareRuns(callCtx, &workflowv1.CompareRunsRequest{
		Ctx:       &commonv1.CorrelationContext{TenantId: tenantID},
		Baseline:  graphToProto(baseline),
		Candidate: graphToProto(candidate),
	})
	if err != nil {
		return EvaluationResult{}, fmt.Errorf("%w: %v", ErrAnalyzerUnavailable, err)
	}
	if resp == nil || resp.Result == nil {
		return EvaluationResult{}, fmt.Errorf("%w: empty response", ErrAnalyzerUnavailable)
	}
	return resultFromProto(resp.Result), nil
}

// Health calls WorkflowService.Health.
func (a *GRPCAnalyzer) Health(ctx context.Context) error {
	if a == nil || a.stub == nil {
		return ErrAnalyzerUnavailable
	}
	callCtx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	resp, err := a.stub.Health(callCtx, &workflowv1.WorkflowHealthRequest{})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAnalyzerUnavailable, err)
	}
	if resp == nil || !resp.Healthy {
		return ErrAnalyzerUnavailable
	}
	return nil
}

func workflowStatusToProto(status WorkflowStatus) workflowv1.WorkflowStatus {
	switch status {
	case WorkflowCreated:
		return workflowv1.WorkflowStatus_WORKFLOW_STATUS_CREATED
	case WorkflowRunning:
		return workflowv1.WorkflowStatus_WORKFLOW_STATUS_RUNNING
	case WorkflowCompleted:
		return workflowv1.WorkflowStatus_WORKFLOW_STATUS_COMPLETED
	case WorkflowFailed:
		return workflowv1.WorkflowStatus_WORKFLOW_STATUS_FAILED
	case WorkflowCancelled:
		return workflowv1.WorkflowStatus_WORKFLOW_STATUS_CANCELLED
	case WorkflowTimedOut:
		return workflowv1.WorkflowStatus_WORKFLOW_STATUS_TIMED_OUT
	default:
		return workflowv1.WorkflowStatus_WORKFLOW_STATUS_UNSPECIFIED
	}
}

func executionStatusToProto(status ExecutionStatus) workflowv1.ExecutionStatus {
	switch status {
	case ExecutionPending:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_PENDING
	case ExecutionRunning:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_RUNNING
	case ExecutionCompleted:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_COMPLETED
	case ExecutionFailed:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_FAILED
	case ExecutionSkipped:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_SKIPPED
	case ExecutionConditional:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_CONDITIONAL
	case ExecutionRetried:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_RETRIED
	case ExecutionCancelled:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_CANCELLED
	case ExecutionTimedOut:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_TIMED_OUT
	default:
		return workflowv1.ExecutionStatus_EXECUTION_STATUS_UNSPECIFIED
	}
}

func edgeTypeToProto(edgeType EdgeType) workflowv1.EdgeType {
	switch edgeType {
	case EdgeDelegation:
		return workflowv1.EdgeType_EDGE_TYPE_DELEGATION
	case EdgeDependency:
		return workflowv1.EdgeType_EDGE_TYPE_DEPENDENCY
	case EdgeHandoff:
		return workflowv1.EdgeType_EDGE_TYPE_HANDOFF
	case EdgeInfoTransfer:
		return workflowv1.EdgeType_EDGE_TYPE_INFO_TRANSFER
	case EdgeRetryOf:
		return workflowv1.EdgeType_EDGE_TYPE_RETRY_OF
	case EdgeConditional:
		return workflowv1.EdgeType_EDGE_TYPE_CONDITIONAL
	default:
		return workflowv1.EdgeType_EDGE_TYPE_UNSPECIFIED
	}
}

func originToProto(origin EdgeOrigin) workflowv1.EdgeOrigin {
	switch origin {
	case OriginDeclared:
		return workflowv1.EdgeOrigin_EDGE_ORIGIN_DECLARED
	case OriginInferred:
		return workflowv1.EdgeOrigin_EDGE_ORIGIN_INFERRED
	default:
		return workflowv1.EdgeOrigin_EDGE_ORIGIN_UNSPECIFIED
	}
}

func graphToProto(graph Graph) *workflowv1.WorkflowGraph {
	out := &workflowv1.WorkflowGraph{
		Workflow: &workflowv1.Workflow{
			TenantId:        graph.Workflow.TenantID,
			WorkflowId:      graph.Workflow.WorkflowID,
			Status:          workflowStatusToProto(graph.Workflow.Status),
			CreatedAtUnixMs: graph.Workflow.CreatedAt.UnixMilli(),
			UpdatedAtUnixMs: graph.Workflow.UpdatedAt.UnixMilli(),
			Truncated:       graph.Workflow.Truncated,
		},
		InputGraphHash: graph.InputGraphHash,
	}
	for _, exec := range graph.Executions {
		item := &workflowv1.AgentExecution{
			ExecutionId:       exec.ExecutionID,
			WorkflowId:        exec.WorkflowID,
			AgentId:           exec.AgentID,
			TaskId:            exec.TaskID,
			ParentExecutionId: exec.ParentExecutionID,
			DependsOn:         append([]string(nil), exec.DependsOn...),
			RetryOf:           exec.RetryOf,
			Model:             exec.Model,
			Provider:          exec.Provider,
			InputTokens:       exec.InputTokens,
			OutputTokens:      exec.OutputTokens,
			CostMicroUsd:      exec.CostMicroUSD,
			LatencyMs:         exec.LatencyMS,
			QueueWaitMs:       exec.QueueWaitMS,
			Status:            executionStatusToProto(exec.Status),
			InputHash:         exec.InputHash,
			OutputHash:        exec.OutputHash,
			StartedAtUnixMs:   exec.StartedAt.UnixMilli(),
			EndedAtUnixMs:     exec.EndedAt.UnixMilli(),
		}
		if exec.StartedAt.IsZero() {
			item.StartedAtUnixMs = 0
		}
		if exec.EndedAt.IsZero() {
			item.EndedAtUnixMs = 0
		}
		for _, h := range exec.MessageHashes {
			item.MessageHashes = append(item.MessageHashes, &workflowv1.MessageHash{Hash: h.Hash, Tokens: h.Tokens})
		}
		out.Executions = append(out.Executions, item)
	}
	for _, edge := range graph.Edges {
		out.Edges = append(out.Edges, &workflowv1.Edge{
			From: edge.From, To: edge.To, Type: edgeTypeToProto(edge.Type),
			Origin: originToProto(edge.Origin), TransferredTokens: edge.TransferredTokens,
		})
	}
	for _, f := range graph.Findings {
		out.Findings = append(out.Findings, &workflowv1.Finding{
			FindingId: f.FindingID, Code: f.Code, Severity: f.Severity,
			SubjectId: f.SubjectID, Message: f.Message,
			EvidenceCostMicroUsd: f.EvidenceCost, EvidenceLatencyMs: f.EvidenceLatencyMS,
		})
	}
	return out
}

func resultFromProto(res *workflowv1.EvaluationResult) EvaluationResult {
	if res == nil {
		return EvaluationResult{}
	}
	out := EvaluationResult{
		TenantID:          res.TenantId,
		WorkflowID:        res.WorkflowId,
		EvaluationID:      res.EvaluationId,
		InputGraphHash:    res.InputGraphHash,
		AnalyzerVersion:   res.AnalyzerVersion,
		RuleSetVersion:    res.RuleSetVersion,
		CreatedAt:         time.UnixMilli(res.CreatedAtUnixMs).UTC(),
		TotalCostMicroUSD: res.TotalCostMicroUsd,
		TotalLatencyMS:    res.TotalLatencyMs,
	}
	for _, f := range res.Findings {
		if f == nil {
			continue
		}
		out.Findings = append(out.Findings, Finding{
			FindingID: f.FindingId, Code: f.Code, Severity: f.Severity,
			SubjectID: f.SubjectId, Message: f.Message,
			EvidenceCost: f.EvidenceCostMicroUsd, EvidenceLatencyMS: f.EvidenceLatencyMs,
		})
	}
	for _, r := range res.Recommendations {
		if r == nil {
			continue
		}
		rec := Recommendation{
			RecommendationID:          r.RecommendationId,
			OriginalStrategy:          r.OriginalStrategy,
			ProposedStrategy:          r.ProposedStrategy,
			ExpectedCostDeltaMicroUSD: r.ExpectedCostDeltaMicroUsd,
			ExpectedLatencyDeltaMS:    r.ExpectedLatencyDeltaMs,
			QualityRisk:               qualityRiskFromProto(r.QualityRisk),
			QualityImpactNote:         r.QualityImpactNote,
			Confidence:                r.Confidence,
			ConfidenceKind:            confidenceKindFromProto(r.ConfidenceKind),
			Explanation:               r.Explanation,
			Evidence:                  append([]string(nil), r.Evidence...),
			ApprovalLevel:             approvalLevelFromProto(r.ApprovalLevel),
			ExecutionMode:             executionModeFromProto(r.ExecutionMode),
			AnalyzerVersion:           r.AnalyzerVersion,
			RuleSetVersion:            r.RuleSetVersion,
			InputGraphHash:            r.InputGraphHash,
			Type:                      r.Type,
			TargetAgentID:             r.TargetAgentId,
			TargetTaskType:            r.TargetTaskType,
			TargetModel:               r.TargetModel,
			Directive:                 r.Directive,
			AffectedExecutions:        r.AffectedExecutions,
		}
		if iv := r.ExpectedCostDeltaMicroUsdInterval; iv != nil {
			rec.ExpectedCostDeltaInterval = Interval{Low: iv.Low, High: iv.High}
		}
		if iv := r.ExpectedLatencyDeltaMsInterval; iv != nil {
			rec.ExpectedLatencyDeltaInterval = Interval{Low: iv.Low, High: iv.High}
		}
		if r.ProposedGraph != nil {
			proposed := graphFromProto(r.ProposedGraph)
			rec.ProposedGraph = &proposed
		}
		out.Recommendations = append(out.Recommendations, rec)
	}
	return out
}

func graphFromProto(in *workflowv1.WorkflowGraph) Graph {
	out := Graph{InputGraphHash: in.InputGraphHash}
	if in.Workflow != nil {
		out.Workflow = Workflow{
			TenantID: in.Workflow.TenantId, WorkflowID: in.Workflow.WorkflowId,
			Status: workflowStatusFromProto(in.Workflow.Status), Truncated: in.Workflow.Truncated,
			CreatedAt: time.UnixMilli(in.Workflow.CreatedAtUnixMs).UTC(),
			UpdatedAt: time.UnixMilli(in.Workflow.UpdatedAtUnixMs).UTC(),
		}
	}
	for _, exec := range in.Executions {
		if exec == nil {
			continue
		}
		item := Execution{
			ExecutionID: exec.ExecutionId, WorkflowID: exec.WorkflowId,
			AgentID: exec.AgentId, TaskID: exec.TaskId,
			ParentExecutionID: exec.ParentExecutionId, DependsOn: append([]string(nil), exec.DependsOn...),
			RetryOf: exec.RetryOf, Model: exec.Model, Provider: exec.Provider,
			InputTokens: exec.InputTokens, OutputTokens: exec.OutputTokens,
			CostMicroUSD: exec.CostMicroUsd, LatencyMS: exec.LatencyMs, QueueWaitMS: exec.QueueWaitMs,
			Status: executionStatusFromProto(exec.Status), InputHash: exec.InputHash, OutputHash: exec.OutputHash,
			StartedAt: time.UnixMilli(exec.StartedAtUnixMs).UTC(), EndedAt: time.UnixMilli(exec.EndedAtUnixMs).UTC(),
		}
		for _, h := range exec.MessageHashes {
			if h != nil {
				item.MessageHashes = append(item.MessageHashes, MessageHash{Hash: h.Hash, Tokens: h.Tokens})
			}
		}
		out.Executions = append(out.Executions, item)
	}
	for _, edge := range in.Edges {
		if edge == nil {
			continue
		}
		out.Edges = append(out.Edges, Edge{
			From: edge.From, To: edge.To, Type: edgeTypeFromProto(edge.Type),
			Origin: originFromProto(edge.Origin), TransferredTokens: edge.TransferredTokens,
		})
	}
	return out
}

func workflowStatusFromProto(status workflowv1.WorkflowStatus) WorkflowStatus {
	switch status {
	case workflowv1.WorkflowStatus_WORKFLOW_STATUS_CREATED:
		return WorkflowCreated
	case workflowv1.WorkflowStatus_WORKFLOW_STATUS_RUNNING:
		return WorkflowRunning
	case workflowv1.WorkflowStatus_WORKFLOW_STATUS_COMPLETED:
		return WorkflowCompleted
	case workflowv1.WorkflowStatus_WORKFLOW_STATUS_FAILED:
		return WorkflowFailed
	case workflowv1.WorkflowStatus_WORKFLOW_STATUS_CANCELLED:
		return WorkflowCancelled
	case workflowv1.WorkflowStatus_WORKFLOW_STATUS_TIMED_OUT:
		return WorkflowTimedOut
	default:
		return WorkflowCreated
	}
}

func executionStatusFromProto(status workflowv1.ExecutionStatus) ExecutionStatus {
	switch status {
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_RUNNING:
		return ExecutionRunning
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_COMPLETED:
		return ExecutionCompleted
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_FAILED:
		return ExecutionFailed
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_SKIPPED:
		return ExecutionSkipped
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_CONDITIONAL:
		return ExecutionConditional
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_RETRIED:
		return ExecutionRetried
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_CANCELLED:
		return ExecutionCancelled
	case workflowv1.ExecutionStatus_EXECUTION_STATUS_TIMED_OUT:
		return ExecutionTimedOut
	default:
		return ExecutionPending
	}
}

func edgeTypeFromProto(t workflowv1.EdgeType) EdgeType {
	switch t {
	case workflowv1.EdgeType_EDGE_TYPE_DELEGATION:
		return EdgeDelegation
	case workflowv1.EdgeType_EDGE_TYPE_DEPENDENCY:
		return EdgeDependency
	case workflowv1.EdgeType_EDGE_TYPE_HANDOFF:
		return EdgeHandoff
	case workflowv1.EdgeType_EDGE_TYPE_INFO_TRANSFER:
		return EdgeInfoTransfer
	case workflowv1.EdgeType_EDGE_TYPE_RETRY_OF:
		return EdgeRetryOf
	case workflowv1.EdgeType_EDGE_TYPE_CONDITIONAL:
		return EdgeConditional
	default:
		return EdgeDependency
	}
}

func originFromProto(o workflowv1.EdgeOrigin) EdgeOrigin {
	switch o {
	case workflowv1.EdgeOrigin_EDGE_ORIGIN_INFERRED:
		return OriginInferred
	default:
		return OriginDeclared
	}
}

func qualityRiskFromProto(risk workflowv1.QualityRisk) string {
	switch risk {
	case workflowv1.QualityRisk_QUALITY_RISK_LOW:
		return QualityRiskLow
	case workflowv1.QualityRisk_QUALITY_RISK_MEDIUM:
		return QualityRiskMedium
	case workflowv1.QualityRisk_QUALITY_RISK_HIGH:
		return QualityRiskHigh
	default:
		return QualityRiskLow
	}
}

func confidenceKindFromProto(kind workflowv1.ConfidenceKind) string {
	if kind == workflowv1.ConfidenceKind_CONFIDENCE_KIND_CALIBRATED {
		return ConfidenceCalibrated
	}
	return ConfidenceRule
}

func approvalLevelFromProto(level workflowv1.ApprovalLevel) string {
	switch level {
	case workflowv1.ApprovalLevel_APPROVAL_LEVEL_TENANT_APPROVAL:
		return ApprovalTenant
	case workflowv1.ApprovalLevel_APPROVAL_LEVEL_POLICY_AUTOMATED:
		return ApprovalPolicyAutomated
	default:
		return ApprovalAdvisoryOnly
	}
}

func executionModeFromProto(mode workflowv1.ExecutionMode) string {
	switch mode {
	case workflowv1.ExecutionMode_EXECUTION_MODE_GATEWAY_ENFORCED:
		return ModeGatewayEnforced
	case workflowv1.ExecutionMode_EXECUTION_MODE_ORCHESTRATOR_DIRECTIVE:
		return ModeOrchestratorDirective
	default:
		return ModeAdvisory
	}
}
