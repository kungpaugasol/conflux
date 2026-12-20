package handlers

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	workfloweval "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/evaluation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/graph"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/ingestion"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/optimization"
	workflowtelemetry "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/telemetry"
)

const (
	scopeWorkflowsRead     = "workflows:read"
	scopeWorkflowsWrite    = "workflows:write"
	scopeWorkflowsAnalyze  = "workflows:analyze"
	scopeWorkflowApprove   = "workflow:approve"
	defaultWorkflowBody    = 1 << 20
	defaultAnalysisTimeout = 2 * time.Second
)

// WorkflowHandlers exposes the Phase 10 workflow API.
type WorkflowHandlers struct {
	Service         *workflow.Service
	Analyzer        workflow.Analyzer
	Tenants         authorization.TenantStore
	Logger          *slog.Logger
	MaxBodyBytes    int64
	AnalysisTimeout time.Duration
	Optimization    *optimization.Service
	Evaluation      *workfloweval.Service
}

// NewWorkflowHandlers builds workflow API handlers.
func NewWorkflowHandlers(service *workflow.Service, analyzer workflow.Analyzer, tenants authorization.TenantStore, logger *slog.Logger, maxBody int64) *WorkflowHandlers {
	optService := optimization.NewService(optimization.Options{Workflow: service})
	return &WorkflowHandlers{
		Service: service, Analyzer: analyzer, Tenants: tenants, Logger: logger,
		MaxBodyBytes: maxBody, AnalysisTimeout: defaultAnalysisTimeout, Optimization: optService,
		Evaluation: workfloweval.NewService(workfloweval.Options{}),
	}
}

// OptimizationService returns the workflow optimization service.
func (h *WorkflowHandlers) OptimizationService() *optimization.Service {
	if h == nil {
		return nil
	}
	return h.Optimization
}

// SetAuditEmitter attaches the Phase 7 event sink for audit-class events.
func (h *WorkflowHandlers) SetAuditEmitter(emitter optimization.AuditEmitter) {
	if h != nil && h.Optimization != nil {
		h.Optimization.SetAuditEmitter(emitter)
	}
}

// SetSnapshotStore attaches the content-addressed policy snapshot store.
func (h *WorkflowHandlers) SetSnapshotStore(store optimization.SnapshotStore) {
	if h != nil && h.Optimization != nil {
		h.Optimization.SetSnapshotStore(store)
	}
}

// SetPersistentStore attaches durable recommendation persistence.
func (h *WorkflowHandlers) SetPersistentStore(store optimization.PersistentStore) {
	if h != nil && h.Optimization != nil {
		h.Optimization.SetPersistentStore(store)
	}
}

// SetEvaluationStore attaches durable evaluation persistence.
func (h *WorkflowHandlers) SetEvaluationStore(store workfloweval.PersistentStore) {
	if h != nil && h.Evaluation != nil {
		h.Evaluation.SetPersistentStore(store)
	}
}

// SetOptimizationPolicy configures a tenant workflow-optimization policy.
func (h *WorkflowHandlers) SetOptimizationPolicy(tenantID string, policy optimization.Policy) error {
	if h == nil || h.Optimization == nil {
		return errors.New("optimization service unavailable")
	}
	return h.Optimization.SetPolicy(tenantID, policy)
}

// AttachGovernance wires the shared router and dedupe runtime into the
// workflow optimization service.
func (h *WorkflowHandlers) AttachGovernance(pipe *pipeline.Pipeline) {
	if h == nil || h.Optimization == nil || pipe == nil {
		return
	}
	if router, ok := pipe.Router().(*routing.DeterministicRouter); ok {
		h.Optimization.SetRouter(router)
	}
	pipe.SetWorkflowOptimization(h.Optimization)
}

func (h *WorkflowHandlers) authenticate(w http.ResponseWriter, r *http.Request, scope string) (authorization.Identity, bool) {
	if h == nil || h.Service == nil || h.Tenants == nil {
		apierror.Write(w, http.StatusUnauthorized, "invalid api key", "invalid_request_error", "invalid_api_key")
		return authorization.Identity{}, false
	}
	key, err := authorization.ParseBearer(r.Header.Get("Authorization"))
	if err != nil {
		writeWorkflowError(w, err)
		return authorization.Identity{}, false
	}
	identity, err := h.Tenants.Authenticate(r.Context(), key)
	if err != nil {
		writeWorkflowError(w, err)
		return authorization.Identity{}, false
	}
	if !authorization.HasScope(identity, scope) {
		writeWorkflowError(w, authorization.ScopeError(scope))
		return authorization.Identity{}, false
	}
	return identity, true
}

func (h *WorkflowHandlers) bodyLimit() int64 {
	if h.MaxBodyBytes > 0 {
		return h.MaxBodyBytes
	}
	return defaultWorkflowBody
}

func (h *WorkflowHandlers) readJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	body, err := io.ReadAll(io.LimitReader(r.Body, h.bodyLimit()+1))
	if err != nil {
		apierror.BadRequest(w, "failed to read request body", "invalid_body")
		return false
	}
	if int64(len(body)) > h.bodyLimit() {
		apierror.PayloadTooLarge(w)
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		apierror.BadRequest(w, "invalid JSON body", "invalid_json")
		return false
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		apierror.BadRequest(w, "invalid JSON body", "invalid_json")
		return false
	}
	return true
}

// Create handles POST /api/v1/workflows.
func (h *WorkflowHandlers) Create(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsWrite)
	if !ok {
		return
	}
	var req struct {
		WorkflowID string `json:"workflow_id"`
	}
	if !h.readJSON(w, r, &req) {
		return
	}
	wf, err := h.Service.CreateWorkflow(r.Context(), identity.TenantID, req.WorkflowID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	h.Service.RecordIngestActor(r.Context(), identity.TenantID, wf.WorkflowID, identity.KeyID)
	writeJSON(w, http.StatusOK, wf)
}

// List handles GET /api/v1/workflows.
func (h *WorkflowHandlers) List(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	limit, err := parseLimit(r.URL.Query().Get("limit"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	page, err := h.Service.ListWorkflows(r.Context(), identity.TenantID, limit, r.URL.Query().Get("cursor"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// Get handles GET /api/v1/workflows/{id}.
func (h *WorkflowHandlers) Get(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	wf, err := h.Service.GetWorkflow(r.Context(), identity.TenantID, r.PathValue("id"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, wf)
}

// ListExecutions handles GET /api/v1/workflows/{id}/executions.
func (h *WorkflowHandlers) ListExecutions(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	limit, err := parseLimit(r.URL.Query().Get("limit"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	page, err := h.Service.ListExecutions(r.Context(), identity.TenantID, r.PathValue("id"), limit, r.URL.Query().Get("cursor"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// Graph handles GET /api/v1/workflows/{id}/graph.
func (h *WorkflowHandlers) Graph(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	format := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format")))
	if format != "" && format != "json" && format != "mermaid" {
		apierror.BadRequest(w, "unsupported graph format", "invalid_format")
		return
	}
	g, err := h.Service.Graph(r.Context(), identity.TenantID, r.PathValue("id"))
	if err != nil {
		var cycleErr *workflow.CycleError
		if !errors.As(err, &cycleErr) {
			writeWorkflowError(w, err)
			return
		}
	}
	if g.GraphInvalid {
		g.Workflow.GraphInvalid = true
		g.Workflow.GraphError = g.GraphError
	}
	if format == "mermaid" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, graph.Mermaid(g))
		return
	}
	response := struct {
		workflow.Graph
		Attribution workflowtelemetry.Attribution `json:"attribution"`
	}{
		Graph:       g,
		Attribution: workflowtelemetry.AttributeCost(g),
	}
	writeJSON(w, http.StatusOK, response)
}

// IngestEvents handles POST /api/v1/workflows/{id}/events.
func (h *WorkflowHandlers) IngestEvents(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsWrite)
	if !ok {
		return
	}
	var batch ingestion.Batch
	if !h.readJSON(w, r, &batch) {
		return
	}
	result, err := h.Service.IngestBatchAs(r.Context(), identity.TenantID, r.PathValue("id"), identity.KeyID, batch)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// Analyze handles POST /api/v1/workflows/{id}/analyze.
func (h *WorkflowHandlers) Analyze(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsAnalyze)
	if !ok {
		return
	}
	graph, err := h.Service.Graph(r.Context(), identity.TenantID, r.PathValue("id"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	if h.Analyzer == nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analysis unavailable", "server_error", "analysis_unavailable")
		return
	}
	timeout := h.AnalysisTimeout
	if timeout <= 0 {
		timeout = defaultAnalysisTimeout
	}
	result, err := h.analyzeBounded(r.Context(), timeout, identity.TenantID, graph)
	if err != nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analysis unavailable", "server_error", "analysis_unavailable")
		return
	}
	normalizeEvaluation(&result, identity.TenantID, graph)
	optimization.NormalizeEvaluation(&result, graph)
	if saveErr := h.Service.SaveEvaluation(r.Context(), result); saveErr != nil && h.Logger != nil {
		h.Logger.Warn("workflow evaluation persist failed", "err", saveErr)
	}
	if h.Optimization != nil {
		if _, saveErr := h.Optimization.SaveEvaluationRecommendations(r.Context(), identity.TenantID, graph.Workflow.WorkflowID, result); saveErr != nil && h.Logger != nil {
			h.Logger.Warn("workflow recommendations persist failed", "err", saveErr)
		}
	}
	writeJSON(w, http.StatusOK, result)
}

// Evaluate handles POST /api/v1/workflows/{id}/evaluate.
func (h *WorkflowHandlers) Evaluate(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsAnalyze)
	if !ok {
		return
	}
	graph, err := h.Service.Graph(r.Context(), identity.TenantID, r.PathValue("id"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	if h.Analyzer == nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analyzer unavailable", "server_error", "analyzer_unavailable")
		return
	}
	timeout := h.AnalysisTimeout
	if timeout <= 0 {
		timeout = defaultAnalysisTimeout
	}
	result, err := h.analyzeBounded(r.Context(), timeout, identity.TenantID, graph)
	if err != nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analyzer unavailable", "server_error", "analyzer_unavailable")
		return
	}
	normalizeEvaluation(&result, identity.TenantID, graph)
	optimization.NormalizeEvaluation(&result, graph)
	if saveErr := h.Service.SaveEvaluation(r.Context(), result); saveErr != nil {
		if h.Logger != nil {
			h.Logger.Warn("workflow evaluation persist failed", "err", saveErr)
		}
	}
	if h.Optimization != nil {
		if _, saveErr := h.Optimization.SaveEvaluationRecommendations(r.Context(), identity.TenantID, graph.Workflow.WorkflowID, result); saveErr != nil && h.Logger != nil {
			h.Logger.Warn("workflow recommendations persist failed", "err", saveErr)
		}
	}
	writeJSON(w, http.StatusOK, result)
}

// Compare handles POST /api/v1/workflows/compare.
func (h *WorkflowHandlers) Compare(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsAnalyze)
	if !ok {
		return
	}
	var req struct {
		BaselineWorkflowID  string `json:"baseline_workflow_id"`
		CandidateWorkflowID string `json:"candidate_workflow_id"`
	}
	if !h.readJSON(w, r, &req) {
		return
	}
	baseline, err := h.Service.Graph(r.Context(), identity.TenantID, req.BaselineWorkflowID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	candidate, err := h.Service.Graph(r.Context(), identity.TenantID, req.CandidateWorkflowID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	if h.Analyzer == nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analyzer unavailable", "server_error", "analyzer_unavailable")
		return
	}
	result, err := h.Analyzer.CompareRuns(r.Context(), identity.TenantID, baseline, candidate)
	if err != nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analyzer unavailable", "server_error", "analyzer_unavailable")
		return
	}
	if result.TenantID == "" {
		result.TenantID = identity.TenantID
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *WorkflowHandlers) analyzeBounded(parent context.Context, timeout time.Duration, tenantID string, graph workflow.Graph) (workflow.EvaluationResult, error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	type outcome struct {
		result workflow.EvaluationResult
		err    error
	}
	ch := make(chan outcome, 1)
	go func() {
		result, err := h.Analyzer.AnalyzeWorkflow(ctx, tenantID, graph)
		ch <- outcome{result: result, err: err}
	}()
	select {
	case <-ctx.Done():
		return workflow.EvaluationResult{}, ctx.Err()
	case out := <-ch:
		return out.result, out.err
	}
}

func normalizeEvaluation(result *workflow.EvaluationResult, tenantID string, graph workflow.Graph) {
	if result.TenantID == "" {
		result.TenantID = tenantID
	}
	if result.WorkflowID == "" {
		result.WorkflowID = graph.Workflow.WorkflowID
	}
	if result.InputGraphHash == "" {
		result.InputGraphHash = graph.InputGraphHash
	}
	if result.EvaluationID == "" {
		result.EvaluationID = newID("eval")
	}
	if result.CreatedAt.IsZero() {
		result.CreatedAt = time.Now().UTC()
	}
}

func newID(prefix string) string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}

func parseLimit(raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return 0, errors.New("limit must be a positive integer")
	}
	return value, nil
}

func writeWorkflowError(w http.ResponseWriter, err error) {
	var apiErr *authorization.APIError
	if errors.As(err, &apiErr) {
		apierror.Write(w, apiErr.HTTPStatus(), apiErr.Error(), apiErr.Type(), apiErr.Code())
		return
	}
	var refusal *optimization.PolicyRefusal
	if errors.As(err, &refusal) {
		apierror.Write(w, http.StatusUnprocessableEntity, refusal.Error(), "invalid_request_error", "policy_refused")
		return
	}
	switch {
	case errors.Is(err, optimization.ErrNotFound):
		apierror.Write(w, http.StatusNotFound, "recommendation not found", "invalid_request_error", "recommendation_not_found")
	case errors.Is(err, optimization.ErrAlreadyDecided):
		apierror.Write(w, http.StatusConflict, "recommendation already decided", "invalid_request_error", "recommendation_already_decided")
	case errors.Is(err, optimization.ErrSeparationOfDuties):
		apierror.Write(w, http.StatusForbidden, "ingesting key cannot approve its recommendations", "invalid_request_error", "separation_of_duties")
	case errors.Is(err, optimization.ErrDependenciesNotPreserved):
		apierror.Write(w, http.StatusUnprocessableEntity, "proposed directive does not preserve declared dependencies", "invalid_request_error", "dependencies_not_preserved")
	case errors.Is(err, optimization.ErrNotApplied):
		apierror.Write(w, http.StatusConflict, "recommendation is not applied", "invalid_request_error", "recommendation_not_applied")
	case errors.Is(err, optimization.ErrWorkflowNotAvailable):
		apierror.Write(w, http.StatusNotFound, "workflow state unavailable", "invalid_request_error", "workflow_not_found")
	case errors.Is(err, workfloweval.ErrNotFound):
		apierror.Write(w, http.StatusNotFound, "evaluation not found", "invalid_request_error", "evaluation_not_found")
	case errors.Is(err, workflow.ErrWorkflowNotFound):
		apierror.Write(w, http.StatusNotFound, "workflow not found", "invalid_request_error", "workflow_not_found")
	case errors.Is(err, workflow.ErrWorkflowCapExceeded):
		apierror.Write(w, http.StatusConflict, "workflow cap exceeded", "invalid_request_error", "workflow_cap_exceeded")
	case errors.Is(err, workflow.ErrCycleDetected):
		apierror.Write(w, http.StatusUnprocessableEntity, "workflow graph invalid: cycle detected", "invalid_request_error", "graph_invalid")
	case errors.Is(err, workflow.ErrTenantRequired):
		apierror.Write(w, http.StatusBadRequest, "tenant is required", "invalid_request_error", "tenant_required")
	case errors.Is(err, ingestion.ErrInvalidEvent):
		apierror.Write(w, http.StatusBadRequest, err.Error(), "invalid_request_error", "invalid_workflow_event")
	case strings.Contains(err.Error(), "cursor") || strings.Contains(err.Error(), "limit"):
		apierror.Write(w, http.StatusBadRequest, err.Error(), "invalid_request_error", "invalid_request")
	default:
		apierror.Write(w, http.StatusInternalServerError, "internal server error", "server_error", "internal_error")
	}
}

var _ = context.Background
