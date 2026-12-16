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
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/graph"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/ingestion"
	workflowtelemetry "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/telemetry"
)

const (
	scopeWorkflowsRead    = "workflows:read"
	scopeWorkflowsWrite   = "workflows:write"
	scopeWorkflowsAnalyze = "workflows:analyze"
	defaultWorkflowBody   = 1 << 20
)

// WorkflowHandlers exposes the Phase 10 workflow API.
type WorkflowHandlers struct {
	Service      *workflow.Service
	Analyzer     workflow.Analyzer
	Tenants      authorization.TenantStore
	Logger       *slog.Logger
	MaxBodyBytes int64
}

// NewWorkflowHandlers builds workflow API handlers.
func NewWorkflowHandlers(service *workflow.Service, analyzer workflow.Analyzer, tenants authorization.TenantStore, logger *slog.Logger, maxBody int64) *WorkflowHandlers {
	return &WorkflowHandlers{Service: service, Analyzer: analyzer, Tenants: tenants, Logger: logger, MaxBodyBytes: maxBody}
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
	result, err := h.Service.IngestBatch(r.Context(), identity.TenantID, r.PathValue("id"), batch)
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
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analyzer unavailable", "server_error", "analyzer_unavailable")
		return
	}
	result, err := h.Analyzer.AnalyzeWorkflow(r.Context(), identity.TenantID, graph)
	if err != nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analyzer unavailable", "server_error", "analyzer_unavailable")
		return
	}
	normalizeEvaluation(&result, identity.TenantID, graph)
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
	result, err := h.Analyzer.AnalyzeWorkflow(r.Context(), identity.TenantID, graph)
	if err != nil {
		apierror.Write(w, http.StatusServiceUnavailable, "workflow analyzer unavailable", "server_error", "analyzer_unavailable")
		return
	}
	normalizeEvaluation(&result, identity.TenantID, graph)
	if saveErr := h.Service.SaveEvaluation(r.Context(), result); saveErr != nil {
		if h.Logger != nil {
			h.Logger.Warn("workflow evaluation persist failed", "err", saveErr)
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
	switch {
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
