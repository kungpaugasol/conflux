package handlers

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
)

type decisionBody struct {
	Reason string `json:"reason"`
}

func (h *WorkflowHandlers) readOptionalJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if r.Body == nil {
		return true
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, h.bodyLimit()+1))
	if err != nil {
		apierror.BadRequest(w, "failed to read request body", "invalid_body")
		return false
	}
	if int64(len(body)) > h.bodyLimit() {
		apierror.PayloadTooLarge(w)
		return false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return true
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

func actorKeyID(identity authorization.Identity) string {
	if strings.TrimSpace(identity.KeyID) != "" {
		return identity.KeyID
	}
	return "api-key"
}

// ListRecommendations handles GET /api/v1/workflows/{id}/recommendations.
func (h *WorkflowHandlers) ListRecommendations(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	workflowID := r.PathValue("id")
	if _, err := h.Service.GetWorkflow(r.Context(), identity.TenantID, workflowID); err != nil {
		writeWorkflowError(w, err)
		return
	}
	recs, err := h.Optimization.ListRecommendations(r.Context(), identity.TenantID, workflowID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"recommendations": recs})
}

// GetRecommendation handles GET /api/v1/recommendations/{id}.
func (h *WorkflowHandlers) GetRecommendation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	rec, err := h.Optimization.GetRecommendation(r.Context(), identity.TenantID, r.PathValue("id"))
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

// ApproveRecommendation handles POST /api/v1/recommendations/{id}/approve.
func (h *WorkflowHandlers) ApproveRecommendation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowApprove)
	if !ok {
		return
	}
	var body decisionBody
	if !h.readOptionalJSON(w, r, &body) {
		return
	}
	rec, err := h.Optimization.Approve(r.Context(), identity.TenantID, r.PathValue("id"), actorKeyID(identity), body.Reason)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

// RejectRecommendation handles POST /api/v1/recommendations/{id}/reject.
func (h *WorkflowHandlers) RejectRecommendation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowApprove)
	if !ok {
		return
	}
	var body decisionBody
	if !h.readOptionalJSON(w, r, &body) {
		return
	}
	rec, err := h.Optimization.Reject(r.Context(), identity.TenantID, r.PathValue("id"), actorKeyID(identity), body.Reason)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

// RollbackRecommendation handles POST /api/v1/recommendations/{id}/rollback.
func (h *WorkflowHandlers) RollbackRecommendation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowApprove)
	if !ok {
		return
	}
	var body decisionBody
	if !h.readOptionalJSON(w, r, &body) {
		return
	}
	rec, err := h.Optimization.Rollback(r.Context(), identity.TenantID, r.PathValue("id"), actorKeyID(identity), body.Reason)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

// RollbackWorkflow handles POST /api/v1/workflows/{id}/rollback and is the
// regression-signal rollback hook for all applied optimizations in a workflow.
func (h *WorkflowHandlers) RollbackWorkflow(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowApprove)
	if !ok {
		return
	}
	var body decisionBody
	if !h.readOptionalJSON(w, r, &body) {
		return
	}
	recs, err := h.Optimization.RollbackByRegression(r.Context(), identity.TenantID, r.PathValue("id"), body.Reason)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rolled_back": recs})
}

// ListDirectives handles GET /api/v1/workflows/{id}/directives.
func (h *WorkflowHandlers) ListDirectives(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	workflowID := r.PathValue("id")
	if _, err := h.Service.GetWorkflow(r.Context(), identity.TenantID, workflowID); err != nil {
		writeWorkflowError(w, err)
		return
	}
	directives, err := h.Optimization.ListDirectives(r.Context(), identity.TenantID, workflowID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"directives": directives})
}
