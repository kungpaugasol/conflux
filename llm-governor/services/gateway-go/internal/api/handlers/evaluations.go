package handlers

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	workfloweval "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/evaluation"
)

const (
	defaultEvaluationMargin       = -0.02
	maxEvaluationEvidenceLinks    = 64
	maxEvaluationEvidenceLinkSize = 512
)

type evaluationRequestBody struct {
	EvaluationID         string          `json:"evaluation_id"`
	RecommendationID     string          `json:"recommendation_id"`
	Strategy             string          `json:"strategy"`
	BaselineWorkflowID   string          `json:"baseline_workflow_id"`
	OptimizedWorkflowID  string          `json:"optimized_workflow_id"`
	QualityEvalVersion   string          `json:"quality_eval_version"`
	NonInferiorityMargin *float64        `json:"non_inferiority_margin"`
	Predicted            json.RawMessage `json:"predicted"`
	Measured             json.RawMessage `json:"measured"`
	Regression           bool            `json:"regression"`
	RegressionFlag       bool            `json:"regression_flag"`
	RegressionSignals    []string        `json:"regression_signals"`
	EvidenceLinks        []string        `json:"evidence_links"`
	Evidence             []string        `json:"evidence"`
	PairedComparison     json.RawMessage `json:"paired_comparison"`
	Metadata             json.RawMessage `json:"metadata"`
	AutoRollback         bool            `json:"auto_rollback"`
}

func (h *WorkflowHandlers) authenticateAny(w http.ResponseWriter, r *http.Request, scopes ...string) (authorization.Identity, bool) {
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
	for _, scope := range scopes {
		if authorization.HasScope(identity, scope) {
			return identity, true
		}
	}
	writeWorkflowError(w, authorization.ScopeError(scopes[0]))
	return authorization.Identity{}, false
}

func (h *WorkflowHandlers) readEvaluationBody(w http.ResponseWriter, r *http.Request) (evaluationRequestBody, bool) {
	var body evaluationRequestBody
	raw, err := io.ReadAll(io.LimitReader(r.Body, h.bodyLimit()+1))
	if err != nil {
		apierror.BadRequest(w, "failed to read request body", "invalid_body")
		return body, false
	}
	if int64(len(raw)) > h.bodyLimit() {
		apierror.PayloadTooLarge(w)
		return body, false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		apierror.BadRequest(w, "invalid JSON body", "invalid_json")
		return body, false
	}
	if err := validateNoFloatMoney(raw); err != nil {
		apierror.BadRequest(w, err.Error(), "invalid_evaluation")
		return body, false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(&body); err != nil {
		apierror.BadRequest(w, "invalid JSON body", "invalid_json")
		return body, false
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		apierror.BadRequest(w, "invalid JSON body", "invalid_json")
		return body, false
	}
	return body, true
}

func validateNoFloatMoney(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return errors.New("invalid JSON body")
	}
	return walkMoneyValue(value, "")
}

func moneyKey(key string) bool {
	lower := strings.ToLower(key)
	return strings.Contains(lower, "micro_usd") || strings.Contains(lower, "micros") || strings.Contains(lower, "microdollars")
}

func walkMoneyValue(value any, key string) error {
	switch typed := value.(type) {
	case map[string]any:
		for childKey, child := range typed {
			if err := walkMoneyValue(child, childKey); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range typed {
			if err := walkMoneyValue(child, key); err != nil {
				return err
			}
		}
	case json.Number:
		if moneyKey(key) && strings.ContainsAny(typed.String(), ".eE") {
			return fmt.Errorf("money field %q must be integer micro-USD or Decimal, not float", key)
		}
	case float64:
		if moneyKey(key) {
			return fmt.Errorf("money field %q must be integer micro-USD or Decimal, not float", key)
		}
	}
	return nil
}

func boundedText(raw string, max int) string {
	raw = strings.TrimSpace(raw)
	if max <= 0 {
		return ""
	}
	cleaned := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, raw)
	if len(cleaned) > max {
		cleaned = strings.TrimSpace(cleaned[:max])
	}
	return cleaned
}

func normalizeEvidenceLinks(groups ...[]string) []string {
	out := make([]string, 0)
	seen := make(map[string]bool)
	for _, group := range groups {
		for _, item := range group {
			clean := boundedText(item, maxEvaluationEvidenceLinkSize)
			if clean == "" || seen[clean] {
				continue
			}
			seen[clean] = true
			out = append(out, clean)
			if len(out) >= maxEvaluationEvidenceLinks {
				return out
			}
		}
	}
	return out
}

func normalizeSignals(signals []string) []string {
	out := make([]string, 0, len(signals))
	seen := make(map[string]bool)
	for _, item := range signals {
		clean := boundedText(item, 256)
		if clean == "" || seen[clean] {
			continue
		}
		seen[clean] = true
		out = append(out, clean)
		if len(out) >= maxEvaluationEvidenceLinks {
			break
		}
	}
	return out
}

func predictedFromRecommendation(rec workflow.Recommendation) workfloweval.Predicted {
	return workfloweval.Predicted{
		CostDeltaMicroUSD: rec.ExpectedCostDeltaMicroUSD,
		CostDeltaInterval: &workfloweval.Interval{
			Low:  rec.ExpectedCostDeltaInterval.Low,
			High: rec.ExpectedCostDeltaInterval.High,
		},
		LatencyDeltaMS: rec.ExpectedLatencyDeltaMS,
		LatencyDeltaInterval: &workfloweval.Interval{
			Low:  rec.ExpectedLatencyDeltaInterval.Low,
			High: rec.ExpectedLatencyDeltaInterval.High,
		},
		QualityRisk:       rec.QualityRisk,
		QualityImpactNote: rec.QualityImpactNote,
		Confidence:        rec.Confidence,
		ConfidenceKind:    rec.ConfidenceKind,
	}
}

func normalizeJSONObject(raw json.RawMessage, fallback any) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		encoded, _ := json.Marshal(fallback)
		return encoded
	}
	if !json.Valid(trimmed) {
		encoded, _ := json.Marshal(fallback)
		return encoded
	}
	var probe map[string]any
	if err := json.Unmarshal(trimmed, &probe); err != nil {
		encoded, _ := json.Marshal(fallback)
		return encoded
	}
	return append(json.RawMessage(nil), trimmed...)
}

func (h *WorkflowHandlers) RecordEvaluation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticateAny(w, r, scopeWorkflowsAnalyze, scopeWorkflowsWrite)
	if !ok {
		return
	}
	workflowID := r.PathValue("id")
	if _, err := h.Service.GetWorkflow(r.Context(), identity.TenantID, workflowID); err != nil {
		writeWorkflowError(w, err)
		return
	}
	body, ok := h.readEvaluationBody(w, r)
	if !ok {
		return
	}
	recommendationID := boundedText(body.RecommendationID, 128)
	var matched *workflow.Recommendation
	if recommendationID != "" {
		rec, err := h.Optimization.GetRecommendation(r.Context(), identity.TenantID, recommendationID)
		if err != nil || rec.WorkflowID != workflowID {
			writeWorkflowError(w, workflow.ErrWorkflowNotFound)
			return
		}
		value := rec.Recommendation
		matched = &value
	}
	evaluationID := boundedText(body.EvaluationID, 128)
	if evaluationID == "" {
		evaluationID = newID("weval")
	}
	margin := defaultEvaluationMargin
	if body.NonInferiorityMargin != nil {
		margin = *body.NonInferiorityMargin
	}
	regression := body.Regression || body.RegressionFlag
	signals := normalizeSignals(body.RegressionSignals)
	if regression && len(signals) == 0 {
		signals = []string{"regression"}
	}
	evidenceLinks := normalizeEvidenceLinks(body.EvidenceLinks, body.Evidence)
	predictedFallback := workfloweval.Predicted{}
	var inputHash, analyzerVersion, ruleSetVersion string
	if matched != nil {
		predictedFallback = predictedFromRecommendation(*matched)
		inputHash = matched.InputGraphHash
		analyzerVersion = matched.AnalyzerVersion
		ruleSetVersion = matched.RuleSetVersion
	}
	record := workfloweval.Record{
		TenantID:             identity.TenantID,
		EvaluationID:         evaluationID,
		WorkflowID:           workflowID,
		RecommendationID:     recommendationID,
		Strategy:             boundedText(body.Strategy, 256),
		BaselineWorkflowID:   boundedText(body.BaselineWorkflowID, 128),
		OptimizedWorkflowID:  boundedText(body.OptimizedWorkflowID, 128),
		QualityEvalVersion:   boundedText(body.QualityEvalVersion, 256),
		NonInferiorityMargin: margin,
		Predicted:            normalizeJSONObject(body.Predicted, predictedFallback),
		Measured:             normalizeJSONObject(body.Measured, map[string]any{}),
		Regression:           regression,
		RegressionFlag:       regression,
		RegressionSignals:    signals,
		EvidenceLinks:        evidenceLinks,
		Evidence:             append([]string(nil), evidenceLinks...),
		PairedComparison:     normalizeJSONObject(body.PairedComparison, map[string]any{}),
		Metadata:             normalizeJSONObject(body.Metadata, map[string]any{}),
		InputGraphHash:       inputHash,
		AnalyzerVersion:      analyzerVersion,
		RuleSetVersion:       ruleSetVersion,
	}
	if len(bytes.TrimSpace(record.PairedComparison)) > 0 && string(record.PairedComparison) == "{}" {
		record.PairedComparison = nil
	}
	if len(bytes.TrimSpace(record.Metadata)) > 0 && string(record.Metadata) == "{}" {
		record.Metadata = nil
	}
	if body.AutoRollback && regression && h.Optimization != nil {
		rolledBack, err := h.Optimization.RollbackByRegression(r.Context(), identity.TenantID, workflowID, "regression detected")
		if err != nil {
			writeWorkflowError(w, err)
			return
		}
		raw, _ := json.Marshal(map[string]any{"rolled_back": rolledBack})
		record.Rollback = raw
		record.EvidenceLinks = normalizeEvidenceLinks(append(record.EvidenceLinks, fmt.Sprintf("rollback:count=%d", len(rolledBack))))
		record.Evidence = append([]string(nil), record.EvidenceLinks...)
	}
	saved, err := h.Evaluation.Save(r.Context(), record)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

type evaluationListResponse struct {
	TenantID         string                `json:"tenant_id"`
	WorkflowID       string                `json:"workflow_id"`
	RecommendationID string                `json:"recommendation_id,omitempty"`
	EvaluationID     string                `json:"evaluation_id,omitempty"`
	Evaluations      []workfloweval.Record `json:"evaluations"`
	Latest           *workfloweval.Record  `json:"latest,omitempty"`
	Evaluation       *workfloweval.Record  `json:"evaluation,omitempty"`
	Predicted        json.RawMessage       `json:"predicted,omitempty"`
	Measured         json.RawMessage       `json:"measured,omitempty"`
	EvidenceLinks    []string              `json:"evidence_links,omitempty"`
	Regression       bool                  `json:"regression"`
}

func evaluationListPayload(tenantID, workflowID, recommendationID string, records []workfloweval.Record) evaluationListResponse {
	if records == nil {
		records = []workfloweval.Record{}
	}
	response := evaluationListResponse{
		TenantID:         tenantID,
		WorkflowID:       workflowID,
		RecommendationID: recommendationID,
		Evaluations:      records,
	}
	if len(records) > 0 {
		latest := records[len(records)-1]
		response.Latest = &latest
		response.Evaluation = &latest
		response.EvaluationID = latest.EvaluationID
		response.Predicted = append(json.RawMessage(nil), latest.Predicted...)
		response.Measured = append(json.RawMessage(nil), latest.Measured...)
		response.EvidenceLinks = append([]string(nil), latest.EvidenceLinks...)
		response.Regression = latest.Regression
	}
	return response
}

func (h *WorkflowHandlers) GetWorkflowEvaluation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	workflowID := r.PathValue("id")
	if _, err := h.Service.GetWorkflow(r.Context(), identity.TenantID, workflowID); err != nil {
		writeWorkflowError(w, err)
		return
	}
	recommendationID := boundedText(r.URL.Query().Get("recommendation_id"), 128)
	records, err := h.Evaluation.List(r.Context(), identity.TenantID, workflowID, recommendationID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, evaluationListPayload(identity.TenantID, workflowID, recommendationID, records))
}

func (h *WorkflowHandlers) GetRecommendationEvaluation(w http.ResponseWriter, r *http.Request) {
	identity, ok := h.authenticate(w, r, scopeWorkflowsRead)
	if !ok {
		return
	}
	recommendationID := r.PathValue("id")
	rec, err := h.Optimization.GetRecommendation(r.Context(), identity.TenantID, recommendationID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	records, err := h.Evaluation.List(r.Context(), identity.TenantID, rec.WorkflowID, recommendationID)
	if err != nil {
		writeWorkflowError(w, err)
		return
	}
	response := evaluationListPayload(identity.TenantID, rec.WorkflowID, recommendationID, records)
	writeJSON(w, http.StatusOK, map[string]any{
		"tenant_id":         response.TenantID,
		"workflow_id":       response.WorkflowID,
		"recommendation_id": recommendationID,
		"evaluations":       response.Evaluations,
		"latest":            response.Latest,
		"regression":        response.Regression,
	})
}
