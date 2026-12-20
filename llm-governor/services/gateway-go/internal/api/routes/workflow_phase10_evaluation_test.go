package routes

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/optimization"
)

func TestWorkflowEvaluationAPIPersistenceIsolationAndPythonDown(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	wfSetup(t, h, "wf-eval", wfKeyA)
	rec := wfRec("rec-eval", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result")
	rec.ExpectedCostDeltaMicroUSD = -10
	rec.ExpectedCostDeltaInterval = workflow.Interval{Low: -12, High: -8}
	rec.ExpectedLatencyDeltaMS = -5
	rec.ExpectedLatencyDeltaInterval = workflow.Interval{Low: -6, High: -4}
	rec.QualityRisk = workflow.QualityRiskMedium
	wfAnalyze(t, h, "wf-eval", wfKeyA, rec)
	body := `{
		"recommendation_id":"rec-eval",
		"strategy":"consolidated",
		"baseline_workflow_id":"wf-base",
		"optimized_workflow_id":"wf-opt",
		"quality_eval_version":"quality-eval-v1;dataset=abc;checker=1",
		"non_inferiority_margin":-0.02,
		"measured":{
			"tokens_baseline":1000,"tokens_optimized":700,"tokens_delta":-300,
			"cost_baseline_micro_usd":5000,"cost_optimized_micro_usd":3500,"cost_delta_micro_usd":-1500,
			"cost_delta_ci_low_micro_usd":-1800,"cost_delta_ci_high_micro_usd":-1200,
			"latency_baseline_ms":120.5,"latency_optimized_ms":70.25,"latency_delta_ms":-50.25,
			"quality_baseline_rate":1.0,"quality_optimized_rate":1.0,"quality_delta":0.0,
			"non_inferiority_pass":true,"mcnemar_p_value":1.0
		},
		"regression":false,
		"evidence_links":["file:benchmarks/workflow/results/paired-benefit.json","audit:rec-eval"],
		"paired_comparison":{"tasks":10,"method":"paired bootstrap"}
	}`
	created := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/evaluation", wfKeyA, body, nil)
	if created.Code != http.StatusOK {
		t.Fatalf("record evaluation status=%d body=%s", created.Code, created.Body.String())
	}
	var createdPayload struct {
		EvaluationID     string          `json:"evaluation_id"`
		TenantID         string          `json:"tenant_id"`
		WorkflowID       string          `json:"workflow_id"`
		RecommendationID string          `json:"recommendation_id"`
		Predicted        json.RawMessage `json:"predicted"`
		Measured         json.RawMessage `json:"measured"`
		Regression       bool            `json:"regression"`
		RegressionFlag   bool            `json:"regression_flag"`
		EvidenceLinks    []string        `json:"evidence_links"`
		Evidence         []string        `json:"evidence"`
		PairedComparison json.RawMessage `json:"paired_comparison"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &createdPayload); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(createdPayload.EvaluationID, "weval-") ||
		createdPayload.TenantID != "tenant-a" || createdPayload.WorkflowID != "wf-eval" ||
		createdPayload.RecommendationID != "rec-eval" || createdPayload.Regression ||
		createdPayload.RegressionFlag || len(createdPayload.EvidenceLinks) != 2 ||
		len(createdPayload.Evidence) != 2 {
		t.Fatalf("unexpected evaluation payload: %+v", createdPayload)
	}
	if !strings.Contains(string(createdPayload.Predicted), `"cost_delta_micro_usd":-10`) ||
		!strings.Contains(string(createdPayload.Predicted), `"latency_delta_ms":-5`) ||
		!strings.Contains(string(createdPayload.Predicted), `"quality_risk":"medium"`) {
		t.Fatalf("predicted not populated from recommendation: %s", createdPayload.Predicted)
	}
	if !strings.Contains(string(createdPayload.Measured), `"cost_delta_micro_usd":-1500`) ||
		!strings.Contains(string(createdPayload.Measured), `"quality_delta":0`) {
		t.Fatalf("measured not preserved: %s", createdPayload.Measured)
	}
	if !strings.Contains(string(createdPayload.PairedComparison), `"tasks":10`) {
		t.Fatalf("paired comparison missing: %s", createdPayload.PairedComparison)
	}

	list := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-eval/evaluation", wfKeyReadOnly, "", nil)
	if list.Code != http.StatusOK ||
		!strings.Contains(list.Body.String(), `"evaluation_id":"`+createdPayload.EvaluationID+`"`) ||
		!strings.Contains(list.Body.String(), `"cost_delta_micro_usd":-1500`) ||
		!strings.Contains(list.Body.String(), `"evidence_links":["file:benchmarks/workflow/results/paired-benefit.json"`) ||
		!strings.Contains(list.Body.String(), `"latest":`) ||
		!strings.Contains(list.Body.String(), `"regression":false`) {
		t.Fatalf("workflow evaluation get status=%d body=%s", list.Code, list.Body.String())
	}
	perRec := wfReq(t, h.handler, http.MethodGet, "/api/v1/recommendations/rec-eval/evaluation", wfKeyReadOnly, "", nil)
	if perRec.Code != http.StatusOK || !strings.Contains(perRec.Body.String(), `"recommendation_id":"rec-eval"`) ||
		!strings.Contains(perRec.Body.String(), `"evaluation_id":"`+createdPayload.EvaluationID+`"`) {
		t.Fatalf("recommendation evaluation get status=%d body=%s", perRec.Code, perRec.Body.String())
	}
	filtered := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-eval/evaluation?recommendation_id=other", wfKeyReadOnly, "", nil)
	if filtered.Code != http.StatusOK || !strings.Contains(filtered.Body.String(), `"evaluations":[]`) {
		t.Fatalf("filtered evaluation status=%d body=%s", filtered.Code, filtered.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/evaluation", wfKeyReadOnly, body, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("readonly record evaluation status=%d body=%s", rec.Code, rec.Body.String())
	}
	floats := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/evaluation", wfKeyA,
		`{"measured":{"cost_delta_micro_usd":-1.5}}`, nil)
	if floats.Code != http.StatusBadRequest || !strings.Contains(floats.Body.String(), "invalid_evaluation") {
		t.Fatalf("float money status=%d body=%s", floats.Code, floats.Body.String())
	}

	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-eval/evaluation", wfKeyB, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross tenant workflow evaluation status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/recommendations/rec-eval/evaluation", wfKeyB, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross tenant recommendation evaluation status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/evaluation", wfKeyB, body, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross tenant record evaluation status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/evaluation", wfKeyA,
		`{"recommendation_id":"missing","measured":{"cost_delta_micro_usd":-1}}`, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("missing recommendation evaluation status=%d body=%s", rec.Code, rec.Body.String())
	}

	h.analyzer.mu.Lock()
	h.analyzer.err = workflow.ErrAnalyzerUnavailable
	h.analyzer.mu.Unlock()
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/analyze", wfKeyA, "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("analyze down status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/evaluate", wfKeyA, "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("evaluate down status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/events", wfKeyA,
		`{"events":[{"event_id":"evt-eval-down","event_type":"execution.end","execution_id":"exec-1","status":"completed","cost_micro_usd":1,"timestamp":"2026-03-04T05:06:10Z"}]}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("ingest while python down status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-eval/graph", wfKeyA, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("graph while python down status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-eval/evaluation", wfKeyReadOnly, "", nil); rec.Code != http.StatusOK ||
		!strings.Contains(rec.Body.String(), createdPayload.EvaluationID) {
		t.Fatalf("evaluation get while python down status=%d body=%s", rec.Code, rec.Body.String())
	}
	second := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval/evaluation", wfKeyA,
		`{"recommendation_id":"rec-eval","measured":{"cost_delta_micro_usd":-1200},"regression":false}`, nil)
	if second.Code != http.StatusOK {
		t.Fatalf("record evaluation while python down status=%d body=%s", second.Code, second.Body.String())
	}
	after := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-eval/evaluation", wfKeyReadOnly, "", nil)
	var afterPayload struct {
		Evaluations []json.RawMessage `json:"evaluations"`
	}
	if after.Code != http.StatusOK || json.Unmarshal(after.Body.Bytes(), &afterPayload) != nil ||
		len(afterPayload.Evaluations) != 2 {
		t.Fatalf("evaluation persistence while python down status=%d body=%s", after.Code, after.Body.String())
	}
}

func TestWorkflowEvaluationRegressionAutoRollbackAudit(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{
		AllowedTypes:    []string{optimization.TypeDuplicateSuppression},
		MaxQualityRisk:  workflow.QualityRiskHigh,
		HoldoutFraction: 0,
	}); err != nil {
		t.Fatal(err)
	}
	wfSetup(t, h, "wf-eval-regress", wfKeyA)
	wfAnalyze(t, h, "wf-eval-regress", wfKeyA,
		wfRec("rec-eval-regress", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result"),
	)
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-eval-regress/approve", wfKeyApprove, `{"reason":"ok"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("approve status=%d body=%s", rec.Code, rec.Body.String())
	}
	created := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-eval-regress/evaluation", wfKeyA, `{
		"recommendation_id":"rec-eval-regress",
		"strategy":"degraded",
		"measured":{
			"cost_baseline_micro_usd":5000,"cost_optimized_micro_usd":3000,"cost_delta_micro_usd":-2000,
			"latency_baseline_ms":100.0,"latency_optimized_ms":50.0,"latency_delta_ms":-50.0,
			"quality_baseline_rate":1.0,"quality_optimized_rate":0.4,"quality_delta":-0.6,
			"quality_delta_ci_low":-0.8,"quality_delta_ci_high":-0.4,
			"non_inferiority_pass":false,"mcnemar_p_value":0.001
		},
		"regression":true,
		"regression_signals":["quality_non_inferiority_failed"],
		"evidence_links":["file:benchmarks/workflow/results/quality-regression.json"],
		"auto_rollback":true
	}`, nil)
	if created.Code != http.StatusOK || !strings.Contains(created.Body.String(), `"regression":true`) ||
		!strings.Contains(created.Body.String(), `"regression_flag":true`) ||
		!strings.Contains(created.Body.String(), `"rolled_back"`) ||
		!strings.Contains(created.Body.String(), `"rec-eval-regress"`) {
		t.Fatalf("regression evaluation status=%d body=%s", created.Code, created.Body.String())
	}
	rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/recommendations/rec-eval-regress", wfKeyReadOnly, "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"rolled_back"`) ||
		!strings.Contains(rec.Body.String(), "regression") {
		t.Fatalf("recommendation not rolled back status=%d body=%s", rec.Code, rec.Body.String())
	}
	list := wfReq(t, h.handler, http.MethodGet, "/api/v1/recommendations/rec-eval-regress/evaluation", wfKeyReadOnly, "", nil)
	if list.Code != http.StatusOK || !strings.Contains(list.Body.String(), `"regression":true`) ||
		!strings.Contains(list.Body.String(), `"regression_flag":true`) {
		t.Fatalf("recommendation regression evaluation status=%d body=%s", list.Code, list.Body.String())
	}
	foundRollback := false
	rollbackReason := ""
	rollbackActor := ""
	for _, ev := range h.wf.OptimizationService().AuditEvents() {
		if ev.EventType == events.EventTypeWorkflowRecommendationRollback {
			foundRollback = true
			rollbackReason = ev.Reason
			rollbackActor = ev.Actor
		}
	}
	if !foundRollback || !strings.Contains(rollbackReason, "regression") || rollbackActor != "regression:session-e" {
		t.Fatalf("audited regression rollback missing: found=%v actor=%q reason=%q", foundRollback, rollbackActor, rollbackReason)
	}
	if !events.IsAudit(events.EventTypeWorkflowRecommendationRollback) {
		t.Fatal("rollback event must be audit class")
	}
}
