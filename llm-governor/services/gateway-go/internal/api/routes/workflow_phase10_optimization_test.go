package routes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/integrity"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/optimization"
)

func wfSetup(t *testing.T, h *wfHarness, wfID, key string) {
	t.Helper()
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows", key, `{"workflow_id":"`+wfID+`"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("create %s status=%d body=%s", wfID, rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/"+wfID+"/events", key, wfEventBatch(wfID), nil); rec.Code != http.StatusOK {
		t.Fatalf("ingest %s status=%d body=%s", wfID, rec.Code, rec.Body.String())
	}
}

func wfAnalyze(t *testing.T, h *wfHarness, wfID, key string, recs ...workflow.Recommendation) {
	t.Helper()
	h.analyzer.mu.Lock()
	h.analyzer.recommendations = recs
	h.analyzer.mu.Unlock()
	rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/"+wfID+"/analyze", key, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("analyze %s status=%d body=%s", wfID, rec.Code, rec.Body.String())
	}
}

func wfRec(id, typ, proposed string) workflow.Recommendation {
	return workflow.Recommendation{
		RecommendationID:  id,
		OriginalStrategy:  "observed_strategy",
		ProposedStrategy:  proposed,
		Type:              typ,
		QualityRisk:       workflow.QualityRiskLow,
		QualityImpactNote: "telemetry only",
		Confidence:        0.9,
		ConfidenceKind:    workflow.ConfidenceRule,
		Explanation:       "derived from workflow telemetry",
		Evidence:          []string{"execution:exec-1"},
		ApprovalLevel:     workflow.ApprovalAdvisoryOnly,
	}
}

func wfDecision(t *testing.T, h *wfHarness, method, path, key, body string) *httpResult {
	t.Helper()
	rec := wfReq(t, h.handler, method, path, key, body, nil)
	return &httpResult{code: rec.Code, body: rec.Body.String()}
}

type httpResult struct {
	code int
	body string
}

func TestWorkflowRecommendationApproveRejectAudit(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	wfSetup(t, h, "wf-rec-1", wfKeyA)
	wfAnalyze(t, h, "wf-rec-1", wfKeyA,
		wfRec("rec-dupe", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result"),
		wfRec("rec-adv", "", "preflight_validation"),
	)
	list := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-rec-1/recommendations", wfKeyReadOnly, "", nil)
	if list.Code != http.StatusOK || !strings.Contains(list.Body.String(), `"recommendation_id":"rec-dupe"`) ||
		!strings.Contains(list.Body.String(), `"status":"pending"`) {
		t.Fatalf("list status=%d body=%s", list.Code, list.Body.String())
	}
	approve := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-dupe/approve", wfKeyApprove, `{"reason":"ok"}`, nil)
	if approve.Code != http.StatusOK || !strings.Contains(approve.Body.String(), `"status":"applied"`) ||
		!strings.Contains(approve.Body.String(), `"decision":"approved"`) ||
		!strings.Contains(approve.Body.String(), `"actor":"key-approve"`) {
		t.Fatalf("approve status=%d body=%s", approve.Code, approve.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-dupe/approve", wfKeyApprove, "", nil); rec.Code != http.StatusConflict {
		t.Fatalf("double approve status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-dupe/reject", wfKeyApprove, "", nil); rec.Code != http.StatusConflict {
		t.Fatalf("approve then reject status=%d", rec.Code)
	}
	reject := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-adv/reject", wfKeyApprove, `{"reason":"no"}`, nil)
	if reject.Code != http.StatusOK || !strings.Contains(reject.Body.String(), `"status":"rejected"`) {
		t.Fatalf("reject status=%d body=%s", reject.Code, reject.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-adv/approve", wfKeyApprove, "", nil); rec.Code != http.StatusConflict {
		t.Fatalf("reject then approve status=%d", rec.Code)
	}
	get := wfReq(t, h.handler, http.MethodGet, "/api/v1/recommendations/rec-adv", wfKeyReadOnly, "", nil)
	if get.Code != http.StatusOK || !strings.Contains(get.Body.String(), `"status":"rejected"`) {
		t.Fatalf("get status=%d body=%s", get.Code, get.Body.String())
	}
	audit := h.wf.OptimizationService().AuditEvents()
	seen := map[string]bool{}
	for _, ev := range audit {
		if !events.IsAudit(ev.EventType) {
			t.Fatalf("non-audit event %s", ev.EventType)
		}
		seen[ev.EventType] = true
		if ev.AnalyzerVersion != "fake-v1" || ev.RuleSetVersion != "rules-v1" || ev.InputGraphHash == "" {
			t.Fatalf("audit versions missing: %+v", ev)
		}
	}
	for _, typ := range []string{
		events.EventTypeWorkflowRecommendationCreated,
		events.EventTypeWorkflowRecommendationApproved,
		events.EventTypeWorkflowRecommendationApplied,
		events.EventTypeWorkflowRecommendationRejected,
	} {
		if !seen[typ] {
			t.Fatalf("missing audit event %s in %v", typ, seen)
		}
	}
}

func TestWorkflowSeparationOfDutiesAndTenantIsolation(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	wfSetup(t, h, "wf-sod", wfKeyDual)
	wfAnalyze(t, h, "wf-sod", wfKeyDual, wfRec("rec-sod", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result"))
	soD := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-sod/approve", wfKeyDual, `{"reason":"self"}`, nil)
	if soD.Code != http.StatusForbidden {
		t.Fatalf("separation of duties status=%d body=%s", soD.Code, soD.Body.String())
	}
	if code, _ := errorCode(t, soD.Body.Bytes()); code != "separation_of_duties" {
		t.Fatalf("separation code=%s", code)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-sod/approve", wfKeyApprove, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("independent approver status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/recommendations/rec-sod", wfKeyB, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross tenant get status=%d", rec.Code)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-sod/reject", wfKeyB, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross tenant decision status=%d", rec.Code)
	}
}

func TestWorkflowPolicyBoundsAndAutoApply(t *testing.T) {
	t.Run("kill_switch", func(t *testing.T) {
		h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{KillSwitch: true, MaxQualityRisk: "high"}); err != nil {
			t.Fatal(err)
		}
		wfSetup(t, h, "wf-kill", wfKeyA)
		wfAnalyze(t, h, "wf-kill", wfKeyA, wfRec("rec-kill", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result"))
		rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-kill/approve", wfKeyApprove, "", nil)
		if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "kill switch") {
			t.Fatalf("kill switch status=%d body=%s", rec.Code, rec.Body.String())
		}
	})
	t.Run("allowed_type", func(t *testing.T) {
		h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{AllowedTypes: []string{"model_routing"}, MaxQualityRisk: "high"}); err != nil {
			t.Fatal(err)
		}
		wfSetup(t, h, "wf-type", wfKeyA)
		wfAnalyze(t, h, "wf-type", wfKeyA, wfRec("rec-type", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result"))
		rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-type/approve", wfKeyApprove, "", nil)
		if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "not allowed") {
			t.Fatalf("type bound status=%d body=%s", rec.Code, rec.Body.String())
		}
	})
	t.Run("quality_risk", func(t *testing.T) {
		h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{MaxQualityRisk: "low"}); err != nil {
			t.Fatal(err)
		}
		wfSetup(t, h, "wf-risk", wfKeyA)
		r := wfRec("rec-risk", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result")
		r.QualityRisk = workflow.QualityRiskMedium
		wfAnalyze(t, h, "wf-risk", wfKeyA, r)
		rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-risk/approve", wfKeyApprove, "", nil)
		if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "max_quality_risk") {
			t.Fatalf("risk bound status=%d body=%s", rec.Code, rec.Body.String())
		}
	})
	t.Run("affected_executions", func(t *testing.T) {
		h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{MaxQualityRisk: "high", MaxAffectedExecutions: 1}); err != nil {
			t.Fatal(err)
		}
		wfSetup(t, h, "wf-affected", wfKeyA)
		r := wfRec("rec-affected", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result")
		r.Evidence = []string{"execution:exec-1", "execution:exec-2"}
		r.AffectedExecutions = 2
		wfAnalyze(t, h, "wf-affected", wfKeyA, r)
		rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-affected/approve", wfKeyApprove, "", nil)
		if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "max_affected_executions") {
			t.Fatalf("affected bound status=%d body=%s", rec.Code, rec.Body.String())
		}
	})
	t.Run("auto_apply_default_false_and_enabled", func(t *testing.T) {
		h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		wfSetup(t, h, "wf-auto", wfKeyA)
		r := wfRec("rec-auto", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result")
		r.ApprovalLevel = workflow.ApprovalPolicyAutomated
		wfAnalyze(t, h, "wf-auto", wfKeyA, r)
		if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/recommendations/rec-auto", wfKeyReadOnly, "", nil); !strings.Contains(rec.Body.String(), `"status":"pending"`) {
			t.Fatalf("default auto_apply applied: %s", rec.Body.String())
		}
		h2 := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		if err := h2.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{AutoApply: true, AllowedTypes: []string{"duplicate_suppression"}, MaxQualityRisk: "low"}); err != nil {
			t.Fatal(err)
		}
		wfSetup(t, h2, "wf-auto2", wfKeyA)
		r2 := wfRec("rec-auto2", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result")
		r2.ApprovalLevel = workflow.ApprovalPolicyAutomated
		wfAnalyze(t, h2, "wf-auto2", wfKeyA, r2)
		rec := wfReq(t, h2.handler, http.MethodGet, "/api/v1/recommendations/rec-auto2", wfKeyReadOnly, "", nil)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"applied"`) {
			t.Fatalf("auto_apply enabled status=%d body=%s", rec.Code, rec.Body.String())
		}
		if h2.provider.execute.Load() != 0 || h2.provider.stream.Load() != 0 {
			t.Fatal("analysis/auto-apply called provider")
		}
	})
}

func TestWorkflowHoldoutAssignmentStableAndFraction(t *testing.T) {
	const fractionBps = 1000
	const n = 4000
	holdouts := 0
	for i := 0; i < n; i++ {
		id := "holdout-workflow-" + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + string(rune('0'+i%10)) + strings.Repeat("y", (i/10)%13)
		first := routing.Holdout(id, fractionBps)
		second := routing.Holdout(id, fractionBps)
		if first != second {
			t.Fatalf("holdout not stable for %s", id)
		}
		if routing.Holdout(id, 0) {
			t.Fatalf("zero fraction assigned holdout %s", id)
		}
		if !routing.Holdout(id, 10000) {
			t.Fatalf("full fraction not holdout %s", id)
		}
		if first {
			holdouts++
		}
	}
	if holdouts < 350 || holdouts > 650 {
		t.Fatalf("holdout count=%d of %d outside ~10%%", holdouts, n)
	}
}

func findWorkflowIDForHoldout(t *testing.T, wantHoldout bool, bps int) string {
	t.Helper()
	for i := 0; i < 1000; i++ {
		id := "wf-overlay-" + string(rune('a'+i%26)) + string(rune('0'+i%10)) + strings.Repeat("z", i/40)
		if routing.Holdout(id, bps) == wantHoldout {
			return id
		}
	}
	t.Fatal("could not find workflow id")
	return ""
}

func TestWorkflowRoutingOverlayHoldoutAndRollback(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{
		AllowedTypes: []string{optimization.TypeModelRouting}, MaxQualityRisk: workflow.QualityRiskLow,
		HoldoutFraction: 0.10,
	}); err != nil {
		t.Fatal(err)
	}
	normalID := findWorkflowIDForHoldout(t, false, 1000)
	holdoutID := findWorkflowIDForHoldout(t, true, 1000)
	wfSetup(t, h, normalID, wfKeyA)
	wfSetup(t, h, holdoutID, wfKeyA)
	makeRec := func(id string) workflow.Recommendation {
		r := wfRec(id, optimization.TypeModelRouting, "model_routing route_agent to cheaper_model")
		r.TargetAgentID = "agent-overlay"
		r.TargetTaskType = "task-overlay"
		r.TargetModel = "cheap"
		return r
	}
	wfAnalyze(t, h, normalID, wfKeyA, makeRec("rec-norm"))
	wfAnalyze(t, h, holdoutID, wfKeyA, makeRec("rec-hold"))
	for _, id := range []string{"rec-norm", "rec-hold"} {
		rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/"+id+"/approve", wfKeyApprove, "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("approve %s status=%d body=%s", id, rec.Code, rec.Body.String())
		}
	}
	body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
	chat := func(wfID, execID string) workflow.Execution {
		t.Helper()
		headers := map[string]string{
			metadata.HeaderWorkflowID:  wfID,
			metadata.HeaderTaskID:      "task-overlay",
			metadata.HeaderAgentID:     "agent-overlay",
			metadata.HeaderExecutionID: execID,
		}
		rec := chatRequest(t, h.handler, body, wfKeyA, headers)
		if rec.Code != http.StatusOK {
			t.Fatalf("chat %s status=%d body=%s", wfID, rec.Code, rec.Body.String())
		}
		g, err := h.service.Graph(context.Background(), "tenant-a", wfID)
		if err != nil {
			t.Fatal(err)
		}
		for _, exec := range g.Executions {
			if exec.ExecutionID == execID {
				return exec
			}
		}
		t.Fatalf("execution %s not found in %s", execID, wfID)
		return workflow.Execution{}
	}
	normExec := chat(normalID, "exec-norm-1")
	if normExec.Model != "cheap" || normExec.Provider != "p2" {
		t.Fatalf("overlay did not route to cheap: %+v", normExec)
	}
	holdExec := chat(holdoutID, "exec-hold-1")
	if holdExec.Model != "fast" || holdExec.Provider != "p1" {
		t.Fatalf("holdout did not keep baseline routing: %+v", holdExec)
	}
	recNorm, err := h.wf.OptimizationService().GetRecommendation(context.Background(), "tenant-a", "rec-norm")
	if err != nil {
		t.Fatal(err)
	}
	if recNorm.PolicyVersion == "" || recNorm.PolicyVersion == "policy-v1" || recNorm.PolicySnapshotSHA == "" {
		t.Fatalf("overlay policy identity missing: %+v", recNorm)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-hold/rollback", wfKeyApprove, `{"reason":"regression"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("holdout rollback status=%d body=%s", rec.Code, rec.Body.String())
	}
	rollback := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-norm/rollback", wfKeyApprove, `{"reason":"regression"}`, nil)
	if rollback.Code != http.StatusOK || !strings.Contains(rollback.Body.String(), `"status":"rolled_back"`) ||
		!strings.Contains(rollback.Body.String(), `"policy_version":"policy-v1"`) {
		t.Fatalf("rollback status=%d body=%s", rollback.Code, rollback.Body.String())
	}
	afterExec := chat(normalID, "exec-norm-2")
	if afterExec.Model != "fast" || afterExec.Provider != "p1" {
		t.Fatalf("rollback did not restore baseline routing: %+v", afterExec)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-norm/rollback", wfKeyApprove, "", nil); rec.Code != http.StatusConflict {
		t.Fatalf("double rollback status=%d", rec.Code)
	}
}

func TestWorkflowOverlayUnauthorizedAndBudgetNoProviderCalls(t *testing.T) {
	t.Run("unauthorized_model", func(t *testing.T) {
		h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{AllowedTypes: []string{optimization.TypeModelRouting}, MaxQualityRisk: "low"}); err != nil {
			t.Fatal(err)
		}
		wfSetup(t, h, "wf-unauth", wfKeyA)
		r := wfRec("rec-unauth", optimization.TypeModelRouting, "model_routing route_agent to model")
		r.TargetAgentID = "agent-u"
		r.TargetModel = "big"
		wfAnalyze(t, h, "wf-unauth", wfKeyA, r)
		if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-unauth/approve", wfKeyApprove, "", nil); rec.Code != http.StatusOK {
			t.Fatalf("approve status=%d body=%s", rec.Code, rec.Body.String())
		}
		beforeExec := h.provider.execute.Load()
		beforeStream := h.provider.stream.Load()
		body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
		resp := chatRequest(t, h.handler, body, wfKeyA, map[string]string{
			metadata.HeaderWorkflowID:  "wf-unauth",
			metadata.HeaderTaskID:      "task-u",
			metadata.HeaderAgentID:     "agent-u",
			metadata.HeaderExecutionID: "exec-u1",
		})
		if resp.Code == http.StatusOK {
			t.Fatalf("unauthorized overlay model call succeeded: %s", resp.Body.String())
		}
		if h.provider.execute.Load() != beforeExec || h.provider.stream.Load() != beforeStream {
			t.Fatalf("provider called on unauthorized overlay: exec=%d stream=%d", h.provider.execute.Load(), h.provider.stream.Load())
		}
	})
	t.Run("budget_exceeded", func(t *testing.T) {
		h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
		if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{AllowedTypes: []string{optimization.TypeModelRouting}, MaxQualityRisk: "low"}); err != nil {
			t.Fatal(err)
		}
		wfSetup(t, h, "wf-budget", wfKeyA)
		r := wfRec("rec-budget", optimization.TypeModelRouting, "model_routing route_agent to cheaper_model")
		r.TargetAgentID = "agent-b"
		r.TargetModel = "cheap"
		wfAnalyze(t, h, "wf-budget", wfKeyA, r)
		if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-budget/approve", wfKeyApprove, "", nil); rec.Code != http.StatusOK {
			t.Fatalf("approve status=%d body=%s", rec.Code, rec.Body.String())
		}
		beforeExec := h.provider.execute.Load()
		beforeStream := h.provider.stream.Load()
		body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
		resp := chatRequest(t, h.handler, body, wfKeyA, map[string]string{
			metadata.HeaderWorkflowID:  "wf-budget",
			metadata.HeaderTaskID:      "task-b",
			metadata.HeaderAgentID:     "agent-b",
			metadata.HeaderExecutionID: "exec-b1",
			metadata.HeaderMaxCost:     "1",
		})
		if resp.Code != http.StatusPaymentRequired {
			t.Fatalf("budget violation status=%d body=%s", resp.Code, resp.Body.String())
		}
		if h.provider.execute.Load() != beforeExec || h.provider.stream.Load() != beforeStream {
			t.Fatalf("provider called on budget violation: exec=%d stream=%d", h.provider.execute.Load(), h.provider.stream.Load())
		}
	})
}

func TestWorkflowDuplicateSuppressionAndPythonDown(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{
		AllowedTypes: []string{optimization.TypeDuplicateSuppression}, MaxQualityRisk: "low", HoldoutFraction: 0,
	}); err != nil {
		t.Fatal(err)
	}
	wfSetup(t, h, "wf-dedupe", wfKeyA)
	wfAnalyze(t, h, "wf-dedupe", wfKeyA,
		wfRec("rec-dedupe", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result"),
		wfRec("rec-pending", optimization.TypeDuplicateSuppression, "deduplicate_and_reuse_canonical_result"),
	)
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-dedupe/approve", wfKeyApprove, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("approve dedupe status=%d body=%s", rec.Code, rec.Body.String())
	}
	h.analyzer.mu.Lock()
	h.analyzer.err = workflow.ErrAnalyzerUnavailable
	h.analyzer.mu.Unlock()
	down := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-dedupe/analyze", wfKeyA, "", nil)
	if down.Code != http.StatusServiceUnavailable {
		t.Fatalf("analyze down status=%d body=%s", down.Code, down.Body.String())
	}
	if code, _ := errorCode(t, down.Body.Bytes()); code != "analysis_unavailable" {
		t.Fatalf("analyze down code=%s", code)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-pending/approve", wfKeyApprove, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("approve while python down status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-dedupe/recommendations", wfKeyReadOnly, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("list while python down status=%d", rec.Code)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-dedupe/events", wfKeyA,
		`{"events":[{"event_id":"evt-3","event_type":"execution.end","execution_id":"exec-1","status":"completed","cost_micro_usd":1,"timestamp":"2026-03-04T05:06:10Z"}]}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("ingest while python down status=%d body=%s", rec.Code, rec.Body.String())
	}
	sentinel := "DEDUPE-PROMPT-SENTINEL-UNIQUE"
	body := `{"model":"fast","messages":[{"role":"user","content":"` + sentinel + `"}],"max_tokens":16}`
	headers1 := map[string]string{
		metadata.HeaderWorkflowID:  "wf-dedupe",
		metadata.HeaderTaskID:      "task-d",
		metadata.HeaderAgentID:     "agent-d",
		metadata.HeaderExecutionID: "exec-d1",
	}
	beforeExec := h.provider.execute.Load()
	first := chatRequest(t, h.handler, body, wfKeyA, headers1)
	if first.Code != http.StatusOK {
		t.Fatalf("first chat status=%d body=%s", first.Code, first.Body.String())
	}
	if h.provider.execute.Load() != beforeExec+1 {
		t.Fatalf("first call provider count=%d", h.provider.execute.Load())
	}
	headers2 := map[string]string{
		metadata.HeaderWorkflowID:  "wf-dedupe",
		metadata.HeaderTaskID:      "task-d",
		metadata.HeaderAgentID:     "agent-d",
		metadata.HeaderExecutionID: "exec-d2",
	}
	second := chatRequest(t, h.handler, body, wfKeyA, headers2)
	if second.Code != http.StatusOK {
		t.Fatalf("second chat status=%d body=%s", second.Code, second.Body.String())
	}
	if first.Body.String() != second.Body.String() {
		t.Fatalf("duplicate response differs:\nfirst=%s\nsecond=%s", first.Body.String(), second.Body.String())
	}
	if h.provider.execute.Load() != beforeExec+1 {
		t.Fatalf("duplicate suppression called provider: count=%d", h.provider.execute.Load())
	}
	g, err := h.service.Graph(context.Background(), "tenant-a", "wf-dedupe")
	if err != nil {
		t.Fatal(err)
	}
	rawGraph, _ := json.Marshal(g)
	rawAudit, _ := json.Marshal(h.wf.OptimizationService().AuditEvents())
	rawList := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-dedupe/recommendations", wfKeyReadOnly, "", nil).Body.String()
	if strings.Contains(string(rawGraph)+string(rawAudit)+rawList, sentinel) {
		t.Fatal("prompt content leaked into workflow state or audit events")
	}
}

func TestWorkflowDirectiveDependencyPreservationAndPublish(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{
		AllowedTypes: []string{optimization.TypeParallelization}, MaxQualityRisk: "low", HoldoutFraction: 0,
	}); err != nil {
		t.Fatal(err)
	}
	batch := `{"events":[
		{"event_id":"s1","event_type":"execution.start","execution_id":"e1","task_id":"t1","agent_id":"a1","status":"running","timestamp":"2026-03-04T05:06:08Z"},
		{"event_id":"s2","event_type":"execution.start","execution_id":"e2","task_id":"t2","agent_id":"a2","status":"running","timestamp":"2026-03-04T05:06:08Z"},
		{"event_id":"s3","event_type":"depends_on","execution_id":"e2","depends_on":["e1"],"timestamp":"2026-03-04T05:06:09Z"},
		{"event_id":"s4","event_type":"execution.end","execution_id":"e1","status":"completed","timestamp":"2026-03-04T05:06:10Z"},
		{"event_id":"s5","event_type":"execution.end","execution_id":"e2","status":"completed","timestamp":"2026-03-04T05:06:11Z"}
	]}`
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-struct/events", wfKeyA, batch, nil); rec.Code != http.StatusOK {
		t.Fatalf("ingest struct status=%d body=%s", rec.Code, rec.Body.String())
	}
	original, err := h.service.Graph(context.Background(), "tenant-a", "wf-struct")
	if err != nil {
		t.Fatal(err)
	}
	bad := original
	bad.Executions = append([]workflow.Execution(nil), original.Executions[:1]...)
	bad.Edges = nil
	makeRec := func(id string, proposed *workflow.Graph) workflow.Recommendation {
		r := wfRec(id, optimization.TypeParallelization, "parallelize_independent_steps_with_no_declared_dependency")
		r.Directive = "run declared-independent steps concurrently"
		r.ProposedGraph = proposed
		return r
	}
	wfAnalyze(t, h, "wf-struct", wfKeyA, makeRec("rec-badgraph", &bad))
	resp := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-badgraph/approve", wfKeyApprove, "", nil)
	if resp.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad graph status=%d body=%s", resp.Code, resp.Body.String())
	}
	if code, _ := errorCode(t, resp.Body.Bytes()); code != "dependencies_not_preserved" {
		t.Fatalf("bad graph code=%s", code)
	}
	valid := original
	wfAnalyze(t, h, "wf-struct", wfKeyA, makeRec("rec-goodgraph", &valid))
	ok := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-goodgraph/approve", wfKeyApprove, "", nil)
	if ok.Code != http.StatusOK || !strings.Contains(ok.Body.String(), `"status":"applied"`) {
		t.Fatalf("good graph status=%d body=%s", ok.Code, ok.Body.String())
	}
	directives := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-struct/directives", wfKeyReadOnly, "", nil)
	if directives.Code != http.StatusOK || !strings.Contains(directives.Body.String(), "run declared-independent steps concurrently") ||
		!strings.Contains(directives.Body.String(), `"type":"parallelization"`) {
		t.Fatalf("directives status=%d body=%s", directives.Code, directives.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-goodgraph/rollback", wfKeyApprove, `{"reason":"regression"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("directive rollback status=%d body=%s", rec.Code, rec.Body.String())
	}
	after := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-struct/directives", wfKeyReadOnly, "", nil)
	if after.Code != http.StatusOK || strings.Contains(after.Body.String(), "run declared-independent steps concurrently") {
		t.Fatalf("rolled back directive still active: %s", after.Body.String())
	}
}

type memoryReplayStore struct {
	events    []events.Event
	snapshots map[string]string
	kinds     map[string]string
}

func (m *memoryReplayStore) LoadRoutingEvents(ctx context.Context, tenant string, since *time.Time) ([]events.Event, error) {
	return append([]events.Event(nil), m.events...), nil
}

func (m *memoryReplayStore) LoadConfigSnapshot(ctx context.Context, sha string) (string, string, bool, error) {
	body, ok := m.snapshots[sha]
	if !ok {
		return "", "", false, nil
	}
	kind := "policy"
	if m.kinds != nil && m.kinds[sha] != "" {
		kind = m.kinds[sha]
	}
	return body, kind, true, nil
}

func TestWorkflowOverlaySnapshotReplay(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{}, true)
	if err := h.wf.SetOptimizationPolicy("tenant-a", optimization.Policy{
		AllowedTypes: []string{optimization.TypeModelRouting}, MaxQualityRisk: "low", HoldoutFraction: 0,
	}); err != nil {
		t.Fatal(err)
	}
	wfSetup(t, h, "wf-replay", wfKeyA)
	r := wfRec("rec-replay", optimization.TypeModelRouting, "model_routing route_agent to cheaper_model")
	r.TargetAgentID = "agent-replay"
	r.TargetTaskType = "task-replay"
	r.TargetModel = "cheap"
	wfAnalyze(t, h, "wf-replay", wfKeyA, r)
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/recommendations/rec-replay/approve", wfKeyApprove, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("approve replay status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
	resp := chatRequest(t, h.handler, body, wfKeyA, map[string]string{
		metadata.HeaderWorkflowID:  "wf-replay",
		metadata.HeaderTaskID:      "task-replay",
		metadata.HeaderAgentID:     "agent-replay",
		metadata.HeaderExecutionID: "exec-replay-1",
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("chat replay status=%d body=%s", resp.Code, resp.Body.String())
	}
	h.wfSink.mu.Lock()
	payloads := append([][]byte(nil), h.wfSink.payloads...)
	h.wfSink.mu.Unlock()
	var route pipeline.PolicyDecision
	found := false
	for _, raw := range payloads {
		var d pipeline.PolicyDecision
		if json.Unmarshal(raw, &d) == nil && d.Stage == "route" && d.WorkflowID == "wf-replay" {
			route = d
			found = true
		}
	}
	if !found || route.RoutingInputs == nil {
		t.Fatal("route decision with routing inputs not captured")
	}
	policyBody, ok := h.wf.OptimizationService().SnapshotBody(route.RoutingInputs.PolicyConfigSHA256)
	if !ok {
		t.Fatalf("overlay snapshot body missing for sha %s", route.RoutingInputs.PolicyConfigSHA256)
	}
	pricingBody := testPricingJSON()
	pricingSum := sha256.Sum256([]byte(pricingBody))
	pricingSHA := hex.EncodeToString(pricingSum[:])
	ev, err := events.NewEvent(events.Event{
		EventSchemaVersion: events.EventSchemaVersion,
		EventID:            "01930000-0000-7000-8000-000000000099",
		TenantID:           "tenant-a",
		Timestamp:          time.Now().UTC(),
		EventType:          events.EventTypeRoutingDecision,
		RequestedModel:     route.RoutingInputs.RequestedModel,
		SelectedProvider:   route.Provider,
		SelectedModel:      route.Model,
		WorkflowID:         route.WorkflowID,
		TaskID:             route.TaskID,
		AgentID:            route.AgentID,
		ExecutionID:        route.ExecutionID,
		RoutingDecision: events.RoutingDecisionSummary{
			Strategy: route.Strategy, Reason: route.Reason, FallbackChain: append([]string(nil), route.FallbackChain...),
		},
		Versions: events.Versions{PolicyVersion: route.PolicyVersion, PricingVersion: "pricing-v1", FeatureSchemaVersion: 1},
		RoutingInputs: &events.RoutingInputs{
			RequestedModel:       route.RoutingInputs.RequestedModel,
			Features:             events.Features{FeatureSchemaVersion: 1, PromptTokensLowerBound: uint32(route.RoutingInputs.Features.PromptTokensLowerBound), PromptTokensUpperBound: uint32(route.RoutingInputs.Features.PromptTokensUpperBound), CompletionTokensLowerBound: uint32(route.RoutingInputs.Features.CompletionTokensLowerBound), CompletionTokensUpperBound: uint32(route.RoutingInputs.Features.CompletionTokensUpperBound), MessageCount: uint32(route.RoutingInputs.Features.MessageCount), LengthBucket: route.RoutingInputs.Features.LengthBucket, TenantTags: append([]string(nil), route.RoutingInputs.Features.TenantTags...)},
			PolicyVersion:        route.RoutingInputs.PolicyVersion,
			PricingVersion:       "pricing-v1",
			FeatureSchemaVersion: 1,
			RouterConfigVersion:  route.RoutingInputs.RouterConfigVersion,
			PolicyConfigSHA256:   route.RoutingInputs.PolicyConfigSHA256,
			PricingConfigSHA256:  pricingSHA,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range route.RoutingInputs.Candidates {
		ev.RoutingInputs.Candidates = append(ev.RoutingInputs.Candidates, events.RoutingCandidate{
			Provider: c.Provider, Model: c.Model, EstCostMicros: c.EstCostMicros, BreakerState: c.BreakerState,
		})
	}
	store := &memoryReplayStore{events: []events.Event{ev}, snapshots: map[string]string{
		route.RoutingInputs.PolicyConfigSHA256: string(policyBody),
		pricingSHA:                             pricingBody,
	}, kinds: map[string]string{
		route.RoutingInputs.PolicyConfigSHA256: "policy",
		pricingSHA:                             "pricing",
	}}
	report, err := integrity.ReplayDecisions(context.Background(), store, integrity.ReplayOptions{Tenant: "tenant-a"})
	if err != nil {
		t.Fatal(err)
	}
	if report.Matched != 1 || report.Mismatched != 0 || report.Unreplayable != 0 {
		t.Fatalf("overlay replay report=%+v first_mismatch=%s first_unreplayable=%s", report, report.FirstMismatch, report.FirstUnreplay)
	}
}
