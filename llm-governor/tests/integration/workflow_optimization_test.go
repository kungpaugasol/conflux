package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

type recommendationPayload struct {
	RecommendationID          string         `json:"recommendation_id"`
	OriginalStrategy          string         `json:"original_strategy"`
	ProposedStrategy          string         `json:"proposed_strategy"`
	ExpectedCostDeltaMicroUSD int64          `json:"expected_cost_delta_micro_usd"`
	ExpectedCostInterval      map[string]any `json:"expected_cost_delta_interval"`
	ExpectedLatencyDeltaMS    int64          `json:"expected_latency_delta_ms"`
	ExpectedLatencyInterval   map[string]any `json:"expected_latency_delta_interval"`
	QualityRisk               string         `json:"quality_risk"`
	QualityImpactNote         string         `json:"quality_impact_note"`
	Confidence                float64        `json:"confidence"`
	ConfidenceKind            string         `json:"confidence_kind"`
	Explanation               string         `json:"explanation"`
	Evidence                  []string       `json:"evidence"`
	ApprovalLevel             string         `json:"approval_level"`
	ExecutionMode             string         `json:"execution_mode"`
	AnalyzerVersion           string         `json:"analyzer_version"`
	RuleSetVersion            string         `json:"rule_set_version"`
	InputGraphHash            string         `json:"input_graph_hash"`
	Type                      string         `json:"type"`
	Directive                 string         `json:"directive"`
	AffectedExecutions        int64          `json:"affected_executions"`
	Holdout                   bool           `json:"holdout"`
	Status                    string         `json:"status"`
	PolicyVersion             string         `json:"policy_version"`
}

func duplicateEvents(suffix, hashChar string) string {
	hash := strings.Repeat(hashChar, 64)
	return `{"events":[
		{"event_id":"opt-` + suffix + `-1","event_type":"execution.start","execution_id":"exec-` + suffix + `-1","task_id":"task-dupe","agent_id":"agent-dupe","model":"fast","provider":"local","status":"running","timestamp":"2026-03-04T05:06:08Z","started_at":"2026-03-04T05:06:08Z","message_hashes":[{"hash":"` + hash + `","tokens":300}]},
		{"event_id":"opt-` + suffix + `-2","event_type":"execution.start","execution_id":"exec-` + suffix + `-2","task_id":"task-dupe","agent_id":"agent-dupe","model":"fast","provider":"local","status":"running","timestamp":"2026-03-04T05:06:09Z","started_at":"2026-03-04T05:06:09Z","message_hashes":[{"hash":"` + hash + `","tokens":300}]},
		{"event_id":"opt-` + suffix + `-3","event_type":"execution.end","execution_id":"exec-` + suffix + `-1","task_id":"task-dupe","agent_id":"agent-dupe","status":"completed","model":"fast","provider":"local","input_tokens":100,"output_tokens":50,"cost_micro_usd":200,"latency_ms":20,"input_hash":"` + hash + `","output_hash":"` + strings.Repeat("e", 64) + `","timestamp":"2026-03-04T05:06:10Z","started_at":"2026-03-04T05:06:08Z","ended_at":"2026-03-04T05:06:10Z"},
		{"event_id":"opt-` + suffix + `-4","event_type":"execution.end","execution_id":"exec-` + suffix + `-2","task_id":"task-dupe","agent_id":"agent-dupe","status":"completed","model":"fast","provider":"local","input_tokens":100,"output_tokens":50,"cost_micro_usd":200,"latency_ms":25,"input_hash":"` + hash + `","output_hash":"` + strings.Repeat("f", 64) + `","timestamp":"2026-03-04T05:06:11Z","started_at":"2026-03-04T05:06:09Z","ended_at":"2026-03-04T05:06:11Z"}
	]}`
}

func analyzeDuplicateWorkflow(t testing.TB, base, workflowID, suffix, hashChar string) []recommendationPayload {
	t.Helper()
	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows", keyIngestA, fmt.Sprintf(`{"workflow_id":%q}`, workflowID), nil); status != http.StatusOK {
		t.Fatalf("create %s status=%d body=%s", workflowID, status, raw)
	}
	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/"+workflowID+"/events", keyIngestA, duplicateEvents(suffix, hashChar), nil); status != http.StatusOK {
		t.Fatalf("ingest %s status=%d body=%s", workflowID, status, raw)
	}
	status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/"+workflowID+"/analyze", keyIngestA, "", nil)
	if status != http.StatusOK {
		t.Fatalf("analyze %s status=%d body=%s", workflowID, status, raw)
	}
	var analysis struct {
		Recommendations []recommendationPayload `json:"recommendations"`
	}
	if err := json.Unmarshal(raw, &analysis); err != nil {
		t.Fatal(err)
	}
	if len(analysis.Recommendations) == 0 {
		t.Fatalf("no recommendations for %s: %s", workflowID, raw)
	}
	return analysis.Recommendations
}

func findDuplicateRecommendation(t testing.TB, recs []recommendationPayload) recommendationPayload {
	t.Helper()
	for _, rec := range recs {
		if rec.Type == "duplicate_suppression" ||
			strings.Contains(strings.ToLower(rec.ProposedStrategy), "deduplicate_and_reuse_canonical_result") {
			return rec
		}
	}
	t.Fatalf("no duplicate suppression recommendation in %+v", recs)
	return recommendationPayload{}
}

func assertRecommendationComplete(t testing.TB, rec recommendationPayload) {
	t.Helper()
	if rec.RecommendationID == "" || rec.OriginalStrategy == "" || rec.ProposedStrategy == "" ||
		rec.ExpectedCostDeltaMicroUSD >= 0 || len(rec.ExpectedCostInterval) != 2 ||
		rec.ExpectedLatencyDeltaMS >= 0 || len(rec.ExpectedLatencyInterval) != 2 ||
		rec.QualityRisk == "" || rec.QualityImpactNote == "" || rec.Confidence <= 0 || rec.Confidence > 1 ||
		rec.ConfidenceKind == "" || rec.Explanation == "" || len(rec.Evidence) == 0 ||
		rec.ApprovalLevel == "" || rec.ExecutionMode == "" || rec.AnalyzerVersion == "" ||
		rec.RuleSetVersion == "" || rec.InputGraphHash == "" || rec.Type == "" ||
		rec.Directive == "" || rec.AffectedExecutions <= 0 {
		t.Fatalf("recommendation incomplete: %+v", rec)
	}
	if rec.InputGraphHash == "" || !strings.HasPrefix(rec.AnalyzerVersion, "workflow-intelligence-") {
		t.Fatalf("recommendation versions missing: %+v", rec)
	}
}

func TestWorkflowOptimization(t *testing.T) {
	root := repoRoot(t)
	provider := startScriptedProvider(t)
	wfi := startWFI(t, root)
	gw := startGateway(t, root, provider, wfi, gatewayOptions{
		withWFI:            true,
		optimizationPolicy: `{"allowed_types":["duplicate_suppression"],"max_quality_risk":"high","holdout_fraction":0.5,"auto_apply":false}`,
	})
	base := gw.baseURL

	normalID := findWorkflowID("wf-opt-normal", false, 5000)
	holdoutID := findWorkflowID("wf-opt-holdout", true, 5000)
	normalRecs := analyzeDuplicateWorkflow(t, base, normalID, "norm", "d")
	normalRec := findDuplicateRecommendation(t, normalRecs)
	assertRecommendationComplete(t, normalRec)
	holdoutRecs := analyzeDuplicateWorkflow(t, base, holdoutID, "hold", "c")
	holdoutRec := findDuplicateRecommendation(t, holdoutRecs)
	assertRecommendationComplete(t, holdoutRec)

	for _, rec := range holdoutRecs {
		if rec.RecommendationID == holdoutRec.RecommendationID {
			continue
		}
		if rec.Type != "duplicate_suppression" {
			status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/recommendations/"+rec.RecommendationID+"/approve", keyApproveA, `{"reason":"policy check"}`, nil)
			if status != http.StatusUnprocessableEntity || !strings.Contains(string(raw), "policy_refused") {
				t.Fatalf("policy did not refuse disallowed recommendation type: status=%d body=%s", status, raw)
			}
			break
		}
	}

	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/recommendations/"+normalRec.RecommendationID+"/approve", keyApproveA, `{"reason":"approved benefit"}`, nil); status != http.StatusOK {
		t.Fatalf("approve normal rec status=%d body=%s", status, raw)
	}
	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/recommendations/"+holdoutRec.RecommendationID+"/approve", keyApproveA, `{"reason":"approved holdout"}`, nil); status != http.StatusOK {
		t.Fatalf("approve holdout rec status=%d body=%s", status, raw)
	}
	normalRecResp := recommendationPayload{}
	status, normalRaw := httpRequest(t, http.MethodGet, base+"/api/v1/recommendations/"+normalRec.RecommendationID, keyReadA, "", nil)
	if status != http.StatusOK || json.Unmarshal(normalRaw, &normalRecResp) != nil ||
		normalRecResp.Status != "applied" || normalRecResp.Holdout || normalRecResp.PolicyVersion == "" {
		t.Fatalf("normal recommendation applied state unexpected status=%d body=%s", status, normalRaw)
	}
	holdoutRecResp := recommendationPayload{}
	status, holdoutRaw := httpRequest(t, http.MethodGet, base+"/api/v1/recommendations/"+holdoutRec.RecommendationID, keyReadA, "", nil)
	if status != http.StatusOK || json.Unmarshal(holdoutRaw, &holdoutRecResp) != nil ||
		holdoutRecResp.Status != "applied" || !holdoutRecResp.Holdout || holdoutRecResp.PolicyVersion == "" {
		t.Fatalf("holdout recommendation applied state unexpected status=%d body=%s", status, holdoutRaw)
	}

	body := `{"model":"fast","messages":[{"role":"user","content":"Compute 10 - 7. Answer only the integer."}],"max_tokens":16}`
	normalHeaders := func(executionID string) map[string]string {
		return map[string]string{
			"X-Workflow-ID":  normalID,
			"X-Task-ID":      "task-dedupe",
			"X-Agent-ID":     "agent-dedupe",
			"X-Execution-ID": executionID,
		}
	}
	holdoutHeaders := func(executionID string) map[string]string {
		return map[string]string{
			"X-Workflow-ID":  holdoutID,
			"X-Task-ID":      "task-dedupe",
			"X-Agent-ID":     "agent-dedupe",
			"X-Execution-ID": executionID,
		}
	}
	before := provider.calls.Load()
	if status, raw := chat(t, base, keyIngestA, body, normalHeaders("exec-norm-1")); status != http.StatusOK {
		t.Fatalf("normal first dedupe call status=%d body=%s", status, raw)
	}
	if status, raw := chat(t, base, keyIngestA, body, normalHeaders("exec-norm-2")); status != http.StatusOK {
		t.Fatalf("normal second dedupe call status=%d body=%s", status, raw)
	}
	afterNormal := provider.calls.Load()
	if afterNormal-before != 1 {
		t.Fatalf("duplicate suppression overlay provider calls=%d want=1", afterNormal-before)
	}
	if status, raw := chat(t, base, keyIngestA, body, holdoutHeaders("exec-hold-1")); status != http.StatusOK {
		t.Fatalf("holdout first call status=%d body=%s", status, raw)
	}
	if status, raw := chat(t, base, keyIngestA, body, holdoutHeaders("exec-hold-2")); status != http.StatusOK {
		t.Fatalf("holdout second call status=%d body=%s", status, raw)
	}
	if delta := provider.calls.Load() - afterNormal; delta != 2 {
		t.Fatalf("holdout workflow overlay was not withheld: provider calls=%d want=2", delta)
	}

	evalBody := fmt.Sprintf(`{"recommendation_id":%q,"strategy":"consolidated","measured":{"tokens_baseline":100,"tokens_optimized":50,"tokens_delta":-50,"cost_baseline_micro_usd":200,"cost_optimized_micro_usd":100,"cost_delta_micro_usd":-100,"cost_delta_ci_low_micro_usd":-120,"cost_delta_ci_high_micro_usd":-80,"latency_baseline_ms":40.0,"latency_optimized_ms":20.0,"latency_delta_ms":-20.0,"quality_baseline_rate":1.0,"quality_optimized_rate":1.0,"quality_delta":0.0,"non_inferiority_pass":true},"regression":false,"evidence_links":["file:benchmarks/workflow/results/paired-benefit.json"]}`, normalRec.RecommendationID)
	status, evalRaw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/"+normalID+"/evaluation", keyIngestA, evalBody, nil)
	if status != http.StatusOK {
		t.Fatalf("record evaluation status=%d body=%s", status, evalRaw)
	}
	status, evalList := httpRequest(t, http.MethodGet, base+"/api/v1/recommendations/"+normalRec.RecommendationID+"/evaluation", keyReadA, "", nil)
	if status != http.StatusOK || !strings.Contains(string(evalList), `"cost_delta_micro_usd":-100`) ||
		!strings.Contains(string(evalList), `"evidence_links":["file:benchmarks/workflow/results/paired-benefit.json"]`) {
		t.Fatalf("evaluation read status=%d body=%s", status, evalList)
	}

	beforeRollback := provider.calls.Load()
	rollbackStatus, rollbackRaw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/"+normalID+"/rollback", keyApproveA, `{"reason":"regression detected: quality_non_inferiority_failed"}`, nil)
	if rollbackStatus != http.StatusOK {
		t.Fatalf("rollback status=%d body=%s", rollbackStatus, rollbackRaw)
	}
	var rollbackPayload struct {
		RolledBack []struct {
			RecommendationID string `json:"recommendation_id"`
			Status           string `json:"status"`
			Decisions        []struct {
				Decision string `json:"decision"`
				Actor    string `json:"actor"`
				Reason   string `json:"reason"`
			} `json:"decisions"`
		} `json:"rolled_back"`
	}
	if err := json.Unmarshal(rollbackRaw, &rollbackPayload); err != nil {
		t.Fatal(err)
	}
	if len(rollbackPayload.RolledBack) != 1 ||
		rollbackPayload.RolledBack[0].RecommendationID != normalRec.RecommendationID ||
		rollbackPayload.RolledBack[0].Status != "rolled_back" {
		t.Fatalf("unexpected rollback payload: %s", rollbackRaw)
	}
	audited := false
	for _, decision := range rollbackPayload.RolledBack[0].Decisions {
		if decision.Decision == "rolled_back" && decision.Actor == "regression:session-e" && strings.Contains(decision.Reason, "regression") {
			audited = true
		}
	}
	if !audited {
		t.Fatalf("rollback audit decision missing: %s", rollbackRaw)
	}
	status, recAfter := httpRequest(t, http.MethodGet, base+"/api/v1/recommendations/"+normalRec.RecommendationID, keyReadA, "", nil)
	if status != http.StatusOK || !strings.Contains(string(recAfter), `"status":"rolled_back"`) {
		t.Fatalf("recommendation after rollback status=%d body=%s", status, recAfter)
	}
	bodyAfter := `{"model":"fast","messages":[{"role":"user","content":"Compute 24 + 17. Answer only the integer."}],"max_tokens":16}`
	if status, raw := chat(t, base, keyIngestA, bodyAfter, normalHeaders("exec-norm-after-rollback")); status != http.StatusOK {
		t.Fatalf("chat after rollback status=%d body=%s", status, raw)
	}
	if provider.calls.Load() != beforeRollback+1 {
		t.Fatalf("rolled back overlay still suppressing calls: before=%d after=%d", beforeRollback, provider.calls.Load())
	}
}
