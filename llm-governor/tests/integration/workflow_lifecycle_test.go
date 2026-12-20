package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

type graphPayload struct {
	Workflow struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
	} `json:"workflow"`
	Executions []struct {
		ExecutionID string `json:"execution_id"`
		AgentID     string `json:"agent_id"`
		TaskID      string `json:"task_id"`
		Cost        int64  `json:"cost_micro_usd"`
		InputHash   string `json:"input_hash"`
		OutputHash  string `json:"output_hash"`
		CacheHit    bool   `json:"cache_hit"`
		SavedCost   int64  `json:"saved_cost_micro_usd"`
	} `json:"executions"`
	InputGraphHash string `json:"input_graph_hash"`
}

func decodeGraph(t testing.TB, raw []byte) graphPayload {
	t.Helper()
	var graph graphPayload
	if err := json.Unmarshal(raw, &graph); err != nil {
		t.Fatalf("invalid graph JSON: %v: %s", err, raw)
	}
	return graph
}

func TestWorkflowLifecycle(t *testing.T) {
	root := repoRoot(t)
	provider := startScriptedProvider(t)
	wfi := startWFI(t, root)
	gw := startGateway(t, root, provider, wfi, gatewayOptions{withWFI: true})
	base := gw.baseURL

	basicBody := `{"model":"fast","messages":[{"role":"user","content":"Compute 10 - 7. Answer only the integer."}],"max_tokens":16}`
	firstStatus, firstBody := chat(t, base, keyIngestA, basicBody, nil)
	secondStatus, secondBody := chat(t, base, keyIngestA, basicBody, nil)
	if firstStatus != http.StatusOK || secondStatus != http.StatusOK {
		t.Fatalf("header-absent chat statuses=%d,%d", firstStatus, secondStatus)
	}
	if !bytes.Equal(firstBody, secondBody) {
		t.Fatalf("header-absent responses differ:\n%s\n%s", firstBody, secondBody)
	}
	status, listRaw := httpRequest(t, http.MethodGet, base+"/api/v1/workflows", keyReadA, "", nil)
	if status != http.StatusOK {
		t.Fatalf("list workflows status=%d body=%s", status, listRaw)
	}
	var listPayload struct {
		Workflows []json.RawMessage `json:"workflows"`
	}
	if err := json.Unmarshal(listRaw, &listPayload); err != nil {
		t.Fatal(err)
	}
	if len(listPayload.Workflows) != 0 {
		t.Fatalf("header-absent requests created workflow state: %s", listRaw)
	}

	callsBeforeRejects := provider.calls.Load()
	workflowHeaders := map[string]string{
		"X-Workflow-ID":  "wf-authz",
		"X-Task-ID":      "task-authz",
		"X-Agent-ID":     "agent-authz",
		"X-Execution-ID": "exec-authz",
	}
	if status, raw := chat(t, base, "", basicBody, workflowHeaders); status != http.StatusUnauthorized {
		t.Fatalf("missing auth with workflow headers status=%d body=%s", status, raw)
	}
	disallowedBody := `{"model":"big","messages":[{"role":"user","content":"Compute 10 - 7. Answer only the integer."}],"max_tokens":16}`
	disallowedWithHeaders, withRaw := chat(t, base, keyIngestA, disallowedBody, workflowHeaders)
	disallowedWithoutHeaders, withoutRaw := chat(t, base, keyIngestA, disallowedBody, nil)
	if disallowedWithHeaders != http.StatusForbidden || disallowedWithoutHeaders != disallowedWithHeaders {
		t.Fatalf("workflow headers relaxed authz: with=%d (%s) without=%d (%s)", disallowedWithHeaders, withRaw, disallowedWithoutHeaders, withoutRaw)
	}
	budgetHeaders := map[string]string{
		"X-Workflow-ID":       "wf-budget",
		"X-Task-ID":           "task-budget",
		"X-Agent-ID":          "agent-budget",
		"X-Execution-ID":      "exec-budget",
		"X-Governor-Max-Cost": "1",
	}
	budgetWithHeaders, budgetWithRaw := chat(t, base, keyIngestA, basicBody, budgetHeaders)
	budgetWithoutHeaders, budgetWithoutRaw := chat(t, base, keyIngestA, basicBody, map[string]string{"X-Governor-Max-Cost": "1"})
	if budgetWithHeaders == http.StatusOK || budgetWithHeaders != budgetWithoutHeaders {
		t.Fatalf("workflow headers changed budget enforcement: with=%d (%s) without=%d (%s)", budgetWithHeaders, budgetWithRaw, budgetWithoutHeaders, budgetWithoutRaw)
	}
	if provider.calls.Load() != callsBeforeRejects {
		t.Fatalf("rejected requests reached provider: before=%d after=%d", callsBeforeRejects, provider.calls.Load())
	}

	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows", keyIngestA, `{"workflow_id":"wf-life"}`, nil); status != http.StatusOK {
		t.Fatalf("create workflow status=%d body=%s", status, raw)
	}
	now := "2026-03-04T05:06:08Z"
	hashA := strings.Repeat("a", 64)
	batch := `{"events":[
		{"event_id":"life-1","event_type":"execution.start","execution_id":"exec-1","task_id":"task-1","agent_id":"agent-dup","model":"fast","provider":"local","status":"running","timestamp":"` + now + `","started_at":"` + now + `","message_hashes":[{"hash":"` + hashA + `","tokens":300}]},
		{"event_id":"life-2","event_type":"execution.start","execution_id":"exec-2","task_id":"task-1","agent_id":"agent-dup","model":"fast","provider":"local","status":"running","timestamp":"2026-03-04T05:06:09Z","started_at":"2026-03-04T05:06:09Z","message_hashes":[{"hash":"` + hashA + `","tokens":300}]},
		{"event_id":"life-3","event_type":"execution.end","execution_id":"exec-1","task_id":"task-1","agent_id":"agent-dup","status":"completed","model":"fast","provider":"local","input_tokens":100,"output_tokens":50,"cost_micro_usd":100,"latency_ms":20,"input_hash":"` + hashA + `","output_hash":"` + strings.Repeat("b", 64) + `","timestamp":"2026-03-04T05:06:10Z","started_at":"` + now + `","ended_at":"2026-03-04T05:06:10Z"},
		{"event_id":"life-4","event_type":"execution.end","execution_id":"exec-2","task_id":"task-1","agent_id":"agent-dup","status":"completed","model":"fast","provider":"local","input_tokens":100,"output_tokens":50,"cost_micro_usd":150,"latency_ms":30,"input_hash":"` + hashA + `","output_hash":"` + strings.Repeat("c", 64) + `","timestamp":"2026-03-04T05:06:11Z","started_at":"2026-03-04T05:06:09Z","ended_at":"2026-03-04T05:06:11Z"}
	]}`
	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/wf-life/events", keyIngestA, batch, nil); status != http.StatusOK {
		t.Fatalf("ingest events status=%d body=%s", status, raw)
	}
	status, wfRaw := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life", keyReadA, "", nil)
	if status != http.StatusOK || !strings.Contains(string(wfRaw), `"workflow_id":"wf-life"`) {
		t.Fatalf("get workflow status=%d body=%s", status, wfRaw)
	}
	status, graphRaw := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life/graph", keyReadA, "", nil)
	if status != http.StatusOK {
		t.Fatalf("get graph status=%d body=%s", status, graphRaw)
	}
	graph := decodeGraph(t, graphRaw)
	if len(graph.Executions) != 2 || graph.InputGraphHash == "" || graph.Workflow.Status == "" {
		t.Fatalf("reconstructed graph unexpected: %+v", graph)
	}
	var initialCost int64
	for _, exec := range graph.Executions {
		initialCost += exec.Cost
	}
	if initialCost != 250 {
		t.Fatalf("graph cost attribution=%d want=250", initialCost)
	}
	for _, path := range []string{"/api/v1/workflows/wf-life", "/api/v1/workflows/wf-life/graph", "/api/v1/workflows/wf-life/executions"} {
		if status, raw := httpRequest(t, http.MethodGet, base+path, keyReadB, "", nil); status != http.StatusNotFound {
			t.Fatalf("cross-tenant GET %s status=%d body=%s", path, status, raw)
		}
	}
	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/wf-life/events", keyIngestB, batch, nil); status == http.StatusOK {
		t.Fatalf("cross-tenant ingest succeeded: %s", raw)
	}

	sentinel := "SENTINEL-PROMPT-RESPONSE-CONTENT-Z9"
	sentinelBody := `{"model":"fast","messages":[{"role":"user","content":"` + sentinel + ` Compute 10 - 7. Answer only the integer."}],"max_tokens":16}`
	chatHeadersA := map[string]string{
		"X-Workflow-ID":  "wf-life",
		"X-Task-ID":      "task-chat",
		"X-Agent-ID":     "agent-chat",
		"X-Execution-ID": "exec-chat",
	}
	if status, raw := chat(t, base, keyIngestA, sentinelBody, chatHeadersA); status != http.StatusOK {
		t.Fatalf("workflow chat status=%d body=%s", status, raw)
	}
	chatHeadersB := map[string]string{
		"X-Workflow-ID":  "wf-life-tenant-b",
		"X-Task-ID":      "task-chat",
		"X-Agent-ID":     "agent-chat",
		"X-Execution-ID": "exec-chat",
	}
	if status, raw := chat(t, base, keyIngestB, sentinelBody, chatHeadersB); status != http.StatusOK {
		t.Fatalf("tenant-b workflow chat status=%d body=%s", status, raw)
	}
	status, graphA := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life/graph", keyReadA, "", nil)
	statusB, graphB := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life-tenant-b/graph", keyReadB, "", nil)
	if status != http.StatusOK || statusB != http.StatusOK {
		t.Fatalf("workflow graphs after chat statuses=%d,%d", status, statusB)
	}
	decodedA := decodeGraph(t, graphA)
	decodedB := decodeGraph(t, graphB)
	var hashTenantA, hashTenantB string
	for _, exec := range decodedA.Executions {
		if exec.ExecutionID == "exec-chat" {
			hashTenantA = exec.InputHash
		}
	}
	for _, exec := range decodedB.Executions {
		if exec.ExecutionID == "exec-chat" {
			hashTenantB = exec.InputHash
		}
	}
	bare := sha256.Sum256([]byte(sentinel))
	bareHex := hex.EncodeToString(bare[:])
	if len(hashTenantA) != 64 || len(hashTenantB) != 64 || hashTenantA == hashTenantB || hashTenantA == bareHex {
		t.Fatalf("hashes not per-tenant HMAC: a=%q b=%q bare=%q", hashTenantA, hashTenantB, bareHex)
	}

	status, analyzeRaw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/wf-life/analyze", keyIngestA, "", nil)
	if status != http.StatusOK {
		t.Fatalf("analyze status=%d body=%s", status, analyzeRaw)
	}
	var analysis struct {
		AnalyzerVersion string `json:"analyzer_version"`
		Findings        []any  `json:"findings"`
		Recommendations []struct {
			RecommendationID string `json:"recommendation_id"`
		} `json:"recommendations"`
	}
	if err := json.Unmarshal(analyzeRaw, &analysis); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(analysis.AnalyzerVersion, "workflow-intelligence-") || len(analysis.Findings) == 0 || len(analysis.Recommendations) == 0 {
		t.Fatalf("analysis did not detect injected inefficiencies: %s", analyzeRaw)
	}
	recommendationID := analysis.Recommendations[0].RecommendationID
	scanParts := []string{string(graphA), string(wfRaw), string(analyzeRaw)}
	for _, path := range []string{"/api/v1/workflows/wf-life/executions", "/api/v1/workflows/wf-life/recommendations"} {
		_, raw := httpRequest(t, http.MethodGet, base+path, keyReadA, "", nil)
		scanParts = append(scanParts, string(raw))
	}
	for _, part := range scanParts {
		if strings.Contains(part, sentinel) {
			t.Fatal("prompt content leaked into workflow state or analysis")
		}
	}

	wfi.handle.stop(t)
	status, analyzeDown := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/wf-life/analyze", keyIngestA, "", nil)
	if status != http.StatusServiceUnavailable || !strings.Contains(string(analyzeDown), "analysis_unavailable") {
		t.Fatalf("analyze with python down status=%d body=%s", status, analyzeDown)
	}
	status, evaluateDown := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/wf-life/evaluate", keyIngestA, "", nil)
	if status != http.StatusServiceUnavailable || !strings.Contains(string(evaluateDown), "analyzer_unavailable") {
		t.Fatalf("evaluate with python down status=%d body=%s", status, evaluateDown)
	}
	if status, raw := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life", keyReadA, "", nil); status != http.StatusOK {
		t.Fatalf("state read with python down status=%d body=%s", status, raw)
	}
	if status, raw := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life/graph", keyReadA, "", nil); status != http.StatusOK {
		t.Fatalf("graph read with python down status=%d body=%s", status, raw)
	}
	ingestDown := `{"events":[{"event_id":"life-down","event_type":"execution.end","execution_id":"exec-down","task_id":"task-down","agent_id":"agent-down","status":"completed","model":"fast","provider":"local","input_tokens":10,"output_tokens":5,"cost_micro_usd":7,"latency_ms":3,"timestamp":"2026-03-04T05:06:15Z"}]}`
	if status, raw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/wf-life/events", keyIngestA, ingestDown, nil); status != http.StatusOK {
		t.Fatalf("ingest with python down status=%d body=%s", status, raw)
	}
	chatHeadersDown := map[string]string{
		"X-Workflow-ID":  "wf-life",
		"X-Task-ID":      "task-down-chat",
		"X-Agent-ID":     "agent-down-chat",
		"X-Execution-ID": "exec-down-chat",
	}
	if status, raw := chat(t, base, keyIngestA, basicBody, chatHeadersDown); status != http.StatusOK {
		t.Fatalf("chat with python down status=%d body=%s", status, raw)
	}
	status, graphDown := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life/graph", keyReadA, "", nil)
	if status != http.StatusOK {
		t.Fatalf("graph after python down status=%d body=%s", status, graphDown)
	}
	downGraph := decodeGraph(t, graphDown)
	if len(downGraph.Executions) < 4 {
		t.Fatalf("workflow state not updated while python down: %+v", downGraph)
	}
	var downCost int64
	for _, exec := range downGraph.Executions {
		downCost += exec.Cost
	}
	if downCost <= initialCost {
		t.Fatalf("cost attribution did not continue while python down: before=%d after=%d", initialCost, downCost)
	}

	evalBody := `{"recommendation_id":"` + recommendationID + `","strategy":"consolidated","measured":{"tokens_baseline":1000,"tokens_optimized":700,"tokens_delta":-300,"cost_baseline_micro_usd":500,"cost_optimized_micro_usd":350,"cost_delta_micro_usd":-150,"latency_baseline_ms":50.0,"latency_optimized_ms":30.0,"latency_delta_ms":-20.0,"quality_baseline_rate":1.0,"quality_optimized_rate":1.0,"quality_delta":0.0,"non_inferiority_pass":true},"regression":false,"evidence_links":["file:benchmarks/workflow/results/paired-benefit.json"]}`
	status, evalRaw := httpRequest(t, http.MethodPost, base+"/api/v1/workflows/wf-life/evaluation", keyIngestA, evalBody, nil)
	if status != http.StatusOK {
		t.Fatalf("record evaluation with python down status=%d body=%s", status, evalRaw)
	}
	var evalPayload struct {
		EvaluationID string `json:"evaluation_id"`
		Regression   bool   `json:"regression"`
	}
	if err := json.Unmarshal(evalRaw, &evalPayload); err != nil || evalPayload.EvaluationID == "" || evalPayload.Regression {
		t.Fatalf("unexpected evaluation payload: %s", evalRaw)
	}
	status, workflowEval := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life/evaluation", keyReadA, "", nil)
	if status != http.StatusOK || !strings.Contains(string(workflowEval), evalPayload.EvaluationID) ||
		!strings.Contains(string(workflowEval), `"evidence_links":["file:benchmarks/workflow/results/paired-benefit.json"]`) {
		t.Fatalf("workflow evaluation read status=%d body=%s", status, workflowEval)
	}
	status, recEval := httpRequest(t, http.MethodGet, base+"/api/v1/recommendations/"+recommendationID+"/evaluation", keyReadA, "", nil)
	if status != http.StatusOK || !strings.Contains(string(recEval), evalPayload.EvaluationID) {
		t.Fatalf("recommendation evaluation read status=%d body=%s", status, recEval)
	}
	if status, raw := httpRequest(t, http.MethodGet, base+"/api/v1/workflows/wf-life/evaluation", keyReadB, "", nil); status != http.StatusNotFound {
		t.Fatalf("cross-tenant evaluation status=%d body=%s", status, raw)
	}
}
