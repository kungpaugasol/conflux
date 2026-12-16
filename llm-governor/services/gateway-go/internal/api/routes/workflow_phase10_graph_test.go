package routes

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
	workflowtelemetry "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/telemetry"
)

func graphBatchJSON() string {
	return `{"events":[
		{"event_id":"g1","event_type":"execution.start","execution_id":"e1","task_id":"task-1","agent_id":"agent-1","status":"running","timestamp":"2026-03-04T05:06:08Z","started_at":"2026-03-04T05:06:08Z"},
		{"event_id":"g2","event_type":"execution.end","execution_id":"e1","task_id":"task-1","agent_id":"agent-1","status":"completed","cost_micro_usd":100,"input_tokens":10,"output_tokens":5,"latency_ms":10,"timestamp":"2026-03-04T05:06:18Z","ended_at":"2026-03-04T05:06:18Z"},
		{"event_id":"g3","event_type":"execution.start","execution_id":"e2","parent_execution_id":"e1","depends_on":["e1"],"task_id":"task-2","agent_id":"agent-2","status":"running","timestamp":"2026-03-04T05:06:18Z","started_at":"2026-03-04T05:06:18Z"},
		{"event_id":"g4","event_type":"execution.end","execution_id":"e2","task_id":"task-2","agent_id":"agent-2","status":"completed","cost_micro_usd":200,"input_tokens":20,"output_tokens":10,"latency_ms":20,"timestamp":"2026-03-04T05:06:38Z","ended_at":"2026-03-04T05:06:38Z"},
		{"event_id":"g5","event_type":"execution.start","execution_id":"e3","parent_execution_id":"e1","task_id":"task-3","agent_id":"agent-3","status":"running","timestamp":"2026-03-04T05:06:18Z","started_at":"2026-03-04T05:06:18Z"},
		{"event_id":"g6","event_type":"execution.end","execution_id":"e3","task_id":"task-3","agent_id":"agent-3","status":"failed","cost_micro_usd":50,"latency_ms":5,"timestamp":"2026-03-04T05:06:23Z","ended_at":"2026-03-04T05:06:23Z"},
		{"event_id":"g7","event_type":"execution.start","execution_id":"e4","retry_of":"e2","task_id":"task-retry","agent_id":"agent-2","status":"running","timestamp":"2026-03-04T05:06:38Z","started_at":"2026-03-04T05:06:38Z"},
		{"event_id":"g8","event_type":"execution.end","execution_id":"e4","task_id":"task-retry","agent_id":"agent-2","status":"completed","cost_micro_usd":30,"latency_ms":10,"timestamp":"2026-03-04T05:06:48Z","ended_at":"2026-03-04T05:06:48Z"},
		{"event_id":"g9","event_type":"execution.start","execution_id":"e5","task_id":"task-4","agent_id":"agent-4","status":"running","timestamp":"2026-03-04T05:06:10Z","started_at":"2026-03-04T05:06:10Z"},
		{"event_id":"g10","event_type":"execution.end","execution_id":"e5","task_id":"task-4","agent_id":"agent-4","status":"completed","cost_micro_usd":0,"saved_cost_micro_usd":75,"cache_hit":true,"latency_ms":1,"timestamp":"2026-03-04T05:06:11Z","ended_at":"2026-03-04T05:06:11Z"}
	]}`
}

func TestWorkflowGraphAPIJSONMermaidIsolationAndFormats(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{err: workflow.ErrAnalyzerUnavailable}, true)
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-graph/events", wfKeyA, graphBatchJSON(), nil); rec.Code != http.StatusOK {
		t.Fatalf("ingest status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-graph/graph", wfKeyA, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("graph status=%d body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("content-type=%q", ct)
	}
	var body struct {
		Workflow       workflow.Workflow                  `json:"workflow"`
		Nodes          []workflow.Node                    `json:"nodes"`
		Edges          []workflow.Edge                    `json:"edges"`
		CriticalPath   []string                           `json:"critical_path"`
		GraphInvalid   bool                               `json:"graph_invalid"`
		InputGraphHash string                             `json:"input_graph_hash"`
		Attribution    workflowtelemetry.Attribution      `json:"attribution"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v body=%s", err, rec.Body.String())
	}
	if len(body.Nodes) != 5 || len(body.Edges) == 0 || len(body.CriticalPath) == 0 || body.InputGraphHash == "" {
		t.Fatalf("graph response incomplete: %s", rec.Body.String())
	}
	if body.Attribution.Workflow.CostMicroUSD != 380 || body.Attribution.Workflow.SavedCostMicroUSD != 75 {
		t.Fatalf("attribution=%+v", body.Attribution.Workflow)
	}
	flagged := 0
	foundE2 := false
	for _, node := range body.Nodes {
		if node.CriticalPath {
			flagged++
		}
		if node.ExecutionID == "e2" {
			foundE2 = node.CostMicroUSD == 200 && node.InputTokens == 20 &&
				node.OutputTokens == 10 && node.LatencyMS == 20 && node.Metrics.CostMicroUSD == 200
		}
	}
	if !foundE2 || flagged == 0 {
		t.Fatalf("node metrics/critical flags missing: %+v", body.Nodes)
	}
	declared := false
	inferred := false
	for _, edge := range body.Edges {
		if edge.Origin == workflow.OriginDeclared && !edge.Inferred {
			declared = true
		}
		if edge.Origin == workflow.OriginInferred && edge.Inferred {
			inferred = true
		}
	}
	if !declared || !inferred {
		t.Fatalf("edge origins/flag missing: %+v", body.Edges)
	}
	// Mermaid visualization.
	mermaid := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-graph/graph?format=mermaid", wfKeyReadOnly, "", nil)
	if mermaid.Code != http.StatusOK || !strings.Contains(mermaid.Body.String(), "flowchart TD") ||
		!strings.Contains(mermaid.Body.String(), "e1") || !strings.Contains(mermaid.Body.String(), "inferred") {
		t.Fatalf("mermaid status=%d body=%s", mermaid.Code, mermaid.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-graph/graph?format=dot", wfKeyA, "", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad format status=%d", rec.Code)
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-graph/graph", wfKeyB, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant graph status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-graph/graph", "", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated graph status=%d", rec.Code)
	}
}

func TestWorkflowGraphCycleMarksInvalidWithoutBreakingIngestion(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	cycle := `{"events":[
		{"event_id":"c1","event_type":"execution.start","execution_id":"a","depends_on":["b"],"timestamp":"2026-03-04T05:06:08Z"},
		{"event_id":"c2","event_type":"execution.end","execution_id":"a","status":"completed","timestamp":"2026-03-04T05:06:09Z"},
		{"event_id":"c3","event_type":"execution.start","execution_id":"b","depends_on":["a"],"timestamp":"2026-03-04T05:06:10Z"}
	]}`
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-cycle/events", wfKeyA, cycle, nil); rec.Code != http.StatusOK {
		t.Fatalf("cycle ingestion must not fail: %d %s", rec.Code, rec.Body.String())
	}
	rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-cycle/graph", wfKeyA, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("cycle graph status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		GraphInvalid bool              `json:"graph_invalid"`
		GraphError   string            `json:"graph_error"`
		Workflow     workflow.Workflow `json:"workflow"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.GraphInvalid || body.GraphError == "" || !body.Workflow.GraphInvalid {
		t.Fatalf("cycle not marked invalid: %s", rec.Body.String())
	}
	// State and executions remain readable.
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-cycle/executions", wfKeyA, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("executions status=%d", rec.Code)
	}
}

func TestWorkflowPipelineCostConservationWithUsageRecords(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	body := `{"model":"fast","messages":[{"role":"user","content":"conservation test"}],"max_tokens":16}`
	headers := map[string]string{
		metadata.HeaderWorkflowID:  "wf-conserve",
		metadata.HeaderTaskID:      "task-conserve",
		metadata.HeaderAgentID:     "agent-conserve",
		metadata.HeaderExecutionID: "exec-conserve",
	}
	if rec := chatRequest(t, h.handler, body, wfKeyA, headers); rec.Code != http.StatusOK {
		t.Fatalf("chat status=%d body=%s", rec.Code, rec.Body.String())
	}
	g, err := h.service.Graph(context.Background(), "tenant-a", "wf-conserve")
	if err != nil {
		t.Fatal(err)
	}
	raw := strings.Split(strings.TrimSpace(h.wfSink.String()), "\n")
	usage := make([]workflowtelemetry.UsageRecord, 0, len(raw))
	for _, line := range raw {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var d pipeline.PolicyDecision
		if err := json.Unmarshal([]byte(line), &d); err != nil {
			t.Fatal(err)
		}
		if d.Stage == "settle" {
			usage = append(usage, workflowtelemetry.UsageRecord{
				RequestID:         d.RequestID,
				TenantID:          d.TenantID,
				WorkflowID:        d.WorkflowID,
				CostMicroUSD:      d.ActualCostMicros,
				SavedCostMicroUSD: d.SavedCostEstimateMicros,
			})
		}
	}
	if len(usage) == 0 {
		t.Fatal("no usage records captured")
	}
	if err := workflowtelemetry.CheckConservation(g, usage); err != nil {
		t.Fatalf("conservation: %v", err)
	}
	attr := workflowtelemetry.AttributeCost(g)
	if attr.Workflow.CostMicroUSD != usage[0].CostMicroUSD {
		t.Fatalf("workflow cost=%d usage=%d", attr.Workflow.CostMicroUSD, usage[0].CostMicroUSD)
	}
	_ = fmt.Sprintf("%s", raw)
}
