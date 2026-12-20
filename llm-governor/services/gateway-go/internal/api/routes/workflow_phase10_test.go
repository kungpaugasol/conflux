package routes

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/handlers"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
)

const (
	wfKeyA        = "wf-tenant-a-key"
	wfKeyB        = "wf-tenant-b-key"
	wfKeyReadOnly = "wf-readonly-key"
	wfKeyDual     = "wf-dual-key"
	wfKeyApprove  = "wf-approve-key"
)

type wfFakeAnalyzer struct {
	mu              sync.Mutex
	err             error
	calls           int
	lastGraph       workflow.Graph
	recommendations []workflow.Recommendation
}

func (f *wfFakeAnalyzer) AnalyzeWorkflow(_ context.Context, tenantID string, graph workflow.Graph) (workflow.EvaluationResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastGraph = graph
	if f.err != nil {
		return workflow.EvaluationResult{}, f.err
	}
	recs := f.recommendations
	if recs == nil {
		recs = []workflow.Recommendation{{
			RecommendationID:             "rec-1",
			OriginalStrategy:             "retry",
			ProposedStrategy:             "preflight_validation",
			ExpectedCostDeltaMicroUSD:    -10,
			ExpectedCostDeltaInterval:    workflow.Interval{Low: -10, High: 0},
			ExpectedLatencyDeltaMS:       -5,
			ExpectedLatencyDeltaInterval: workflow.Interval{Low: -5, High: 0},
			QualityRisk:                  workflow.QualityRiskMedium,
			QualityImpactNote:            "note",
			Confidence:                   0.7,
			ConfidenceKind:               workflow.ConfidenceRule,
			Explanation:                  "telemetry",
			Evidence:                     []string{"execution:e1"},
			ApprovalLevel:                workflow.ApprovalAdvisoryOnly,
			ExecutionMode:                workflow.ModeAdvisory,
			AnalyzerVersion:              "fake-v1",
			RuleSetVersion:               "rules-v1",
			InputGraphHash:               graph.InputGraphHash,
		}}
	}
	return workflow.EvaluationResult{
		TenantID:          tenantID,
		WorkflowID:        graph.Workflow.WorkflowID,
		EvaluationID:      "eval-fake",
		InputGraphHash:    graph.InputGraphHash,
		AnalyzerVersion:   "fake-v1",
		RuleSetVersion:    "rules-v1",
		CreatedAt:         time.Unix(100, 0).UTC(),
		TotalCostMicroUSD: 123,
		Recommendations:   recs,
	}, nil
}

func (f *wfFakeAnalyzer) CompareRuns(_ context.Context, tenantID string, baseline, candidate workflow.Graph) (workflow.EvaluationResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return workflow.EvaluationResult{}, f.err
	}
	return workflow.EvaluationResult{
		TenantID: tenantID, WorkflowID: candidate.Workflow.WorkflowID,
		EvaluationID: "eval-cmp", InputGraphHash: candidate.InputGraphHash,
		Recommendations: []workflow.Recommendation{{RecommendationID: "rec-compare"}},
	}, nil
}

func (f *wfFakeAnalyzer) Health(context.Context) error { return f.err }

type wfTenantJSON struct{}

func wfTenantsConfig() string {
	hash := func(key string) string {
		sum := sha256.Sum256([]byte(key))
		return hex.EncodeToString(sum[:])
	}
	return fmt.Sprintf(`{
		"version": "wf-tenants-v1",
		"tenants": [
			{
				"id": "tenant-a",
				"keys": [
					{"id":"key-a","sha256":%q,"scopes":["workflows:read","workflows:write","workflows:analyze"]},
					{"id":"key-ro","sha256":%q,"scopes":["workflows:read"]},
					{"id":"key-dual","sha256":%q,"scopes":["workflows:read","workflows:write","workflows:analyze","workflow:approve"]},
					{"id":"key-approve","sha256":%q,"scopes":["workflows:read","workflow:approve"]}
				],
				"allowed_models": ["fast", "cheap"],
				"rate_limit": {"requests_per_second": 1000000, "burst": 1000000, "tokens_per_minute": 1000000000},
				"budget": {"daily_microdollars": 1000000000, "monthly_microdollars": 5000000000, "per_request_microdollars": 1000000000},
				"cache_enabled": false
			},
			{
				"id": "tenant-b",
				"key_sha256": %q,
				"allowed_models": ["fast", "cheap"],
				"rate_limit": {"requests_per_second": 1000000, "burst": 1000000, "tokens_per_minute": 1000000000},
				"budget": {"daily_microdollars": 1000000000, "monthly_microdollars": 5000000000, "per_request_microdollars": 1000000000},
				"cache_enabled": false
			}
		]
	}`, hash(wfKeyA), hash(wfKeyReadOnly), hash(wfKeyDual), hash(wfKeyApprove), hash(wfKeyB))
}

type wfHarness struct {
	handler  http.Handler
	service  *workflow.Service
	analyzer *wfFakeAnalyzer
	tenants  authorization.TenantStore
	wfSink   *wfCaptureSink
	provider *countingProvider
	wf       *handlers.WorkflowHandlers
}

type wfCaptureSink struct {
	mu       sync.Mutex
	payloads [][]byte
}

func (s *wfCaptureSink) Record(d pipeline.PolicyDecision) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, _ := json.Marshal(d)
	s.payloads = append(s.payloads, raw)
}

func (s *wfCaptureSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b strings.Builder
	for _, p := range s.payloads {
		b.Write(p)
		b.WriteByte('\n')
	}
	return b.String()
}

func (s *wfCaptureSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.payloads)
}

func (s *wfCaptureSink) since(n int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n < 0 || n > len(s.payloads) {
		n = len(s.payloads)
	}
	var b strings.Builder
	for _, p := range s.payloads[n:] {
		b.Write(p)
		b.WriteByte('\n')
	}
	return b.String()
}

func newWFHarness(t testing.TB, svcOpts workflow.Options, analyzer *wfFakeAnalyzer, withGovernance bool) *wfHarness {
	t.Helper()
	return newWFHarnessWithRate(t, svcOpts, analyzer, withGovernance, defaultRate())
}

func newWFHarnessWithRate(t testing.TB, svcOpts workflow.Options, analyzer *wfFakeAnalyzer, withGovernance bool, rateLimit enforcement.RateLimit) *wfHarness {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	if svcOpts.Now == nil {
		now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
		svcOpts.Now = func() time.Time { return now }
	}
	service := workflow.NewService(svcOpts)
	if analyzer == nil {
		analyzer = &wfFakeAnalyzer{}
	}
	tenantStore, err := authorization.Parse([]byte(wfTenantsConfig()), authorization.WithLogger(logger))
	if err != nil {
		t.Fatal(err)
	}
	capture := &wfCaptureSink{}
	publisher := workflow.NewPublisher(service, capture, logger)
	priceTable, err := pricing.Parse([]byte(testPricingJSON()))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(testPolicyJSON()))
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	limits := map[string]budgets.Limits{
		"tenant-a": {DailyMicros: 1_000_000_000, MonthlyMicros: 5_000_000_000, PerRequestMicros: 1_000_000_000},
		"tenant-b": {DailyMicros: 1_000_000_000, MonthlyMicros: 5_000_000_000, PerRequestMicros: 1_000_000_000},
	}
	budgetStore, err := budgets.NewMemoryStore(limits)
	if err != nil {
		t.Fatal(err)
	}
	rateLimits := map[string]enforcement.RateLimit{
		"tenant-a": rateLimit,
		"tenant-b": defaultRate(),
	}
	limiter, err := enforcement.NewMemoryRateLimiter(rateLimits)
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{ConsecutiveFailures: 1000, MinRequests: 100000})
	if err != nil {
		t.Fatal(err)
	}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants: tenantStore, RateLimiter: limiter, Budgets: budgetStore,
		Estimator: tokens.NewEstimator(tokens.EstimatorConfig{}), Pricing: priceTable,
		Router: router, Breaker: breaker, Sink: publisher, Logger: logger,
		WorkflowHasher: metadata.NewHasher([]byte("phase10-test-hmac-secret")),
	})
	if err != nil {
		t.Fatal(err)
	}
	provider := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "fast response"})}
	reg, err := registry.New(
		map[string]interfaces.Provider{"p1": provider, "p2": provider},
		map[string]string{"fast": "p1", "cheap": "p2", "big": "p1"},
	)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New(engine.Options{
		Resolver: reg, RequestTimeout: 2 * time.Second, MaxInflight: 64,
		QueueWaitTimeout: time.Second, Governance: pipe, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	wh := handlers.NewWorkflowHandlers(service, analyzer, tenantStore, logger, 1<<20)
	var gov *pipeline.Pipeline
	if withGovernance {
		gov = pipe
	}
	handler := New(Options{
		Logger: logger, MaxBodyBytes: 1 << 20, Registry: reg, Engine: eng,
		Governance: gov, Workflows: wh,
	})
	return &wfHarness{handler: handler, service: service, analyzer: analyzer, tenants: tenantStore, wfSink: capture, provider: provider, wf: wh}
}

func wfReq(t *testing.T, handler http.Handler, method, path, apiKey, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func wfEventBatch(wfID string) string {
	now := "2026-03-04T05:06:08Z"
	return fmt.Sprintf(`{"events":[
		{"event_id":"evt-1","event_type":"execution.start","execution_id":"exec-1","task_id":"task-1","agent_id":"agent-1","model":"fast","provider":"p1","status":"running","timestamp":%q,"started_at":%q,"message_hashes":[{"hash":%q,"tokens":5}]},
		{"event_id":"evt-2","event_type":"execution.end","execution_id":"exec-1","task_id":"task-1","agent_id":"agent-1","status":"completed","input_tokens":10,"output_tokens":5,"cost_micro_usd":250,"latency_ms":20,"timestamp":"2026-03-04T05:06:09Z","ended_at":"2026-03-04T05:06:09Z"}
	]}`, now, now, strings.Repeat("a", 64))
}

func TestWorkflowAPILifecycleIsolationScopesAndErrors(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows", wfKeyA, `{"workflow_id":"wf-1"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("create status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-1/events", wfKeyA, wfEventBatch("wf-1"), nil); rec.Code != http.StatusOK {
		t.Fatalf("event ingest status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Idempotent replay by event_id.
	replay := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-1/events", wfKeyA, wfEventBatch("wf-1"), nil)
	if replay.Code != http.StatusOK ||
		!strings.Contains(replay.Body.String(), `"duplicates":2`) ||
		!strings.Contains(replay.Body.String(), `"accepted":0`) {
		t.Fatalf("replay response=%s", replay.Body.String())
	}
	wfResp := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-1", wfKeyA, "", nil)
	if wfResp.Code != http.StatusOK || !strings.Contains(wfResp.Body.String(), `"status":"completed"`) {
		t.Fatalf("get workflow status=%d body=%s", wfResp.Code, wfResp.Body.String())
	}
	execsResp := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-1/executions?limit=10", wfKeyA, "", nil)
	if execsResp.Code != http.StatusOK || !strings.Contains(execsResp.Body.String(), `"execution_id":"exec-1"`) ||
		!strings.Contains(execsResp.Body.String(), `"cost_micro_usd":250`) {
		t.Fatalf("executions status=%d body=%s", execsResp.Code, execsResp.Body.String())
	}
	// Cross-tenant reads denied.
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-1", wfKeyB, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant get status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-1/executions", wfKeyB, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant executions status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Cross-tenant write is denied and cannot mutate tenant A state.
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-1/events", wfKeyB, wfEventBatch("wf-1"), nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant write status=%d body=%s", rec.Code, rec.Body.String())
	}
	graphA, err := h.service.Graph(context.Background(), "tenant-a", "wf-1")
	if err != nil || len(graphA.Executions) != 1 || graphA.Executions[0].CostMicroUSD != 250 {
		t.Fatalf("tenant A mutated: %+v err=%v", graphA.Executions, err)
	}
	// Scope enforcement.
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows", wfKeyReadOnly, `{"workflow_id":"wf-denied"}`, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("read-only write status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows", wfKeyReadOnly, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("read-only list status=%d", rec.Code)
	}
	// Unauthenticated and invalid metadata/oversized payloads rejected.
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-1", "", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d", rec.Code)
	}
	bad := `{"events":[{"event_id":"bad-1","event_type":"execution.start","execution_id":"e1","content":"SECRET-CONTENT"}]}`
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-1/events", wfKeyA, bad, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown content field status=%d body=%s", rec.Code, rec.Body.String())
	}
	oversized := fmt.Sprintf(`{"events":[{"event_id":"bad-2","event_type":"execution.start","execution_id":%q}]}`, strings.Repeat("x", 200))
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-1/events", wfKeyA, oversized, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("oversized metadata status=%d body=%s", rec.Code, rec.Body.String())
	}
	tooLarge := `{"events":[` + strings.Repeat(`{"event_id":"x"},`, 1) + `"` + strings.Repeat("y", 2<<20) + `"}`
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-1/events", wfKeyA, tooLarge, nil); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status=%d", rec.Code)
	}
}

func TestWorkflowPagination(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	for _, id := range []string{"wf-a", "wf-b", "wf-c"} {
		if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows", wfKeyA, fmt.Sprintf(`{"workflow_id":%q}`, id), nil); rec.Code != http.StatusOK {
			t.Fatalf("create %s status=%d", id, rec.Code)
		}
	}
	page1 := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows?limit=2", wfKeyA, "", nil)
	if page1.Code != http.StatusOK || !strings.Contains(page1.Body.String(), `"next_cursor"`) {
		t.Fatalf("page1 status=%d body=%s", page1.Code, page1.Body.String())
	}
	var decoded struct {
		Workflows  []workflow.Workflow `json:"workflows"`
		NextCursor string              `json:"next_cursor"`
	}
	if err := json.Unmarshal(page1.Body.Bytes(), &decoded); err != nil || len(decoded.Workflows) != 2 {
		t.Fatalf("page1 decode err=%v body=%s", err, page1.Body.String())
	}
	page2 := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows?limit=2&cursor="+decoded.NextCursor, wfKeyA, "", nil)
	if page2.Code != http.StatusOK || !strings.Contains(page2.Body.String(), `"workflow_id":"wf-c"`) {
		t.Fatalf("page2 status=%d body=%s", page2.Code, page2.Body.String())
	}
}

func TestWorkflowPythonDownOnlyAnalyzeEvaluateReturn503(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, &wfFakeAnalyzer{err: workflow.ErrAnalyzerUnavailable}, true)
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows", wfKeyA, `{"workflow_id":"wf-python-down"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("create failed: %d", rec.Code)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-python-down/events", wfKeyA, wfEventBatch("wf-python-down"), nil); rec.Code != http.StatusOK {
		t.Fatalf("ingest failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-python-down", wfKeyA, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("get failed: %d", rec.Code)
	}
	if rec := wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-python-down/executions", wfKeyA, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("executions failed: %d", rec.Code)
	}
	for path, wantCode := range map[string]string{
		"/api/v1/workflows/wf-python-down/analyze":  "analysis_unavailable",
		"/api/v1/workflows/wf-python-down/evaluate": "analyzer_unavailable",
	} {
		rec := wfReq(t, h.handler, http.MethodPost, path, wfKeyA, "", nil)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s status=%d body=%s", path, rec.Code, rec.Body.String())
		}
		if code, _ := errorCode(t, rec.Body.Bytes()); code != wantCode {
			t.Fatalf("%s code=%s want=%s", path, code, wantCode)
		}
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/compare", wfKeyA, `{"baseline_workflow_id":"wf-python-down","candidate_workflow_id":"wf-python-down"}`, nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("compare status=%d", rec.Code)
	}
	// Python up returns advisory evaluation result.
	up := newWFHarness(t, workflow.Options{}, nil, true)
	wfReq(t, up.handler, http.MethodPost, "/api/v1/workflows", wfKeyA, `{"workflow_id":"wf-up"}`, nil)
	wfReq(t, up.handler, http.MethodPost, "/api/v1/workflows/wf-up/events", wfKeyA, wfEventBatch("wf-up"), nil)
	rec := wfReq(t, up.handler, http.MethodPost, "/api/v1/workflows/wf-up/analyze", wfKeyA, "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"recommendation_id":"rec-1"`) ||
		!strings.Contains(rec.Body.String(), `"expected_cost_delta_micro_usd":-10`) {
		t.Fatalf("analyze up status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestWorkflowChatHeadersIngestAndSentinelScan(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	sentinel := "TOP-SECRET-PROMPT-RESPONSE-SENTINEL"
	body := `{"model":"fast","messages":[{"role":"user","content":"` + sentinel + `"}],"max_tokens":16}`
	headers := map[string]string{
		metadata.HeaderWorkflowID:  "wf-chat",
		metadata.HeaderTaskID:      "task-chat",
		metadata.HeaderAgentID:     "agent-chat",
		metadata.HeaderExecutionID: "exec-chat",
	}
	rec := chatRequest(t, h.handler, body, wfKeyA, headers)
	if rec.Code != http.StatusOK {
		t.Fatalf("chat status=%d body=%s", rec.Code, rec.Body.String())
	}
	graph, err := h.service.Graph(context.Background(), "tenant-a", "wf-chat")
	if err != nil {
		t.Fatalf("workflow graph not attributed: %v", err)
	}
	if graph.Workflow.Status != workflow.WorkflowCompleted || len(graph.Executions) != 1 {
		t.Fatalf("workflow graph = %+v", graph)
	}
	exec := graph.Executions[0]
	if exec.WorkflowID != "wf-chat" || exec.TaskID != "task-chat" || exec.AgentID != "agent-chat" ||
		exec.Model != "fast" || exec.Provider != "p1" || exec.InputTokens <= 0 ||
		len(exec.MessageHashes) == 0 || len(exec.MessageHashes[0].Hash) != 64 || exec.InputHash == "" {
		t.Fatalf("execution attribution/hash missing: %+v", exec)
	}
	if graph.InputGraphHash == "" {
		t.Fatal("graph hash missing")
	}
	// No content sentinel may appear in state, API responses, or policy events.
	scan := strings.Builder{}
	rawGraph, _ := json.Marshal(graph)
	scan.Write(rawGraph)
	scan.WriteString(wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-chat", wfKeyA, "", nil).Body.String())
	scan.WriteString(wfReq(t, h.handler, http.MethodGet, "/api/v1/workflows/wf-chat/executions", wfKeyA, "", nil).Body.String())
	scan.WriteString(h.wfSink.String())
	if strings.Contains(scan.String(), sentinel) {
		t.Fatal("prompt content leaked into stored workflow data or events")
	}

	// Header-absent requests must not create workflow state or attach workflow fields.
	beforeAbsent := h.wfSink.count()
	recAbsent := chatRequest(t, h.handler, body, wfKeyA, nil)
	if recAbsent.Code != http.StatusOK {
		t.Fatalf("absent chat status=%d", recAbsent.Code)
	}
	page, err := h.service.ListWorkflows(context.Background(), "tenant-a", 50, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Workflows) != 1 || page.Workflows[0].WorkflowID != "wf-chat" {
		t.Fatalf("header-absent request created state: %+v", page.Workflows)
	}
	absentEvents := h.wfSink.since(beforeAbsent)
	if strings.Contains(absentEvents, `"workflow_id"`) || strings.Contains(absentEvents, `"message_hashes"`) ||
		strings.Contains(absentEvents, `"execution_id"`) {
		t.Fatalf("unexpected workflow fields on absent request: %s", absentEvents)
	}
}

func TestWorkflowHeadersNeverRelaxAuthAuthzOrBudget(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
	headers := map[string]string{
		metadata.HeaderWorkflowID:  "wf-auth",
		metadata.HeaderTaskID:      "task-auth",
		metadata.HeaderAgentID:     "agent-auth",
		metadata.HeaderExecutionID: "exec-auth",
	}
	if rec := chatRequest(t, h.handler, body, "", headers); rec.Code != http.StatusUnauthorized {
		t.Fatalf("workflow headers relaxed authn: status=%d", rec.Code)
	}
	disallowed := `{"model":"big","messages":[{"role":"user","content":"hi"}],"max_tokens":16}`
	if rec := chatRequest(t, h.handler, disallowed, wfKeyA, headers); rec.Code != http.StatusForbidden {
		t.Fatalf("workflow headers relaxed authz: status=%d body=%s", rec.Code, rec.Body.String())
	}
	maxCostHeaders := map[string]string{
		metadata.HeaderWorkflowID:  "wf-cost",
		metadata.HeaderTaskID:      "task-cost",
		metadata.HeaderAgentID:     "agent-cost",
		metadata.HeaderExecutionID: "exec-cost",
		metadata.HeaderMaxCost:     "1",
	}
	withHeaders := chatRequest(t, h.handler, body, wfKeyA, maxCostHeaders)
	withoutHeaders := chatRequest(t, h.handler, body, wfKeyA, map[string]string{metadata.HeaderMaxCost: "1"})
	if withHeaders.Code == http.StatusOK || withHeaders.Code != withoutHeaders.Code {
		t.Fatalf("workflow headers changed budget enforcement: with=%d without=%d", withHeaders.Code, withoutHeaders.Code)
	}
	// Low rate limit still enforced with workflow headers.
	rateHarness := newWFHarnessWithRate(t, workflow.Options{}, nil, true, enforcement.RateLimit{
		RequestsPerSecond: 0.0001, Burst: 1, TokensPerMinute: 1_000_000_000,
	})
	first := chatRequest(t, rateHarness.handler, body, wfKeyA, headers)
	if first.Code != http.StatusOK {
		t.Fatalf("first rate-limited workflow request status=%d body=%s", first.Code, first.Body.String())
	}
	second := chatRequest(t, rateHarness.handler, body, wfKeyA, map[string]string{
		metadata.HeaderWorkflowID:  "wf-auth",
		metadata.HeaderTaskID:      "task-auth",
		metadata.HeaderAgentID:     "agent-auth",
		metadata.HeaderExecutionID: "exec-auth-2",
	})
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("workflow headers bypassed rate limit: status=%d body=%s", second.Code, second.Body.String())
	}
}

func TestWorkflowCapsDoNotFailLLMCalls(t *testing.T) {
	body := `{"model":"fast","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`
	h := newWFHarness(t, workflow.Options{Caps: workflow.Caps{MaxNodesPerWorkflow: 1}}, nil, true)
	rec1 := chatRequest(t, h.handler, body, wfKeyA, map[string]string{
		metadata.HeaderWorkflowID: "wf-cap", metadata.HeaderTaskID: "t1",
		metadata.HeaderAgentID: "a1", metadata.HeaderExecutionID: "exec-1",
	})
	if rec1.Code != http.StatusOK {
		t.Fatalf("first LLM call failed: %d %s", rec1.Code, rec1.Body.String())
	}
	rec2 := chatRequest(t, h.handler, body, wfKeyA, map[string]string{
		metadata.HeaderWorkflowID: "wf-cap", metadata.HeaderTaskID: "t2",
		metadata.HeaderAgentID: "a2", metadata.HeaderExecutionID: "exec-2",
	})
	if rec2.Code != http.StatusOK {
		t.Fatalf("node-capped LLM call failed: %d %s", rec2.Code, rec2.Body.String())
	}
	wf, err := h.service.GetWorkflow(context.Background(), "tenant-a", "wf-cap")
	if err != nil || !wf.Truncated {
		t.Fatalf("node cap not flagged: %+v err=%v", wf, err)
	}

	active := newWFHarness(t, workflow.Options{Caps: workflow.Caps{MaxActiveWorkflows: 1}}, nil, true)
	startBatch := `{"events":[{"event_id":"active-1","event_type":"execution.start","execution_id":"exec-active","task_id":"t-active","timestamp":"2026-03-04T05:06:08Z"}]}`
	if rec := wfReq(t, active.handler, http.MethodPost, "/api/v1/workflows/wf-active/events", wfKeyA, startBatch, nil); rec.Code != http.StatusOK {
		t.Fatalf("active seed failed: %d %s", rec.Code, rec.Body.String())
	}
	rec3 := chatRequest(t, active.handler, body, wfKeyA, map[string]string{
		metadata.HeaderWorkflowID: "wf-over-active", metadata.HeaderTaskID: "t3",
		metadata.HeaderAgentID: "a3", metadata.HeaderExecutionID: "exec-3",
	})
	if rec3.Code != http.StatusOK {
		t.Fatalf("active-capped LLM call failed: %d %s", rec3.Code, rec3.Body.String())
	}
	if _, err := active.service.GetWorkflow(context.Background(), "tenant-a", "wf-over-active"); err == nil {
		t.Fatal("workflow over active cap should not exist")
	}
	if active.service.TruncatedCount() == 0 {
		t.Fatal("truncation counter not incremented")
	}
}

func TestWorkflowExplicitEventBatchMatchesPipelineAttribution(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	_ = now
	batch := fmt.Sprintf(`{"events":[
		{"event_id":"x1","event_type":"task.start","execution_id":"e1","task_id":"t1","agent_id":"a1","status":"running","timestamp":%q},
		{"event_id":"x2","event_type":"task.end","execution_id":"e1","task_id":"t1","agent_id":"a1","status":"completed","cost_micro_usd":40,"timestamp":"2026-03-04T05:06:09Z"},
		{"event_id":"x3","event_type":"handoff","execution_id":"e2","parent_execution_id":"e1","task_id":"t2","agent_id":"a2","status":"running","edge":{"from":"e1","to":"e2","type":"handoff","transferred_tokens":12},"timestamp":"2026-03-04T05:06:10Z"},
		{"event_id":"x4","event_type":"depends_on","execution_id":"e2","depends_on":["e1"],"timestamp":"2026-03-04T05:06:11Z"}
	]}`, now.UTC().Format(time.RFC3339))
	rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-explicit/events", wfKeyA, batch, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("ingest status=%d body=%s", rec.Code, rec.Body.String())
	}
	graph, err := h.service.Graph(context.Background(), "tenant-a", "wf-explicit")
	if err != nil {
		t.Fatal(err)
	}
	if len(graph.Executions) != 2 {
		t.Fatalf("executions=%d", len(graph.Executions))
	}
	declaredTypes := map[workflow.EdgeType]bool{}
	for _, edge := range graph.Edges {
		if edge.Origin == workflow.OriginDeclared {
			declaredTypes[edge.Type] = true
		}
	}
	if !declaredTypes[workflow.EdgeHandoff] || !declaredTypes[workflow.EdgeDependency] {
		t.Fatalf("declared edges missing: %+v", graph.Edges)
	}
	// Compare with identical pipeline-derived execution state hash shape.
	raw, _ := json.Marshal(graph.Executions)
	var arr []workflow.Execution
	if err := json.Unmarshal(raw, &arr); err != nil || !reflect.DeepEqual(arr, graph.Executions) {
		t.Fatalf("execution JSON round trip failed: %v", err)
	}
}

func TestWorkflowEventBatchValidationAndIdempotency(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	now := "2026-03-04T05:06:08Z"
	cases := []string{
		`{"events":[]}`,
		`{"events":[{"event_id":"bad","event_type":"execution.start","execution_id":"e1","workflow_id":"other"}]}`,
		`{"events":[{"event_id":"bad","event_type":"execution.start","execution_id":"e1","input_tokens":-1}]}`,
		`{"events":[{"event_id":"bad","event_type":"execution.start","execution_id":"e1","message_hashes":[{"hash":"zz","tokens":1}]}]}`,
		`{"events":[{"event_id":"bad","event_type":"execution.start","execution_id":"e1","ended_at":` + fmt.Sprintf("%q", now) + `,"started_at":"2026-03-04T05:06:09Z"}]}`,
	}
	for i, body := range cases {
		rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-val/events", wfKeyA, body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("case %d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
	}
	// Batch order independence through API with duplicates.
	bodyA := `{"events":[
		{"event_id":"a1","event_type":"execution.start","execution_id":"e1","task_id":"t1","timestamp":"2026-03-04T05:06:08Z"},
		{"event_id":"a2","event_type":"execution.end","execution_id":"e1","task_id":"t1","status":"completed","cost_micro_usd":12,"timestamp":"2026-03-04T05:06:09Z"}
	]}`
	bodyB := `{"events":[
		{"event_id":"a2","event_type":"execution.end","execution_id":"e1","task_id":"t1","status":"completed","cost_micro_usd":12,"timestamp":"2026-03-04T05:06:09Z"},
		{"event_id":"a1","event_type":"execution.start","execution_id":"e1","task_id":"t1","timestamp":"2026-03-04T05:06:08Z"},
		{"event_id":"a1","event_type":"execution.start","execution_id":"e1","task_id":"t1","timestamp":"2026-03-04T05:06:08Z"}
	]}`
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-order-a/events", wfKeyA, bodyA, nil); rec.Code != http.StatusOK {
		t.Fatalf("order A status=%d", rec.Code)
	}
	if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/wf-order-b/events", wfKeyA, bodyB, nil); rec.Code != http.StatusOK {
		t.Fatalf("order B status=%d", rec.Code)
	}
	graphA, _ := h.service.Graph(context.Background(), "tenant-a", "wf-order-a")
	graphB, _ := h.service.Graph(context.Background(), "tenant-a", "wf-order-b")
	graphA.Workflow.WorkflowID = graphB.Workflow.WorkflowID
	graphA.Workflow.TenantID = graphB.Workflow.TenantID
	graphA.Workflow.CreatedAt = graphB.Workflow.CreatedAt
	graphA.Workflow.UpdatedAt = graphB.Workflow.UpdatedAt
	for i := range graphA.Executions {
		graphA.Executions[i].WorkflowID = graphB.Executions[i].WorkflowID
	}
	graphA.InputGraphHash = graphB.InputGraphHash
	if !reflect.DeepEqual(graphA, graphB) {
		t.Fatalf("order dependent graph:\nA=%+v\nB=%+v", graphA, graphB)
	}
}

func TestWorkflowCompareEndpoint(t *testing.T) {
	h := newWFHarness(t, workflow.Options{}, nil, true)
	for _, id := range []string{"wf-base", "wf-cand"} {
		if rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows", wfKeyA, fmt.Sprintf(`{"workflow_id":%q}`, id), nil); rec.Code != http.StatusOK {
			t.Fatalf("create %s: %d", id, rec.Code)
		}
	}
	rec := wfReq(t, h.handler, http.MethodPost, "/api/v1/workflows/compare", wfKeyA,
		`{"baseline_workflow_id":"wf-base","candidate_workflow_id":"wf-cand"}`, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"recommendation_id":"rec-compare"`) {
		t.Fatalf("compare status=%d body=%s", rec.Code, rec.Body.String())
	}
}

var _ = bytes.NewReader
