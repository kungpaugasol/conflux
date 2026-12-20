package workflow

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/ingestion"
	workflowtelemetry "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow/telemetry"
)

const (
	// DefaultMaxNodesPerWorkflow bounds graph nodes per workflow.
	DefaultMaxNodesPerWorkflow = 10000
	// DefaultMaxActiveWorkflows bounds active workflows per tenant.
	DefaultMaxActiveWorkflows = 1000
	// DefaultMaxInMemoryWorkflows bounds in-memory workflow state.
	DefaultMaxInMemoryWorkflows = 4096
	// DefaultIdleTimeout marks abandoned workflows timed out.
	DefaultIdleTimeout = 30 * time.Minute
)

var (
	// ErrWorkflowNotFound indicates an unknown or cross-tenant workflow.
	ErrWorkflowNotFound = errors.New("workflow: not found")
	// ErrWorkflowCapExceeded indicates an explicit create exceeded a tenant cap.
	ErrWorkflowCapExceeded = errors.New("workflow: tenant workflow cap exceeded")
	// ErrTenantRequired indicates a missing tenant identifier.
	ErrTenantRequired = errors.New("workflow: tenant_id is required")
)

// Caps configures workflow auto-registration and tenant caps.
type Caps struct {
	DisableAutoRegister bool
	MaxActiveWorkflows  int
	MaxNodesPerWorkflow int
}

// Snapshot is a persisted workflow state snapshot used for eviction.
type Snapshot struct {
	Workflow   Workflow
	Executions []Execution
	Edges      []Edge
	Events     []Event
}

// Evictor receives bounded-state snapshots evicted from memory.
type Evictor interface {
	PersistWorkflow(ctx context.Context, snap Snapshot) error
}

// EvaluationSink optionally stores evaluation results and recommendations.
type EvaluationSink interface {
	SaveEvaluation(ctx context.Context, result EvaluationResult) error
}

// Options configures a workflow Service.
type Options struct {
	Now                  func() time.Time
	IdleTimeout          time.Duration
	MaxInMemoryWorkflows int
	Caps                 Caps
	TenantCaps           map[string]Caps
	Evictor              Evictor
	Metrics              *workflowtelemetry.WorkflowMetrics
}

// IngestResult reports batch ingestion outcomes.
type IngestResult struct {
	Accepted   int      `json:"accepted"`
	Duplicates int      `json:"duplicates"`
	Truncated  int      `json:"truncated"`
	Workflow   Workflow `json:"workflow"`
}

// WorkflowPage is one paginated workflow list response.
type WorkflowPage struct {
	Workflows  []Workflow `json:"workflows"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

// ExecutionPage is one paginated execution list response.
type ExecutionPage struct {
	Executions []Execution `json:"executions"`
	NextCursor string      `json:"next_cursor,omitempty"`
}

type derivedState struct {
	workflow         Workflow
	executions       map[string]*Execution
	edges            map[string]Edge
	lastEvent        time.Time
	truncated        bool
	rejected         int
	truncEvents      int
	explicitTerminal bool
}

type record struct {
	tenantID     string
	workflowID   string
	createdAt    time.Time
	lastActivity time.Time
	touchSeq     uint64
	events       map[string]Event
	ingestKeys   map[string]struct{}
	evicted      bool
	timedOut     bool
	dirty        bool

	derived            derivedState
	rejectedCount      int
	truncEventCount    int
	metricsActive      bool
	metricsTerminal    bool
	metricsExecOutcome map[string]string
}

// Service owns bounded in-memory workflow state and graph construction.
type Service struct {
	mu                 sync.Mutex
	now                func() time.Time
	idleTimeout        time.Duration
	maxInMemory        int
	caps               Caps
	tenantCaps         map[string]Caps
	evictor            Evictor
	records            map[string]*record
	touchCounter       uint64
	illegalTotal       int64
	truncatedTotal     int64
	evictedTotal       int64
	evictionErrorTotal int64
	metrics            *workflowtelemetry.WorkflowMetrics
	activeMetric       int64
}

// OptionsFromEnv builds options from documented WORKFLOW_* environment keys.
func OptionsFromEnv() Options {
	opts := Options{}
	if raw := strings.TrimSpace(os.Getenv("WORKFLOW_IDLE_TIMEOUT")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			opts.IdleTimeout = parsed
		}
	}
	if raw := strings.TrimSpace(os.Getenv("WORKFLOW_MAX_NODES_PER_WORKFLOW")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			opts.Caps.MaxNodesPerWorkflow = v
		}
	}
	if raw := strings.TrimSpace(os.Getenv("WORKFLOW_MAX_ACTIVE_WORKFLOWS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			opts.Caps.MaxActiveWorkflows = v
		}
	}
	if raw := strings.TrimSpace(os.Getenv("WORKFLOW_AUTO_REGISTER")); raw != "" {
		if v, err := strconv.ParseBool(raw); err == nil && !v {
			opts.Caps.DisableAutoRegister = true
		}
	}
	if raw := strings.TrimSpace(os.Getenv("WORKFLOW_MAX_IN_MEMORY")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			opts.MaxInMemoryWorkflows = v
		}
	}
	return opts
}

// NewService builds a workflow state service.
func NewService(opts Options) *Service {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	idle := opts.IdleTimeout
	if idle <= 0 {
		idle = DefaultIdleTimeout
	}
	maxMem := opts.MaxInMemoryWorkflows
	if maxMem <= 0 {
		maxMem = DefaultMaxInMemoryWorkflows
	}
	tenantCaps := make(map[string]Caps, len(opts.TenantCaps))
	for k, v := range opts.TenantCaps {
		tenantCaps[k] = v
	}
	return &Service{
		now:         now,
		idleTimeout: idle,
		maxInMemory: maxMem,
		caps:        opts.Caps,
		tenantCaps:  tenantCaps,
		evictor:     opts.Evictor,
		records:     make(map[string]*record),
		metrics:     opts.Metrics,
	}
}

func (s *Service) capsFor(tenantID string) Caps {
	caps := s.caps
	if override, ok := s.tenantCaps[tenantID]; ok {
		if override.DisableAutoRegister {
			caps.DisableAutoRegister = true
		}
		if override.MaxActiveWorkflows > 0 {
			caps.MaxActiveWorkflows = override.MaxActiveWorkflows
		}
		if override.MaxNodesPerWorkflow > 0 {
			caps.MaxNodesPerWorkflow = override.MaxNodesPerWorkflow
		}
	}
	if caps.MaxActiveWorkflows <= 0 {
		caps.MaxActiveWorkflows = DefaultMaxActiveWorkflows
	}
	if caps.MaxNodesPerWorkflow <= 0 {
		caps.MaxNodesPerWorkflow = DefaultMaxNodesPerWorkflow
	}
	return caps
}

func recordKey(tenantID, workflowID string) string { return tenantID + "\x00" + workflowID }

// CreateWorkflow explicitly creates a workflow for a tenant.
func (s *Service) CreateWorkflow(ctx context.Context, tenantID, workflowID string) (Workflow, error) {
	_ = ctx
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return Workflow{}, ErrTenantRequired
	}
	cleanID, err := ingestion.ValidateIdentifier("workflow_id", workflowID)
	if err != nil {
		return Workflow{}, err
	}
	if cleanID == "" {
		return Workflow{}, fmt.Errorf("%w: workflow_id is required", ingestion.ErrInvalidEvent)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireIdleLocked(s.now())
	if rec, ok := s.records[recordKey(tenantID, cleanID)]; ok {
		s.touchLocked(rec)
		state := s.deriveLocked(rec)
		return state.workflow, nil
	}
	if s.ownedByOtherTenantLocked(tenantID, cleanID) {
		return Workflow{}, ErrWorkflowNotFound
	}
	caps := s.capsFor(tenantID)
	if s.activeWorkflowsLocked(tenantID) >= caps.MaxActiveWorkflows {
		s.truncatedTotal++
		return Workflow{}, ErrWorkflowCapExceeded
	}
	rec := s.newRecordLocked(tenantID, cleanID, caps)
	s.touchLocked(rec)
	s.evictIfNeededLocked()
	state := s.deriveLocked(rec)
	return state.workflow, nil
}

func (s *Service) newRecordLocked(tenantID, workflowID string, caps Caps) *record {
	now := s.now().UTC()
	rec := &record{
		tenantID:           tenantID,
		workflowID:         workflowID,
		createdAt:          now,
		lastActivity:       now,
		events:             make(map[string]Event),
		ingestKeys:         make(map[string]struct{}),
		dirty:              true,
		metricsActive:      true,
		metricsExecOutcome: make(map[string]string),
	}
	s.activeMetric++
	if s.metrics != nil {
		s.metrics.SetActive(int(s.activeMetric))
	}
	rec.derived = derivedState{
		workflow: Workflow{
			TenantID:   tenantID,
			WorkflowID: workflowID,
			Status:     WorkflowCreated,
			CreatedAt:  now,
			UpdatedAt:  now,
		},
		executions: make(map[string]*Execution),
		edges:      make(map[string]Edge),
		lastEvent:  now,
	}
	_ = caps
	s.records[recordKey(tenantID, workflowID)] = rec
	return rec
}

func (s *Service) touchLocked(rec *record) {
	s.touchCounter++
	rec.touchSeq = s.touchCounter
}

func (s *Service) ownedByOtherTenantLocked(tenantID, workflowID string) bool {
	for _, rec := range s.records {
		if rec.workflowID == workflowID && rec.tenantID != tenantID {
			return true
		}
	}
	return false
}

func (s *Service) activeWorkflowsLocked(tenantID string) int {
	count := 0
	for _, rec := range s.records {
		if rec.tenantID != tenantID || rec.timedOut {
			continue
		}
		state := s.deriveLocked(rec)
		if !WorkflowTerminal(state.workflow.Status) {
			count++
		}
	}
	return count
}

// IngestBatch validates and ingests explicit workflow events idempotently.
func (s *Service) IngestBatch(ctx context.Context, tenantID, workflowID string, batch ingestion.Batch) (IngestResult, error) {
	return s.IngestBatchAs(ctx, tenantID, workflowID, "", batch)
}

// IngestBatchAs validates and ingests explicit events while recording the
// authenticated actor key for separation-of-duties enforcement.
func (s *Service) IngestBatchAs(ctx context.Context, tenantID, workflowID, actor string, batch ingestion.Batch) (IngestResult, error) {
	_ = ctx
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return IngestResult{}, ErrTenantRequired
	}
	if err := ingestion.ValidateBatch(&batch, workflowID); err != nil {
		return IngestResult{}, err
	}
	events := make([]Event, 0, len(batch.Events))
	for _, ev := range batch.Events {
		events = append(events, eventFromIngestion(ev))
	}
	return s.IngestEventsAs(tenantID, workflowID, actor, events)
}

// IngestEvents ingests pre-validated events idempotently. It never fails on
// workflow caps; it truncates instead.
func (s *Service) IngestEvents(tenantID, workflowID string, events []Event) (IngestResult, error) {
	return s.IngestEventsAs(tenantID, workflowID, "", events)
}

// IngestEventsAs ingests pre-validated events and records the actor key.
func (s *Service) IngestEventsAs(tenantID, workflowID, actor string, events []Event) (IngestResult, error) {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return IngestResult{}, ErrTenantRequired
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireIdleLocked(s.now())
	caps := s.capsFor(tenantID)
	key := recordKey(tenantID, workflowID)
	rec, ok := s.records[key]
	if !ok {
		if s.ownedByOtherTenantLocked(tenantID, workflowID) {
			return IngestResult{}, ErrWorkflowNotFound
		}
		if caps.DisableAutoRegister {
			return IngestResult{}, ErrWorkflowNotFound
		}
		if s.activeWorkflowsLocked(tenantID) >= caps.MaxActiveWorkflows {
			s.truncatedTotal += int64(len(events))
			return IngestResult{
				Truncated: len(events),
				Workflow: Workflow{
					TenantID: tenantID, WorkflowID: workflowID,
					Status: WorkflowCreated, Truncated: true,
					CreatedAt: s.now().UTC(), UpdatedAt: s.now().UTC(),
				},
			}, nil
		}
		rec = s.newRecordLocked(tenantID, workflowID, caps)
	}
	s.touchLocked(rec)
	s.addIngestKeyLocked(rec, actor)
	prevTruncEvents := rec.truncEventCount
	result := IngestResult{}
	for _, ev := range events {
		if _, exists := rec.events[ev.EventID]; exists {
			result.Duplicates++
			continue
		}
		if rec.timedOut {
			result.Truncated++
			s.truncatedTotal++
			continue
		}
		rec.events[ev.EventID] = ev
		rec.dirty = true
		t := effectiveEventTime(ev, rec.createdAt)
		if t.After(rec.lastActivity) {
			rec.lastActivity = t
		}
		if s.metrics != nil {
			if lag := s.now().UTC().Sub(t); lag >= 0 {
				s.metrics.ObserveAttributionLagDuration(lag)
			}
		}
		result.Accepted++
	}
	state := s.deriveLocked(rec)
	s.observeMetricsLocked(rec, state)
	result.Workflow = state.workflow
	if delta := state.truncEvents - prevTruncEvents; delta > 0 {
		result.Truncated += delta
	}
	if rec.timedOut {
		result.Truncated++
	}
	s.evictIfNeededLocked()
	return result, nil
}

// IngestInternal stores pre-validated pipeline events without forcing a
// synchronous state derivation. Caps are still enforced on read/fold and errors
// are never returned to the LLM request path.
func (s *Service) IngestInternal(tenantID, workflowID string, events []Event) error {
	return s.IngestInternalAs(tenantID, workflowID, "", events)
}

// IngestInternalAs stores pipeline events and records the ingesting key.
func (s *Service) IngestInternalAs(tenantID, workflowID, actor string, events []Event) error {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return ErrTenantRequired
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireIdleLocked(s.now())
	caps := s.capsFor(tenantID)
	key := recordKey(tenantID, workflowID)
	rec, ok := s.records[key]
	if !ok {
		if s.ownedByOtherTenantLocked(tenantID, workflowID) {
			return ErrWorkflowNotFound
		}
		if caps.DisableAutoRegister {
			return ErrWorkflowNotFound
		}
		if s.activeWorkflowsLocked(tenantID) >= caps.MaxActiveWorkflows {
			s.truncatedTotal += int64(len(events))
			return nil
		}
		rec = s.newRecordLocked(tenantID, workflowID, caps)
	}
	s.touchLocked(rec)
	s.addIngestKeyLocked(rec, actor)
	for _, ev := range events {
		if _, exists := rec.events[ev.EventID]; exists {
			continue
		}
		if rec.timedOut {
			s.truncatedTotal++
			continue
		}
		rec.events[ev.EventID] = ev
		rec.dirty = true
		t := effectiveEventTime(ev, rec.createdAt)
		if t.After(rec.lastActivity) {
			rec.lastActivity = t
		}
		if s.metrics != nil {
			if lag := s.now().UTC().Sub(t); lag >= 0 {
				s.metrics.ObserveAttributionLagDuration(lag)
			}
		}
	}
	s.evictIfNeededLocked()
	return nil
}

func (s *Service) addIngestKeyLocked(rec *record, actor string) {
	actor = strings.TrimSpace(actor)
	if rec == nil || actor == "" {
		return
	}
	if rec.ingestKeys == nil {
		rec.ingestKeys = make(map[string]struct{})
	}
	rec.ingestKeys[actor] = struct{}{}
}

// RecordIngestActor associates an authenticated key with a tenant workflow.
func (s *Service) RecordIngestActor(ctx context.Context, tenantID, workflowID, actor string) {
	_ = ctx
	tenantID = strings.TrimSpace(tenantID)
	actor = strings.TrimSpace(actor)
	if tenantID == "" || actor == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.lookupLocked(tenantID, workflowID)
	if rec == nil {
		return
	}
	s.addIngestKeyLocked(rec, actor)
}

// IngestActorKeys returns the sorted set of keys that created/ingested events
// for a tenant-scoped workflow.
func (s *Service) IngestActorKeys(tenantID, workflowID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.lookupLocked(strings.TrimSpace(tenantID), workflowID)
	if rec == nil || len(rec.ingestKeys) == 0 {
		return nil
	}
	out := make([]string, 0, len(rec.ingestKeys))
	for key := range rec.ingestKeys {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// GetWorkflow returns a tenant-scoped workflow summary.
func (s *Service) GetWorkflow(ctx context.Context, tenantID, workflowID string) (Workflow, error) {
	_ = ctx
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireIdleLocked(s.now())
	rec := s.lookupLocked(tenantID, workflowID)
	if rec == nil {
		return Workflow{}, ErrWorkflowNotFound
	}
	s.touchLocked(rec)
	state := s.deriveLocked(rec)
	return state.workflow, nil
}

// ListWorkflows paginates tenant-scoped workflows by workflow_id.
func (s *Service) ListWorkflows(ctx context.Context, tenantID string, limit int, cursor string) (WorkflowPage, error) {
	_ = ctx
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return WorkflowPage{}, ErrTenantRequired
	}
	limit = normalizeLimit(limit)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireIdleLocked(s.now())
	after, err := decodeCursor(cursor)
	if err != nil {
		return WorkflowPage{}, err
	}
	workflows := make([]Workflow, 0)
	for _, rec := range s.records {
		if rec.tenantID != tenantID {
			continue
		}
		state := s.deriveLocked(rec)
		workflows = append(workflows, state.workflow)
	}
	sort.Slice(workflows, func(i, j int) bool { return workflows[i].WorkflowID < workflows[j].WorkflowID })
	filtered := workflows[:0]
	for _, wf := range workflows {
		if after == "" || wf.WorkflowID > after {
			filtered = append(filtered, wf)
		}
	}
	page := WorkflowPage{Workflows: filtered}
	if len(filtered) > limit {
		page.Workflows = filtered[:limit]
		page.NextCursor = encodeCursor(page.Workflows[len(page.Workflows)-1].WorkflowID)
	}
	return page, nil
}

// ListExecutions paginates executions for a tenant-scoped workflow.
func (s *Service) ListExecutions(ctx context.Context, tenantID, workflowID string, limit int, cursor string) (ExecutionPage, error) {
	_ = ctx
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireIdleLocked(s.now())
	rec := s.lookupLocked(tenantID, workflowID)
	if rec == nil {
		return ExecutionPage{}, ErrWorkflowNotFound
	}
	limit = normalizeLimit(limit)
	after, err := decodeCursor(cursor)
	if err != nil {
		return ExecutionPage{}, err
	}
	state := s.deriveLocked(rec)
	execs := make([]Execution, 0, len(state.executions))
	for _, exec := range state.executions {
		execs = append(execs, cloneExecution(exec))
	}
	sort.Slice(execs, func(i, j int) bool { return execs[i].ExecutionID < execs[j].ExecutionID })
	filtered := execs[:0]
	for _, ex := range execs {
		if after == "" || ex.ExecutionID > after {
			filtered = append(filtered, ex)
		}
	}
	page := ExecutionPage{Executions: filtered}
	if len(filtered) > limit {
		page.Executions = filtered[:limit]
		page.NextCursor = encodeCursor(page.Executions[len(page.Executions)-1].ExecutionID)
	}
	return page, nil
}

// Graph builds the deterministic telemetry-derived graph for a workflow.
func (s *Service) Graph(ctx context.Context, tenantID, workflowID string) (Graph, error) {
	_ = ctx
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireIdleLocked(s.now())
	rec := s.lookupLocked(tenantID, workflowID)
	if rec == nil {
		return Graph{}, ErrWorkflowNotFound
	}
	g, err := s.buildGraphLocked(rec)
	s.observeMetricsLocked(rec, s.deriveLocked(rec))
	if err != nil {
		var cycleErr *CycleError
		if errors.As(err, &cycleErr) {
			rec.derived.workflow.GraphInvalid = true
			rec.derived.workflow.GraphError = cycleErr.Error()
			return g, err
		}
		return g, err
	}
	return g, nil
}

func (s *Service) lookupLocked(tenantID, workflowID string) *record {
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(workflowID) == "" {
		return nil
	}
	return s.records[recordKey(tenantID, workflowID)]
}

// ExpireIdle marks idle non-terminal workflows timed out and returns the count.
func (s *Service) ExpireIdle() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expireIdleLocked(s.now())
}

func (s *Service) expireIdleLocked(now time.Time) int {
	expired := 0
	for _, rec := range s.records {
		last := rec.lastActivity
		if last.IsZero() {
			last = rec.createdAt
		}
		if now.Sub(last) <= s.idleTimeout {
			continue
		}
		state := s.deriveLocked(rec)
		if WorkflowTerminal(state.workflow.Status) {
			continue
		}
		rec.timedOut = true
		rec.dirty = true
		state = s.deriveLocked(rec)
		s.observeMetricsLocked(rec, state)
		expired++
	}
	return expired
}

func (s *Service) observeMetricsLocked(rec *record, state derivedState) {
	if s == nil || s.metrics == nil || rec == nil {
		return
	}
	if rec.metricsActive && WorkflowTerminal(state.workflow.Status) {
		rec.metricsActive = false
		if s.activeMetric > 0 {
			s.activeMetric--
		}
		s.metrics.SetActive(int(s.activeMetric))
	}
	if !rec.metricsTerminal && WorkflowTerminal(state.workflow.Status) {
		rec.metricsTerminal = true
		duration := state.workflow.UpdatedAt.Sub(state.workflow.CreatedAt)
		if duration < 0 {
			duration = 0
		}
		s.metrics.RecordWorkflowDuration(string(state.workflow.Status), duration)
	}
	if rec.metricsExecOutcome == nil {
		rec.metricsExecOutcome = make(map[string]string)
	}
	for id, exec := range state.executions {
		if !ExecutionTerminal(exec.Status) {
			continue
		}
		if rec.metricsExecOutcome[id] == string(exec.Status) {
			continue
		}
		rec.metricsExecOutcome[id] = string(exec.Status)
		s.metrics.IncExecution(string(exec.Status))
	}
}

func (s *Service) deriveLocked(rec *record) derivedState {
	if !rec.dirty {
		return rec.derived
	}
	events := make([]Event, 0, len(rec.events))
	for _, ev := range rec.events {
		events = append(events, ev)
	}
	sort.Slice(events, func(i, j int) bool {
		ti := effectiveEventTime(events[i], rec.createdAt)
		tj := effectiveEventTime(events[j], rec.createdAt)
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		ri, rj := eventTypeRank(events[i].EventType), eventTypeRank(events[j].EventType)
		if ri != rj {
			return ri < rj
		}
		return events[i].EventID < events[j].EventID
	})
	caps := s.capsFor(rec.tenantID)
	maxNodes := caps.MaxNodesPerWorkflow
	state := derivedState{
		workflow: Workflow{
			TenantID:   rec.tenantID,
			WorkflowID: rec.workflowID,
			Status:     WorkflowCreated,
			CreatedAt:  rec.createdAt,
			UpdatedAt:  rec.createdAt,
		},
		executions: make(map[string]*Execution),
		edges:      make(map[string]Edge),
		lastEvent:  rec.createdAt,
	}
	rejected := 0
	truncEvents := 0
	for _, ev := range events {
		t := effectiveEventTime(ev, rec.createdAt)
		if t.After(state.lastEvent) {
			state.lastEvent = t
		}
		if t.After(state.workflow.UpdatedAt) {
			state.workflow.UpdatedAt = t
		}
		if state.explicitTerminal && ev.EventType != EventWorkflowCompl &&
			ev.EventType != EventWorkflowFail && ev.EventType != EventWorkflowCancel {
			rejected++
			continue
		}
		if !applyEvent(&state, ev, maxNodes, &truncEvents) {
			rejected++
		}
	}
	if rec.timedOut && !state.explicitTerminal {
		state.workflow.Status = WorkflowTimedOut
	} else if !state.explicitTerminal {
		state.workflow.Status = deriveWorkflowStatus(state.executions)
	}
	state.workflow.Truncated = state.truncated || rec.timedOut
	state.rejected = rejected
	state.truncEvents = truncEvents
	s.illegalTotal += int64(rejected - rec.rejectedCount)
	rec.rejectedCount = rejected
	s.truncatedTotal += int64(truncEvents - rec.truncEventCount)
	rec.truncEventCount = truncEvents
	rec.derived = state
	rec.dirty = false
	return state
}

func applyEvent(state *derivedState, ev Event, maxNodes int, truncEvents *int) bool {
	ensureExec := func(id string) (*Execution, bool) {
		if id == "" {
			return nil, true
		}
		if exec, ok := state.executions[id]; ok {
			return exec, true
		}
		if len(state.executions) >= maxNodes {
			state.truncated = true
			*truncEvents++
			return nil, false
		}
		exec := &Execution{
			ExecutionID: id,
			WorkflowID:  state.workflow.WorkflowID,
			Status:      ExecutionPending,
			StartedAt:   effectiveEventTime(ev, state.workflow.CreatedAt),
		}
		state.executions[id] = exec
		return exec, true
	}
	switch ev.EventType {
	case EventWorkflowCompl, EventWorkflowFail, EventWorkflowCancel:
		target := WorkflowCompleted
		if ev.EventType == EventWorkflowFail {
			target = WorkflowFailed
		} else if ev.EventType == EventWorkflowCancel {
			target = WorkflowCancelled
		}
		if CanTransitionWorkflow(state.workflow.Status, target) == TransitionIllegal {
			return false
		}
		state.workflow.Status = target
		state.explicitTerminal = true
		return true
	case EventExecutionStart, EventTaskStart, EventExecutionEnd, EventTaskEnd:
		exec, ok := ensureExec(ev.ExecutionID)
		if !ok || exec == nil {
			return false
		}
		target := ExecutionRunning
		if ev.EventType == EventExecutionEnd || ev.EventType == EventTaskEnd {
			target = ExecutionCompleted
			if ev.Status != "" {
				target = ev.Status
			}
		} else if ev.Status != "" {
			target = ev.Status
		}
		if CanTransitionExecution(exec.Status, target) == TransitionIllegal {
			return false
		}
		mergeExecution(exec, ev)
		exec.Status = target
		if exec.StartedAt.IsZero() {
			exec.StartedAt = effectiveEventTime(ev, state.workflow.CreatedAt)
		}
		if ExecutionTerminal(target) && exec.EndedAt.IsZero() {
			exec.EndedAt = effectiveEventTime(ev, state.workflow.CreatedAt)
		}
		updateWorkflowFromExecutions(state)
		return true
	case EventHandoff:
		if ev.ExecutionID != "" {
			exec, ok := ensureExec(ev.ExecutionID)
			if !ok {
				return false
			}
			if exec != nil {
				if ev.Status != "" && CanTransitionExecution(exec.Status, ev.Status) != TransitionIllegal {
					mergeExecution(exec, ev)
					exec.Status = ev.Status
				} else {
					mergeExecution(exec, ev)
				}
			}
		}
		edge := Edge{Type: EdgeHandoff, Origin: OriginDeclared}
		if ev.Edge != nil {
			edge.From = ev.Edge.From
			edge.To = ev.Edge.To
			edge.Type = ev.Edge.Type
			edge.Origin = ev.Edge.Origin
			edge.TransferredTokens = ev.Edge.TransferredTokens
		} else {
			edge.From = ev.ParentExecutionID
			edge.To = ev.ExecutionID
		}
		if edge.From != "" && edge.To != "" {
			state.edges[edgeKey(edge)] = edge
		}
		updateWorkflowFromExecutions(state)
		return true
	case EventDependsOn:
		if ev.ExecutionID != "" {
			exec, ok := ensureExec(ev.ExecutionID)
			if !ok {
				return false
			}
			if exec != nil {
				mergeExecution(exec, ev)
			}
		}
		for _, dep := range ev.DependsOn {
			edge := Edge{From: dep, To: ev.ExecutionID, Type: EdgeDependency, Origin: OriginDeclared}
			state.edges[edgeKey(edge)] = edge
		}
		if ev.Edge != nil {
			edge := Edge{From: ev.Edge.From, To: ev.Edge.To, Type: ev.Edge.Type, Origin: ev.Edge.Origin, TransferredTokens: ev.Edge.TransferredTokens}
			state.edges[edgeKey(edge)] = edge
		}
		updateWorkflowFromExecutions(state)
		return true
	case EventEdge:
		if ev.ExecutionID != "" {
			exec, ok := ensureExec(ev.ExecutionID)
			if !ok {
				return false
			}
			if exec != nil {
				mergeExecution(exec, ev)
			}
		}
		if ev.Edge != nil {
			edge := Edge{From: ev.Edge.From, To: ev.Edge.To, Type: ev.Edge.Type, Origin: ev.Edge.Origin, TransferredTokens: ev.Edge.TransferredTokens}
			state.edges[edgeKey(edge)] = edge
		}
		updateWorkflowFromExecutions(state)
		return true
	}
	return false
}

func mergeExecution(exec *Execution, ev Event) {
	if ev.AgentID != "" {
		exec.AgentID = ev.AgentID
	}
	if ev.TaskID != "" {
		exec.TaskID = ev.TaskID
	}
	if ev.ParentExecutionID != "" {
		exec.ParentExecutionID = ev.ParentExecutionID
	}
	if ev.RetryOf != "" {
		exec.RetryOf = ev.RetryOf
	}
	if len(ev.DependsOn) > 0 {
		exec.DependsOn = uniqueSorted(append(exec.DependsOn, ev.DependsOn...))
	}
	if ev.Model != "" {
		exec.Model = ev.Model
	}
	if ev.Provider != "" {
		exec.Provider = ev.Provider
	}
	if ev.InputTokens > 0 {
		exec.InputTokens = ev.InputTokens
	}
	if ev.OutputTokens > 0 {
		exec.OutputTokens = ev.OutputTokens
	}
	if ev.CostMicroUSD > 0 {
		exec.CostMicroUSD = ev.CostMicroUSD
	}
	if ev.SavedCostMicroUSD > 0 {
		exec.SavedCostMicroUSD = ev.SavedCostMicroUSD
	}
	if ev.CacheHit {
		exec.CacheHit = true
	}
	if ev.LatencyMS > 0 {
		exec.LatencyMS = ev.LatencyMS
	}
	if ev.QueueWaitMS > 0 {
		exec.QueueWaitMS = ev.QueueWaitMS
	}
	if len(ev.MessageHashes) > 0 {
		exec.MessageHashes = append([]MessageHash(nil), ev.MessageHashes...)
	}
	if ev.InputHash != "" {
		exec.InputHash = ev.InputHash
	}
	if ev.OutputHash != "" {
		exec.OutputHash = ev.OutputHash
	}
	started := ev.StartedAt
	if started.IsZero() {
		started = ev.Timestamp
	}
	if !started.IsZero() && (exec.StartedAt.IsZero() || started.Before(exec.StartedAt)) {
		exec.StartedAt = started
	}
	if !ev.EndedAt.IsZero() {
		exec.EndedAt = ev.EndedAt
	}
}

func updateWorkflowFromExecutions(state *derivedState) {
	if state.explicitTerminal || state.workflow.Status != WorkflowCreated || len(state.executions) == 0 {
		return
	}
	state.workflow.Status = WorkflowRunning
}

func deriveWorkflowStatus(executions map[string]*Execution) WorkflowStatus {
	if len(executions) == 0 {
		return WorkflowCreated
	}
	anyFailed := false
	anyCancelled := false
	anyTimedOut := false
	allTerminal := true
	for _, exec := range executions {
		switch exec.Status {
		case ExecutionFailed:
			anyFailed = true
		case ExecutionCancelled:
			anyCancelled = true
		case ExecutionTimedOut:
			anyTimedOut = true
		}
		if !ExecutionTerminal(exec.Status) {
			allTerminal = false
		}
	}
	if anyFailed {
		return WorkflowFailed
	}
	if anyCancelled {
		return WorkflowCancelled
	}
	if anyTimedOut {
		return WorkflowTimedOut
	}
	if allTerminal {
		return WorkflowCompleted
	}
	return WorkflowRunning
}

func edgeKey(edge Edge) string {
	return edge.From + "\x00" + edge.To + "\x00" + string(edge.Type) + "\x00" + string(edge.Origin)
}

func effectiveEventTime(ev Event, fallback time.Time) time.Time {
	if !ev.Timestamp.IsZero() {
		return ev.Timestamp.UTC()
	}
	if !ev.StartedAt.IsZero() {
		return ev.StartedAt.UTC()
	}
	if !ev.EndedAt.IsZero() {
		return ev.EndedAt.UTC()
	}
	return fallback.UTC()
}

func eventTypeRank(eventType string) int {
	switch eventType {
	case EventExecutionStart, EventTaskStart:
		return 1
	case EventHandoff, EventDependsOn, EventEdge:
		return 2
	case EventExecutionEnd, EventTaskEnd:
		return 3
	case EventWorkflowCompl, EventWorkflowFail, EventWorkflowCancel:
		return 4
	default:
		return 2
	}
}

func eventFromIngestion(in ingestion.Event) Event {
	ev := Event{
		EventID:           in.EventID,
		EventType:         in.EventType,
		WorkflowID:        in.WorkflowID,
		TaskID:            in.TaskID,
		AgentID:           in.AgentID,
		ExecutionID:       in.ExecutionID,
		ParentExecutionID: in.ParentExecutionID,
		RetryOf:           in.RetryOf,
		Model:             in.Model,
		Provider:          in.Provider,
		InputTokens:       in.InputTokens,
		OutputTokens:      in.OutputTokens,
		CostMicroUSD:      in.CostMicroUSD,
		SavedCostMicroUSD: in.SavedCostMicroUSD,
		CacheHit:          in.CacheHit,
		LatencyMS:         in.LatencyMS,
		QueueWaitMS:       in.QueueWaitMS,
		Status:            ExecutionStatus(in.Status),
		InputHash:         in.InputHash,
		OutputHash:        in.OutputHash,
		Timestamp:         in.Timestamp,
		StartedAt:         in.StartedAt,
		EndedAt:           in.EndedAt,
	}
	if len(in.DependsOn) > 0 {
		ev.DependsOn = append([]string(nil), in.DependsOn...)
	}
	if len(in.MessageHashes) > 0 {
		ev.MessageHashes = make([]MessageHash, 0, len(in.MessageHashes))
		for _, h := range in.MessageHashes {
			ev.MessageHashes = append(ev.MessageHashes, MessageHash{Hash: h.Hash, Tokens: h.Tokens})
		}
	}
	if in.Edge != nil {
		ev.Edge = &Edge{
			From: in.Edge.From, To: in.Edge.To, Type: EdgeType(in.Edge.Type),
			Origin: EdgeOrigin(in.Edge.Origin), TransferredTokens: in.Edge.TransferredTokens,
		}
	}
	return ev
}

func (s *Service) evictIfNeededLocked() {
	for len(s.records) > s.maxInMemory {
		var victim *record
		for _, rec := range s.records {
			if victim == nil || rec.touchSeq < victim.touchSeq {
				victim = rec
			}
		}
		if victim == nil {
			return
		}
		delete(s.records, recordKey(victim.tenantID, victim.workflowID))
		victim.evicted = true
		state := s.deriveLocked(victim)
		s.observeMetricsLocked(victim, state)
		if victim.metricsActive {
			victim.metricsActive = false
			if s.activeMetric > 0 {
				s.activeMetric--
			}
			if s.metrics != nil {
				s.metrics.SetActive(int(s.activeMetric))
			}
		}
		s.evictedTotal++
		if s.evictor != nil {
			snap := Snapshot{Workflow: state.workflow}
			for _, exec := range state.executions {
				snap.Executions = append(snap.Executions, cloneExecution(exec))
			}
			sort.Slice(snap.Executions, func(i, j int) bool { return snap.Executions[i].ExecutionID < snap.Executions[j].ExecutionID })
			for _, edge := range state.edges {
				snap.Edges = append(snap.Edges, edge)
			}
			sort.Slice(snap.Edges, func(i, j int) bool { return edgeKey(snap.Edges[i]) < edgeKey(snap.Edges[j]) })
			if err := s.evictor.PersistWorkflow(context.Background(), snap); err != nil {
				s.evictionErrorTotal++
			}
		}
	}
}

func normalizeLimit(limit int) int {
	if limit <= 0 {
		return 50
	}
	if limit > 200 {
		return 200
	}
	return limit
}

func encodeCursor(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}

func decodeCursor(cursor string) (string, error) {
	cursor = strings.TrimSpace(cursor)
	if cursor == "" {
		return "", nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", fmt.Errorf("%w: invalid cursor", ingestion.ErrInvalidEvent)
	}
	return string(raw), nil
}

func cloneExecution(exec *Execution) Execution {
	out := *exec
	out.DependsOn = append([]string(nil), exec.DependsOn...)
	out.MessageHashes = append([]MessageHash(nil), exec.MessageHashes...)
	return out
}

func uniqueSorted(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

// IllegalTransitions returns the count of rejected illegal transitions.
func (s *Service) IllegalTransitions() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.illegalTotal
}

// TruncatedCount returns the total number of cap-truncated events.
func (s *Service) TruncatedCount() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.truncatedTotal
}

// EvictedCount returns the total number of evicted workflows.
func (s *Service) EvictedCount() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.evictedTotal
}

// EvictionErrors returns the number of failed eviction persists.
func (s *Service) EvictionErrors() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.evictionErrorTotal
}

// InMemoryWorkflows returns the current bounded state size.
func (s *Service) InMemoryWorkflows() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.records)
}

// SaveEvaluation persists an evaluation through the configured sink.
func (s *Service) SaveEvaluation(ctx context.Context, result EvaluationResult) error {
	if sink, ok := s.evictor.(EvaluationSink); ok {
		return sink.SaveEvaluation(ctx, result)
	}
	return nil
}
