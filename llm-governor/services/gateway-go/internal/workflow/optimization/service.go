package optimization

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
)

var (
	ErrNotFound                 = errors.New("recommendation not found")
	ErrAlreadyDecided           = errors.New("recommendation already decided")
	ErrSeparationOfDuties       = errors.New("ingesting key cannot approve its recommendations")
	ErrDependenciesNotPreserved = errors.New("proposed directive does not preserve declared dependencies")
	ErrNotApplied               = errors.New("recommendation is not applied")
	ErrWorkflowNotAvailable     = errors.New("workflow state unavailable")
)

type Options struct {
	Now           func() time.Time
	Policy        *PolicyBridge
	Router        *routing.DeterministicRouter
	Audit         AuditEmitter
	SnapshotStore SnapshotStore
	Persistent    PersistentStore
	Workflow      *workflow.Service
}

type Service struct {
	mu          sync.Mutex
	now         func() time.Time
	policy      *PolicyBridge
	router      *routing.DeterministicRouter
	audit       AuditEmitter
	auditLog    []events.Event
	snapshots   SnapshotStore
	memorySnaps map[string][]byte
	persistent  PersistentStore
	workflow    *workflow.Service
	records     map[string]*Record
	directives  map[string]*Directive
	decisionSeq uint64
}

func NewService(opts Options) *Service {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	policy := opts.Policy
	if policy == nil {
		policy = NewPolicyBridge()
	}
	return &Service{
		now:         now,
		policy:      policy,
		router:      opts.Router,
		audit:       opts.Audit,
		snapshots:   opts.SnapshotStore,
		memorySnaps: make(map[string][]byte),
		persistent:  opts.Persistent,
		workflow:    opts.Workflow,
		records:     make(map[string]*Record),
		directives:  make(map[string]*Directive),
	}
}

func (s *Service) PolicyBridge() *PolicyBridge {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.policy
}

func (s *Service) SetPolicy(tenantID string, p Policy) error {
	if s == nil {
		return nil
	}
	return s.policy.SetPolicy(tenantID, p)
}

func (s *Service) SetPolicyJSON(tenantID string, data []byte) error {
	p, err := ParsePolicy(data)
	if err != nil {
		return err
	}
	return s.SetPolicy(tenantID, p)
}

func (s *Service) SetRouter(router *routing.DeterministicRouter) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.router = router
	s.mu.Unlock()
}

func (s *Service) SetAuditEmitter(emitter AuditEmitter) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.audit = emitter
	s.mu.Unlock()
}

func (s *Service) SetSnapshotStore(store SnapshotStore) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.snapshots = store
	s.mu.Unlock()
}

func (s *Service) SetPersistentStore(store PersistentStore) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.persistent = store
	s.mu.Unlock()
}

func (s *Service) SetWorkflowService(wf *workflow.Service) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.workflow = wf
	s.mu.Unlock()
}

func (s *Service) AuditEvents() []events.Event {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]events.Event(nil), s.auditLog...)
}

func recordKey(tenantID, workflowID, recID string) string {
	return tenantID + "\x00" + workflowID + "\x00" + recID
}

func (s *Service) SaveEvaluationRecommendations(ctx context.Context, tenantID, workflowID string, result workflow.EvaluationResult) ([]Record, error) {
	if s == nil {
		return nil, errors.New("optimization service unavailable")
	}
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return nil, workflow.ErrTenantRequired
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UTC()
	created := make([]Record, 0, len(result.Recommendations))
	for _, raw := range result.Recommendations {
		rec := raw
		if rec.RecommendationID == "" {
			rec.RecommendationID = fmt.Sprintf("rec-%d", len(s.records)+1)
		}
		if rec.AnalyzerVersion == "" {
			rec.AnalyzerVersion = result.AnalyzerVersion
		}
		if rec.RuleSetVersion == "" {
			rec.RuleSetVersion = result.RuleSetVersion
		}
		rec = NormalizeRecommendation(rec, result, workflow.Graph{})
		if rec.Directive == "" {
			rec.Directive = truncateString(rec.ProposedStrategy, 256)
		} else {
			rec.Directive = truncateString(rec.Directive, 512)
		}
		key := recordKey(tenantID, workflowID, rec.RecommendationID)
		if existing, ok := s.records[key]; ok {
			existing.Recommendation = rec
			if err := s.persistRecommendationLocked(ctx, existing); err != nil {
				return nil, err
			}
			continue
		}
		record := &Record{
			Recommendation: rec,
			TenantID:       tenantID,
			WorkflowID:     workflowID,
			Status:         StatusPending,
			CreatedAt:      now,
		}
		s.records[key] = record
		if err := s.persistRecommendationLocked(ctx, record); err != nil {
			return nil, err
		}
		s.emitLocked(ctx, events.EventTypeWorkflowRecommendationCreated, record, "created", "analyzer", "", "analyzer", record.PolicyVersion, record.PolicySnapshotSHA)
		created = append(created, *record)
		if err := s.maybeAutoApplyLocked(ctx, record); err != nil {
			record.RefusalReason = err.Error()
		}
	}
	return created, nil
}

func (s *Service) maybeAutoApplyLocked(ctx context.Context, rec *Record) error {
	if rec == nil || rec.Status != StatusPending {
		return nil
	}
	if rec.ApprovalLevel != workflow.ApprovalPolicyAutomated {
		return nil
	}
	policy := s.policy.PolicyFor(rec.TenantID)
	if !policy.AutoApply {
		return nil
	}
	if err := policy.Check(rec.Recommendation); err != nil {
		return err
	}
	if rec.ExecutionMode == workflow.ModeOrchestratorDirective {
		if err := s.checkDependenciesLocked(rec); err != nil {
			return err
		}
	}
	record := s.newDecisionLocked(rec, "approved", "policy", "policy", "POLICY_AUTOMATED", "authorized by tenant workflow optimization policy", rec.PolicyVersion, rec.PolicySnapshotSHA)
	if err := s.persistDecisionLocked(ctx, record); err != nil {
		return err
	}
	rec.Decisions = append(rec.Decisions, record)
	rec.Decision = "approved"
	rec.Actor = "policy"
	rec.ApprovedBy = "policy"
	rec.Reason = "POLICY_AUTOMATED"
	rec.DecidedAt = s.now().UTC()
	s.emitLocked(ctx, events.EventTypeWorkflowRecommendationApproved, rec, "approved", "policy", "POLICY_AUTOMATED", "policy", rec.PolicyVersion, rec.PolicySnapshotSHA)
	return s.applyLocked(ctx, rec, "policy", "POLICY_AUTOMATED", "policy_automated", policy)
}

func (s *Service) Approve(ctx context.Context, tenantID, recommendationID, actorKeyID, reason string) (Record, error) {
	if s == nil {
		return Record{}, errors.New("optimization service unavailable")
	}
	actorKeyID = strings.TrimSpace(actorKeyID)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.findRecommendationLocked(tenantID, recommendationID)
	if err != nil {
		return Record{}, err
	}
	if rec.Decision != "" || rec.Status != StatusPending {
		return Record{}, ErrAlreadyDecided
	}
	if actorKeyID != "" && s.workflow != nil {
		for _, ingestKey := range s.workflow.IngestActorKeys(tenantID, rec.WorkflowID) {
			if ingestKey == actorKeyID {
				return Record{}, ErrSeparationOfDuties
			}
		}
	}
	policy := s.policy.PolicyFor(tenantID)
	if err := policy.Check(rec.Recommendation); err != nil {
		return Record{}, err
	}
	if rec.ExecutionMode == workflow.ModeOrchestratorDirective {
		if err := s.checkDependenciesLocked(rec); err != nil {
			return Record{}, err
		}
	}
	decision := s.newDecisionLocked(rec, "approved", actorKeyID, actorKeyID, "human", reason, rec.PolicyVersion, rec.PolicySnapshotSHA)
	if err := s.persistDecisionLocked(ctx, decision); err != nil {
		return Record{}, err
	}
	rec.Decisions = append(rec.Decisions, decision)
	rec.Decision = "approved"
	rec.Actor = actorKeyID
	rec.ApprovedBy = actorKeyID
	rec.Reason = reason
	rec.DecidedAt = s.now().UTC()
	rec.Status = StatusApproved
	if err := s.persistRecommendationLocked(ctx, rec); err != nil {
		return Record{}, err
	}
	s.emitLocked(ctx, events.EventTypeWorkflowRecommendationApproved, rec, "approved", actorKeyID, reason, "human", rec.PolicyVersion, rec.PolicySnapshotSHA)
	if err := s.applyLocked(ctx, rec, actorKeyID, "human", reason, policy); err != nil {
		return Record{}, err
	}
	return *rec, nil
}

func (s *Service) Reject(ctx context.Context, tenantID, recommendationID, actorKeyID, reason string) (Record, error) {
	if s == nil {
		return Record{}, errors.New("optimization service unavailable")
	}
	actorKeyID = strings.TrimSpace(actorKeyID)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.findRecommendationLocked(tenantID, recommendationID)
	if err != nil {
		return Record{}, err
	}
	if rec.Decision != "" || rec.Status != StatusPending {
		return Record{}, ErrAlreadyDecided
	}
	decision := s.newDecisionLocked(rec, "rejected", actorKeyID, actorKeyID, "human", reason, rec.PolicyVersion, rec.PolicySnapshotSHA)
	if err := s.persistDecisionLocked(ctx, decision); err != nil {
		return Record{}, err
	}
	rec.Decisions = append(rec.Decisions, decision)
	rec.Decision = "rejected"
	rec.Actor = actorKeyID
	rec.Reason = reason
	rec.DecidedAt = s.now().UTC()
	rec.Status = StatusRejected
	if err := s.persistRecommendationLocked(ctx, rec); err != nil {
		return Record{}, err
	}
	s.emitLocked(ctx, events.EventTypeWorkflowRecommendationRejected, rec, "rejected", actorKeyID, reason, "human", rec.PolicyVersion, rec.PolicySnapshotSHA)
	return *rec, nil
}

func (s *Service) Rollback(ctx context.Context, tenantID, recommendationID, actorKeyID, reason string) (Record, error) {
	if s == nil {
		return Record{}, errors.New("optimization service unavailable")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.findRecommendationLocked(tenantID, recommendationID)
	if err != nil {
		return Record{}, err
	}
	if rec.Status != StatusApplied {
		return Record{}, ErrNotApplied
	}
	if err := s.rollbackLocked(ctx, rec, actorKeyID, reason); err != nil {
		return Record{}, err
	}
	return *rec, nil
}

func (s *Service) AutomaticRollback(ctx context.Context, tenantID, workflowID, reason string) ([]Record, error) {
	return s.RollbackByRegression(ctx, tenantID, workflowID, reason)
}

func (s *Service) RollbackForRegression(ctx context.Context, tenantID, workflowID, reason string) ([]Record, error) {
	return s.RollbackByRegression(ctx, tenantID, workflowID, reason)
}

func (s *Service) RollbackByRegression(ctx context.Context, tenantID, workflowID, reason string) ([]Record, error) {
	if s == nil {
		return nil, errors.New("optimization service unavailable")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0)
	for key, rec := range s.records {
		if rec.TenantID != tenantID || rec.Status != StatusApplied {
			continue
		}
		if workflowID != "" && rec.WorkflowID != workflowID {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]Record, 0, len(keys))
	for _, key := range keys {
		rec := s.records[key]
		if err := s.rollbackLocked(ctx, rec, "regression:session-e", reason); err != nil {
			return out, err
		}
		out = append(out, *rec)
	}
	return out, nil
}

func (s *Service) rollbackLocked(ctx context.Context, rec *Record, actor, reason string) error {
	snapshot := routing.PolicySnapshot{
		PolicyVersion: rec.PreviousPolicyVersion,
		SHA256:        rec.PreviousPolicySnapshotSHA,
	}
	if s.router != nil {
		snap, err := s.router.RemoveWorkflowOverlay(rec.RecommendationID)
		if err != nil {
			return err
		}
		snapshot = snap
	}
	if snapshot.SHA256 != "" && len(snapshot.Body) > 0 {
		if err := s.saveSnapshotLocked(ctx, snapshot.SHA256, snapshot.Body); err != nil {
			return err
		}
	}
	if rec.DirectiveID != "" {
		key := rec.TenantID + "\x00" + rec.WorkflowID + "\x00" + rec.DirectiveID
		if directive, ok := s.directives[key]; ok {
			directive.Status = StatusRolledBack
			directive.RolledBackAt = s.now().UTC()
			if s.persistent != nil {
				_ = s.persistent.SaveDirective(ctx, *directive)
			}
		}
	}
	rec.Status = StatusRolledBack
	rec.RolledBackAt = s.now().UTC()
	rec.PolicyVersion = snapshot.PolicyVersion
	rec.PolicySnapshotSHA = snapshot.SHA256
	rec.Reason = reason
	decision := s.newDecisionLocked(rec, "rolled_back", actor, actor, "rollback", reason, rec.PolicyVersion, rec.PolicySnapshotSHA)
	if s.persistent != nil {
		_ = s.persistent.SaveDecision(ctx, decision)
	}
	rec.Decisions = append(rec.Decisions, decision)
	if err := s.persistRecommendationLocked(ctx, rec); err != nil {
		return err
	}
	s.emitLocked(ctx, events.EventTypeWorkflowRecommendationRollback, rec, "rolled_back", actor, reason, "rollback", rec.PolicyVersion, rec.PolicySnapshotSHA)
	return nil
}

func (s *Service) checkDependenciesLocked(rec *Record) error {
	if s.workflow == nil {
		if rec.ProposedGraph == nil {
			return nil
		}
		return ErrWorkflowNotAvailable
	}
	original, err := s.workflow.Graph(context.Background(), rec.TenantID, rec.WorkflowID)
	if err != nil {
		return ErrWorkflowNotAvailable
	}
	proposed := original
	if rec.ProposedGraph != nil {
		proposed = *rec.ProposedGraph
	}
	if !workflow.PreservesDependencies(original, proposed) {
		return ErrDependenciesNotPreserved
	}
	return nil
}

func (s *Service) applyLocked(ctx context.Context, rec *Record, actor, via, reason string, policy Policy) error {
	now := s.now().UTC()
	rec.Holdout = routing.Holdout(rec.WorkflowID, policy.HoldoutFractionBps())
	rec.PreviousPolicyVersion = rec.PolicyVersion
	rec.PreviousPolicySnapshotSHA = rec.PolicySnapshotSHA
	if s.router != nil {
		if rec.PreviousPolicyVersion == "" {
			rec.PreviousPolicyVersion = s.router.PolicyVersion()
			rec.PreviousPolicySnapshotSHA = s.router.PolicyConfigSHA256()
		}
	}
	overlay := routing.WorkflowOverlayConfig{
		ID:                 rec.RecommendationID,
		Type:               rec.Type,
		TenantID:           rec.TenantID,
		AgentID:            rec.TargetAgentID,
		TaskType:           rec.TargetTaskType,
		Model:              rec.TargetModel,
		HoldoutFractionBps: policy.HoldoutFractionBps(),
	}
	var snapshot routing.PolicySnapshot
	if s.router != nil {
		snap, err := s.router.ApplyWorkflowOverlay(overlay)
		if err != nil {
			return err
		}
		snapshot = snap
		if err := s.saveSnapshotLocked(ctx, snapshot.SHA256, snapshot.Body); err != nil {
			return err
		}
	} else {
		body, _ := json.Marshal(overlay)
		sum := sha256.Sum256(body)
		sha := hex.EncodeToString(sum[:])
		version := "workflow-overlay-" + sha[:12]
		snapshot = routing.PolicySnapshot{PolicyVersion: version, SHA256: sha, Body: body}
		s.memorySnaps[sha] = body
	}
	rec.PolicyVersion = snapshot.PolicyVersion
	rec.PolicySnapshotSHA = snapshot.SHA256
	if rec.ExecutionMode == workflow.ModeOrchestratorDirective {
		directive := &Directive{
			DirectiveID:       "dir-" + rec.RecommendationID,
			TenantID:          rec.TenantID,
			WorkflowID:        rec.WorkflowID,
			RecommendationID:  rec.RecommendationID,
			Type:              rec.Type,
			Summary:           truncateString(rec.Directive, 512),
			Status:            "active",
			PolicyVersion:     rec.PolicyVersion,
			PolicySnapshotSHA: rec.PolicySnapshotSHA,
			Evidence:          append([]string(nil), rec.Evidence...),
			Details: map[string]string{
				"execution_mode": rec.ExecutionMode,
				"agent_id":       rec.TargetAgentID,
				"task_type":      rec.TargetTaskType,
			},
			CreatedAt: now,
		}
		if directive.Summary == "" {
			directive.Summary = truncateString(rec.ProposedStrategy, 256)
		}
		key := rec.TenantID + "\x00" + rec.WorkflowID + "\x00" + directive.DirectiveID
		s.directives[key] = directive
		rec.DirectiveID = directive.DirectiveID
		if s.persistent != nil {
			_ = s.persistent.SaveDirective(ctx, *directive)
		}
	}
	rec.Status = StatusApplied
	rec.AppliedAt = now
	appliedDecision := s.newDecisionLocked(rec, "applied", actor, actor, via, reason, rec.PolicyVersion, rec.PolicySnapshotSHA)
	if s.persistent != nil {
		_ = s.persistent.SaveDecision(ctx, appliedDecision)
	}
	rec.Decisions = append(rec.Decisions, appliedDecision)
	if err := s.persistRecommendationLocked(ctx, rec); err != nil {
		return err
	}
	s.emitLocked(ctx, events.EventTypeWorkflowRecommendationApplied, rec, "applied", actor, reason, via, rec.PolicyVersion, rec.PolicySnapshotSHA)
	return nil
}

func (s *Service) saveSnapshotLocked(ctx context.Context, sha string, body []byte) error {
	if len(body) == 0 {
		return nil
	}
	if s.snapshots != nil {
		if _, err := s.snapshots.SnapshotConfig(ctx, "policy", body); err != nil {
			return err
		}
		return nil
	}
	s.memorySnaps[sha] = append([]byte(nil), body...)
	return nil
}

func (s *Service) newDecisionLocked(rec *Record, decision, actor, actorKeyID, via, reason, policyVersion, snapshotSHA string) DecisionRecord {
	s.decisionSeq++
	return DecisionRecord{
		DecisionID:        fmt.Sprintf("dec-%s-%d", rec.RecommendationID, s.decisionSeq),
		TenantID:          rec.TenantID,
		WorkflowID:        rec.WorkflowID,
		RecommendationID:  rec.RecommendationID,
		Decision:          decision,
		Actor:             actor,
		ActorKeyID:        actorKeyID,
		Reason:            reason,
		Via:               via,
		AnalyzerVersion:   rec.AnalyzerVersion,
		RuleSetVersion:    rec.RuleSetVersion,
		InputGraphHash:    rec.InputGraphHash,
		PolicyVersion:     policyVersion,
		PolicySnapshotSHA: snapshotSHA,
		CreatedAt:         s.now().UTC(),
	}
}

func (s *Service) persistRecommendationLocked(ctx context.Context, rec *Record) error {
	if s.persistent == nil || rec == nil {
		return nil
	}
	return s.persistent.SaveRecommendation(ctx, *rec)
}

func (s *Service) persistDecisionLocked(ctx context.Context, dec DecisionRecord) error {
	if s.persistent == nil {
		return nil
	}
	return s.persistent.SaveDecision(ctx, dec)
}

func (s *Service) emitLocked(ctx context.Context, eventType string, rec *Record, decision, actor, reason, via, policyVersion, snapshotSHA string) {
	if rec == nil {
		return
	}
	ev := events.Event{
		EventSchemaVersion: events.EventSchemaVersion,
		TenantID:           rec.TenantID,
		KeyID:              actor,
		Timestamp:          s.now().UTC(),
		EventType:          eventType,
		RequestID:          rec.RecommendationID,
		WorkflowID:         rec.WorkflowID,
		RecommendationID:   rec.RecommendationID,
		DirectiveID:        rec.DirectiveID,
		Decision:           decision,
		Actor:              actor,
		Reason:             reason,
		AnalyzerVersion:    rec.AnalyzerVersion,
		RuleSetVersion:     rec.RuleSetVersion,
		InputGraphHash:     rec.InputGraphHash,
		PolicySnapshot:     snapshotSHA,
		Holdout:            rec.Holdout,
		Versions: events.Versions{
			PolicyVersion: policyVersion,
		},
	}
	normalized, err := events.NewEvent(ev)
	if err != nil {
		normalized = ev
	}
	s.auditLog = append(s.auditLog, normalized)
	if s.audit != nil {
		_ = s.audit.EmitEvent(normalized)
	}
	_ = ctx
}

func (s *Service) findRecommendationLocked(tenantID, recommendationID string) (*Record, error) {
	tenantID = strings.TrimSpace(tenantID)
	recommendationID = strings.TrimSpace(recommendationID)
	if tenantID == "" || recommendationID == "" {
		return nil, ErrNotFound
	}
	var match *Record
	for _, rec := range s.records {
		if rec.TenantID != tenantID || rec.RecommendationID != recommendationID {
			continue
		}
		if match == nil || rec.WorkflowID < match.WorkflowID {
			match = rec
		}
	}
	if match == nil {
		return nil, ErrNotFound
	}
	return match, nil
}

func (s *Service) ListRecommendations(ctx context.Context, tenantID, workflowID string) ([]Record, error) {
	_ = ctx
	if s == nil {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Record, 0)
	for _, rec := range s.records {
		if rec.TenantID != tenantID || rec.WorkflowID != workflowID {
			continue
		}
		out = append(out, *rec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RecommendationID < out[j].RecommendationID })
	return out, nil
}

func (s *Service) GetRecommendation(ctx context.Context, tenantID, recommendationID string) (Record, error) {
	_ = ctx
	if s == nil {
		return Record{}, ErrNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, err := s.findRecommendationLocked(tenantID, recommendationID)
	if err != nil {
		return Record{}, err
	}
	return *rec, nil
}

func (s *Service) ListDirectives(ctx context.Context, tenantID, workflowID string) ([]Directive, error) {
	_ = ctx
	if s == nil {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Directive, 0)
	for _, directive := range s.directives {
		if directive.TenantID != tenantID || directive.WorkflowID != workflowID || directive.Status != "active" {
			continue
		}
		out = append(out, *directive)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DirectiveID < out[j].DirectiveID })
	return out, nil
}

func (s *Service) WorkflowDedupeActive(tenantID, workflowID, agentID, taskID string) bool {
	if s == nil || strings.TrimSpace(workflowID) == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.records {
		if rec.TenantID != tenantID || rec.WorkflowID != workflowID {
			continue
		}
		if rec.Status != StatusApplied || rec.Type != TypeDuplicateSuppression {
			continue
		}
		if rec.Holdout {
			continue
		}
		if rec.TargetAgentID != "" && rec.TargetAgentID != agentID {
			continue
		}
		if rec.TargetTaskType != "" && rec.TargetTaskType != taskID {
			continue
		}
		return true
	}
	return false
}

func (s *Service) SnapshotBody(sha string) ([]byte, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.memorySnaps[sha]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), body...), true
}
