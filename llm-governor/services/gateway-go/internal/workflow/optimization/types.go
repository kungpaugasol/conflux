package optimization

import (
	"context"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/workflow"
)

const (
	TypeDuplicateSuppression = "duplicate_suppression"
	TypeModelRouting         = "model_routing"
	TypeConsolidation        = "consolidation"
	TypeParallelization      = "parallelization"
	TypeHandoffReduction     = "handoff_reduction"
	TypeAdvisory             = "advisory"
)

const (
	StatusPending    = "pending"
	StatusApproved   = "approved"
	StatusRejected   = "rejected"
	StatusApplied    = "applied"
	StatusRolledBack = "rolled_back"
)

type Record struct {
	workflow.Recommendation
	TenantID                  string           `json:"tenant_id"`
	WorkflowID                string           `json:"workflow_id"`
	Status                    string           `json:"status"`
	Decision                  string           `json:"decision,omitempty"`
	Actor                     string           `json:"actor,omitempty"`
	Reason                    string           `json:"reason,omitempty"`
	RefusalReason             string           `json:"refusal_reason,omitempty"`
	PolicyVersion             string           `json:"policy_version,omitempty"`
	PolicySnapshotSHA         string           `json:"policy_snapshot_sha256,omitempty"`
	PreviousPolicyVersion     string           `json:"previous_policy_version,omitempty"`
	PreviousPolicySnapshotSHA string           `json:"previous_policy_snapshot_sha256,omitempty"`
	Holdout                   bool             `json:"holdout,omitempty"`
	DirectiveID               string           `json:"directive_id,omitempty"`
	ApprovedBy                string           `json:"approved_by,omitempty"`
	Decisions                 []DecisionRecord `json:"decisions,omitempty"`
	CreatedAt                 time.Time        `json:"created_at"`
	DecidedAt                 time.Time        `json:"decided_at,omitempty"`
	AppliedAt                 time.Time        `json:"applied_at,omitempty"`
	RolledBackAt              time.Time        `json:"rolled_back_at,omitempty"`
}

type DecisionRecord struct {
	DecisionID        string    `json:"decision_id"`
	TenantID          string    `json:"tenant_id"`
	WorkflowID        string    `json:"workflow_id"`
	RecommendationID  string    `json:"recommendation_id"`
	Decision          string    `json:"decision"`
	Actor             string    `json:"actor"`
	ActorKeyID        string    `json:"actor_key_id,omitempty"`
	Reason            string    `json:"reason,omitempty"`
	Via               string    `json:"via,omitempty"`
	AnalyzerVersion   string    `json:"analyzer_version"`
	RuleSetVersion    string    `json:"rule_set_version"`
	InputGraphHash    string    `json:"input_graph_hash"`
	PolicyVersion     string    `json:"policy_version,omitempty"`
	PolicySnapshotSHA string    `json:"policy_snapshot_sha256,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
}

type Directive struct {
	DirectiveID       string            `json:"directive_id"`
	TenantID          string            `json:"tenant_id"`
	WorkflowID        string            `json:"workflow_id"`
	RecommendationID  string            `json:"recommendation_id"`
	Type              string            `json:"type"`
	Summary           string            `json:"directive"`
	Status            string            `json:"status"`
	PolicyVersion     string            `json:"policy_version,omitempty"`
	PolicySnapshotSHA string            `json:"policy_snapshot_sha256,omitempty"`
	Evidence          []string          `json:"evidence,omitempty"`
	Details           map[string]string `json:"details,omitempty"`
	CreatedAt         time.Time         `json:"created_at"`
	RolledBackAt      time.Time         `json:"rolled_back_at,omitempty"`
}

type AuditEmitter interface {
	EmitEvent(events.Event) error
}

type AuditSinkFunc func(events.Event) error

func (f AuditSinkFunc) EmitEvent(ev events.Event) error { return f(ev) }

type SnapshotStore interface {
	SnapshotConfig(ctx context.Context, kind string, body []byte) (string, error)
}

type PersistentStore interface {
	SaveRecommendation(ctx context.Context, rec Record) error
	SaveDecision(ctx context.Context, dec DecisionRecord) error
	SaveDirective(ctx context.Context, directive Directive) error
}
