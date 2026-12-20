// Package events defines the Phase 7 observability event schema, durable local
// WAL, bounded non-blocking writer, and Postgres shipper.
//
// Event schema is versioned by event_schema_version (currently 2). The schema
// is append-only: fields may be added in later versions, but existing field
// names, meanings, and types must never be removed, renumbered, or reused.
// Never record API keys, Authorization headers, prompt text, or response
// content. Hashes and key identifiers only.
//
// Event type classification:
//   - audit class: request.*, policy.*, routing.*, usage.*, admin.*, audit.*,
//     security.*; durable, must not be silently dropped in fail_closed mode.
//   - telemetry class: cache.*, provider.*, telemetry.*, embedding.*,
//     advisor.*; lossy, always droppable.
package events

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// EventSchemaVersion is the current event schema version.
const EventSchemaVersion uint32 = 2

// Event classes.
const (
	ClassAudit     = "audit"
	ClassTelemetry = "telemetry"
)

// Event type constants.
const (
	EventTypePolicyDecision  = "policy.decision"
	EventTypeRoutingDecision = "routing.decision"
	EventTypeUsage           = "usage.record"
	EventTypeCacheOutcome    = "cache.outcome"
	EventTypeProviderOutcome = "provider.outcome"
	EventTypeAdminCache      = "admin.cache_invalidate"
	EventTypeAdminRetention  = "admin.retention"
	EventTypeAuditGap        = "audit.gap"
	EventTypeTelemetry       = "telemetry.metric"

	EventTypeWorkflowRecommendationCreated  = "workflow.recommendation.created"
	EventTypeWorkflowRecommendationApproved = "workflow.recommendation.approved"
	EventTypeWorkflowRecommendationRejected = "workflow.recommendation.rejected"
	EventTypeWorkflowRecommendationApplied  = "workflow.recommendation.applied"
	EventTypeWorkflowRecommendationRollback = "workflow.recommendation.rolled_back"
)

// Cache outcome values.
const (
	CacheMiss     = "miss"
	CacheExact    = "exact"
	CacheSemantic = "semantic"
	CacheBypass   = "bypass"
	CacheSkip     = "skip"
)

// Validation errors.
var (
	ErrInvalidEvent   = errors.New("events: invalid event")
	ErrMissingRouting = errors.New("events: routing event missing required version field")
)

// Usage is estimated or actual token usage and cost in integer micro-USD.
type Usage struct {
	PromptTokens     int   `json:"prompt_tokens"`
	CompletionTokens int   `json:"completion_tokens"`
	CostMicros       int64 `json:"cost_micros"`
}

// Latency holds request latency components in microseconds.
type Latency struct {
	TotalMicros            int64 `json:"total_micros"`
	TimeToFirstTokenMicros int64 `json:"time_to_first_token_micros"`
	ProviderMicros         int64 `json:"provider_micros"`
}

// RoutingDecisionSummary is the compact routing decision stored on an event.
type RoutingDecisionSummary struct {
	Strategy                   string   `json:"strategy"`
	Reason                     string   `json:"reason"`
	FallbackChain              []string `json:"fallback_chain"`
	AdvisorUsed                bool     `json:"advisor_used"`
	AdvisorMode                string   `json:"advisor_mode,omitempty"`
	AdvisorRecommendedProvider string   `json:"advisor_recommended_provider,omitempty"`
	AdvisorRecommendedModel    string   `json:"advisor_recommended_model,omitempty"`
	CounterfactualCostMicros   int64    `json:"counterfactual_cost_micros,omitempty"`
	AdvisorModelVersion        string   `json:"advisor_model_version"`
	Confidence                 float64  `json:"confidence"`
}

// AdminAction describes an administrative action event.
type AdminAction struct {
	Action      string `json:"action"`
	Actor       string `json:"actor,omitempty"`
	Scope       string `json:"scope,omitempty"`
	Target      string `json:"target,omitempty"`
	RangeStart  string `json:"range_start,omitempty"`
	RangeEnd    string `json:"range_end,omitempty"`
	RowsDropped int64  `json:"rows_dropped,omitempty"`
}

// PolicyDecisionRecord is one governance stage decision.
type PolicyDecisionRecord struct {
	Stage   string `json:"stage"`
	Allowed bool   `json:"allowed"`
	Code    string `json:"code"`
}

// CacheOutcome fields.
type CacheOutcome struct {
	Outcome    string `json:"outcome"`
	SkipReason string `json:"skip_reason,omitempty"`
}

// ProviderOutcome fields.
type ProviderOutcome struct {
	Status    int    `json:"status"`
	ErrorKind string `json:"error_kind,omitempty"`
	Retries   int    `json:"retries"`
}

// Versions records configuration, model, and build versions.
type Versions struct {
	PolicyVersion         string `json:"policy_version"`
	PricingVersion        string `json:"pricing_version"`
	FeatureSchemaVersion  uint32 `json:"feature_schema_version"`
	EmbeddingModelVersion string `json:"embedding_model_version"`
	AdvisorModelVersion   string `json:"advisor_model_version"`
	GatewayBuild          string `json:"gateway_build"`
}

// Features is the typed training-bridge features snapshot. It contains counts,
// bounds, and tags only; never prompt or response content.
type Features struct {
	FeatureSchemaVersion       uint32   `json:"feature_schema_version"`
	PromptTokensLowerBound     uint32   `json:"prompt_tokens_lower_bound"`
	PromptTokensUpperBound     uint32   `json:"prompt_tokens_upper_bound"`
	CompletionTokensLowerBound uint32   `json:"completion_tokens_lower_bound"`
	CompletionTokensUpperBound uint32   `json:"completion_tokens_upper_bound"`
	MessageCount               uint32   `json:"message_count"`
	LengthBucket               string   `json:"length_bucket,omitempty"`
	TenantTags                 []string `json:"tenant_tags,omitempty"`
}

// RoutingCandidate is one candidate after eligibility filtering.
type RoutingCandidate struct {
	Provider      string `json:"provider"`
	Model         string `json:"model"`
	EstCostMicros int64  `json:"est_cost_micros"`
	BreakerState  string `json:"breaker_state"`
}

// AdvisorRecommendation captures the advisory routing recommendation.
type AdvisorRecommendation struct {
	Provider                 string  `json:"provider"`
	Model                    string  `json:"model"`
	Confidence               float64 `json:"confidence"`
	AdvisorModelVersion      string  `json:"advisor_model_version"`
	AdvisorUsed              bool    `json:"advisor_used"`
	AdvisorMode              string  `json:"advisor_mode,omitempty"`
	CounterfactualCostMicros int64   `json:"counterfactual_cost_micros,omitempty"`
}

// RoutingInputs stores replay inputs for a routing decision.
type RoutingInputs struct {
	RequestedModel        string                `json:"requested_model"`
	MLEligible            bool                  `json:"ml_eligible"`
	Candidates            []RoutingCandidate    `json:"candidates"`
	Features              Features              `json:"features"`
	AdvisorRecommendation AdvisorRecommendation `json:"advisor_recommendation"`
	PolicyVersion         string                `json:"policy_version"`
	PricingVersion        string                `json:"pricing_version"`
	FeatureSchemaVersion  uint32                `json:"feature_schema_version"`
	RouterConfigVersion   string                `json:"router_config_version"`
	PolicyConfigSHA256    string                `json:"policy_config_sha256"`
	PricingConfigSHA256   string                `json:"pricing_config_sha256"`
}

// MessageHash is a per-tenant HMAC hash and token estimate for one message.
type MessageHash struct {
	Hash   string `json:"hash"`
	Tokens int    `json:"tokens"`
}

// Event is the versioned Phase 7 observability/audit event.
type Event struct {
	EventSchemaVersion uint32    `json:"event_schema_version"`
	EventID            string    `json:"event_id"`
	RequestID          string    `json:"request_id,omitempty"`
	TenantID           string    `json:"tenant_id,omitempty"`
	KeyID              string    `json:"key_id,omitempty"`
	Timestamp          time.Time `json:"timestamp"`
	EventType          string    `json:"event_type"`

	RequestedModel   string `json:"requested_model,omitempty"`
	SelectedProvider string `json:"selected_provider,omitempty"`
	SelectedModel    string `json:"selected_model,omitempty"`

	RoutingDecision RoutingDecisionSummary `json:"routing_decision"`
	PolicyDecisions []PolicyDecisionRecord `json:"policy_decisions,omitempty"`

	EstimatedUsage     Usage `json:"estimated_usage"`
	ActualUsage        Usage `json:"actual_usage"`
	ReservedCostMicros int64 `json:"reserved_cost_micros"`
	SettledCostMicros  int64 `json:"settled_cost_micros"`
	SavedCostMicros    int64 `json:"saved_cost_micros"`

	Latency         Latency         `json:"latency"`
	CacheOutcome    CacheOutcome    `json:"cache_outcome"`
	ProviderOutcome ProviderOutcome `json:"provider_outcome"`
	Versions        Versions        `json:"versions"`

	FeatureSchemaVersion uint32         `json:"feature_schema_version"`
	Features             Features       `json:"features"`
	QualityScore         *float64       `json:"quality_score"`
	QualitySource        *string        `json:"quality_source"`
	QualityEvalVersion   *string        `json:"quality_eval_version"`
	RoutingInputs        *RoutingInputs `json:"routing_inputs,omitempty"`
	Admin                *AdminAction   `json:"admin,omitempty"`

	WorkflowID        string        `json:"workflow_id,omitempty"`
	TaskID            string        `json:"task_id,omitempty"`
	AgentID           string        `json:"agent_id,omitempty"`
	ExecutionID       string        `json:"execution_id,omitempty"`
	ParentExecutionID string        `json:"parent_execution_id,omitempty"`
	MessageHashes     []MessageHash `json:"message_hashes,omitempty"`

	RecommendationID string `json:"recommendation_id,omitempty"`
	DirectiveID      string `json:"directive_id,omitempty"`
	Decision         string `json:"decision,omitempty"`
	Actor            string `json:"actor,omitempty"`
	Reason           string `json:"reason,omitempty"`
	AnalyzerVersion  string `json:"analyzer_version,omitempty"`
	RuleSetVersion   string `json:"rule_set_version,omitempty"`
	InputGraphHash   string `json:"input_graph_hash,omitempty"`
	PolicySnapshot   string `json:"policy_snapshot_sha256,omitempty"`
	Holdout          bool   `json:"holdout,omitempty"`
}

// Classify returns the audit/telemetry class for an event type.
func Classify(eventType string) string {
	switch {
	case strings.HasPrefix(eventType, "cache."),
		strings.HasPrefix(eventType, "provider."),
		strings.HasPrefix(eventType, "telemetry."),
		strings.HasPrefix(eventType, "embedding."),
		strings.HasPrefix(eventType, "advisor."):
		return ClassTelemetry
	default:
		return ClassAudit
	}
}

// IsAudit reports whether the event type is audit class.
func IsAudit(eventType string) bool { return Classify(eventType) == ClassAudit }

// NewUUIDv7 generates a RFC 9562 UUIDv7 string.
func NewUUIDv7() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("events: generate uuid: %w", err)
	}
	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	b[6] = (b[6] & 0x0f) | 0x70
	b[8] = (b[8] & 0x3f) | 0x80
	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst[:]), nil
}

// NewEvent normalizes and validates an event at construction time.
func NewEvent(ev Event) (Event, error) {
	if ev.EventSchemaVersion == 0 {
		ev.EventSchemaVersion = EventSchemaVersion
	}
	if ev.EventID == "" {
		id, err := NewUUIDv7()
		if err != nil {
			return Event{}, err
		}
		ev.EventID = id
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	} else {
		ev.Timestamp = ev.Timestamp.UTC()
	}
	if ev.EventType == "" {
		return Event{}, fmt.Errorf("%w: event_type is required", ErrInvalidEvent)
	}
	if ev.RoutingInputs != nil {
		if ev.Versions.PolicyVersion == "" {
			ev.Versions.PolicyVersion = ev.RoutingInputs.PolicyVersion
		}
		if ev.Versions.PricingVersion == "" {
			ev.Versions.PricingVersion = ev.RoutingInputs.PricingVersion
		}
		if ev.Versions.FeatureSchemaVersion == 0 {
			ev.Versions.FeatureSchemaVersion = ev.RoutingInputs.FeatureSchemaVersion
		}
		if ev.Features.FeatureSchemaVersion == 0 && ev.RoutingInputs.Features.FeatureSchemaVersion != 0 {
			ev.Features = ev.RoutingInputs.Features
		}
		if ev.FeatureSchemaVersion == 0 {
			ev.FeatureSchemaVersion = ev.RoutingInputs.FeatureSchemaVersion
		}
		if ev.AdvisorRecommendationMissing() {
			// Advisor model version is surfaced in the summary when present.
		}
		if ev.RoutingDecision.AdvisorModelVersion == "" && ev.RoutingInputs.AdvisorRecommendation.AdvisorModelVersion != "" {
			ev.RoutingDecision.AdvisorModelVersion = ev.RoutingInputs.AdvisorRecommendation.AdvisorModelVersion
		}
		if ev.Versions.AdvisorModelVersion == "" && ev.RoutingInputs.AdvisorRecommendation.AdvisorModelVersion != "" {
			ev.Versions.AdvisorModelVersion = ev.RoutingInputs.AdvisorRecommendation.AdvisorModelVersion
		}
	}
	if ev.FeatureSchemaVersion == 0 && ev.Features.FeatureSchemaVersion != 0 {
		ev.FeatureSchemaVersion = ev.Features.FeatureSchemaVersion
	}
	if err := ValidateEvent(ev); err != nil {
		return Event{}, err
	}
	return ev, nil
}

// AdvisorRecommendationMissing reports whether an advisor recommendation lacks
// a model version (kept for callers that need validation diagnostics).
func (ev Event) AdvisorRecommendationMissing() bool {
	if ev.RoutingInputs == nil {
		return true
	}
	rec := ev.RoutingInputs.AdvisorRecommendation
	return rec.AdvisorUsed && strings.TrimSpace(rec.AdvisorModelVersion) == ""
}

// ValidateEvent verifies required fields and routing replay version fields.
func ValidateEvent(ev Event) error {
	if ev.EventSchemaVersion == 0 {
		return fmt.Errorf("%w: event_schema_version is required", ErrInvalidEvent)
	}
	if strings.TrimSpace(ev.EventID) == "" {
		return fmt.Errorf("%w: event_id is required", ErrInvalidEvent)
	}
	if strings.TrimSpace(ev.EventType) == "" {
		return fmt.Errorf("%w: event_type is required", ErrInvalidEvent)
	}
	if ev.Timestamp.IsZero() {
		return fmt.Errorf("%w: timestamp is required", ErrInvalidEvent)
	}
	if ev.EventType == EventTypeRoutingDecision {
		if ev.RoutingInputs == nil {
			return fmt.Errorf("%w: routing_inputs is required", ErrMissingRouting)
		}
		ri := ev.RoutingInputs
		required := []struct {
			name  string
			value string
		}{
			{"policy_version", ri.PolicyVersion},
			{"pricing_version", ri.PricingVersion},
			{"router_config_version", ri.RouterConfigVersion},
			{"policy_config_sha256", ri.PolicyConfigSHA256},
			{"pricing_config_sha256", ri.PricingConfigSHA256},
		}
		for _, field := range required {
			if strings.TrimSpace(field.value) == "" {
				return fmt.Errorf("%w: %s", ErrMissingRouting, field.name)
			}
		}
		if ri.FeatureSchemaVersion == 0 {
			return fmt.Errorf("%w: feature_schema_version", ErrMissingRouting)
		}
		if ri.AdvisorRecommendation.AdvisorUsed && strings.TrimSpace(ri.AdvisorRecommendation.AdvisorModelVersion) == "" {
			return fmt.Errorf("%w: advisor_model_version", ErrMissingRouting)
		}
		if ev.Versions.PolicyVersion == "" || ev.Versions.PricingVersion == "" || ev.Versions.FeatureSchemaVersion == 0 {
			return fmt.Errorf("%w: event versions incomplete", ErrMissingRouting)
		}
	}
	return nil
}
