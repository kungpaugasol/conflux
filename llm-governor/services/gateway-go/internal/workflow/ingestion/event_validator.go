// Package ingestion validates and bounds workflow ingestion events.
package ingestion

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// MaxBatchEvents bounds the number of events in one POST batch.
	MaxBatchEvents = 1000
	// MaxIdentifierLen bounds every metadata identifier field.
	MaxIdentifierLen = 128
	// MaxModelLen bounds model and provider metadata strings.
	MaxModelLen = 128
	// MaxHashLen bounds hash metadata fields.
	MaxHashLen = 128
	// MaxDependsOn bounds the depends_on list size.
	MaxDependsOn = 256
	// MaxMessageHashes bounds per-execution message hashes.
	MaxMessageHashes = 256
	// MaxMetadataEntries bounds opaque metadata map entries per event.
	MaxMetadataEntries = 32
	// MaxMetadataKeyLen bounds metadata keys.
	MaxMetadataKeyLen = 64
	// MaxMetadataValueLen bounds metadata values.
	MaxMetadataValueLen = 256
)

// ErrInvalidEvent indicates validation failure.
var ErrInvalidEvent = errors.New("workflow ingestion: invalid event")

// Event is one validated workflow ingestion event payload.
type Event struct {
	EventID           string            `json:"event_id"`
	EventType         string            `json:"event_type"`
	WorkflowID        string            `json:"workflow_id,omitempty"`
	TaskID            string            `json:"task_id,omitempty"`
	AgentID           string            `json:"agent_id,omitempty"`
	ExecutionID       string            `json:"execution_id,omitempty"`
	ParentExecutionID string            `json:"parent_execution_id,omitempty"`
	RetryOf           string            `json:"retry_of,omitempty"`
	DependsOn         []string          `json:"depends_on,omitempty"`
	Model             string            `json:"model,omitempty"`
	Provider          string            `json:"provider,omitempty"`
	InputTokens       int64             `json:"input_tokens,omitempty"`
	OutputTokens      int64             `json:"output_tokens,omitempty"`
	CostMicroUSD      int64             `json:"cost_micro_usd,omitempty"`
	SavedCostMicroUSD int64             `json:"saved_cost_micro_usd,omitempty"`
	CacheHit          bool              `json:"cache_hit,omitempty"`
	LatencyMS         int64             `json:"latency_ms,omitempty"`
	QueueWaitMS       int64             `json:"queue_wait_ms,omitempty"`
	Status            string            `json:"status,omitempty"`
	MessageHashes     []MessageHash     `json:"message_hashes,omitempty"`
	InputHash         string            `json:"input_hash,omitempty"`
	OutputHash        string            `json:"output_hash,omitempty"`
	Edge              *Edge             `json:"edge,omitempty"`
	Metadata          map[string]string `json:"metadata,omitempty"`
	Timestamp         time.Time         `json:"timestamp,omitempty"`
	StartedAt         time.Time         `json:"started_at,omitempty"`
	EndedAt           time.Time         `json:"ended_at,omitempty"`
}

// MessageHash is one hash/token pair.
type MessageHash struct {
	Hash   string `json:"hash"`
	Tokens int64  `json:"tokens"`
}

// Edge is one declared edge.
type Edge struct {
	From              string `json:"from"`
	To                string `json:"to"`
	Type              string `json:"type"`
	Origin            string `json:"origin,omitempty"`
	TransferredTokens int64  `json:"transferred_tokens,omitempty"`
}

// Batch is the explicit event POST body.
type Batch struct {
	WorkflowID string  `json:"workflow_id,omitempty"`
	Events     []Event `json:"events"`
}

var acceptedEventTypes = map[string]struct{}{
	"execution.start":   {},
	"execution.end":     {},
	"task.start":        {},
	"task.end":          {},
	"handoff":           {},
	"depends_on":        {},
	"edge":              {},
	"workflow.complete": {},
	"workflow.fail":     {},
	"workflow.cancel":   {},
}

var acceptedStatuses = map[string]struct{}{
	"":            {},
	"pending":     {},
	"running":     {},
	"completed":   {},
	"failed":      {},
	"skipped":     {},
	"conditional": {},
	"retried":     {},
	"cancelled":   {},
	"timed_out":   {},
}

var acceptedEdgeTypes = map[string]struct{}{
	"delegation":    {},
	"dependency":    {},
	"handoff":       {},
	"info_transfer": {},
	"retry_of":      {},
	"conditional":   {},
	"temporal":      {},
}

var acceptedOrigins = map[string]struct{}{
	"":         {},
	"declared": {},
	"inferred": {},
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidEvent, fmt.Sprintf(format, args...))
}

// ValidateIdentifier sanitizes and validates a bounded metadata identifier.
func ValidateIdentifier(name, value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", nil
	}
	if len(trimmed) > MaxIdentifierLen {
		return "", invalid("%s exceeds %d bytes", name, MaxIdentifierLen)
	}
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == ':'
		if !ok {
			return "", invalid("%s contains disallowed characters", name)
		}
	}
	return trimmed, nil
}

// ValidateDataString sanitizes a bounded opaque metadata string without
// interpreting it. Allowed characters cover safe model/provider identifiers.
func ValidateDataString(name, value string, maxLen int) (string, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", nil
	}
	if len(trimmed) > maxLen {
		return "", invalid("%s exceeds %d bytes", name, maxLen)
	}
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' ||
			c == ':' || c == '/' || c == '@'
		if !ok {
			return "", invalid("%s contains disallowed characters", name)
		}
	}
	return trimmed, nil
}

func validateHash(name, value string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(value))
	if trimmed == "" {
		return "", nil
	}
	if len(trimmed) != 64 {
		return "", invalid("%s must be a 64-character hex HMAC digest", name)
	}
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", invalid("%s must be a hex HMAC digest", name)
		}
	}
	return trimmed, nil
}

// ValidateEvent normalizes and validates one event against the path workflow.
func ValidateEvent(ev *Event, pathWorkflowID string) error {
	if ev == nil {
		return invalid("event is required")
	}
	if len(ev.EventID) == 0 {
		return invalid("event_id is required")
	}
	eventID, err := ValidateIdentifier("event_id", ev.EventID)
	if err != nil || eventID == "" {
		if err == nil {
			err = invalid("event_id is required")
		}
		return err
	}
	ev.EventID = eventID
	if _, ok := acceptedEventTypes[ev.EventType]; !ok {
		return invalid("unsupported event_type %q", ev.EventType)
	}
	pathID, err := ValidateIdentifier("workflow_id", pathWorkflowID)
	if err != nil || pathID == "" {
		return invalid("workflow_id path parameter is required")
	}
	bodyWorkflowID, err := ValidateIdentifier("workflow_id", ev.WorkflowID)
	if err != nil {
		return err
	}
	if bodyWorkflowID != "" && bodyWorkflowID != pathID {
		return invalid("workflow_id does not match path")
	}
	ev.WorkflowID = pathID

	fields := []struct {
		name  string
		value *string
	}{
		{"task_id", &ev.TaskID},
		{"agent_id", &ev.AgentID},
		{"execution_id", &ev.ExecutionID},
		{"parent_execution_id", &ev.ParentExecutionID},
		{"retry_of", &ev.RetryOf},
	}
	for _, field := range fields {
		if *field.value, err = ValidateIdentifier(field.name, *field.value); err != nil {
			return err
		}
	}
	if ev.Model, err = ValidateDataString("model", ev.Model, MaxModelLen); err != nil {
		return err
	}
	if ev.Provider, err = ValidateDataString("provider", ev.Provider, MaxModelLen); err != nil {
		return err
	}
	if ev.InputHash, err = validateHash("input_hash", ev.InputHash); err != nil {
		return err
	}
	if ev.OutputHash, err = validateHash("output_hash", ev.OutputHash); err != nil {
		return err
	}
	if ev.InputTokens < 0 || ev.OutputTokens < 0 || ev.CostMicroUSD < 0 ||
		ev.SavedCostMicroUSD < 0 || ev.LatencyMS < 0 || ev.QueueWaitMS < 0 {
		return invalid("numeric fields must be non-negative integers")
	}
	status := strings.TrimSpace(strings.ToLower(ev.Status))
	if _, ok := acceptedStatuses[status]; !ok {
		return invalid("unsupported execution status %q", ev.Status)
	}
	ev.Status = status
	if len(ev.DependsOn) > MaxDependsOn {
		return invalid("depends_on exceeds %d entries", MaxDependsOn)
	}
	for i, dep := range ev.DependsOn {
		clean, depErr := ValidateIdentifier("depends_on", dep)
		if depErr != nil {
			return depErr
		}
		if clean == "" {
			return invalid("depends_on[%d] is empty", i)
		}
		ev.DependsOn[i] = clean
	}
	if len(ev.MessageHashes) > MaxMessageHashes {
		return invalid("message_hashes exceeds %d entries", MaxMessageHashes)
	}
	for i := range ev.MessageHashes {
		clean, hashErr := validateHash("message_hashes.hash", ev.MessageHashes[i].Hash)
		if hashErr != nil {
			return hashErr
		}
		if clean == "" {
			return invalid("message_hashes[%d].hash is required", i)
		}
		if ev.MessageHashes[i].Tokens < 0 {
			return invalid("message_hashes[%d].tokens must be non-negative", i)
		}
		ev.MessageHashes[i].Hash = clean
	}
	if len(ev.Metadata) > MaxMetadataEntries {
		return invalid("metadata exceeds %d entries", MaxMetadataEntries)
	}
	for key, value := range ev.Metadata {
		cleanKey := strings.TrimSpace(key)
		if cleanKey == "" || len(cleanKey) > MaxMetadataKeyLen {
			return invalid("metadata key is invalid or oversized")
		}
		cleanValue := strings.TrimSpace(value)
		if len(cleanValue) > MaxMetadataValueLen {
			return invalid("metadata value for %q exceeds %d bytes", cleanKey, MaxMetadataValueLen)
		}
		for i := 0; i < len(cleanValue); i++ {
			if cleanValue[i] < 0x20 || cleanValue[i] == 0x7f {
				return invalid("metadata value for %q contains control characters", cleanKey)
			}
		}
		delete(ev.Metadata, key)
		ev.Metadata[cleanKey] = cleanValue
	}
	if ev.Edge != nil {
		from, fromErr := ValidateIdentifier("edge.from", ev.Edge.From)
		if fromErr != nil {
			return fromErr
		}
		to, toErr := ValidateIdentifier("edge.to", ev.Edge.To)
		if toErr != nil {
			return toErr
		}
		if from == "" || to == "" {
			return invalid("edge.from and edge.to are required")
		}
		edgeType := strings.TrimSpace(strings.ToLower(ev.Edge.Type))
		if _, ok := acceptedEdgeTypes[edgeType]; !ok {
			return invalid("unsupported edge.type %q", ev.Edge.Type)
		}
		origin := strings.TrimSpace(strings.ToLower(ev.Edge.Origin))
		if origin == "" {
			origin = "declared"
		}
		if _, ok := acceptedOrigins[origin]; !ok {
			return invalid("unsupported edge.origin %q", ev.Edge.Origin)
		}
		if ev.Edge.TransferredTokens < 0 {
			return invalid("edge.transferred_tokens must be non-negative")
		}
		ev.Edge.From = from
		ev.Edge.To = to
		ev.Edge.Type = edgeType
		ev.Edge.Origin = origin
	}
	switch ev.EventType {
	case "execution.start", "execution.end", "task.start", "task.end", "handoff", "depends_on":
		if ev.ExecutionID == "" {
			return invalid("%s requires execution_id", ev.EventType)
		}
	}
	if ev.EventType == "depends_on" && len(ev.DependsOn) == 0 && ev.Edge == nil {
		return invalid("depends_on requires depends_on entries or an edge")
	}
	if ev.EventType == "edge" && ev.Edge == nil {
		return invalid("edge event requires edge")
	}
	if ev.EventType == "handoff" && ev.Edge == nil && ev.ParentExecutionID == "" {
		return invalid("handoff requires edge or parent_execution_id")
	}
	if !ev.StartedAt.IsZero() && !ev.EndedAt.IsZero() && ev.EndedAt.Before(ev.StartedAt) {
		return invalid("ended_at must not precede started_at")
	}
	return nil
}

// ValidateBatch validates a batch and path workflow ID.
func ValidateBatch(batch *Batch, pathWorkflowID string) error {
	if batch == nil || len(batch.Events) == 0 {
		return invalid("events must not be empty")
	}
	if batch.WorkflowID != "" {
		clean, err := ValidateIdentifier("workflow_id", batch.WorkflowID)
		if err != nil {
			return err
		}
		if clean != strings.TrimSpace(pathWorkflowID) {
			return invalid("workflow_id does not match path")
		}
		batch.WorkflowID = clean
	}
	if len(batch.Events) > MaxBatchEvents {
		return invalid("events exceeds %d per batch", MaxBatchEvents)
	}
	for i := range batch.Events {
		if err := ValidateEvent(&batch.Events[i], pathWorkflowID); err != nil {
			return fmt.Errorf("events[%d]: %w", i, err)
		}
	}
	return nil
}
