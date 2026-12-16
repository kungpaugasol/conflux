// Package metadata extracts governance-relevant request metadata without
// retaining prompt contents.
package metadata

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
)

const (
	// HeaderTags carries optional comma-separated governance tags.
	HeaderTags = "X-Governor-Tags"
	// HeaderMaxCost carries an optional per-request cost cap in micro-dollars.
	HeaderMaxCost = "X-Governor-Max-Cost"
	// HeaderRequestID carries the caller-supplied request identifier.
	HeaderRequestID = "X-Request-ID"

	// HeaderWorkflowID carries an optional workflow identifier.
	HeaderWorkflowID = "X-Workflow-ID"
	// HeaderTaskID carries an optional task identifier.
	HeaderTaskID = "X-Task-ID"
	// HeaderAgentID carries an optional agent identifier.
	HeaderAgentID = "X-Agent-ID"
	// HeaderParentExecutionID carries an optional parent execution identifier.
	HeaderParentExecutionID = "X-Parent-Execution-ID"
	// HeaderExecutionID carries an optional execution identifier.
	HeaderExecutionID = "X-Execution-ID"

	// EnvWorkflowHMACSecret names the master secret for per-tenant HMAC keys.
	EnvWorkflowHMACSecret = "GATEWAY_WORKFLOW_HMAC_SECRET"
	// MaxMetadataFieldLen bounds every workflow metadata identifier.
	MaxMetadataFieldLen = 128

	defaultWorkflowHMACSecret = "conflux-phase10-workflow-dev-hmac-key"
)

// RequestFacts are the parsed request fields needed to build metadata. Prompt
// content must never be copied into RequestMeta.
type RequestFacts struct {
	Model        string
	Stream       bool
	MaxTokens    *int
	MessageCount int
}

// MessageHash is a per-tenant HMAC hash and token estimate for one message.
type MessageHash struct {
	Hash   string `json:"hash"`
	Tokens int    `json:"tokens"`
}

// MessageInput carries one message for hashing without retaining content.
type MessageInput struct {
	Role    string
	Content []byte
	Extra   map[string][]byte
}

// RequestMeta is the typed governance metadata passed through context.
type RequestMeta struct {
	TenantID      string
	APIKeyID      string
	Model         string
	Stream        bool
	MaxTokens     int
	HasMaxTokens  bool
	MessageCount  int
	RequestID     string
	Tags          []string
	MaxCostMicros int64
	HasMaxCost    bool

	WorkflowID         string
	TaskID             string
	AgentID            string
	ParentExecutionID  string
	ExecutionID        string
	HasWorkflowHeaders bool
	MessageHashes      []MessageHash
	InputHash          string

	EstimatedPromptTokens     int
	EstimatedCompletionTokens int
	AllowedModels             []string
}

// WithIdentity returns a copy of the metadata with tenant and key identity set.
func (m RequestMeta) WithIdentity(tenantID, apiKeyID string) RequestMeta {
	m.TenantID = tenantID
	m.APIKeyID = apiKeyID
	return m
}

// ValidateIdentifier sanitizes and validates a bounded metadata identifier.
func ValidateIdentifier(name, value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", nil
	}
	if len(trimmed) > MaxMetadataFieldLen {
		return "", fmt.Errorf("invalid %s: exceeds %d bytes", name, MaxMetadataFieldLen)
	}
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == ':'
		if !ok {
			return "", fmt.Errorf("invalid %s: contains disallowed characters", name)
		}
	}
	return trimmed, nil
}

// Extract builds RequestMeta from an HTTP request and parsed request facts.
// It does not read or retain message bodies.
func Extract(r *http.Request, facts RequestFacts) (RequestMeta, error) {
	meta := RequestMeta{
		Model:        facts.Model,
		Stream:       facts.Stream,
		MessageCount: facts.MessageCount,
	}
	if facts.MaxTokens != nil {
		meta.MaxTokens = *facts.MaxTokens
		meta.HasMaxTokens = true
	}
	if r == nil {
		return meta, nil
	}
	meta.RequestID = strings.TrimSpace(r.Header.Get(HeaderRequestID))
	meta.Tags = parseTags(r.Header.Get(HeaderTags))
	maxCostRaw := strings.TrimSpace(r.Header.Get(HeaderMaxCost))
	if maxCostRaw != "" {
		maxCost, err := strconv.ParseInt(maxCostRaw, 10, 64)
		if err != nil || maxCost <= 0 {
			return RequestMeta{}, fmt.Errorf("invalid %s header: must be a positive integer micro-dollar amount", HeaderMaxCost)
		}
		meta.MaxCostMicros = maxCost
		meta.HasMaxCost = true
	}
	workflowRaw := strings.TrimSpace(r.Header.Get(HeaderWorkflowID))
	taskRaw := strings.TrimSpace(r.Header.Get(HeaderTaskID))
	agentRaw := strings.TrimSpace(r.Header.Get(HeaderAgentID))
	parentRaw := strings.TrimSpace(r.Header.Get(HeaderParentExecutionID))
	execRaw := strings.TrimSpace(r.Header.Get(HeaderExecutionID))
	if workflowRaw != "" || taskRaw != "" || agentRaw != "" || parentRaw != "" || execRaw != "" {
		var err error
		if meta.WorkflowID, err = ValidateIdentifier(HeaderWorkflowID, workflowRaw); err != nil {
			return RequestMeta{}, err
		}
		if meta.TaskID, err = ValidateIdentifier(HeaderTaskID, taskRaw); err != nil {
			return RequestMeta{}, err
		}
		if meta.AgentID, err = ValidateIdentifier(HeaderAgentID, agentRaw); err != nil {
			return RequestMeta{}, err
		}
		if meta.ParentExecutionID, err = ValidateIdentifier(HeaderParentExecutionID, parentRaw); err != nil {
			return RequestMeta{}, err
		}
		if meta.ExecutionID, err = ValidateIdentifier(HeaderExecutionID, execRaw); err != nil {
			return RequestMeta{}, err
		}
		meta.HasWorkflowHeaders = true
	}
	return meta, nil
}

func parseTags(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	tags := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		tag := strings.TrimSpace(part)
		if tag == "" {
			continue
		}
		if _, ok := seen[tag]; ok {
			continue
		}
		seen[tag] = struct{}{}
		tags = append(tags, tag)
	}
	if len(tags) == 0 {
		return nil
	}
	return tags
}

// Hasher computes per-tenant HMAC message hashes and token estimates.
type Hasher struct {
	secret []byte
}

// NewHasher builds a Hasher from a master secret. Empty secrets use the
// documented development fallback so hashing stays per-tenant.
func NewHasher(secret []byte) *Hasher {
	if len(secret) == 0 {
		secret = []byte(defaultWorkflowHMACSecret)
	}
	copied := append([]byte(nil), secret...)
	return &Hasher{secret: copied}
}

// NewHasherFromEnv builds a Hasher using GATEWAY_WORKFLOW_HMAC_SECRET.
func NewHasherFromEnv() *Hasher {
	return NewHasher([]byte(strings.TrimSpace(os.Getenv(EnvWorkflowHMACSecret))))
}

// TenantKey derives the per-tenant HMAC key from the master secret.
func (h *Hasher) TenantKey(tenantID string) []byte {
	if h == nil {
		h = NewHasher(nil)
	}
	mac := hmac.New(sha256.New, h.secret)
	mac.Write([]byte("conflux.workflow.tenant.v1\x00"))
	mac.Write([]byte(tenantID))
	return mac.Sum(nil)
}

// HashContent returns the hex HMAC-SHA256 of content under the tenant key.
func (h *Hasher) HashContent(tenantID string, content []byte) string {
	key := h.TenantKey(tenantID)
	mac := hmac.New(sha256.New, key)
	mac.Write(content)
	return hex.EncodeToString(mac.Sum(nil))
}

// HashMessages computes per-message HMAC hashes and token estimates. Only
// hashes and counts are returned; content is never retained.
func (h *Hasher) HashMessages(tenantID string, messages []MessageInput) ([]MessageHash, string) {
	if h == nil {
		h = NewHasher(nil)
	}
	key := h.TenantKey(tenantID)
	hashes := make([]MessageHash, 0, len(messages))
	combined := hmac.New(sha256.New, key)
	for _, msg := range messages {
		mac := hmac.New(sha256.New, key)
		writeLengthPrefixed(mac, []byte(msg.Role))
		writeLengthPrefixed(mac, msg.Content)
		if len(msg.Extra) > 0 {
			keys := make([]string, 0, len(msg.Extra))
			for k := range msg.Extra {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				writeLengthPrefixed(mac, []byte(k))
				writeLengthPrefixed(mac, msg.Extra[k])
			}
		}
		digest := hex.EncodeToString(mac.Sum(nil))
		hashes = append(hashes, MessageHash{
			Hash:   digest,
			Tokens: EstimateMessageTokens(msg.Role, msg.Content, msg.Extra),
		})
		writeLengthPrefixed(combined, []byte(digest))
	}
	return hashes, hex.EncodeToString(combined.Sum(nil))
}

type hmacWriter interface {
	Write([]byte) (int, error)
}

func writeLengthPrefixed(w hmacWriter, data []byte) {
	var lenBuf [8]byte
	n := uint64(len(data))
	for i := 7; i >= 0; i-- {
		lenBuf[i] = byte(n)
		n >>= 8
	}
	_, _ = w.Write(lenBuf[:])
	_, _ = w.Write(data)
}

// EstimateMessageTokens is a deterministic conservative per-message upper
// bound using the same 3.5 chars/token ratio as request token estimation.
func EstimateMessageTokens(role string, content []byte, extra map[string][]byte) int {
	chars := len(role) + len(content) + 4
	for k, v := range extra {
		chars += len(k) + len(v) + 4
	}
	if chars <= 0 {
		return 0
	}
	return (chars*2 + 6) / 7
}

type contextKey struct{}

// WithContext stores RequestMeta in ctx.
func WithContext(ctx context.Context, meta RequestMeta) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, contextKey{}, meta)
}

// FromContext retrieves RequestMeta from ctx.
func FromContext(ctx context.Context) (RequestMeta, bool) {
	if ctx == nil {
		return RequestMeta{}, false
	}
	meta, ok := ctx.Value(contextKey{}).(RequestMeta)
	return meta, ok
}

// MetaFromContext is an alias for FromContext.
func MetaFromContext(ctx context.Context) (RequestMeta, bool) {
	return FromContext(ctx)
}

var _ = json.RawMessage{}
