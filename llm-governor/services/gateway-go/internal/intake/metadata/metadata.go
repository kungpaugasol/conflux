// Package metadata extracts governance-relevant request metadata without
// retaining prompt contents.
package metadata

import (
	"context"
	"fmt"
	"net/http"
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
)

// RequestFacts are the parsed request fields needed to build metadata. Prompt
// content must never be copied into RequestMeta.
type RequestFacts struct {
	Model        string
	Stream       bool
	MaxTokens    *int
	MessageCount int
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
