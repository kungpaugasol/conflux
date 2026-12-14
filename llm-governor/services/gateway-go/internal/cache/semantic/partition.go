// Package semantic implements the Postgres/pgvector semantic response cache.
// Cache failures always degrade to misses and never fail a request.
package semantic

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// EmbeddingDim is the fixed embedding dimensionality for semantic entries.
const EmbeddingDim = 384

// Partition identifies the exact-match scope of a semantic cache lookup.
type Partition struct {
	TenantID         string
	CacheEpoch       string
	RequestedModel   string
	ParamsHash       string
	SystemPromptHash string
	HistoryHash      string
}

// Hash returns the combined partition hash over the non-key partition fields.
func (p Partition) Hash() string {
	payload := map[string]string{
		"requested_model":    p.RequestedModel,
		"params_hash":        p.ParamsHash,
		"system_prompt_hash": p.SystemPromptHash,
		"history_hash":       p.HistoryHash,
	}
	encoded, _ := json.Marshal(payload)
	canonical, err := exactcache.Canonicalize(encoded)
	if err != nil {
		canonical = encoded
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}

// RequestInput is the prompt-free partition plus the final user message text
// that is sent to the embedder (never stored or logged).
type RequestInput struct {
	Partition     Partition
	FinalUserText string
}

// BuildRequestInput derives partition hashes and extracts the final user text.
// Requests whose final message is not a non-empty user message are not eligible.
func BuildRequestInput(tenantID, cacheEpoch, requestedModel string, req *interfaces.Request) (RequestInput, bool, error) {
	if req == nil || len(req.Messages) == 0 {
		return RequestInput{}, false, nil
	}
	last := req.Messages[len(req.Messages)-1]
	if last.Role != "user" {
		return RequestInput{}, false, nil
	}
	text, ok := messageText(last)
	if !ok {
		return RequestInput{}, false, nil
	}
	paramsHash, err := hashParams(req)
	if err != nil {
		return RequestInput{}, false, err
	}
	systemHash, err := hashSystemMessages(req.Messages)
	if err != nil {
		return RequestInput{}, false, err
	}
	historyHash, err := hashMessages(req.Messages[:len(req.Messages)-1])
	if err != nil {
		return RequestInput{}, false, err
	}
	return RequestInput{
		Partition: Partition{
			TenantID:         tenantID,
			CacheEpoch:       cacheEpoch,
			RequestedModel:   requestedModel,
			ParamsHash:       paramsHash,
			SystemPromptHash: systemHash,
			HistoryHash:      historyHash,
		},
		FinalUserText: text,
	}, true, nil
}

func hashParams(req *interfaces.Request) (string, error) {
	params := make(map[string]json.RawMessage, len(req.Raw)+3)
	for key, value := range req.Raw {
		switch key {
		case "model", "messages", "stream":
			continue
		}
		params[key] = append(json.RawMessage(nil), value...)
	}
	if req.Params.Temperature != nil {
		encoded, err := json.Marshal(*req.Params.Temperature)
		if err != nil {
			return "", err
		}
		params["temperature"] = encoded
	}
	if req.Params.TopP != nil {
		encoded, err := json.Marshal(*req.Params.TopP)
		if err != nil {
			return "", err
		}
		params["top_p"] = encoded
	}
	if req.Params.MaxTokens != nil {
		encoded, err := json.Marshal(*req.Params.MaxTokens)
		if err != nil {
			return "", err
		}
		params["max_tokens"] = encoded
	}
	canonical, err := canonicalMap(params)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func hashSystemMessages(messages []interfaces.Message) (string, error) {
	system := make([]map[string]json.RawMessage, 0, 1)
	for _, message := range messages {
		if message.Role != "system" {
			continue
		}
		object, err := canonicalMessageObject(message)
		if err != nil {
			return "", err
		}
		system = append(system, object)
	}
	return hashCanonicalValue(system)
}

func hashMessages(messages []interfaces.Message) (string, error) {
	objects := make([]map[string]json.RawMessage, 0, len(messages))
	for _, message := range messages {
		object, err := canonicalMessageObject(message)
		if err != nil {
			return "", err
		}
		objects = append(objects, object)
	}
	return hashCanonicalValue(objects)
}

func canonicalMessageObject(message interfaces.Message) (map[string]json.RawMessage, error) {
	object := make(map[string]json.RawMessage, len(message.Extra)+2)
	for key, raw := range message.Extra {
		if key == "role" || key == "content" {
			continue
		}
		if len(raw) == 0 {
			return nil, fmt.Errorf("semantic: message key %q has empty raw value", key)
		}
		object[key] = append(json.RawMessage(nil), raw...)
	}
	role, err := json.Marshal(message.Role)
	if err != nil {
		return nil, err
	}
	object["role"] = role
	if len(message.Content) > 0 {
		object["content"] = append(json.RawMessage(nil), message.Content...)
	}
	return object, nil
}

func canonicalMap(fields map[string]json.RawMessage) ([]byte, error) {
	encoded, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	return exactcache.Canonicalize(encoded)
}

func hashCanonicalValue(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	canonical, err := exactcache.Canonicalize(encoded)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func messageText(message interfaces.Message) (string, bool) {
	raw := bytes.TrimSpace(message.Content)
	if len(raw) == 0 {
		return "", false
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		if strings.TrimSpace(text) == "" {
			return "", false
		}
		return text, true
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err == nil {
		chunks := make([]string, 0, len(parts))
		for _, part := range parts {
			if part.Type == "text" && strings.TrimSpace(part.Text) != "" {
				chunks = append(chunks, part.Text)
			}
		}
		if len(chunks) > 0 {
			return strings.Join(chunks, "\n"), true
		}
	}
	canonical, err := exactcache.Canonicalize(raw)
	if err != nil || strings.TrimSpace(string(canonical)) == "" || string(canonical) == "null" {
		return "", false
	}
	return string(canonical), true
}
