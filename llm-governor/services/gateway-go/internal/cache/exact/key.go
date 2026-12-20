package exact

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// Message is the cache-key representation of one chat message.
type Message struct {
	Role    string
	Content json.RawMessage
	Extra   map[string]json.RawMessage
}

// KeyInput contains every input that is semantically part of an exact cache key.
type KeyInput struct {
	TenantID       string
	CacheEpoch     string
	RequestedModel string
	PolicyVersion  string
	Params         map[string]json.RawMessage
	Messages       []Message
}

// BuildKey computes the SHA-256 exact-cache key over canonical JSON. Unknown
// params are included verbatim in the params hash and are never ignored.
func BuildKey(input KeyInput) (string, error) {
	return buildKey(input, "", "")
}

// BuildScopedKey computes an exact-cache key partitioned by workflow scope.
// The unscoped key format is unchanged when workflowID and scope are empty.
func BuildScopedKey(input KeyInput, workflowID, scope string) (string, error) {
	return buildKey(input, workflowID, scope)
}

func buildKey(input KeyInput, workflowID, scope string) (string, error) {
	paramsCanonical, err := canonicalMap(input.Params)
	if err != nil {
		return "", fmt.Errorf("cache key params: %w", err)
	}
	paramsHash := sha256.Sum256(paramsCanonical)

	messagesCanonical, err := canonicalMessages(input.Messages)
	if err != nil {
		return "", fmt.Errorf("cache key messages: %w", err)
	}
	systemCanonical, err := canonicalSystemMessages(input.Messages)
	if err != nil {
		return "", fmt.Errorf("cache key system prompt: %w", err)
	}
	systemHash := sha256.Sum256(systemCanonical)

	payload := make(map[string]json.RawMessage, 9)
	payload["tenant_id"] = mustJSONString(input.TenantID)
	payload["cache_epoch"] = mustJSONString(input.CacheEpoch)
	payload["requested_model"] = mustJSONString(input.RequestedModel)
	payload["policy_version"] = mustJSONString(input.PolicyVersion)
	payload["params_hash"] = mustJSONString(hex.EncodeToString(paramsHash[:]))
	payload["system_prompt_hash"] = mustJSONString(hex.EncodeToString(systemHash[:]))
	payload["messages"] = json.RawMessage(messagesCanonical)
	if workflowID != "" {
		payload["workflow_id"] = mustJSONString(workflowID)
	}
	if scope != "" {
		payload["workflow_scope"] = mustJSONString(scope)
	}

	encodedPayload, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	canonicalPayload, err := Canonicalize(encodedPayload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonicalPayload)
	return hex.EncodeToString(sum[:]), nil
}

// BuildKeyFromRequest builds an exact-cache key from a provider request.
func BuildKeyFromRequest(tenantID, cacheEpoch, requestedModel, policyVersion string, req *interfaces.Request) (string, error) {
	return BuildKey(requestKeyInput(tenantID, cacheEpoch, requestedModel, policyVersion, req))
}

// BuildWorkflowKeyFromRequest builds a workflow-scoped exact-cache key. It is
// used only for approved in-workflow duplicate suppression overlays.
func BuildWorkflowKeyFromRequest(tenantID, workflowID, scope, cacheEpoch, requestedModel, policyVersion string, req *interfaces.Request) (string, error) {
	return BuildScopedKey(requestKeyInput(tenantID, cacheEpoch, requestedModel, policyVersion, req), workflowID, scope)
}

func requestKeyInput(tenantID, cacheEpoch, requestedModel, policyVersion string, req *interfaces.Request) KeyInput {
	if req == nil {
		req = &interfaces.Request{}
	}
	params := make(map[string]json.RawMessage, len(req.Raw)+3)
	for key, value := range req.Raw {
		switch key {
		case "model", "messages", "stream":
			continue
		}
		params[key] = append(json.RawMessage(nil), value...)
	}
	if req.Params.Temperature != nil {
		if encoded, err := json.Marshal(*req.Params.Temperature); err == nil {
			params["temperature"] = encoded
		}
	}
	if req.Params.TopP != nil {
		if encoded, err := json.Marshal(*req.Params.TopP); err == nil {
			params["top_p"] = encoded
		}
	}
	if req.Params.MaxTokens != nil {
		if encoded, err := json.Marshal(*req.Params.MaxTokens); err == nil {
			params["max_tokens"] = encoded
		}
	}
	messages := make([]Message, len(req.Messages))
	for i, message := range req.Messages {
		extra := make(map[string]json.RawMessage, len(message.Extra))
		for key, value := range message.Extra {
			if key == "role" || key == "content" {
				continue
			}
			extra[key] = append(json.RawMessage(nil), value...)
		}
		messages[i] = Message{
			Role:    message.Role,
			Content: append(json.RawMessage(nil), message.Content...),
			Extra:   extra,
		}
	}
	return KeyInput{
		TenantID:       tenantID,
		CacheEpoch:     cacheEpoch,
		RequestedModel: requestedModel,
		PolicyVersion:  policyVersion,
		Params:         params,
		Messages:       messages,
	}
}

// RawParam returns the raw param value for key, preferring typed request fields.
func RawParam(req *interfaces.Request, key string) (json.RawMessage, bool) {
	if req == nil {
		return nil, false
	}
	switch key {
	case "temperature":
		if req.Params.Temperature != nil {
			encoded, err := json.Marshal(*req.Params.Temperature)
			if err == nil {
				return encoded, true
			}
		}
	case "top_p":
		if req.Params.TopP != nil {
			encoded, err := json.Marshal(*req.Params.TopP)
			if err == nil {
				return encoded, true
			}
		}
	case "max_tokens":
		if req.Params.MaxTokens != nil {
			encoded, err := json.Marshal(*req.Params.MaxTokens)
			if err == nil {
				return encoded, true
			}
		}
	}
	value, ok := req.Raw[key]
	if !ok || len(value) == 0 {
		return nil, false
	}
	return value, true
}

func canonicalMap(fields map[string]json.RawMessage) ([]byte, error) {
	value := make(map[string]any, len(fields))
	for key, raw := range fields {
		if len(raw) == 0 {
			return nil, fmt.Errorf("empty raw value for key %q", key)
		}
		decoded, err := decodeJSONStrict(raw)
		if err != nil {
			return nil, fmt.Errorf("key %q: %w", key, err)
		}
		value[key] = decoded
	}
	return canonicalValueBytes(value)
}

func canonicalMessages(messages []Message) ([]byte, error) {
	encoded := make([]any, len(messages))
	for i, message := range messages {
		object := make(map[string]any, len(message.Extra)+2)
		for key, raw := range message.Extra {
			if key == "role" || key == "content" {
				continue
			}
			if len(raw) == 0 {
				return nil, fmt.Errorf("message %d key %q: empty raw value", i, key)
			}
			decoded, err := decodeJSONStrict(raw)
			if err != nil {
				return nil, fmt.Errorf("message %d key %q: %w", i, key, err)
			}
			object[key] = decoded
		}
		object["role"] = message.Role
		if len(message.Content) > 0 {
			decoded, err := decodeJSONStrict(message.Content)
			if err != nil {
				return nil, fmt.Errorf("message %d content: %w", i, err)
			}
			object["content"] = decoded
		}
		encoded[i] = object
	}
	return canonicalValueBytes(encoded)
}

func canonicalSystemMessages(messages []Message) ([]byte, error) {
	system := make([]any, 0, 1)
	for _, message := range messages {
		if message.Role != "system" {
			continue
		}
		object := make(map[string]any, 2)
		object["role"] = message.Role
		if len(message.Content) > 0 {
			decoded, err := decodeJSONStrict(message.Content)
			if err != nil {
				return nil, err
			}
			object["content"] = decoded
		}
		system = append(system, object)
	}
	return canonicalValueBytes(system)
}

func canonicalValueBytes(value any) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeCanonical(&buf, value); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func mustJSONString(value string) json.RawMessage {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return encoded
}
