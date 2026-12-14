package handlers

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
)

// ChatMessage is one chat message in a completion request.
type ChatMessage struct {
	Role    string                     `json:"role"`
	Content json.RawMessage            `json:"content,omitempty"`
	Extra   map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes known message fields and preserves unknown fields.
func (m *ChatMessage) UnmarshalJSON(data []byte) error {
	type alias struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	m.Role = decoded.Role
	m.Content = decoded.Content

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	delete(raw, "role")
	delete(raw, "content")
	if len(raw) > 0 {
		m.Extra = raw
	} else {
		m.Extra = nil
	}
	return nil
}

// ChatCompletionRequest is a typed chat completion request with unknown fields
// preserved in Extra.
type ChatCompletionRequest struct {
	Model       string                     `json:"model"`
	Messages    []ChatMessage              `json:"messages"`
	Stream      bool                       `json:"stream"`
	Temperature *float64                   `json:"temperature,omitempty"`
	MaxTokens   *int                       `json:"max_tokens,omitempty"`
	Extra       map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON decodes known request fields and preserves unknown fields.
func (r *ChatCompletionRequest) UnmarshalJSON(data []byte) error {
	type alias struct {
		Model       string        `json:"model"`
		Messages    []ChatMessage `json:"messages"`
		Stream      bool          `json:"stream"`
		Temperature *float64      `json:"temperature"`
		MaxTokens   *int          `json:"max_tokens"`
	}
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	r.Model = decoded.Model
	r.Messages = decoded.Messages
	r.Stream = decoded.Stream
	r.Temperature = decoded.Temperature
	r.MaxTokens = decoded.MaxTokens

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	for _, key := range []string{"model", "messages", "stream", "temperature", "max_tokens"} {
		delete(raw, key)
	}
	if len(raw) > 0 {
		r.Extra = raw
	} else {
		r.Extra = nil
	}
	return nil
}

// ChatResponseMessage is the assistant message in a completion response.
type ChatResponseMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatChoice is one completion choice.
type ChatChoice struct {
	Index        int                 `json:"index"`
	Message      ChatResponseMessage `json:"message"`
	FinishReason string              `json:"finish_reason"`
}

// ChatUsage is the token usage block.
type ChatUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ChatCompletionResponse is the OpenAI-format completion response.
type ChatCompletionResponse struct {
	ID      string       `json:"id"`
	Object  string       `json:"object"`
	Created int64        `json:"created"`
	Model   string       `json:"model"`
	Choices []ChatChoice `json:"choices"`
	Usage   ChatUsage    `json:"usage"`
}

var validRoles = map[string]struct{}{
	"system":    {},
	"user":      {},
	"assistant": {},
	"tool":      {},
	"developer": {},
}

// ChatCompletions handles POST /v1/chat/completions with a static mock.
func ChatCompletions(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			apierror.PayloadTooLarge(w)
			return
		}
		apierror.BadRequest(w, "failed to read request body", "invalid_body")
		return
	}

	var req ChatCompletionRequest
	if err := json.Unmarshal(body, &req); err != nil {
		apierror.BadRequest(w, "invalid JSON body", "invalid_json")
		return
	}
	if err := validateChatRequest(&req); err != nil {
		apierror.BadRequest(w, err.Error(), "invalid_request")
		return
	}
	if req.Stream {
		apierror.NotImplemented(w, "streaming responses are not implemented")
		return
	}

	writeJSON(w, http.StatusOK, ChatCompletionResponse{
		ID:      "chatcmpl-mock",
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   req.Model,
		Choices: []ChatChoice{
			{
				Index: 0,
				Message: ChatResponseMessage{
					Role:    "assistant",
					Content: "This is a mock response from LLM Governor.",
				},
				FinishReason: "stop",
			},
		},
		Usage: ChatUsage{
			PromptTokens:     10,
			CompletionTokens: 8,
			TotalTokens:      18,
		},
	})
}

func validateChatRequest(req *ChatCompletionRequest) error {
	if strings.TrimSpace(req.Model) == "" {
		return fmt.Errorf("model is required")
	}
	if len(req.Messages) == 0 {
		return fmt.Errorf("messages must not be empty")
	}
	for i, message := range req.Messages {
		if _, ok := validRoles[message.Role]; !ok {
			return fmt.Errorf("messages[%d].role %q is not valid", i, message.Role)
		}
	}
	return nil
}
