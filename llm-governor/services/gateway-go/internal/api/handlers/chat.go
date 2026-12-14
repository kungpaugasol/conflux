package handlers

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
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

// ChatOptions configures the provider-backed chat handler.
type ChatOptions struct {
	Registry *registry.Registry
	Logger   *slog.Logger
}

// ChatCompletions handles POST /v1/chat/completions with a static mock.
func ChatCompletions(w http.ResponseWriter, r *http.Request) {
	handleChat(w, r, ChatOptions{})
}

// NewChat builds a provider-backed POST /v1/chat/completions handler.
func NewChat(opts ChatOptions) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		handleChat(w, r, opts)
	}
}

func handleChat(w http.ResponseWriter, r *http.Request, opts ChatOptions) {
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

	if opts.Registry == nil {
		handleLegacyChat(w, req)
		return
	}

	provider, err := opts.Registry.ProviderForModel(req.Model)
	if err != nil {
		if errors.Is(err, registry.ErrUnknownModel) {
			apierror.Write(w, http.StatusNotFound, fmt.Sprintf("The model %q does not exist", req.Model), "invalid_request_error", "model_not_found")
			return
		}
		apierror.Internal(w)
		return
	}

	providerReq := toProviderRequest(&req)
	if req.Stream {
		handleProviderStream(w, r, provider, providerReq, req.Model, opts.Logger)
		return
	}
	resp, err := provider.Execute(r.Context(), providerReq)
	if err != nil {
		WriteProviderError(w, err, opts.Logger)
		return
	}
	writeJSON(w, http.StatusOK, toChatResponse(resp, req.Model))
}

func handleLegacyChat(w http.ResponseWriter, req ChatCompletionRequest) {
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

func toProviderRequest(req *ChatCompletionRequest) *interfaces.Request {
	messages := make([]interfaces.Message, len(req.Messages))
	for i, message := range req.Messages {
		messages[i] = interfaces.Message{
			Role:    message.Role,
			Content: append(json.RawMessage(nil), message.Content...),
			Extra:   copyRawMap(message.Extra),
		}
	}
	return &interfaces.Request{
		Model:    req.Model,
		Messages: messages,
		Stream:   req.Stream,
		Params: interfaces.Params{
			Temperature: req.Temperature,
			MaxTokens:   req.MaxTokens,
		},
		Raw: copyRawMap(req.Extra),
	}
}

func copyRawMap(in map[string]json.RawMessage) map[string]json.RawMessage {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]json.RawMessage, len(in))
	for key, value := range in {
		out[key] = append(json.RawMessage(nil), value...)
	}
	return out
}

func toChatResponse(resp *interfaces.Response, fallbackModel string) ChatCompletionResponse {
	if resp == nil {
		return ChatCompletionResponse{
			ID:      "chatcmpl",
			Object:  "chat.completion",
			Created: time.Now().Unix(),
			Model:   fallbackModel,
			Choices: []ChatChoice{{Index: 0, Message: ChatResponseMessage{Role: "assistant"}, FinishReason: "stop"}},
		}
	}
	id := resp.ID
	if id == "" {
		id = "chatcmpl"
	}
	object := resp.Object
	if object == "" {
		object = "chat.completion"
	}
	created := resp.Created
	if created == 0 {
		created = time.Now().Unix()
	}
	model := resp.Model
	if model == "" {
		model = fallbackModel
	}
	role := resp.Role
	if role == "" {
		role = "assistant"
	}
	finishReason := resp.FinishReason
	if finishReason == "" {
		finishReason = "stop"
	}
	return ChatCompletionResponse{
		ID:      id,
		Object:  object,
		Created: created,
		Model:   model,
		Choices: []ChatChoice{
			{
				Index:        0,
				Message:      ChatResponseMessage{Role: role, Content: resp.Content},
				FinishReason: finishReason,
			},
		},
		Usage: ChatUsage{
			PromptTokens:     resp.Usage.PromptTokens,
			CompletionTokens: resp.Usage.CompletionTokens,
			TotalTokens:      resp.Usage.TotalTokens,
		},
	}
}

type streamState struct {
	w         http.ResponseWriter
	flusher   http.Flusher
	committed bool
	model     string
}

func newStreamState(w http.ResponseWriter, model string) *streamState {
	flusher, _ := w.(http.Flusher)
	return &streamState{w: w, flusher: flusher, model: model}
}

func (s *streamState) commit() {
	if s.committed {
		return
	}
	s.w.Header().Set("Content-Type", "text/event-stream")
	s.w.Header().Set("Cache-Control", "no-cache")
	s.w.Header().Set("Connection", "keep-alive")
	s.w.Header().Set("X-Accel-Buffering", "no")
	s.w.WriteHeader(http.StatusOK)
	s.committed = true
	s.flush()
}

func (s *streamState) flush() {
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

type ChatChunkDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

type ChatChunkChoice struct {
	Index        int            `json:"index"`
	Delta        ChatChunkDelta `json:"delta"`
	FinishReason string         `json:"finish_reason"`
}

type ChatCompletionChunk struct {
	ID      string            `json:"id,omitempty"`
	Object  string            `json:"object"`
	Created int64             `json:"created,omitempty"`
	Model   string            `json:"model,omitempty"`
	Choices []ChatChunkChoice `json:"choices"`
	Usage   *ChatUsage        `json:"usage,omitempty"`
}

func (s *streamState) writeChunk(chunk interfaces.Chunk) error {
	s.commit()
	id := chunk.ID
	if id == "" {
		id = "chatcmpl"
	}
	object := chunk.Object
	if object == "" {
		object = "chat.completion.chunk"
	}
	created := chunk.Created
	if created == 0 {
		created = time.Now().Unix()
	}
	model := chunk.Model
	if model == "" {
		model = s.model
	}
	out := ChatCompletionChunk{
		ID:      id,
		Object:  object,
		Created: created,
		Model:   model,
		Choices: make([]ChatChunkChoice, 0, 1),
	}
	if chunk.Usage != nil {
		out.Usage = &ChatUsage{
			PromptTokens:     chunk.Usage.PromptTokens,
			CompletionTokens: chunk.Usage.CompletionTokens,
			TotalTokens:      chunk.Usage.TotalTokens,
		}
	} else {
		out.Choices = append(out.Choices, ChatChunkChoice{
			Index: 0,
			Delta: ChatChunkDelta{
				Role:    chunk.Role,
				Content: chunk.Content,
			},
			FinishReason: chunk.FinishReason,
		})
	}
	payload, err := json.Marshal(out)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(s.w, "data: %s\n\n", payload); err != nil {
		return err
	}
	s.flush()
	return nil
}

func (s *streamState) writeDone() {
	s.commit()
	_, _ = io.WriteString(s.w, "data: [DONE]\n\n")
	s.flush()
}

func (s *streamState) writeError(message, errType, code string) {
	if !s.committed {
		return
	}
	payload, _ := json.Marshal(apierror.Envelope{
		Error: apierror.Body{Message: message, Type: errType, Code: code},
	})
	_, _ = fmt.Fprintf(s.w, "data: %s\n\n", payload)
	s.flush()
}

func handleProviderStream(w http.ResponseWriter, r *http.Request, provider interfaces.Provider, req *interfaces.Request, model string, logger *slog.Logger) {
	stream, err := provider.Stream(r.Context(), req)
	if err != nil {
		WriteProviderError(w, err, logger)
		return
	}
	defer stream.Close()

	state := newStreamState(w, model)
	for {
		chunk, err := stream.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				if !state.committed {
					state.commit()
				}
				state.writeDone()
				return
			}
			pe := interfaces.NormalizeError(r.Context(), err)
			if !state.committed {
				WriteProviderError(w, pe, logger)
				return
			}
			status, message, errType, code := providerErrorDetails(pe)
			if logger != nil {
				logger.Warn("provider stream failed mid-stream",
					"kind", pe.Kind,
					"status", status,
					"retryable", pe.Retryable,
					"message", message,
				)
			}
			state.writeError(message, errType, code)
			return
		}
		if err := state.writeChunk(chunk); err != nil {
			if logger != nil {
				logger.Warn("failed to write stream chunk", "err", err)
			}
			return
		}
	}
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
