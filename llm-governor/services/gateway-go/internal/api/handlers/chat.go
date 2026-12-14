package handlers

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/apierror"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intake/metadata"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
)

// ClientTimeoutHeader carries an optional per-request timeout in milliseconds.
const ClientTimeoutHeader = "X-Request-Timeout-Ms"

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

// ChatChunkDelta is one streamed delta.
type ChatChunkDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

// ChatChunkChoice is one streamed choice.
type ChatChunkChoice struct {
	Index        int            `json:"index"`
	Delta        ChatChunkDelta `json:"delta"`
	FinishReason string         `json:"finish_reason"`
}

// ChatCompletionChunk is the OpenAI-format stream chunk envelope.
type ChatCompletionChunk struct {
	ID      string            `json:"id,omitempty"`
	Object  string            `json:"object"`
	Created int64             `json:"created,omitempty"`
	Model   string            `json:"model,omitempty"`
	Choices []ChatChunkChoice `json:"choices"`
	Usage   *ChatUsage        `json:"usage,omitempty"`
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
	Engine     *engine.Engine
	Registry   *registry.Registry
	Governance *pipeline.Pipeline
	Logger     *slog.Logger
}

// ChatCompletions handles POST /v1/chat/completions using the default offline engine.
func ChatCompletions(w http.ResponseWriter, r *http.Request) {
	handleChat(w, r, ChatOptions{})
}

// NewChat builds a provider-backed POST /v1/chat/completions handler.
func NewChat(opts ChatOptions) http.HandlerFunc {
	if opts.Engine == nil && opts.Registry != nil {
		engOpts := engine.Options{Resolver: opts.Registry, Logger: opts.Logger}
		if opts.Governance != nil {
			engOpts.Governance = opts.Governance
		}
		if eng, err := engine.New(engOpts); err == nil {
			opts.Engine = eng
		}
	}
	return func(w http.ResponseWriter, r *http.Request) {
		handleChat(w, r, opts)
	}
}

var (
	defaultEngineOnce sync.Once
	defaultEngine     *engine.Engine
	defaultEngineErr  error
)

func defaultChatEngine() (*engine.Engine, error) {
	defaultEngineOnce.Do(func() {
		reg, err := registry.New(
			map[string]interfaces.Provider{"mock": mock.New(mock.Config{})},
			map[string]string{
				"mock-gpt-4o":      "mock",
				"mock-gpt-4o-mini": "mock",
			},
		)
		if err != nil {
			defaultEngineErr = err
			return
		}
		defaultEngine, defaultEngineErr = engine.New(engine.Options{Resolver: reg})
	})
	return defaultEngine, defaultEngineErr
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

	eng := opts.Engine
	if eng == nil {
		eng, err = defaultChatEngine()
		if err != nil {
			apierror.Internal(w)
			return
		}
	}
	providerReq := toProviderRequest(&req)
	clientTimeout := parseClientTimeout(r)
	reqCtx := r.Context()
	if opts.Governance != nil {
		facts := metadata.RequestFacts{
			Model:        req.Model,
			Stream:       req.Stream,
			MaxTokens:    req.MaxTokens,
			MessageCount: len(req.Messages),
		}
		reqCtx = pipeline.WithRequestContext(reqCtx, r, facts)
	}

	if req.Stream {
		err := eng.RunStream(reqCtx, providerReq, clientTimeout, &httpStreamWriter{w: w})
		if err != nil {
			var streamErr *engine.StreamError
			if errors.As(err, &streamErr) && streamErr.Committed {
				return
			}
			if errors.Is(err, registry.ErrUnknownModel) {
				writeUnknownModel(w, req.Model)
				return
			}
			WriteProviderError(w, err, opts.Logger)
		}
		return
	}

	resp, err := eng.Run(reqCtx, providerReq, clientTimeout)
	if err != nil {
		if errors.Is(err, registry.ErrUnknownModel) {
			writeUnknownModel(w, req.Model)
			return
		}
		WriteProviderError(w, err, opts.Logger)
		return
	}
	writeJSON(w, http.StatusOK, toChatResponse(resp, req.Model))
}

func writeUnknownModel(w http.ResponseWriter, model string) {
	apierror.Write(w, http.StatusNotFound, fmt.Sprintf("The model %q does not exist", model), "invalid_request_error", "model_not_found")
}

func parseClientTimeout(r *http.Request) time.Duration {
	raw := strings.TrimSpace(r.Header.Get(ClientTimeoutHeader))
	if raw == "" {
		return 0
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms <= 0 {
		return 0
	}
	if ms > math.MaxInt64/int64(time.Millisecond) {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}

type httpStreamWriter struct {
	w http.ResponseWriter
}

func (s *httpStreamWriter) Header() http.Header         { return s.w.Header() }
func (s *httpStreamWriter) WriteHeader(statusCode int)  { s.w.WriteHeader(statusCode) }
func (s *httpStreamWriter) Write(p []byte) (int, error) { return s.w.Write(p) }
func (s *httpStreamWriter) Flush() {
	_ = http.NewResponseController(s.w).Flush()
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
