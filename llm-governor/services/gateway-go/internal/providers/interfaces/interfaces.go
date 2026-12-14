// Package interfaces defines the provider contract used by the execution runtime.
package interfaces

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
)

// Provider executes non-streaming and streaming completions against an upstream.
type Provider interface {
	Name() string
	Execute(ctx context.Context, req *Request) (*Response, error)
	Stream(ctx context.Context, req *Request) (StreamReader, error)
}

// StreamReader yields chunks in order and returns io.EOF when the stream ends.
type StreamReader interface {
	Next() (Chunk, error)
	Close() error
}

// Usage reports token counts for a completion.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// Message is one chat message with unknown fields preserved.
type Message struct {
	Role    string                     `json:"role"`
	Content json.RawMessage            `json:"content,omitempty"`
	Extra   map[string]json.RawMessage `json:"-"`
}

// MarshalJSON encodes known message fields and merges passthrough fields.
func (m Message) MarshalJSON() ([]byte, error) {
	out := make(map[string]any, len(m.Extra)+2)
	for k, v := range m.Extra {
		out[k] = v
	}
	out["role"] = m.Role
	if len(m.Content) > 0 {
		out["content"] = m.Content
	}
	return json.Marshal(out)
}

// UnmarshalJSON decodes known message fields and preserves unknown fields.
func (m *Message) UnmarshalJSON(data []byte) error {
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

// Params carries typed generation parameters.
type Params struct {
	Temperature *float64 `json:"temperature,omitempty"`
	MaxTokens   *int     `json:"max_tokens,omitempty"`
	TopP        *float64 `json:"top_p,omitempty"`
}

// Request is a provider-agnostic completion request.
type Request struct {
	Model    string
	Messages []Message
	Params   Params
	Stream   bool
	Raw      map[string]json.RawMessage
}

// Response is a provider-agnostic non-streaming completion response.
type Response struct {
	ID           string
	Object       string
	Created      int64
	Model        string
	Role         string
	Content      string
	FinishReason string
	Usage        Usage
	Raw          map[string]json.RawMessage
}

// Chunk is one streaming completion delta.
type Chunk struct {
	ID           string
	Object       string
	Created      int64
	Model        string
	Role         string
	Content      string
	FinishReason string
	Usage        *Usage
	Raw          map[string]json.RawMessage
}

// ErrorKind categorizes provider failures for HTTP mapping.
type ErrorKind string

const (
	ErrorTimeout     ErrorKind = "timeout"
	ErrorCanceled    ErrorKind = "canceled"
	ErrorUpstream4xx ErrorKind = "upstream_4xx"
	ErrorUpstream5xx ErrorKind = "upstream_5xx"
	ErrorNetwork     ErrorKind = "network"
	ErrorRateLimited ErrorKind = "rate_limited"
)

// Short aliases for the ProviderError kinds.
const (
	Timeout     = ErrorTimeout
	Canceled    = ErrorCanceled
	Upstream4xx = ErrorUpstream4xx
	Upstream5xx = ErrorUpstream5xx
	Network     = ErrorNetwork
	RateLimited = ErrorRateLimited
)

// ProviderError is a typed upstream failure.
type ProviderError struct {
	Kind      ErrorKind
	Status    int
	Retryable bool
	Message   string
	Err       error
}

// Error implements error.
func (e *ProviderError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	if e.Status != 0 {
		return fmt.Sprintf("provider error (%s): status %d", e.Kind, e.Status)
	}
	return fmt.Sprintf("provider error (%s)", e.Kind)
}

// Unwrap returns the underlying error.
func (e *ProviderError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ClassifyHTTPStatus maps an upstream HTTP status to a ProviderError.
func ClassifyHTTPStatus(status int, message string) *ProviderError {
	if message == "" {
		message = fmt.Sprintf("upstream returned status %d", status)
	}
	switch {
	case status == 429:
		return &ProviderError{Kind: ErrorRateLimited, Status: status, Retryable: true, Message: message}
	case status >= 400 && status < 500:
		return &ProviderError{Kind: ErrorUpstream4xx, Status: status, Retryable: false, Message: message}
	case status >= 500:
		return &ProviderError{Kind: ErrorUpstream5xx, Status: status, Retryable: true, Message: message}
	default:
		return &ProviderError{Kind: ErrorNetwork, Status: status, Retryable: false, Message: message}
	}
}

// NormalizeError converts arbitrary errors into a typed ProviderError.
func NormalizeError(ctx context.Context, err error) *ProviderError {
	if err == nil {
		return nil
	}
	var pe *ProviderError
	if errors.As(err, &pe) {
		return pe
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return normalizeContextError(ctxErr, err)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &ProviderError{Kind: ErrorTimeout, Retryable: true, Message: "upstream request timed out", Err: err}
	}
	if errors.Is(err, context.Canceled) {
		return &ProviderError{Kind: ErrorCanceled, Retryable: false, Message: "request canceled", Err: err}
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &ProviderError{Kind: ErrorTimeout, Retryable: true, Message: "upstream request timed out", Err: err}
	}
	return &ProviderError{Kind: ErrorNetwork, Retryable: true, Message: err.Error(), Err: err}
}

func normalizeContextError(ctxErr error, err error) *ProviderError {
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return &ProviderError{Kind: ErrorTimeout, Retryable: true, Message: "upstream request timed out", Err: err}
	}
	return &ProviderError{Kind: ErrorCanceled, Retryable: false, Message: "request canceled", Err: err}
}
