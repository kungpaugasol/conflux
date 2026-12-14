// Package openai implements a generic OpenAI-compatible HTTP upstream provider.
package openai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

const (
	defaultTimeout       = 30 * time.Second
	maxErrorBodyBytes    = 64 << 10
	maxDrainBytes        = 64 << 10
	maxSuccessDrainBytes = 1 << 20
	maxSSELineBytes      = 1 << 20
	maxErrorMessageRunes = 512
)

var errSSELineTooLong = errors.New("SSE line exceeds maximum length")

// Config configures an OpenAI-compatible upstream provider.
type Config struct {
	Name    string
	BaseURL string
	APIKey  string
	Timeout time.Duration
}

// Provider is an OpenAI-compatible HTTP upstream provider.
type Provider struct {
	name      string
	baseURL   string
	apiKey    string
	timeout   time.Duration
	client    *http.Client
	transport *http.Transport
}

// New creates an OpenAI-compatible provider with a shared tuned transport.
func New(cfg Config) (*Provider, error) {
	name := strings.ToLower(strings.TrimSpace(cfg.Name))
	if name == "" {
		name = "openai"
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("provider %q: invalid base URL: %w", name, err)
	}
	if baseURL == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("provider %q: base URL must be an absolute http(s) URL", name)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   64,
		MaxConnsPerHost:       0,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		ResponseHeaderTimeout: timeout,
	}
	return &Provider{
		name:      name,
		baseURL:   baseURL,
		apiKey:    cfg.APIKey,
		timeout:   timeout,
		client:    &http.Client{Transport: transport},
		transport: transport,
	}, nil
}

// Name returns the provider name.
func (p *Provider) Name() string {
	return p.name
}

// CloseIdleConnections releases pooled idle connections.
func (p *Provider) CloseIdleConnections() {
	if p.transport != nil {
		p.transport.CloseIdleConnections()
	}
}

// Execute performs a non-streaming chat completion.
func (p *Provider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil {
		req = &interfaces.Request{}
	}
	body, err := marshalRequest(req, false)
	if err != nil {
		return nil, &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "failed to encode upstream request", Err: err}
	}

	reqCtx := ctx
	var cancel context.CancelFunc
	if p.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, p.timeout)
		defer cancel()
	}

	httpReq, err := p.newRequest(reqCtx, body, false)
	if err != nil {
		return nil, &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "failed to build upstream request", Err: err}
	}
	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, interfaces.NormalizeError(reqCtx, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		message := readErrorMessage(resp.Body)
		return nil, interfaces.ClassifyHTTPStatus(resp.StatusCode, message)
	}

	var decoded upstreamResponse
	decodeErr := json.NewDecoder(resp.Body).Decode(&decoded)
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxSuccessDrainBytes))
	_ = resp.Body.Close()
	if decodeErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, interfaces.NormalizeError(ctx, ctxErr)
		}
		return nil, &interfaces.ProviderError{
			Kind:      interfaces.ErrorNetwork,
			Retryable: false,
			Message:   "malformed upstream response",
			Err:       decodeErr,
		}
	}

	result := &interfaces.Response{
		ID:      decoded.ID,
		Object:  decoded.Object,
		Created: decoded.Created,
		Model:   decoded.Model,
		Role:    "assistant",
		Usage: interfaces.Usage{
			PromptTokens:     decoded.Usage.PromptTokens,
			CompletionTokens: decoded.Usage.CompletionTokens,
			TotalTokens:      decoded.Usage.TotalTokens,
		},
	}
	if result.Object == "" {
		result.Object = "chat.completion"
	}
	if result.Model == "" {
		result.Model = req.Model
	}
	if len(decoded.Choices) > 0 {
		choice := decoded.Choices[0]
		if choice.Message.Role != "" {
			result.Role = choice.Message.Role
		}
		result.Content = choice.Message.Content
		result.FinishReason = choice.FinishReason
	}
	return result, nil
}

// Stream performs a streaming chat completion and returns an SSE chunk reader.
func (p *Provider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil {
		req = &interfaces.Request{}
	}
	body, err := marshalRequest(req, true)
	if err != nil {
		return nil, &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "failed to encode upstream request", Err: err}
	}
	httpReq, err := p.newRequest(ctx, body, true)
	if err != nil {
		return nil, &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Message: "failed to build upstream request", Err: err}
	}
	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, interfaces.NormalizeError(ctx, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		message := readErrorMessage(resp.Body)
		return nil, interfaces.ClassifyHTTPStatus(resp.StatusCode, message)
	}
	return &sseStreamReader{
		ctx:    ctx,
		body:   resp.Body,
		reader: bufio.NewReaderSize(resp.Body, 32<<10),
	}, nil
}

func (p *Provider) newRequest(ctx context.Context, body []byte, stream bool) (*http.Request, error) {
	endpoint := p.baseURL + "/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if stream {
		httpReq.Header.Set("Accept", "text/event-stream")
	} else {
		httpReq.Header.Set("Accept", "application/json")
	}
	if p.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.apiKey)
	}
	return httpReq, nil
}

func marshalRequest(req *interfaces.Request, stream bool) ([]byte, error) {
	payload := make(map[string]any, 8+len(req.Raw))
	for key, value := range req.Raw {
		switch key {
		case "model", "messages", "stream", "temperature", "max_tokens", "top_p":
			continue
		}
		payload[key] = value
	}
	payload["model"] = req.Model
	payload["messages"] = req.Messages
	if stream {
		payload["stream"] = true
		streamOptions := map[string]any{"include_usage": true}
		if rawOptions, ok := req.Raw["stream_options"]; ok && len(rawOptions) > 0 {
			var decoded map[string]any
			if err := json.Unmarshal(rawOptions, &decoded); err == nil && decoded != nil {
				streamOptions = decoded
				streamOptions["include_usage"] = true
			}
		}
		payload["stream_options"] = streamOptions
	}
	if req.Params.Temperature != nil {
		payload["temperature"] = *req.Params.Temperature
	}
	if req.Params.MaxTokens != nil {
		payload["max_tokens"] = *req.Params.MaxTokens
	}
	if req.Params.TopP != nil {
		payload["top_p"] = *req.Params.TopP
	}
	return json.Marshal(payload)
}

type upstreamResponse struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Message struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
}

type upstreamChunk struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Delta struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

type sseStreamReader struct {
	ctx       context.Context
	body      io.ReadCloser
	reader    *bufio.Reader
	done      atomic.Bool
	closed    atomic.Bool
	closeOnce sync.Once
}

// Next returns the next streamed chunk. io.EOF is returned only after [DONE].
func (r *sseStreamReader) Next() (interfaces.Chunk, error) {
	if r.closed.Load() || r.done.Load() {
		return interfaces.Chunk{}, io.EOF
	}
	for {
		line, err := readLineLimited(r.reader, maxSSELineBytes)
		if err != nil {
			if ctxErr := r.ctx.Err(); ctxErr != nil {
				return interfaces.Chunk{}, interfaces.NormalizeError(r.ctx, ctxErr)
			}
			if r.closed.Load() {
				return interfaces.Chunk{}, io.EOF
			}
			if errors.Is(err, io.EOF) {
				return interfaces.Chunk{}, &interfaces.ProviderError{
					Kind:      interfaces.ErrorNetwork,
					Retryable: true,
					Message:   "upstream stream ended without [DONE]",
					Err:       err,
				}
			}
			if errors.Is(err, errSSELineTooLong) {
				return interfaces.Chunk{}, &interfaces.ProviderError{
					Kind:      interfaces.ErrorNetwork,
					Retryable: false,
					Message:   "malformed upstream SSE line",
					Err:       err,
				}
			}
			return interfaces.Chunk{}, &interfaces.ProviderError{
				Kind:      interfaces.ErrorNetwork,
				Retryable: true,
				Message:   "upstream stream read failed",
				Err:       err,
			}
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "data:") {
			data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if data == "" {
				continue
			}
			if data == "[DONE]" {
				r.done.Store(true)
				return interfaces.Chunk{}, io.EOF
			}
			var decoded upstreamChunk
			if err := json.Unmarshal([]byte(data), &decoded); err != nil {
				return interfaces.Chunk{}, &interfaces.ProviderError{
					Kind:      interfaces.ErrorNetwork,
					Retryable: false,
					Message:   "malformed upstream SSE chunk",
					Err:       err,
				}
			}
			if decoded.Error != nil {
				message := decoded.Error.Message
				if message == "" {
					message = "upstream stream error"
				}
				return interfaces.Chunk{}, &interfaces.ProviderError{
					Kind:      interfaces.ErrorUpstream5xx,
					Status:    http.StatusBadGateway,
					Retryable: true,
					Message:   message,
				}
			}
			chunk := interfaces.Chunk{
				ID:      decoded.ID,
				Object:  decoded.Object,
				Created: decoded.Created,
				Model:   decoded.Model,
			}
			if chunk.Object == "" {
				chunk.Object = "chat.completion.chunk"
			}
			if len(decoded.Choices) > 0 {
				choice := decoded.Choices[0]
				chunk.Role = choice.Delta.Role
				chunk.Content = choice.Delta.Content
				chunk.FinishReason = choice.FinishReason
			}
			if decoded.Usage != nil {
				chunk.Usage = &interfaces.Usage{
					PromptTokens:     decoded.Usage.PromptTokens,
					CompletionTokens: decoded.Usage.CompletionTokens,
					TotalTokens:      decoded.Usage.TotalTokens,
				}
			}
			return chunk, nil
		}
		if strings.HasPrefix(line, "event:") || strings.HasPrefix(line, "id:") || strings.HasPrefix(line, "retry:") {
			continue
		}
		return interfaces.Chunk{}, &interfaces.ProviderError{
			Kind:      interfaces.ErrorNetwork,
			Retryable: false,
			Message:   "malformed upstream SSE line",
		}
	}
}

// Close closes the upstream response body and is idempotent.
func (r *sseStreamReader) Close() error {
	var err error
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		if r.body != nil {
			err = r.body.Close()
		}
	})
	return err
}

func readLineLimited(reader *bufio.Reader, limit int) (string, error) {
	var buf []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(buf)+len(fragment) > limit {
			return "", errSSELineTooLong
		}
		buf = append(buf, fragment...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			if errors.Is(err, io.EOF) && len(buf) > 0 {
				return string(buf), nil
			}
			return string(buf), err
		}
		return string(buf), nil
	}
}

func readErrorMessage(body io.ReadCloser) string {
	if body == nil {
		return ""
	}
	raw, _ := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes))
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
	_ = body.Close()
	message := strings.TrimSpace(string(raw))
	if message == "" {
		return ""
	}
	var envelope struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil && envelope.Error.Message != "" {
		message = envelope.Error.Message
	}
	runes := []rune(message)
	if len(runes) > maxErrorMessageRunes {
		message = string(runes[:maxErrorMessageRunes])
	}
	return message
}
