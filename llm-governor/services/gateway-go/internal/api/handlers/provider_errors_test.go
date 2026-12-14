package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
)

func intPtr(v int) *int { return &v }

func TestWriteProviderErrorMapping(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantType   string
		wantCode   string
	}{
		{"timeout", &interfaces.ProviderError{Kind: interfaces.ErrorTimeout, Retryable: true}, http.StatusGatewayTimeout, "server_error", "upstream_timeout"},
		{"canceled", &interfaces.ProviderError{Kind: interfaces.ErrorCanceled}, statusClientClosedRequest, "server_error", "request_canceled"},
		{"upstream 4xx", &interfaces.ProviderError{Kind: interfaces.ErrorUpstream4xx, Status: 400, Message: "bad"}, http.StatusBadRequest, "invalid_request_error", "upstream_error"},
		{"upstream 4xx bad status", &interfaces.ProviderError{Kind: interfaces.ErrorUpstream4xx, Status: 900}, http.StatusBadRequest, "invalid_request_error", "upstream_error"},
		{"upstream 5xx", &interfaces.ProviderError{Kind: interfaces.ErrorUpstream5xx, Status: 500, Retryable: true}, http.StatusBadGateway, "server_error", "upstream_error"},
		{"network", &interfaces.ProviderError{Kind: interfaces.ErrorNetwork, Retryable: true}, http.StatusBadGateway, "server_error", "upstream_network_error"},
		{"rate limited", &interfaces.ProviderError{Kind: interfaces.ErrorRateLimited, Status: 429, Retryable: true}, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded"},
		{"plain error", errors.New("boom"), http.StatusBadGateway, "server_error", "upstream_network_error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			WriteProviderError(rec, tc.err, nil)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			var env struct {
				Error struct {
					Message string `json:"message"`
					Type    string `json:"type"`
					Code    string `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
				t.Fatalf("invalid JSON: %v", err)
			}
			if env.Error.Message == "" || env.Error.Type != tc.wantType || env.Error.Code != tc.wantCode {
				t.Fatalf("envelope = %+v", env.Error)
			}
		})
	}
}

func newTestRegistry(t *testing.T, provider *mock.Provider, models map[string]string) *registry.Registry {
	t.Helper()
	reg, err := registry.New(map[string]interfaces.Provider{"mock": provider}, models)
	if err != nil {
		t.Fatalf("registry.New() error = %v", err)
	}
	return reg
}

func TestChatUnknownModelReturns404(t *testing.T) {
	reg := newTestRegistry(t, mock.New(mock.Config{}), map[string]string{"known": "mock"})
	handler := NewChat(ChatOptions{Registry: reg})
	body := `{"model":"unknown-model","messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", rec.Code, rec.Body.String())
	}
	var env struct {
		Error struct {
			Type string `json:"type"`
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if env.Error.Type != "invalid_request_error" || env.Error.Code != "model_not_found" {
		t.Fatalf("error envelope = %+v", env.Error)
	}
}

func TestChatProviderExecute(t *testing.T) {
	reg := newTestRegistry(t, mock.New(mock.Config{Content: "upstream answer"}), map[string]string{"m": "mock"})
	handler := NewChat(ChatOptions{Registry: reg})
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var resp ChatCompletionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if resp.Model != "m" || len(resp.Choices) != 1 || resp.Choices[0].Message.Content != "upstream answer" {
		t.Fatalf("response = %+v", resp)
	}
}

func TestChatProviderErrorMapped(t *testing.T) {
	provider := mock.New(mock.Config{
		ErrorAfterChunks: intPtr(0),
		ErrorKind:        interfaces.ErrorRateLimited,
		ErrorStatus:      http.StatusTooManyRequests,
		Retryable:        true,
		ErrorMessage:     "limited",
	})
	reg := newTestRegistry(t, provider, map[string]string{"m": "mock"})
	handler := NewChat(ChatOptions{Registry: reg})
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429: %s", rec.Code, rec.Body.String())
	}
	assertOpenAIErrorEnvelope(t, rec.Body.Bytes())
}

func TestChatProviderStreamSuccess(t *testing.T) {
	reg := newTestRegistry(t, mock.New(mock.Config{Content: "hello", ChunkCount: 2}), map[string]string{"m": "mock"})
	handler := NewChat(ChatOptions{Registry: reg})
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}
	streamBody := rec.Body.String()
	if !strings.Contains(streamBody, "data: [DONE]\n\n") {
		t.Fatalf("stream missing [DONE]: %s", streamBody)
	}
	// 2 content chunks + usage chunk + DONE = 4 events.
	if strings.Count(streamBody, "data: ") != 4 {
		t.Fatalf("expected 4 SSE data events, got: %s", streamBody)
	}
	events := strings.Split(strings.TrimSpace(streamBody), "\n\n")
	if len(events) != 4 {
		t.Fatalf("events = %d, want 4: %q", len(events), events)
	}
	if events[len(events)-1] != "data: [DONE]" {
		t.Fatalf("last event = %q", events[len(events)-1])
	}
	var chunk ChatCompletionChunk
	if err := json.Unmarshal([]byte(strings.TrimPrefix(events[0], "data: ")), &chunk); err != nil {
		t.Fatalf("chunk JSON: %v", err)
	}
	if len(chunk.Choices) != 1 || chunk.Choices[0].Delta.Content != "hel" {
		t.Fatalf("first chunk = %+v", chunk)
	}
	var usageChunk ChatCompletionChunk
	if err := json.Unmarshal([]byte(strings.TrimPrefix(events[2], "data: ")), &usageChunk); err != nil {
		t.Fatalf("usage chunk JSON: %v", err)
	}
	if usageChunk.Usage == nil || usageChunk.Usage.TotalTokens != 18 || len(usageChunk.Choices) != 0 {
		t.Fatalf("usage chunk = %+v", usageChunk)
	}
}

type spyWriter struct {
	mu          sync.Mutex
	header      http.Header
	writes      []byte
	writeHeader int
	status      int
}

func newSpyWriter() *spyWriter {
	return &spyWriter{header: make(http.Header)}
}

func (s *spyWriter) Header() http.Header { return s.header }

func (s *spyWriter) WriteHeader(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeHeader++
	if s.status == 0 {
		s.status = status
	}
}

func (s *spyWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeHeader == 0 {
		s.writeHeader++
		s.status = http.StatusOK
	}
	s.writes = append(s.writes, p...)
	return len(p), nil
}

func TestChatStreamMidStreamErrorCommitsOnce(t *testing.T) {
	provider := mock.New(mock.Config{
		Content:          "hello",
		ChunkCount:       2,
		ErrorAfterChunks: intPtr(1),
		ErrorKind:        interfaces.ErrorUpstream5xx,
		ErrorStatus:      http.StatusInternalServerError,
		Retryable:        true,
	})
	reg := newTestRegistry(t, provider, map[string]string{"m": "mock"})
	handler := NewChat(ChatOptions{Registry: reg})
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`
	spy := newSpyWriter()
	handler(spy, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if spy.writeHeader != 1 {
		t.Fatalf("WriteHeader calls = %d, want 1", spy.writeHeader)
	}
	if spy.status != http.StatusOK {
		t.Fatalf("status = %d, want 200", spy.status)
	}
	text := string(spy.writes)
	if !strings.Contains(text, `"content":"hel"`) {
		t.Fatalf("stream body missing first chunk: %q", text)
	}
	if !strings.Contains(text, `"error"`) {
		t.Fatalf("stream missing error event: %q", text)
	}
	if strings.Contains(text, "data: [DONE]") {
		t.Fatalf("truncated stream should not emit [DONE]: %q", text)
	}
}

func TestChatStreamPreCommitErrorIsJSON(t *testing.T) {
	provider := mock.New(mock.Config{
		ErrorAfterChunks: intPtr(0),
		ErrorKind:        interfaces.ErrorUpstream5xx,
		ErrorStatus:      http.StatusInternalServerError,
		Retryable:        true,
	})
	reg := newTestRegistry(t, provider, map[string]string{"m": "mock"})
	handler := NewChat(ChatOptions{Registry: reg})
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`
	spy := newSpyWriter()
	handler(spy, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if spy.writeHeader != 1 {
		t.Fatalf("WriteHeader calls = %d, want 1", spy.writeHeader)
	}
	if spy.status != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", spy.status)
	}
	if ct := spy.header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
	assertOpenAIErrorEnvelope(t, spy.writes)
}
