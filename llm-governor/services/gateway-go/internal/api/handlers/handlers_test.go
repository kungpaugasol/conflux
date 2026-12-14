package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthz(t *testing.T) {
	rec := httptest.NewRecorder()
	Healthz(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestReadyz(t *testing.T) {
	rec := httptest.NewRecorder()
	Readyz(nil)(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	Readyz([]Checker{func(context.Context) error { return nil }})(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status with passing checker = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	Readyz([]Checker{func(context.Context) error { return errors.New("not ready") }})(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status with failing checker = %d, want 503", rec.Code)
	}
}

func TestModels(t *testing.T) {
	rec := httptest.NewRecorder()
	Models(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var response ModelsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("invalid models JSON: %v", err)
	}
	if response.Object != "list" || len(response.Data) == 0 {
		t.Fatalf("unexpected models response: %+v", response)
	}
}

func TestChatCompletionsMock(t *testing.T) {
	body := `{"model":"mock-gpt-4o","messages":[{"role":"user","content":"hello"}],"temperature":0.5,"max_tokens":32,"custom":{"nested":true}}`
	rec := httptest.NewRecorder()
	ChatCompletions(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var response ChatCompletionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("invalid response JSON: %v", err)
	}
	if response.Object != "chat.completion" || response.Model != "mock-gpt-4o" {
		t.Fatalf("unexpected response: %+v", response)
	}
	if len(response.Choices) != 1 || response.Choices[0].Message.Role != "assistant" {
		t.Fatalf("unexpected choices: %+v", response.Choices)
	}
}

func TestChatRequestPreservesUnknownFields(t *testing.T) {
	body := `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":false,"temperature":0.2,"max_tokens":5,"custom":{"nested":true},"other":"value"}`
	var req ChatCompletionRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if string(req.Extra["custom"]) != `{"nested":true}` {
		t.Fatalf("custom extra = %s", req.Extra["custom"])
	}
	if string(req.Extra["other"]) != `"value"` {
		t.Fatalf("other extra = %s", req.Extra["other"])
	}
	if req.Temperature == nil || *req.Temperature != 0.2 {
		t.Fatalf("temperature = %v", req.Temperature)
	}
	if req.MaxTokens == nil || *req.MaxTokens != 5 {
		t.Fatalf("max_tokens = %v", req.MaxTokens)
	}
}

func TestChatCompletionsErrors(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{name: "invalid json", body: `{`, wantStatus: http.StatusBadRequest},
		{name: "missing model", body: `{"messages":[{"role":"user","content":"hi"}]}`, wantStatus: http.StatusBadRequest},
		{name: "empty messages", body: `{"model":"m","messages":[]}`, wantStatus: http.StatusBadRequest},
		{name: "invalid role", body: `{"model":"m","messages":[{"role":"wizard","content":"hi"}]}`, wantStatus: http.StatusBadRequest},
		{name: "stream not implemented", body: `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`, wantStatus: http.StatusNotImplemented},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			ChatCompletions(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(tc.body)))
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			assertOpenAIErrorEnvelope(t, rec.Body.Bytes())
		})
	}
}

func BenchmarkChatCompletions(b *testing.B) {
	body := []byte(`{"model":"mock-gpt-4o","messages":[{"role":"user","content":"hello"}],"temperature":0.5,"max_tokens":32}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
		ChatCompletions(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status = %d, want 200", rec.Code)
		}
	}
}

func assertOpenAIErrorEnvelope(t *testing.T, body []byte) {
	t.Helper()
	var envelope struct {
		Error *struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("invalid error JSON: %v (%s)", err, string(body))
	}
	if envelope.Error == nil || envelope.Error.Message == "" || envelope.Error.Type == "" || envelope.Error.Code == "" {
		t.Fatalf("incomplete OpenAI error envelope: %s", string(body))
	}
}
