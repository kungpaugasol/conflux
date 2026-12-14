package middleware

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestIDAcceptsIncomingHeader(t *testing.T) {
	var gotID string
	var gotHeader string
	h := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = RequestIDFromContext(r.Context())
		gotHeader = w.Header().Get(RequestIDHeader)
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set(RequestIDHeader, "incoming-id")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if gotID != "incoming-id" {
		t.Fatalf("context request ID = %q, want %q", gotID, "incoming-id")
	}
	if gotHeader != "incoming-id" {
		t.Fatalf("response header = %q, want %q", gotHeader, "incoming-id")
	}
	if rec.Header().Get(RequestIDHeader) != "incoming-id" {
		t.Fatalf("recorder header = %q", rec.Header().Get(RequestIDHeader))
	}
}

func TestRequestIDGeneratesWhenMissing(t *testing.T) {
	var gotID string
	h := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = RequestIDFromContext(r.Context())
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if gotID == "" {
		t.Fatal("expected generated request ID in context")
	}
	if rec.Header().Get(RequestIDHeader) != gotID {
		t.Fatalf("response header = %q, context id = %q", rec.Header().Get(RequestIDHeader), gotID)
	}
}

func TestAccessLogFormatAndRedaction(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	h := RequestID(AccessLog(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("secret-response-body"))
	})))

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions?api_key=secret-query", strings.NewReader("secret-request-body"))
	req.Header.Set("Authorization", "Bearer super-secret-token")
	req.Header.Set(RequestIDHeader, "req-123")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	line := buf.String()
	for _, want := range []string{`"method":"POST"`, `"path":"/v1/chat/completions"`, `"status":201`, `"request_id":"req-123"`, `"duration"`} {
		if !strings.Contains(line, want) {
			t.Errorf("log line missing %s: %s", want, line)
		}
	}
	for _, secret := range []string{"super-secret-token", "secret-request-body", "secret-response-body", "Authorization", "secret-query"} {
		if strings.Contains(line, secret) {
			t.Errorf("log line leaked %q: %s", secret, line)
		}
	}
}

func TestRecoveryReturnsOpenAIError(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	h := Recovery(logger)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	var envelope struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("invalid JSON error envelope: %v (%s)", err, rec.Body.String())
	}
	if envelope.Error.Message == "" || envelope.Error.Type == "" || envelope.Error.Code == "" {
		t.Fatalf("incomplete error envelope: %+v", envelope)
	}
	if !strings.Contains(buf.String(), "panic recovered") {
		t.Fatalf("expected panic to be logged: %s", buf.String())
	}
}

func TestBodyLimitRejectsKnownOversizeBody(t *testing.T) {
	called := false
	h := BodyLimit(5)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("123456"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if called {
		t.Fatal("next handler should not be called for oversized body")
	}
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("expected OpenAI error envelope, got %s", rec.Body.String())
	}
}

func TestBodyLimitWrapsChunkedBody(t *testing.T) {
	h := BodyLimit(5)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("123456"))
	req.ContentLength = -1
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
}
