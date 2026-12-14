package routes

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestRouter(maxBodyBytes int64) http.Handler {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	return New(Options{Logger: logger, MaxBodyBytes: maxBodyBytes})
}

func TestRoutesTableDriven(t *testing.T) {
	router := newTestRouter(100)

	tests := []struct {
		name         string
		method       string
		path         string
		body         string
		wantStatus   int
		wantEnvelope bool
	}{
		{
			name:       "valid chat completion",
			method:     http.MethodPost,
			path:       "/v1/chat/completions",
			body:       `{"model":"mock-gpt-4o","messages":[{"role":"user","content":"hi"}]}`,
			wantStatus: http.StatusOK,
		},
		{
			name:         "invalid JSON",
			method:       http.MethodPost,
			path:         "/v1/chat/completions",
			body:         `{`,
			wantStatus:   http.StatusBadRequest,
			wantEnvelope: true,
		},
		{
			name:         "empty messages",
			method:       http.MethodPost,
			path:         "/v1/chat/completions",
			body:         `{"model":"m","messages":[]}`,
			wantStatus:   http.StatusBadRequest,
			wantEnvelope: true,
		},
		{
			name:         "oversize body",
			method:       http.MethodPost,
			path:         "/v1/chat/completions",
			body:         strings.Repeat("x", 128),
			wantStatus:   http.StatusRequestEntityTooLarge,
			wantEnvelope: true,
		},
		{
			name:         "stream true",
			method:       http.MethodPost,
			path:         "/v1/chat/completions",
			body:         `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			wantStatus:   http.StatusNotImplemented,
			wantEnvelope: true,
		},
		{
			name:         "unknown route",
			method:       http.MethodGet,
			path:         "/unknown",
			wantStatus:   http.StatusNotFound,
			wantEnvelope: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			router.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantEnvelope {
				assertEnvelope(t, rec.Body.Bytes())
			}
		})
	}
}

func TestRoutesSuccess(t *testing.T) {
	router := newTestRouter(1 << 20)

	tests := []struct {
		method string
		path   string
		body   string
	}{
		{method: http.MethodGet, path: "/healthz"},
		{method: http.MethodGet, path: "/readyz"},
		{method: http.MethodGet, path: "/v1/models"},
		{method: http.MethodPost, path: "/v1/chat/completions", body: `{"model":"mock-gpt-4o","messages":[{"role":"user","content":"hi"}]}`},
	}
	for _, tc := range tests {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("%s %s status = %d, want 200: %s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
		if rec.Header().Get("X-Request-ID") == "" {
			t.Errorf("%s %s missing X-Request-ID", tc.method, tc.path)
		}
	}
}

func TestRoutesOpenAIErrors(t *testing.T) {
	router := newTestRouter(100)

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		wantStatus int
	}{
		{name: "bad request", method: http.MethodPost, path: "/v1/chat/completions", body: `{"model":"","messages":[]}`, wantStatus: http.StatusBadRequest},
		{name: "not found", method: http.MethodGet, path: "/nope", wantStatus: http.StatusNotFound},
		{name: "method not allowed models", method: http.MethodPost, path: "/v1/models", wantStatus: http.StatusMethodNotAllowed},
		{name: "method not allowed healthz", method: http.MethodDelete, path: "/healthz", wantStatus: http.StatusMethodNotAllowed},
		{name: "method not allowed chat", method: http.MethodGet, path: "/v1/chat/completions", wantStatus: http.StatusMethodNotAllowed},
		{name: "payload too large", method: http.MethodPost, path: "/v1/chat/completions", body: strings.Repeat("x", 128), wantStatus: http.StatusRequestEntityTooLarge},
		{name: "not implemented", method: http.MethodPost, path: "/v1/chat/completions", body: `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`, wantStatus: http.StatusNotImplemented},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			router.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantStatus == http.StatusMethodNotAllowed && rec.Header().Get("Allow") == "" {
				t.Fatal("expected Allow header on 405")
			}
			assertEnvelope(t, rec.Body.Bytes())
		})
	}
}

func TestRoutesOversizedChunkedBody(t *testing.T) {
	router := newTestRouter(16)
	body := `{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("x", 128) + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.ContentLength = -1
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413: %s", rec.Code, rec.Body.String())
	}
	assertEnvelope(t, rec.Body.Bytes())
}

func assertEnvelope(t *testing.T, body []byte) {
	t.Helper()
	var envelope struct {
		Error *struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("invalid JSON: %v (%s)", err, string(body))
	}
	if envelope.Error == nil || envelope.Error.Message == "" || envelope.Error.Type == "" || envelope.Error.Code == "" {
		t.Fatalf("incomplete error envelope: %s", string(body))
	}
}
