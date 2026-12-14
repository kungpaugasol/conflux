package openai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func TestExecuteSuccess(t *testing.T) {
	var gotAuth string
	var gotPath string
	var gotPayload map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &gotPayload); err != nil {
			t.Errorf("upstream request JSON: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
			"id":"chatcmpl-1","object":"chat.completion","created":1700000001,"model":"up-model",
			"choices":[{"index":0,"message":{"role":"assistant","content":"hi there"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}
		}`)
	}))
	defer server.Close()

	provider, err := New(Config{Name: "OpenAI", BaseURL: server.URL, APIKey: "test-key", Timeout: time.Second})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if provider.Name() != "openai" {
		t.Fatalf("Name() = %q", provider.Name())
	}
	temp := 0.2
	maxTokens := 16
	resp, err := provider.Execute(context.Background(), &interfaces.Request{
		Model: "up-model",
		Messages: []interfaces.Message{{
			Role:    "user",
			Content: json.RawMessage(`"hello"`),
			Extra:   map[string]json.RawMessage{"name": json.RawMessage(`"bob"`)},
		}},
		Params: interfaces.Params{Temperature: &temp, MaxTokens: &maxTokens},
		Raw:    map[string]json.RawMessage{"custom": json.RawMessage(`{"nested":true}`)},
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if gotPath != "/chat/completions" {
		t.Errorf("path = %q", gotPath)
	}
	if gotAuth != "Bearer test-key" {
		t.Errorf("Authorization = %q", gotAuth)
	}
	if gotPayload["model"] != "up-model" || gotPayload["temperature"] != 0.2 || gotPayload["max_tokens"] != float64(16) {
		t.Errorf("payload = %+v", gotPayload)
	}
	if _, exists := gotPayload["custom"]; !exists {
		t.Errorf("raw passthrough field missing: %+v", gotPayload)
	}
	msgs, _ := gotPayload["messages"].([]any)
	if len(msgs) != 1 {
		t.Fatalf("messages = %+v", gotPayload["messages"])
	}
	msg, _ := msgs[0].(map[string]any)
	if msg["role"] != "user" || msg["content"] != "hello" || msg["name"] != "bob" {
		t.Errorf("message = %+v", msg)
	}
	if resp.ID != "chatcmpl-1" || resp.Content != "hi there" || resp.FinishReason != "stop" || resp.Role != "assistant" {
		t.Errorf("response = %+v", resp)
	}
	if resp.Usage.PromptTokens != 5 || resp.Usage.CompletionTokens != 2 || resp.Usage.TotalTokens != 7 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestExecuteStatusMapping(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		body      string
		wantKind  interfaces.ErrorKind
		retryable bool
		wantMsg   string
	}{
		{"rate limited", http.StatusTooManyRequests, `{"error":{"message":"slow down"}}`, interfaces.ErrorRateLimited, true, "slow down"},
		{"upstream 5xx", http.StatusInternalServerError, `boom`, interfaces.ErrorUpstream5xx, true, "boom"},
		{"upstream 4xx", http.StatusBadRequest, `{"error":{"message":"bad input"}}`, interfaces.ErrorUpstream4xx, false, "bad input"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			provider, err := New(Config{BaseURL: server.URL, APIKey: "test-key"})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			_, err = provider.Execute(context.Background(), &interfaces.Request{Model: "m"})
			var pe *interfaces.ProviderError
			if !errors.As(err, &pe) {
				t.Fatalf("Execute() error = %v, want ProviderError", err)
			}
			if pe.Kind != tc.wantKind || pe.Status != tc.status || pe.Retryable != tc.retryable {
				t.Fatalf("ProviderError = %+v", pe)
			}
			if !strings.Contains(pe.Message, tc.wantMsg) {
				t.Fatalf("message = %q, want substring %q", pe.Message, tc.wantMsg)
			}
			if strings.Contains(err.Error(), "test-key") {
				t.Fatalf("error leaked API key: %q", err.Error())
			}
		})
	}
}

func TestExecuteLargeErrorBodyBounded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		chunk := strings.Repeat("x", 1024)
		for i := 0; i < 4096; i++ {
			if _, err := io.WriteString(w, chunk); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL, Timeout: time.Second})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = provider.Execute(context.Background(), &interfaces.Request{Model: "m"})
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("Execute() error = %v", err)
	}
	if len([]rune(pe.Message)) > maxErrorMessageRunes {
		t.Fatalf("error message length = %d, want <= %d", len([]rune(pe.Message)), maxErrorMessageRunes)
	}
}

func TestExecuteMalformedResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{not json`)
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = provider.Execute(context.Background(), &interfaces.Request{Model: "m"})
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorNetwork || pe.Retryable {
		t.Fatalf("Execute() error = %v", err)
	}
}

func TestStreamSuccess(t *testing.T) {
	var gotStream bool
	var gotIncludeUsage bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &payload)
		gotStream, _ = payload["stream"].(bool)
		if streamOptions, ok := payload["stream_options"].(map[string]any); ok {
			gotIncludeUsage, _ = streamOptions["include_usage"].(bool)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		events := []string{
			`: comment`,
			`data: {"id":"c1","object":"chat.completion.chunk","created":1700000002,"model":"m","choices":[{"delta":{"role":"assistant","content":"hel"},"finish_reason":""}]}`,
			`data: {"id":"c1","object":"chat.completion.chunk","created":1700000002,"model":"m","choices":[{"delta":{"content":"lo"},"finish_reason":"stop"}]}`,
			`data: {"id":"c1","object":"chat.completion.chunk","created":1700000002,"model":"m","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`,
			`data: [DONE]`,
		}
		for _, event := range events {
			fmt.Fprintf(w, "%s\n\n", event)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer server.Close()

	provider, err := New(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	stream, err := provider.Stream(context.Background(), &interfaces.Request{
		Model:    "m",
		Messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"hi"`)}},
	})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	if !gotStream {
		t.Fatal("upstream request did not set stream=true")
	}
	if !gotIncludeUsage {
		t.Fatal("upstream request did not set stream_options.include_usage=true")
	}

	var content string
	var usage *interfaces.Usage
	var chunks int
	for {
		chunk, err := stream.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next() error = %v", err)
		}
		chunks++
		content += chunk.Content
		if chunk.Usage != nil {
			usage = chunk.Usage
		}
	}
	if chunks != 3 || content != "hello" {
		t.Fatalf("chunks = %d, content = %q", chunks, content)
	}
	if usage == nil || usage.TotalTokens != 5 {
		t.Fatalf("usage = %+v", usage)
	}
	if _, err := stream.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("Next() after [DONE] = %v, want io.EOF", err)
	}
}

func TestStreamCleanEOFWithoutDone(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"id":"c1","choices":[{"delta":{"content":"partial"}}]}`+"\n\n")
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	stream, err := provider.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	chunk, err := stream.Next()
	if err != nil {
		t.Fatalf("first Next() error = %v", err)
	}
	if chunk.Content != "partial" {
		t.Fatalf("chunk = %+v", chunk)
	}
	_, err = stream.Next()
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("second Next() error = %v, want ProviderError", err)
	}
	if pe.Kind != interfaces.ErrorNetwork || !pe.Retryable || !strings.Contains(pe.Message, "[DONE]") {
		t.Fatalf("ProviderError = %+v", pe)
	}
}

func TestStreamMalformedSSE(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {not json}\n\n")
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	stream, err := provider.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	_, err = stream.Next()
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorNetwork || pe.Retryable {
		t.Fatalf("Next() error = %v", err)
	}
}

func TestStreamUpstreamDisconnectMidStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("ResponseWriter does not support hijacking")
			return
		}
		conn, buf, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("Hijack: %v", err)
			return
		}
		defer conn.Close()
		fmt.Fprint(buf, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 10000\r\n\r\n")
		fmt.Fprint(buf, `data: {"id":"c1","choices":[{"delta":{"content":"one"}}]}`+"\n\n")
		_ = buf.Flush()
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	stream, err := provider.Stream(context.Background(), &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	if _, err := stream.Next(); err != nil {
		t.Fatalf("first Next() error = %v", err)
	}
	_, err = stream.Next()
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorNetwork || !pe.Retryable {
		t.Fatalf("second Next() error = %v", err)
	}
}

func TestStreamStatusError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"message":"limit"}}`)
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = provider.Stream(context.Background(), &interfaces.Request{Model: "m"})
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorRateLimited || !pe.Retryable {
		t.Fatalf("Stream() error = %v", err)
	}
}

func TestStreamContextCancelAbortsUpstream(t *testing.T) {
	upstreamDone := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(upstreamDone)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"c1","choices":[{"delta":{"content":"one"}}]}`+"\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := provider.Stream(ctx, &interfaces.Request{Model: "m"})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	defer stream.Close()
	if _, err := stream.Next(); err != nil {
		t.Fatalf("first Next() error = %v", err)
	}
	nextDone := make(chan error, 1)
	go func() {
		_, err := stream.Next()
		nextDone <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-nextDone:
		var pe *interfaces.ProviderError
		if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorCanceled {
			t.Fatalf("Next() error = %v, want canceled ProviderError", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Next() did not return after context cancellation")
	}
	select {
	case <-upstreamDone:
	case <-time.After(time.Second):
		t.Fatal("upstream request was not canceled")
	}
}

func TestExecuteSlowUpstreamTimeoutAndCancel(t *testing.T) {
	t.Run("timeout", func(t *testing.T) {
		upstreamDone := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(upstreamDone)
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		}))
		defer server.Close()
		provider, err := New(Config{BaseURL: server.URL, Timeout: 30 * time.Millisecond})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		_, err = provider.Execute(context.Background(), &interfaces.Request{Model: "m"})
		var pe *interfaces.ProviderError
		if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorTimeout {
			t.Fatalf("Execute() error = %v, want timeout ProviderError", err)
		}
		select {
		case <-upstreamDone:
		case <-time.After(time.Second):
			t.Fatal("upstream request was not canceled on timeout")
		}
	})

	t.Run("context cancel", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		}))
		defer server.Close()
		provider, err := New(Config{BaseURL: server.URL, Timeout: time.Second})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := provider.Execute(ctx, &interfaces.Request{Model: "m"})
			done <- err
		}()
		time.Sleep(20 * time.Millisecond)
		cancel()
		select {
		case err := <-done:
			var pe *interfaces.ProviderError
			if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorCanceled {
				t.Fatalf("Execute() error = %v, want canceled ProviderError", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Execute() did not return after cancel")
		}
	})
}

func TestStreamSlowUpstreamHeaderTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer server.Close()
	provider, err := New(Config{BaseURL: server.URL, Timeout: 30 * time.Millisecond})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = provider.Stream(context.Background(), &interfaces.Request{Model: "m"})
	var pe *interfaces.ProviderError
	if !errors.As(err, &pe) || pe.Kind != interfaces.ErrorTimeout {
		t.Fatalf("Stream() error = %v, want timeout ProviderError", err)
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := New(Config{BaseURL: ""}); err == nil {
		t.Fatal("New() expected error for empty base URL")
	}
	if _, err := New(Config{BaseURL: "/relative"}); err == nil {
		t.Fatal("New() expected error for relative base URL")
	}
	if _, err := New(Config{BaseURL: "ftp://example.test"}); err == nil {
		t.Fatal("New() expected error for non-http scheme")
	}
}
