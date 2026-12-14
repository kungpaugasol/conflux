package handlers

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/openai"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
)

func buildEngineHandler(t *testing.T, providers map[string]interfaces.Provider, models map[string]string, mutate func(*engine.Options)) (http.Handler, *engine.Engine) {
	t.Helper()
	reg, err := registry.New(providers, models)
	if err != nil {
		t.Fatalf("registry.New() error = %v", err)
	}
	opts := engine.Options{
		Resolver:         reg,
		RequestTimeout:   time.Second,
		MaxInflight:      8,
		QueueWaitTimeout: 100 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&opts)
	}
	eng, err := engine.New(opts)
	if err != nil {
		t.Fatalf("engine.New() error = %v", err)
	}
	return NewChat(ChatOptions{Engine: eng}), eng
}

func postChat(h http.Handler, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeErrorEnvelope(t *testing.T, body []byte) (message, errType, code string) {
	t.Helper()
	var env struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("invalid error JSON: %v (%s)", err, string(body))
	}
	return env.Error.Message, env.Error.Type, env.Error.Code
}

func parseSSEEvents(body string) []string {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n\n")
}

func TestChatHTTPTable(t *testing.T) {
	t.Run("non-stream OK", func(t *testing.T) {
		provider := mock.New(mock.Config{Content: "hello world"})
		h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"mock": provider}, map[string]string{"m": "mock"}, nil)
		rec := postChat(h, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
		}
		var resp ChatCompletionResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("response JSON: %v", err)
		}
		if resp.Model != "m" || len(resp.Choices) != 1 || resp.Choices[0].Message.Content != "hello world" || resp.Usage.TotalTokens != 18 {
			t.Fatalf("response = %+v", resp)
		}
	})

	t.Run("stream OK", func(t *testing.T) {
		provider := mock.New(mock.Config{Content: "hello world", ChunkCount: 3})
		h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"mock": provider}, map[string]string{"m": "mock"}, nil)
		rec := postChat(h, `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
			t.Fatalf("Content-Type = %q", ct)
		}
		if !rec.Flushed {
			t.Fatal("stream was not flushed")
		}
		events := parseSSEEvents(rec.Body.String())
		if len(events) != 5 {
			t.Fatalf("events = %d, want 5 (3 content + usage + DONE): %q", len(events), events)
		}
		var content strings.Builder
		for _, event := range events[:3] {
			var chunk ChatCompletionChunk
			if err := json.Unmarshal([]byte(strings.TrimPrefix(event, "data: ")), &chunk); err != nil {
				t.Fatalf("chunk JSON: %v", err)
			}
			if len(chunk.Choices) != 1 {
				t.Fatalf("chunk choices = %+v", chunk.Choices)
			}
			content.WriteString(chunk.Choices[0].Delta.Content)
		}
		if content.String() != "hello world" {
			t.Fatalf("streamed content = %q", content.String())
		}
		var usageChunk ChatCompletionChunk
		if err := json.Unmarshal([]byte(strings.TrimPrefix(events[3], "data: ")), &usageChunk); err != nil {
			t.Fatalf("usage chunk JSON: %v", err)
		}
		if usageChunk.Usage == nil || usageChunk.Usage.PromptTokens != 10 || usageChunk.Usage.CompletionTokens != 8 || usageChunk.Usage.TotalTokens != 18 {
			t.Fatalf("final usage chunk = %+v", usageChunk)
		}
		if len(usageChunk.Choices) != 0 {
			t.Fatalf("usage chunk should have empty choices: %+v", usageChunk)
		}
		if events[4] != "data: [DONE]" {
			t.Fatalf("last event = %q", events[4])
		}
	})

	t.Run("unknown model 404", func(t *testing.T) {
		h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"mock": mock.New(mock.Config{})}, map[string]string{"m": "mock"}, nil)
		rec := postChat(h, `{"model":"nope","messages":[{"role":"user","content":"hi"}]}`, nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404: %s", rec.Code, rec.Body.String())
		}
		_, errType, code := decodeErrorEnvelope(t, rec.Body.Bytes())
		if errType != "invalid_request_error" || code != "model_not_found" {
			t.Fatalf("type=%q code=%q", errType, code)
		}
	})

	t.Run("non-stream deadline 504", func(t *testing.T) {
		provider := mock.New(mock.Config{Latency: 300 * time.Millisecond})
		h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"mock": provider}, map[string]string{"m": "mock"}, func(o *engine.Options) {
			o.RequestTimeout = 25 * time.Millisecond
		})
		start := time.Now()
		rec := postChat(h, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, nil)
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Fatalf("deadline took %s", elapsed)
		}
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504: %s", rec.Code, rec.Body.String())
		}
		_, errType, code := decodeErrorEnvelope(t, rec.Body.Bytes())
		if errType != "server_error" || code != "upstream_timeout" {
			t.Fatalf("type=%q code=%q", errType, code)
		}
	})

	t.Run("stream mid-stream deadline SSE error", func(t *testing.T) {
		provider := mock.New(mock.Config{Content: "hello", ChunkCount: 3, ChunkDelay: 300 * time.Millisecond})
		h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"mock": provider}, map[string]string{"m": "mock"}, func(o *engine.Options) {
			o.RequestTimeout = 30 * time.Millisecond
		})
		rec := postChat(h, `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want committed 200: %s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, `"content":"he"`) || !strings.Contains(body, `"upstream_timeout"`) || strings.Contains(body, "data: [DONE]") {
			t.Fatalf("body = %q", body)
		}
	})

	t.Run("client timeout header clamps short", func(t *testing.T) {
		provider := mock.New(mock.Config{Latency: 300 * time.Millisecond})
		h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"mock": provider}, map[string]string{"m": "mock"}, func(o *engine.Options) {
			o.RequestTimeout = 500 * time.Millisecond
		})
		start := time.Now()
		rec := postChat(h, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, map[string]string{ClientTimeoutHeader: "20"})
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Fatalf("header clamp took %s", elapsed)
		}
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("client timeout header never extends", func(t *testing.T) {
		provider := mock.New(mock.Config{Latency: 150 * time.Millisecond})
		h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"mock": provider}, map[string]string{"m": "mock"}, func(o *engine.Options) {
			o.RequestTimeout = 25 * time.Millisecond
		})
		start := time.Now()
		rec := postChat(h, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, map[string]string{ClientTimeoutHeader: "5000"})
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Fatalf("extended timeout took %s", elapsed)
		}
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504: %s", rec.Code, rec.Body.String())
		}
	})
}

type blockingProvider struct {
	gate    chan struct{}
	started chan struct{}
	calls   atomic.Int32
}

func (p *blockingProvider) Name() string { return "blocking" }
func (p *blockingProvider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	if p.calls.Add(1) == 1 {
		select {
		case p.started <- struct{}{}:
		default:
		}
		select {
		case <-p.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &interfaces.Response{ID: "ok", Model: req.Model, Role: "assistant", Content: "ok"}, nil
}
func (p *blockingProvider) Stream(context.Context, *interfaces.Request) (interfaces.StreamReader, error) {
	return nil, errors.New("not implemented")
}

func TestChatConcurrencyHandler(t *testing.T) {
	t.Run("N+1 queues then succeeds", func(t *testing.T) {
		provider := &blockingProvider{gate: make(chan struct{}), started: make(chan struct{}, 1)}
		h, eng := buildEngineHandler(t, map[string]interfaces.Provider{"blocking": provider}, map[string]string{"m": "blocking"}, func(o *engine.Options) {
			o.MaxInflight = 1
			o.QueueWaitTimeout = 500 * time.Millisecond
			o.RequestTimeout = 2 * time.Second
		})
		body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
		firstDone := make(chan *httptest.ResponseRecorder, 1)
		go func() { firstDone <- postChat(h, body, nil) }()
		select {
		case <-provider.started:
		case <-time.After(time.Second):
			t.Fatal("first request did not start")
		}
		secondDone := make(chan *httptest.ResponseRecorder, 1)
		go func() { secondDone <- postChat(h, body, nil) }()
		time.Sleep(25 * time.Millisecond)
		select {
		case rec := <-secondDone:
			t.Fatalf("second request finished while slot held: %d", rec.Code)
		default:
		}
		close(provider.gate)
		for i, ch := range []chan *httptest.ResponseRecorder{firstDone, secondDone} {
			select {
			case rec := <-ch:
				if rec.Code != http.StatusOK {
					t.Fatalf("request %d status = %d: %s", i+1, rec.Code, rec.Body.String())
				}
			case <-time.After(time.Second):
				t.Fatalf("request %d did not finish", i+1)
			}
		}
		if eng.Inflight() != 0 {
			t.Fatalf("Inflight() = %d", eng.Inflight())
		}
	})

	t.Run("beyond queue wait timeout 429", func(t *testing.T) {
		provider := &blockingProvider{gate: make(chan struct{}), started: make(chan struct{}, 1)}
		h, eng := buildEngineHandler(t, map[string]interfaces.Provider{"blocking": provider}, map[string]string{"m": "blocking"}, func(o *engine.Options) {
			o.MaxInflight = 1
			o.QueueWaitTimeout = 40 * time.Millisecond
			o.RequestTimeout = time.Second
		})
		body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
		firstDone := make(chan *httptest.ResponseRecorder, 1)
		go func() { firstDone <- postChat(h, body, nil) }()
		<-provider.started
		start := time.Now()
		rec := postChat(h, body, nil)
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("queue timeout took %s", elapsed)
		}
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429: %s", rec.Code, rec.Body.String())
		}
		_, errType, code := decodeErrorEnvelope(t, rec.Body.Bytes())
		if errType != "rate_limit_error" || code != "queue_timeout" {
			t.Fatalf("type=%q code=%q", errType, code)
		}
		close(provider.gate)
		<-firstDone
		if eng.Inflight() != 0 {
			t.Fatalf("Inflight() = %d", eng.Inflight())
		}
	})
}

func TestChatUpstreamErrorMappingTable(t *testing.T) {
	tests := []struct {
		name           string
		mode           string
		stream         bool
		wantStatus     int
		wantType       string
		wantCode       string
		wantBodySubstr []string
		wantNoDONE     bool
	}{
		{name: "upstream 500", mode: "500", wantStatus: http.StatusBadGateway, wantType: "server_error", wantCode: "upstream_error"},
		{name: "upstream 429", mode: "429", wantStatus: http.StatusTooManyRequests, wantType: "rate_limit_error", wantCode: "rate_limit_exceeded"},
		{name: "upstream 400", mode: "400", wantStatus: http.StatusBadRequest, wantType: "invalid_request_error", wantCode: "upstream_error"},
		{name: "upstream disconnect non-stream", mode: "disconnect", wantStatus: http.StatusBadGateway, wantType: "server_error", wantCode: "upstream_network_error"},
		{name: "upstream 500 stream", mode: "500", stream: true, wantStatus: http.StatusBadGateway, wantType: "server_error", wantCode: "upstream_error"},
		{name: "upstream 429 stream", mode: "429", stream: true, wantStatus: http.StatusTooManyRequests, wantType: "rate_limit_error", wantCode: "rate_limit_exceeded"},
		{name: "upstream disconnect mid-stream", mode: "disconnect_stream", stream: true, wantStatus: http.StatusOK, wantBodySubstr: []string{`"content":"one"`, `"upstream_network_error"`, `"error"`}, wantNoDONE: true},
		{name: "upstream clean EOF without done", mode: "eof_stream", stream: true, wantStatus: http.StatusOK, wantBodySubstr: []string{`"content":"one"`, `"upstream_network_error"`, `"error"`}, wantNoDONE: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mode := tc.mode
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				switch mode {
				case "500":
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = io.WriteString(w, `{"error":{"message":"upstream exploded"}}`)
				case "429":
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = io.WriteString(w, `{"error":{"message":"upstream limited"}}`)
				case "400":
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, `{"error":{"message":"bad upstream request"}}`)
				case "disconnect":
					hijacker, ok := w.(http.Hijacker)
					if !ok {
						t.Error("hijack unsupported")
						return
					}
					conn, _, err := hijacker.Hijack()
					if err != nil {
						t.Errorf("hijack: %v", err)
						return
					}
					_ = conn.Close()
				case "disconnect_stream":
					hijacker, ok := w.(http.Hijacker)
					if !ok {
						t.Error("hijack unsupported")
						return
					}
					conn, buf, err := hijacker.Hijack()
					if err != nil {
						t.Errorf("hijack: %v", err)
						return
					}
					fmt.Fprint(buf, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 10000\r\n\r\n")
					fmt.Fprint(buf, `data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"delta":{"content":"one"},"finish_reason":""}]}`+"\n\n")
					_ = buf.Flush()
					_ = conn.Close()
				case "eof_stream":
					w.Header().Set("Content-Type", "text/event-stream")
					flusher, _ := w.(http.Flusher)
					fmt.Fprint(w, `data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"delta":{"content":"one"},"finish_reason":""}]}`+"\n\n")
					if flusher != nil {
						flusher.Flush()
					}
				}
			}))
			defer upstream.Close()

			provider, err := openai.New(openai.Config{Name: "up", BaseURL: upstream.URL, Timeout: time.Second})
			if err != nil {
				t.Fatalf("openai.New() error = %v", err)
			}
			h, _ := buildEngineHandler(t, map[string]interfaces.Provider{"up": provider}, map[string]string{"m": "up"}, func(o *engine.Options) {
				o.RequestTimeout = 2 * time.Second
			})
			streamField := ""
			if tc.stream {
				streamField = `,"stream":true`
			}
			rec := postChat(h, `{"model":"m","messages":[{"role":"user","content":"hi"}]`+streamField+`}`, nil)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantType != "" {
				_, errType, code := decodeErrorEnvelope(t, rec.Body.Bytes())
				if errType != tc.wantType || code != tc.wantCode {
					t.Fatalf("type=%q code=%q, want %q %q", errType, code, tc.wantType, tc.wantCode)
				}
			} else {
				body := rec.Body.String()
				for _, substr := range tc.wantBodySubstr {
					if !strings.Contains(body, substr) {
						t.Fatalf("body missing %q: %q", substr, body)
					}
				}
				if tc.wantNoDONE && strings.Contains(body, "data: [DONE]") {
					t.Fatalf("unexpected [DONE] in failed stream: %q", body)
				}
			}
		})
	}
}

func TestChatClientCancelMidStream(t *testing.T) {
	upstreamCanceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		defer close(upstreamCanceled)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"delta":{"content":"one"},"finish_reason":""}]}`+"\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer upstream.Close()

	provider, err := openai.New(openai.Config{Name: "up", BaseURL: upstream.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("openai.New() error = %v", err)
	}
	h, eng := buildEngineHandler(t, map[string]interfaces.Provider{"up": provider}, map[string]string{"m": "up"}, func(o *engine.Options) {
		o.RequestTimeout = 5 * time.Second
		o.MaxInflight = 1
		o.QueueWaitTimeout = time.Second
	})
	gateway := httptest.NewServer(h)
	defer gateway.Close()

	transport := &http.Transport{DisableKeepAlives: true}
	client := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()
	baselineGoroutines := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read first event: %v", err)
	}
	if !strings.Contains(line, `"content":"one"`) {
		t.Fatalf("first event line = %q", line)
	}
	cancel()
	_ = resp.Body.Close()

	select {
	case <-upstreamCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream context was not canceled after client disconnect")
	}
	deadline := time.Now().Add(time.Second)
	for eng.Inflight() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("Inflight() = %d, want 0", eng.Inflight())
		}
		time.Sleep(5 * time.Millisecond)
	}
	transport.CloseIdleConnections()
	for {
		current := runtime.NumGoroutine()
		if current <= baselineGoroutines+4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: before=%d after=%d", baselineGoroutines, current)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDefaultEngineOfflineStreaming(t *testing.T) {
	rec := postChat(http.HandlerFunc(ChatCompletions), `{"model":"mock-gpt-4o","messages":[{"role":"user","content":"hi"}],"stream":true}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "data: [DONE]") || !strings.Contains(body, `"usage"`) {
		t.Fatalf("body = %q", body)
	}
}
