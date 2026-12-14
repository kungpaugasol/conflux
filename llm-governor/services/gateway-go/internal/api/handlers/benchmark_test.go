package handlers

import (
	"bytes"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
)

type benchWriter struct {
	header          http.Header
	status          int
	writes          int
	flushCalls      int
	abortAfterFirst bool
	writeErr        error
}

func newBenchWriter() *benchWriter {
	return &benchWriter{header: make(http.Header)}
}

func (w *benchWriter) reset() {
	w.status = 0
	w.writes = 0
	w.flushCalls = 0
}
func (w *benchWriter) Header() http.Header    { return w.header }
func (w *benchWriter) WriteHeader(status int) { w.status = status }
func (w *benchWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.abortAfterFirst {
		return 0, errors.New("benchmark abort after first chunk")
	}
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return len(p), nil
}
func (w *benchWriter) Flush() { w.flushCalls++ }

type benchBody struct {
	*bytes.Reader
}

func (b *benchBody) Close() error { return nil }

func newBenchChatHandler(b *testing.B, cfg mock.Config) (http.Handler, *benchBody, *http.Request) {
	b.Helper()
	provider := mock.New(cfg)
	reg, err := registry.New(map[string]interfaces.Provider{"mock": provider}, map[string]string{"m": "mock"})
	if err != nil {
		b.Fatalf("registry.New: %v", err)
	}
	eng, err := engine.New(engine.Options{
		Resolver:         reg,
		RequestTimeout:   time.Minute,
		MaxInflight:      16,
		QueueWaitTimeout: time.Second,
	})
	if err != nil {
		b.Fatalf("engine.New: %v", err)
	}
	handler := NewChat(ChatOptions{Engine: eng})
	body := &benchBody{Reader: bytes.NewReader(nil)}
	req := &http.Request{
		Method: http.MethodPost,
		URL:    &url.URL{Path: "/v1/chat/completions"},
		Header: make(http.Header),
		Body:   body,
	}
	return handler, body, req
}

func BenchmarkGatewayNonStreamOverhead(b *testing.B) {
	handler, bodyReader, req := newBenchChatHandler(b, mock.Config{Content: "benchmark response"})
	payload := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"max_tokens":16}`)
	writer := newBenchWriter()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bodyReader.Reset(payload)
		writer.reset()
		handler.ServeHTTP(writer, req)
		if writer.status != http.StatusOK {
			b.Fatalf("status = %d", writer.status)
		}
	}
}

func BenchmarkStreamTimeToFirstChunk(b *testing.B) {
	handler, bodyReader, req := newBenchChatHandler(b, mock.Config{Content: "benchmark response", ChunkCount: 8})
	payload := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`)
	writer := newBenchWriter()
	writer.abortAfterFirst = true
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bodyReader.Reset(payload)
		writer.reset()
		handler.ServeHTTP(writer, req)
		if writer.writes == 0 {
			b.Fatal("no chunk written")
		}
	}
}

func BenchmarkStreamPerChunk(b *testing.B) {
	const chunkCount = 32
	handler, bodyReader, req := newBenchChatHandler(b, mock.Config{
		Content:    strings.Repeat("abcd", chunkCount),
		ChunkCount: chunkCount,
	})
	payload := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`)
	writer := newBenchWriter()

	run := func() {
		bodyReader.Reset(payload)
		writer.reset()
		handler.ServeHTTP(writer, req)
		if writer.status != http.StatusOK {
			b.Fatalf("status = %d", writer.status)
		}
	}
	run()
	const chunksPerStream = chunkCount + 1
	b.ReportAllocs()
	b.ResetTimer()
	var total time.Duration
	for i := 0; i < b.N; i++ {
		start := time.Now()
		run()
		total += time.Since(start)
	}
	b.StopTimer()
	b.ReportMetric(float64(total.Nanoseconds())/float64(b.N*chunksPerStream), "ns/chunk")
	allocsPerStream := testing.AllocsPerRun(5, run)
	b.ReportMetric(allocsPerStream/chunksPerStream, "allocs/chunk")
	b.ReportMetric(float64(chunksPerStream), "chunks/op")
}
