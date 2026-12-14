package routes

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
)

type discardLoggerWriter struct{}

func (discardLoggerWriter) Write(p []byte) (int, error) { return len(p), nil }

type reusableBody struct{ *bytes.Reader }

func (b *reusableBody) Close() error { return nil }

type benchResponseWriter struct {
	header http.Header
	status int
	writes int
}

func (w *benchResponseWriter) Header() http.Header        { return w.header }
func (w *benchResponseWriter) WriteHeader(statusCode int) { w.status = statusCode }
func (w *benchResponseWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return len(p), nil
}
func (w *benchResponseWriter) Flush() {}

func newGovernedBenchmarkHandler(b testing.TB) (http.Handler, *reusableBody, *http.Request, *benchResponseWriter) {
	b.Helper()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	fast := &countingProvider{inner: mock.New(mock.Config{Name: "p1", Content: "benchmark response"})}
	cheap := &countingProvider{inner: mock.New(mock.Config{Name: "p2", Content: "benchmark response"})}
	h := newGovHarness(b, harnessConfig{
		providers: defaultProviders(fast, cheap, nil),
		logger:    logger,
	})
	body := &reusableBody{Reader: bytes.NewReader(nil)}
	req := &http.Request{
		Method:        http.MethodPost,
		URL:           &url.URL{Path: "/v1/chat/completions"},
		Header:        make(http.Header),
		Body:          body,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		ContentLength: 0,
	}
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	writer := &benchResponseWriter{header: make(http.Header)}
	return h.handler, body, req, writer
}

func BenchmarkGovernancePipelineNonStreamOverhead(b *testing.B) {
	handler, body, req, writer := newGovernedBenchmarkHandler(b)
	payload := []byte(`{"model":"fast","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"max_tokens":16}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		body.Reset(payload)
		req.ContentLength = int64(len(payload))
		writer.status = 0
		writer.writes = 0
		handler.ServeHTTP(writer, req)
		if writer.status != http.StatusOK {
			b.Fatalf("status = %d", writer.status)
		}
	}
}

func TestGovernanceLatencyPercentiles(t *testing.T) {
	handler, body, req, writer := newGovernedBenchmarkHandler(t)
	payload := []byte(`{"model":"fast","messages":[{"role":"user","content":"hi"}],"temperature":0.2,"max_tokens":16}`)
	const iterations = 1000
	// Warm up paths.
	for i := 0; i < 50; i++ {
		body.Reset(payload)
		req.ContentLength = int64(len(payload))
		writer.status = 0
		handler.ServeHTTP(writer, req)
	}
	durations := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		body.Reset(payload)
		req.ContentLength = int64(len(payload))
		writer.status = 0
		writer.writes = 0
		start := time.Now()
		handler.ServeHTTP(writer, req)
		durations = append(durations, time.Since(start))
		if writer.status != http.StatusOK {
			t.Fatalf("status = %d", writer.status)
		}
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p50 := durations[len(durations)*50/100]
	p99 := durations[len(durations)*99/100]
	t.Logf("governance pipeline latency: p50=%s p99=%s (n=%d)", p50, p99, iterations)
	if p50 >= time.Millisecond {
		t.Fatalf("p50 %s is not below 1ms target", p50)
	}
	if p99 >= 5*time.Millisecond {
		t.Fatalf("p99 %s is not below 5ms target", p99)
	}
}
