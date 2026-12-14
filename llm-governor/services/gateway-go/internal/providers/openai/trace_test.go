package openai_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/openai"
)

func TestNoTraceContextPropagatedToUpstream(t *testing.T) {
	var headers http.Header
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers = r.Header.Clone()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"x","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer upstream.Close()
	provider, err := openai.New(openai.Config{Name: "openai", BaseURL: upstream.URL, APIKey: "upstream-key"})
	if err != nil {
		t.Fatal(err)
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	defer tp.Shutdown(context.Background())
	ctx, span := tp.Tracer("test").Start(context.Background(), "root")
	defer span.End()
	if span.SpanContext().TraceID().String() == "" {
		t.Fatal("expected active trace")
	}
	if _, err := provider.Execute(ctx, &interfaces.Request{Model: "m"}); err != nil {
		t.Fatal(err)
	}
	if got := headers.Get("traceparent"); got != "" {
		t.Fatalf("upstream received traceparent %q", got)
	}
	if got := headers.Get("tracestate"); got != "" {
		t.Fatalf("upstream received tracestate %q", got)
	}
}
