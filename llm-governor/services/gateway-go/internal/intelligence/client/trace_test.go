package client

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
)

func TestW3CTraceContextPropagatedToPython(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var traceparent string
	interceptor := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			mu.Lock()
			if vals := md.Get("traceparent"); len(vals) > 0 {
				traceparent = vals[0]
			}
			mu.Unlock()
		}
		return handler(ctx, req)
	}
	server := grpc.NewServer(grpc.UnaryInterceptor(interceptor))
	intelligencev1.RegisterIntelligenceServiceServer(server, &testIntel{})
	go func() { _ = server.Serve(ln) }()
	t.Cleanup(server.Stop)

	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	defer tp.Shutdown(context.Background())
	tel, err := metrics.New(metrics.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())
	c, err := New(Config{
		Enabled: true, Addr: "tcp://" + ln.Addr().String(),
		RouteTimeout: time.Second, TracerProvider: tp, Metrics: tel,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ctx, span := tp.Tracer("test").Start(context.Background(), "root")
	defer span.End()
	if _, err := c.RecommendRoute(ctx, routeRequest()); err != nil {
		t.Fatalf("RecommendRoute: %v", err)
	}
	mu.Lock()
	got := traceparent
	mu.Unlock()
	if got == "" {
		t.Fatal("missing traceparent metadata")
	}
	if !strings.Contains(got, span.SpanContext().TraceID().String()) {
		t.Fatalf("traceparent %q does not match span trace id %s", got, span.SpanContext().TraceID())
	}
}

func TestIntelligenceFallbackMetrics(t *testing.T) {
	tel, err := metrics.New(metrics.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer tel.Shutdown(context.Background())
	c, err := New(Config{Enabled: true, Addr: "tcp://127.0.0.1:1", RouteTimeout: 10 * time.Millisecond, Metrics: tel})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.RecommendRoute(context.Background(), nil); err == nil {
		t.Fatal("expected fallback error")
	}
	families, err := tel.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, family := range families {
		if family.GetName() == "intelligence_fallbacks_total" {
			for _, m := range family.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "reason" && l.GetValue() == "invalid_request" {
						found = true
					}
				}
			}
		}
		if family.GetName() == "intelligence_call_duration_seconds" {
			found = found && true
		}
	}
	if !found {
		t.Fatal("missing intelligence fallback metric")
	}
}
