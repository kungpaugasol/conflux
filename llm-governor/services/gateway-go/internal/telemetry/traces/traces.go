// Package traces configures OpenTelemetry tracing for the gateway with an
// optional OTLP exporter and a zero-allocation no-op path.
package traces

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const (
	// EnvOTLPEndpoint enables the OTLP exporter when non-empty.
	EnvOTLPEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"
	// EnvSamplerArg configures the root trace sampling ratio.
	EnvSamplerArg = "OTEL_TRACES_SAMPLER_ARG"
	// EnvServiceName configures the exported service name.
	EnvServiceName = "OTEL_SERVICE_NAME"
	// EnvOTLPInsecure overrides plaintext transport selection.
	EnvOTLPInsecure = "OTEL_EXPORTER_OTLP_INSECURE"

	// DefaultSamplerArg is the default 1% sampling ratio.
	DefaultSamplerArg = 0.01
	// DefaultServiceName is the default trace service name.
	DefaultServiceName = "gateway-go"
)

// Attribute keys used on exported spans. Values never contain prompt or
// response content, API keys, or authorization headers.
const (
	AttrRequestID        = attribute.Key("request_id")
	AttrTenantID         = attribute.Key("tenant_id")
	AttrProvider         = attribute.Key("provider")
	AttrModel            = attribute.Key("model")
	AttrCacheOutcome     = attribute.Key("cache_outcome")
	AttrDecisionStrategy = attribute.Key("decision_strategy")
	AttrStage            = attribute.Key("stage")
)

var noopTraceSpan trace.Span = noop.Span{}

// Config controls tracer creation.
type Config struct {
	Endpoint    string
	ServiceName string
	SamplerArg  float64
	Insecure    bool
}

// LoadConfigFromEnv reads OTEL_* tracing configuration.
func LoadConfigFromEnv() (Config, error) {
	cfg := Config{
		Endpoint:    strings.TrimSpace(os.Getenv(EnvOTLPEndpoint)),
		ServiceName: strings.TrimSpace(os.Getenv(EnvServiceName)),
		SamplerArg:  DefaultSamplerArg,
		Insecure:    true,
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = DefaultServiceName
	}
	if raw := strings.TrimSpace(os.Getenv(EnvSamplerArg)); raw != "" {
		ratio, err := strconv.ParseFloat(raw, 64)
		if err != nil || ratio < 0 || ratio > 1 {
			return Config{}, fmt.Errorf("invalid %s %q: must be in [0,1]", EnvSamplerArg, raw)
		}
		cfg.SamplerArg = ratio
	}
	if strings.HasPrefix(strings.ToLower(cfg.Endpoint), "https://") {
		cfg.Insecure = false
	}
	if raw := strings.TrimSpace(os.Getenv(EnvOTLPInsecure)); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("invalid %s %q: %w", EnvOTLPInsecure, raw, err)
		}
		cfg.Insecure = value
	}
	return cfg, nil
}

// Provider owns an optional SDK tracer provider and its exporter lifecycle.
type Provider struct {
	tp     *sdktrace.TracerProvider
	tracer *Tracer
}

// Tracer is a nil-safe wrapper around an OpenTelemetry tracer. A nil Tracer,
// or one with enabled=false, returns ctx unchanged and a zero-allocation no-op
// span on the hot path.
type Tracer struct {
	tp      trace.TracerProvider
	tracer  trace.Tracer
	enabled bool
}

// NewProvider builds a provider. When cfg.Endpoint is empty no SDK provider or
// exporter is created and the tracer is a no-op.
func NewProvider(ctx context.Context, cfg Config) (*Provider, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return &Provider{tracer: nil}, nil
	}
	ratio := cfg.SamplerArg
	if ratio < 0 || ratio > 1 {
		return nil, fmt.Errorf("traces: sampler arg must be in [0,1]")
	}
	opts := []otlptracegrpc.Option{}
	if strings.Contains(cfg.Endpoint, "://") {
		opts = append(opts, otlptracegrpc.WithEndpointURL(cfg.Endpoint))
	} else {
		opts = append(opts, otlptracegrpc.WithEndpoint(cfg.Endpoint))
		if cfg.Insecure {
			opts = append(opts, otlptracegrpc.WithInsecure())
		}
	}
	exporter, err := otlptracegrpc.New(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("traces: create OTLP exporter: %w", err)
	}
	serviceName := cfg.ServiceName
	if strings.TrimSpace(serviceName) == "" {
		serviceName = DefaultServiceName
	}
	res := resource.NewSchemaless(attribute.String("service.name", serviceName))
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
	)
	return NewFromTracerProvider(tp, true), nil
}

// NewFromTracerProvider wraps an existing tracer provider.
func NewFromTracerProvider(tp trace.TracerProvider, enabled bool) *Provider {
	p := &Provider{tp: nil}
	if sdkTP, ok := tp.(*sdktrace.TracerProvider); ok {
		p.tp = sdkTP
	}
	if enabled && tp != nil {
		p.tracer = &Tracer{tp: tp, tracer: tp.Tracer("github.com/kungpaugasol/conflux/llm-governor/services/gateway-go"), enabled: true}
	}
	return p
}

// Tracer returns the hot-path tracer, or nil when tracing is disabled.
func (p *Provider) Tracer() *Tracer {
	if p == nil {
		return nil
	}
	return p.tracer
}

// TracerProvider returns the configured trace provider.
func (p *Provider) TracerProvider() trace.TracerProvider {
	if p == nil {
		return nil
	}
	if p.tracer != nil {
		return p.tracer.tp
	}
	return nil
}

// TracerProvider returns the underlying provider for client instrumentation.
func (t *Tracer) TracerProvider() trace.TracerProvider {
	if t == nil {
		return nil
	}
	return t.tp
}

// Enabled reports whether spans are recorded.
func (p *Provider) Enabled() bool {
	return p != nil && p.tracer != nil && p.tracer.enabled
}

// Shutdown flushes and closes the exporter. It is a no-op when disabled.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil || p.tp == nil {
		return nil
	}
	return p.tp.Shutdown(ctx)
}

// Enabled reports whether this tracer records spans.
func (t *Tracer) Enabled() bool {
	return t != nil && t.enabled
}

// Start begins a span. When disabled it returns ctx unchanged and a no-op
// span without allocating.
func (t *Tracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	if t == nil || !t.enabled {
		return ctx, noopTraceSpan
	}
	return t.tracer.Start(ctx, name, opts...)
}

// StartRoot starts a server root span for one HTTP request.
func (t *Tracer) StartRoot(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	if t == nil || !t.enabled {
		return ctx, noopTraceSpan
	}
	return t.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(attrs...))
}

// Propagator returns the W3C trace context propagator.
func Propagator() propagation.TextMapPropagator {
	return propagation.TraceContext{}
}

// SetAttributes adds attributes to the active span in ctx.
func SetAttributes(ctx context.Context, attrs ...attribute.KeyValue) {
	if ctx == nil || len(attrs) == 0 {
		return
	}
	span := trace.SpanFromContext(ctx)
	if span != nil {
		span.SetAttributes(attrs...)
	}
}

// End finishes a span and records only a bounded error status.
func End(span trace.Span, err error) {
	if span == nil {
		return
	}
	if err != nil {
		span.SetStatus(codes.Error, "error")
	}
	span.End()
}
