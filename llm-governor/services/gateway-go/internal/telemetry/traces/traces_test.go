package traces_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/traces"
)

func TestLoadConfigFromEnv(t *testing.T) {
	t.Setenv(traces.EnvOTLPEndpoint, "")
	t.Setenv(traces.EnvSamplerArg, "")
	t.Setenv(traces.EnvServiceName, "")
	t.Setenv(traces.EnvOTLPInsecure, "")
	cfg, err := traces.LoadConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Endpoint != "" {
		t.Fatalf("endpoint = %q, want empty", cfg.Endpoint)
	}
	if cfg.SamplerArg != traces.DefaultSamplerArg {
		t.Fatalf("sampler = %v, want %v", cfg.SamplerArg, traces.DefaultSamplerArg)
	}
	if cfg.ServiceName != traces.DefaultServiceName {
		t.Fatalf("service = %q", cfg.ServiceName)
	}
	provider, err := traces.NewProvider(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if provider.Enabled() || provider.Tracer() != nil {
		t.Fatal("empty endpoint must yield no-op tracer")
	}
}

func TestLoadConfigFromEnvOverrides(t *testing.T) {
	t.Setenv(traces.EnvOTLPEndpoint, "collector:4317")
	t.Setenv(traces.EnvSamplerArg, "0.5")
	t.Setenv(traces.EnvServiceName, "svc")
	t.Setenv(traces.EnvOTLPInsecure, "true")
	cfg, err := traces.LoadConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Endpoint != "collector:4317" || cfg.SamplerArg != 0.5 || cfg.ServiceName != "svc" || !cfg.Insecure {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}
	t.Setenv(traces.EnvSamplerArg, "1.5")
	if _, err := traces.LoadConfigFromEnv(); err == nil {
		t.Fatal("expected invalid sampler error")
	}
}

func TestNoopTracerAllocs(t *testing.T) {
	provider, err := traces.NewProvider(context.Background(), traces.Config{})
	if err != nil {
		t.Fatal(err)
	}
	var tr *traces.Tracer = provider.Tracer()
	base := context.Background()
	allocs := testing.AllocsPerRun(1000, func() {
		_, span := tr.Start(base, "stage.authn")
		traces.End(span, nil)
	})
	if allocs != 0 {
		t.Fatalf("no-op tracer allocated %.1f allocs/op", allocs)
	}
	_ = attribute.Key("noop")
}

func BenchmarkNoopTracerHotPath(b *testing.B) {
	provider, err := traces.NewProvider(context.Background(), traces.Config{})
	if err != nil {
		b.Fatal(err)
	}
	tr := provider.Tracer()
	base := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, span := tr.Start(base, "stage.authn")
		traces.End(span, nil)
	}
}
