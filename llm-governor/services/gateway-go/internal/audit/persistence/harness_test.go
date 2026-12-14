package persistence_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/pricing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/accounting/tokens"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/api/routes"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/audit/persistence"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/execution/engine"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/budgets"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/enforcement"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/mock"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/registry"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/routing"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/events"
)

const testKey = "phase7-sentinel-secret-key-0001"

func keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

type countingProvider struct {
	name    string
	content string
	execute atomic.Int32
	stream  atomic.Int32
	mu      atomic.Int64
}

func (p *countingProvider) Name() string { return p.name }

func (p *countingProvider) Execute(_ context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	p.execute.Add(1)
	return &interfaces.Response{
		ID: "chatcmpl-p7", Object: "chat.completion", Created: 1700000000,
		Model: req.Model, Role: "assistant", Content: p.content, FinishReason: "stop",
		Usage: interfaces.Usage{PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18},
	}, nil
}

func (p *countingProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	p.stream.Add(1)
	return mock.New(mock.Config{Name: p.name, Content: p.content, ChunkCount: 1}).Stream(ctx, req)
}

type harness struct {
	handler  http.Handler
	provider *countingProvider
	sink     *events.Sink
	wal      *events.WAL
	pipe     *pipeline.Pipeline
}

type harnessOpts struct {
	failureMode events.FailureMode
	queueSize   int
	walMax      int64
	content     string
	streamFn    func(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error)
}

func newHarness(t *testing.T, opts harnessOpts) *harness {
	t.Helper()
	if opts.failureMode == "" {
		opts.failureMode = events.FailureDegrade
	}
	if opts.queueSize <= 0 {
		opts.queueSize = 64
	}
	if opts.walMax <= 0 {
		opts.walMax = 4 << 20
	}
	if opts.content == "" {
		opts.content = "ok"
	}
	dir := t.TempDir()
	wal, err := events.OpenWAL(events.WALOptions{Dir: dir, MaxBytes: opts.walMax})
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	sink, err := events.NewSink(events.SinkOptions{
		WAL: wal, QueueSize: opts.queueSize, FailureMode: opts.failureMode,
		FsyncInterval: 5 * time.Millisecond, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	recorder := persistence.NewRecorder(persistence.RecorderOptions{Sink: sink, GatewayBuild: "test-build", Logger: logger})

	tenantJSON := fmt.Sprintf(`{"version":"t1","tenants":[{"id":"tenant-a","key_sha256":%q,"allowed_models":["*"],"rate_limit":{"requests_per_second":1000,"burst":1000,"tokens_per_minute":1000000},"budget":{"daily_microdollars":1000000000,"monthly_microdollars":5000000000,"per_request_microdollars":1000000000}}]}`, keyHash(testKey))
	tenantStore, err := authorization.Parse([]byte(tenantJSON))
	if err != nil {
		t.Fatal(err)
	}
	priceTable, err := pricing.Parse([]byte(`{"version":"pricing-v1","models":{"fast":{"provider":"p1","input_microdollars_per_million_tokens":1000000,"output_microdollars_per_million_tokens":2000000},"cheap":{"provider":"p2","input_microdollars_per_million_tokens":100000,"output_microdollars_per_million_tokens":200000}}}`))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := routing.ParsePolicy([]byte(`{"version":"policy-v1","strategy":"static","static_map":{"standard":"fast"},"fallback_chain":["cheap","fast"],"context_windows":{"fast":100000,"cheap":100000}}`))
	if err != nil {
		t.Fatal(err)
	}
	router, err := routing.NewRouter(policy)
	if err != nil {
		t.Fatal(err)
	}
	budgetStore, err := budgets.NewMemoryStore(map[string]budgets.Limits{"tenant-a": {DailyMicros: 1_000_000_000, MonthlyMicros: 5_000_000_000, PerRequestMicros: 1_000_000_000}})
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := enforcement.NewMemoryRateLimiter(map[string]enforcement.RateLimit{"tenant-a": {RequestsPerSecond: 1000, Burst: 1000, TokensPerMinute: 1_000_000}})
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := enforcement.NewMemoryBreaker(enforcement.BreakerConfig{ConsecutiveFailures: 100, MinRequests: 1000})
	if err != nil {
		t.Fatal(err)
	}
	pipe, err := pipeline.New(pipeline.Options{
		Tenants: tenantStore, RateLimiter: limiter, Budgets: budgetStore,
		Estimator: tokens.NewEstimator(tokens.EstimatorConfig{}), Pricing: priceTable,
		Router: router, Breaker: breaker, Sink: recorder, Logger: logger,
		Epoch: invalidation.NewMemoryEpoch("1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	fast := &countingProvider{name: "p1", content: opts.content}
	cheap := &countingProvider{name: "p2", content: opts.content}
	if opts.streamFn != nil {
		fast = &countingProvider{name: "p1", content: opts.content}
		//
	}
	var providers map[string]interfaces.Provider
	if opts.streamFn != nil {
		providers = map[string]interfaces.Provider{
			"p1": &hookedProvider{name: "p1", execute: fast.Execute, streamFn: opts.streamFn},
			"p2": cheap,
		}
	} else {
		providers = map[string]interfaces.Provider{"p1": fast, "p2": cheap}
	}
	reg, err := registry.New(providers, map[string]string{"fast": "p1", "cheap": "p2"})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.New(engine.Options{
		Resolver: reg, RequestTimeout: 2 * time.Second, MaxInflight: 16,
		QueueWaitTimeout: time.Second, Governance: pipe, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := routes.New(routes.Options{
		Logger: logger, MaxBodyBytes: 1 << 20, Registry: reg, Engine: eng, Governance: pipe,
	})
	return &harness{handler: handler, provider: fast, sink: sink, wal: wal, pipe: pipe}
}

type hookedProvider struct {
	name     string
	execute  func(context.Context, *interfaces.Request) (*interfaces.Response, error)
	streamFn func(context.Context, *interfaces.Request) (interfaces.StreamReader, error)
}

func (p *hookedProvider) Name() string { return p.name }
func (p *hookedProvider) Execute(ctx context.Context, req *interfaces.Request) (*interfaces.Response, error) {
	return p.execute(ctx, req)
}
func (p *hookedProvider) Stream(ctx context.Context, req *interfaces.Request) (interfaces.StreamReader, error) {
	return p.streamFn(ctx, req)
}

type countWriter struct {
	header      http.Header
	status      int
	headerCalls int
	writeCalls  int
	buf         []byte
}

func newCountWriter() *countWriter         { return &countWriter{header: make(http.Header)} }
func (w *countWriter) Header() http.Header { return w.header }
func (w *countWriter) WriteHeader(code int) {
	w.headerCalls++
	if w.status == 0 {
		w.status = code
	}
}
func (w *countWriter) Write(p []byte) (int, error) {
	w.writeCalls++
	w.buf = append(w.buf, p...)
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return len(p), nil
}

type fillerReader struct {
	first   bool
	after   func()
	content string
	done    bool
}

func (r *fillerReader) Next() (interfaces.Chunk, error) {
	if !r.first {
		r.first = true
		return interfaces.Chunk{ID: "chatcmpl-p7", Object: "chat.completion.chunk", Created: 1700000000, Model: "fast", Role: "assistant", Content: r.content, FinishReason: "stop"}, nil
	}
	if !r.done {
		r.done = true
		if r.after != nil {
			r.after()
		}
		return interfaces.Chunk{}, io.EOF
	}
	return interfaces.Chunk{}, io.EOF
}
func (r *fillerReader) Close() error { return nil }

var _ = errors.New
