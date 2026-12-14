// Package client implements the reusable Go gRPC client for the advisory
// Python intelligence service.
package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/fallback"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/telemetry/metrics"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

type correlationKey struct{}

type correlation struct {
	requestID string
	tenantID  string
}

// WithCorrelation stores correlation identifiers in ctx for propagation into
// advisory RPC calls.
func WithCorrelation(ctx context.Context, requestID, tenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, correlationKey{}, correlation{
		requestID: strings.TrimSpace(requestID),
		tenantID:  strings.TrimSpace(tenantID),
	})
}

// CorrelationFromContext returns the correlation identifiers stored in ctx.
func CorrelationFromContext(ctx context.Context) (requestID, tenantID string) {
	if ctx == nil {
		return "", ""
	}
	value, _ := ctx.Value(correlationKey{}).(correlation)
	return value.requestID, value.tenantID
}

// Client is a reusable advisory gRPC client with a bounded inflight semaphore
// and its own circuit breaker.
type Client struct {
	cfg     Config
	conn    *grpc.ClientConn
	stub    intelligencev1.IntelligenceServiceClient
	sem     chan struct{}
	breaker *fallback.Breaker
	metrics *metrics.Telemetry
}

// New builds a client. Connections are lazy and reused across calls.
func New(cfg Config) (*Client, error) {
	if cfg.Addr == "" {
		cfg.Addr = DefaultAddr
	}
	if cfg.RouteTimeout == 0 {
		cfg.RouteTimeout = DefaultRouteTimeout
	}
	if cfg.EmbedTimeout == 0 {
		cfg.EmbedTimeout = DefaultEmbedTimeout
	}
	if cfg.MaxInflight == 0 {
		cfg.MaxInflight = DefaultMaxInflight
	}
	if cfg.RouteTimeout < 0 || cfg.EmbedTimeout < 0 {
		return nil, fmt.Errorf("intelligence client: timeouts must be non-negative")
	}
	if cfg.MaxInflight < 0 {
		return nil, fmt.Errorf("intelligence client: max inflight must be positive")
	}
	breaker, err := fallback.NewBreaker(cfg.Breaker)
	if err != nil {
		return nil, err
	}
	c := &Client{
		cfg:     cfg,
		sem:     make(chan struct{}, cfg.MaxInflight),
		breaker: breaker,
		metrics: cfg.Metrics,
	}
	if !cfg.Enabled {
		return c, nil
	}
	target, err := normalizeTarget(cfg.Addr)
	if err != nil {
		return nil, err
	}
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if cfg.TracerProvider != nil {
		dialOpts = append(dialOpts, grpc.WithStatsHandler(otelgrpc.NewClientHandler(
			otelgrpc.WithTracerProvider(cfg.TracerProvider),
			otelgrpc.WithPropagators(propagation.TraceContext{}),
		)))
	}
	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("intelligence client: dial %q: %w", cfg.Addr, err)
	}
	c.conn = conn
	c.stub = intelligencev1.NewIntelligenceServiceClient(conn)
	return c, nil
}

// NewFromEnv builds a client when INTEL_ENABLED=true; otherwise it returns
// (nil, nil) so callers can skip advisory wiring entirely.
func NewFromEnv() (*Client, error) {
	return NewFromEnvWithObservability(nil, nil)
}

// NewFromEnvWithObservability builds a client with optional trace propagation
// and metrics recording.
func NewFromEnvWithObservability(tp trace.TracerProvider, m *metrics.Telemetry) (*Client, error) {
	cfg, err := LoadConfigFromEnv()
	if err != nil {
		return nil, err
	}
	cfg.TracerProvider = tp
	cfg.Metrics = m
	if !cfg.Enabled {
		return nil, nil
	}
	return New(cfg)
}

// Enabled reports whether the client is configured to call Python.
func (c *Client) Enabled() bool {
	return c != nil && c.cfg.Enabled
}

// Config returns the resolved client configuration.
func (c *Client) Config() Config {
	if c == nil {
		return Config{}
	}
	return c.cfg
}

// BreakerState returns the advisory breaker state.
func (c *Client) BreakerState() fallback.State {
	if c == nil || c.breaker == nil {
		return fallback.Closed
	}
	return c.breaker.State()
}

// Close releases the shared gRPC connection.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// RecommendRoute sends a typed advisory routing request. Every error, timeout,
// breaker-open, or invalid response is surfaced as a fallback error matching
// errors.Is(err, fallback.ErrUnavailable).
func (c *Client) RecommendRoute(ctx context.Context, req *intelligencev1.RouteRequest) (resp *intelligencev1.RouteResponse, err error) {
	started := time.Now()
	defer func() {
		if c == nil {
			return
		}
		outcome := "ok"
		reason := ""
		if err != nil {
			outcome = "fallback"
			reason = fallback.Reason(err)
		}
		c.observe("RecommendRoute", outcome, reason, started)
	}()
	if c == nil || !c.cfg.Enabled || c.stub == nil {
		return nil, fallback.Unavailable("disabled", nil)
	}
	if req == nil {
		return nil, fallback.Unavailable("invalid_request", nil)
	}
	if req.Features != nil {
		if err := req.Features.Validate(); err != nil {
			return nil, fallback.Unavailable("invalid_request", err)
		}
	}
	if err := c.acquire(); err != nil {
		return nil, err
	}
	defer c.release()
	if !c.breaker.Allow() {
		return nil, fallback.Unavailable("breaker_open", nil)
	}
	req = withRouteCorrelation(ctx, req)
	callCtx, cancel := context.WithTimeout(ctx, c.cfg.RouteTimeout)
	defer cancel()
	resp, err = c.stub.RecommendRoute(callCtx, req)
	if err != nil {
		c.breaker.Record(false)
		return nil, fallback.Unavailable(classifyError(ctx, err), err)
	}
	if err := intelligencev1.ValidateRouteResponse(req, resp); err != nil {
		c.breaker.Record(false)
		return nil, fallback.Unavailable("invalid_response", err)
	}
	c.breaker.Record(true)
	return resp, nil
}

// Embed sends an advisory embedding request with the same semaphore, breaker,
// deadline, correlation, and response validation guarantees.
func (c *Client) Embed(ctx context.Context, req *intelligencev1.EmbedRequest) (*intelligencev1.EmbedResponse, error) {
	if c == nil {
		return nil, fallback.Unavailable("disabled", nil)
	}
	return c.EmbedWithTimeout(ctx, req, c.cfg.EmbedTimeout)
}

// EmbedWithTimeout sends an advisory embedding request using the caller's
// deadline instead of the client-wide EmbedTimeout.
func (c *Client) EmbedWithTimeout(ctx context.Context, req *intelligencev1.EmbedRequest, timeout time.Duration) (resp *intelligencev1.EmbedResponse, err error) {
	started := time.Now()
	defer func() {
		if c == nil {
			return
		}
		outcome := "ok"
		reason := ""
		if err != nil {
			outcome = "fallback"
			reason = fallback.Reason(err)
		}
		c.observe("Embed", outcome, reason, started)
	}()
	if c == nil || !c.cfg.Enabled || c.stub == nil {
		return nil, fallback.Unavailable("disabled", nil)
	}
	if req == nil || len(req.GetTexts()) == 0 {
		return nil, fallback.Unavailable("invalid_request", nil)
	}
	if timeout <= 0 {
		timeout = c.cfg.EmbedTimeout
	}
	if err := c.acquire(); err != nil {
		return nil, err
	}
	defer c.release()
	if !c.breaker.Allow() {
		return nil, fallback.Unavailable("breaker_open", nil)
	}
	req = withEmbedCorrelation(ctx, req)
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, err = c.stub.Embed(callCtx, req)
	if err != nil {
		c.breaker.Record(false)
		return nil, fallback.Unavailable(classifyError(ctx, err), err)
	}
	if err := intelligencev1.ValidateEmbedResponse(req, resp); err != nil {
		c.breaker.Record(false)
		return nil, fallback.Unavailable("invalid_response", err)
	}
	c.breaker.Record(true)
	return resp, nil
}

func (c *Client) acquire() error {
	select {
	case c.sem <- struct{}{}:
		return nil
	default:
		return fallback.Unavailable("max_inflight", nil)
	}
}

func (c *Client) release() {
	select {
	case <-c.sem:
	default:
	}
}

func (c *Client) observe(method, outcome, reason string, started time.Time) {
	if c == nil || c.metrics == nil {
		return
	}
	c.metrics.IntelligenceCall(method, outcome, reason, time.Since(started).Seconds())
}

func classifyError(parent context.Context, err error) string {
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
		if parent != nil && parent.Err() == context.Canceled {
			return "canceled"
		}
		return "timeout"
	}
	return "error"
}

func normalizeTarget(addr string) (string, error) {
	value := strings.TrimSpace(addr)
	if value == "" {
		return "", fmt.Errorf("intelligence client: empty INTEL_ADDR")
	}
	if strings.HasPrefix(value, "unix://") {
		path := strings.TrimPrefix(value, "unix://")
		if path == "" {
			return "", fmt.Errorf("intelligence client: empty unix socket path")
		}
		return value, nil
	}
	if strings.HasPrefix(value, "tcp://") {
		hostport := strings.TrimPrefix(value, "tcp://")
		if hostport == "" {
			return "", fmt.Errorf("intelligence client: empty tcp target")
		}
		return "passthrough:///" + hostport, nil
	}
	if strings.Contains(value, ":") {
		return "passthrough:///" + value, nil
	}
	return "", fmt.Errorf("intelligence client: unsupported INTEL_ADDR %q", addr)
}

func withRouteCorrelation(ctx context.Context, req *intelligencev1.RouteRequest) *intelligencev1.RouteRequest {
	reqID, tenantID := CorrelationFromContext(ctx)
	merged := mergeCorrelation(req.Ctx, reqID, tenantID)
	if merged == req.Ctx {
		return req
	}
	clone := proto.Clone(req).(*intelligencev1.RouteRequest)
	clone.Ctx = merged
	return clone
}

func withEmbedCorrelation(ctx context.Context, req *intelligencev1.EmbedRequest) *intelligencev1.EmbedRequest {
	reqID, tenantID := CorrelationFromContext(ctx)
	merged := mergeCorrelation(req.Ctx, reqID, tenantID)
	if merged == req.Ctx {
		return req
	}
	clone := proto.Clone(req).(*intelligencev1.EmbedRequest)
	clone.Ctx = merged
	return clone
}

func mergeCorrelation(current *commonv1.CorrelationContext, requestID, tenantID string) *commonv1.CorrelationContext {
	requestID = strings.TrimSpace(requestID)
	tenantID = strings.TrimSpace(tenantID)
	if current == nil {
		if requestID == "" && tenantID == "" {
			return nil
		}
		return &commonv1.CorrelationContext{RequestId: requestID, TenantId: tenantID}
	}
	if (current.GetRequestId() != "" || requestID == "") &&
		(current.GetTenantId() != "" || tenantID == "") {
		return current
	}
	nextRequestID := current.GetRequestId()
	if nextRequestID == "" {
		nextRequestID = requestID
	}
	nextTenantID := current.GetTenantId()
	if nextTenantID == "" {
		nextTenantID = tenantID
	}
	return &commonv1.CorrelationContext{RequestId: nextRequestID, TenantId: nextTenantID}
}
