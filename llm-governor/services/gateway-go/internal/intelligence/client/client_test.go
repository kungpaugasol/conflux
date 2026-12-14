package client

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/fallback"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

type testIntel struct {
	intelligencev1.UnimplementedIntelligenceServiceServer
	calls     atomic.Int64
	mu        sync.Mutex
	route     func(context.Context, *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error)
	embed     func(context.Context, *intelligencev1.EmbedRequest) (*intelligencev1.EmbedResponse, error)
	lastRoute *intelligencev1.RouteRequest
	lastEmbed *intelligencev1.EmbedRequest
}

func (s *testIntel) RecommendRoute(ctx context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
	s.calls.Add(1)
	s.mu.Lock()
	s.lastRoute = req
	handler := s.route
	s.mu.Unlock()
	if handler != nil {
		return handler(ctx, req)
	}
	return validRouteResponse(req), nil
}

func (s *testIntel) Embed(ctx context.Context, req *intelligencev1.EmbedRequest) (*intelligencev1.EmbedResponse, error) {
	s.calls.Add(1)
	s.mu.Lock()
	s.lastEmbed = req
	handler := s.embed
	s.mu.Unlock()
	if handler != nil {
		return handler(ctx, req)
	}
	return validEmbedResponse(req), nil
}

func validRouteResponse(req *intelligencev1.RouteRequest) *intelligencev1.RouteResponse {
	return &intelligencev1.RouteResponse{
		Recommendations: []*intelligencev1.Recommendation{{
			CandidateIndex: 0, Score: 0.9, Confidence: 0.8,
		}},
		ModelVersion:         &commonv1.ModelVersion{Name: "heuristic", Version: "v0"},
		FeatureSchemaVersion: req.GetFeatures().GetFeatureSchemaVersion(),
		PolicyVersion:        req.GetPolicyVersion(),
	}
}

func validEmbedResponse(req *intelligencev1.EmbedRequest) *intelligencev1.EmbedResponse {
	vectors := make([]*intelligencev1.Vector, len(req.GetTexts()))
	for i := range vectors {
		values := make([]float32, intelligencev1.EmbeddingDim)
		values[0] = 1
		vectors[i] = &intelligencev1.Vector{Values: values}
	}
	return &intelligencev1.EmbedResponse{
		Vectors:      vectors,
		Dim:          intelligencev1.EmbeddingDim,
		ModelVersion: &commonv1.ModelVersion{Name: "fake-hash", Version: "fake-v1"},
	}
}

func startTestServer(t *testing.T, transport string, svc *testIntel) string {
	t.Helper()
	var listener net.Listener
	var err error
	var addr string
	switch transport {
	case "uds":
		path := filepath.Join(t.TempDir(), "intel.sock")
		listener, err = net.Listen("unix", path)
		addr = "unix://" + path
	case "tcp":
		listener, err = net.Listen("tcp", "127.0.0.1:0")
		addr = "tcp://" + listener.Addr().String()
	default:
		t.Fatalf("unknown transport %q", transport)
	}
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	intelligencev1.RegisterIntelligenceServiceServer(server, svc)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return addr
}

func routeRequest() *intelligencev1.RouteRequest {
	return &intelligencev1.RouteRequest{
		Features:      &intelligencev1.Features{FeatureSchemaVersion: 1},
		Candidates:    []*intelligencev1.Candidate{{Provider: "p1", Model: "fast"}},
		PolicyVersion: "policy-v1",
	}
}

func TestConfigDefaultsAndEnv(t *testing.T) {
	for _, key := range []string{EnvEnabled, EnvAddr, EnvRouteTimeout, EnvEmbedTimeout, EnvMaxInflight} {
		t.Setenv(key, "")
	}
	cfg, err := LoadConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Enabled || cfg.Addr != DefaultAddr || cfg.RouteTimeout != 20*time.Millisecond ||
		cfg.EmbedTimeout != 100*time.Millisecond || cfg.MaxInflight != DefaultMaxInflight {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	t.Setenv(EnvEnabled, "true")
	t.Setenv(EnvAddr, "tcp://127.0.0.1:50051")
	t.Setenv(EnvRouteTimeout, "15ms")
	t.Setenv(EnvEmbedTimeout, "250ms")
	t.Setenv(EnvMaxInflight, "3")
	cfg, err = LoadConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Enabled || cfg.Addr != "tcp://127.0.0.1:50051" || cfg.RouteTimeout != 15*time.Millisecond ||
		cfg.EmbedTimeout != 250*time.Millisecond || cfg.MaxInflight != 3 {
		t.Fatalf("env config not applied: %+v", cfg)
	}
	t.Setenv(EnvMaxInflight, "0")
	if _, err := LoadConfigFromEnv(); err == nil {
		t.Fatal("invalid max inflight accepted")
	}
}

func TestClientConnectionReuseAndCorrelation(t *testing.T) {
	for _, transport := range []string{"uds", "tcp"} {
		t.Run(transport, func(t *testing.T) {
			svc := &testIntel{}
			addr := startTestServer(t, transport, svc)
			c, err := New(Config{Enabled: true, Addr: addr, MaxInflight: 4})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			conn := c.conn
			ctx := WithCorrelation(context.Background(), "req-42", "tenant-a")
			for i := 0; i < 3; i++ {
				resp, err := c.RecommendRoute(ctx, routeRequest())
				if err != nil {
					t.Fatalf("call %d: %v", i, err)
				}
				if len(resp.Recommendations) != 1 {
					t.Fatalf("unexpected response: %+v", resp)
				}
				if c.conn != conn {
					t.Fatal("connection was not reused")
				}
			}
			svc.mu.Lock()
			last := svc.lastRoute
			svc.mu.Unlock()
			if last.GetCtx().GetRequestId() != "req-42" || last.GetCtx().GetTenantId() != "tenant-a" {
				t.Fatalf("correlation not propagated: %+v", last.GetCtx())
			}
			embed, err := c.Embed(ctx, &intelligencev1.EmbedRequest{Texts: []string{"one", "two"}})
			if err != nil {
				t.Fatal(err)
			}
			if embed.GetDim() != 384 || len(embed.GetVectors()) != 2 {
				t.Fatalf("embed response invalid: %+v", embed)
			}
			svc.mu.Lock()
			lastEmbed := svc.lastEmbed
			svc.mu.Unlock()
			if lastEmbed.GetCtx().GetRequestId() != "req-42" {
				t.Fatalf("embed correlation not propagated: %+v", lastEmbed.GetCtx())
			}
		})
	}
}

func TestClientDeadlineErrorAndInvalidResponsesBecomeUnavailable(t *testing.T) {
	t.Run("deadline", func(t *testing.T) {
		svc := &testIntel{}
		svc.route = func(ctx context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			select {
			case <-time.After(200 * time.Millisecond):
				return validRouteResponse(req), nil
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
		}
		addr := startTestServer(t, "uds", svc)
		c, err := New(Config{
			Enabled: true, Addr: addr, RouteTimeout: 15 * time.Millisecond,
			Breaker: fallback.Config{FailureThreshold: 5, Cooldown: time.Minute},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_, err = c.RecommendRoute(context.Background(), routeRequest())
		if err == nil || !errors.Is(err, fallback.ErrUnavailable) || fallback.Reason(err) != "timeout" {
			t.Fatalf("expected unavailable timeout, got %v (reason %q)", err, fallback.Reason(err))
		}
	})

	t.Run("garbage response", func(t *testing.T) {
		svc := &testIntel{}
		svc.route = func(_ context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			return &intelligencev1.RouteResponse{
				Recommendations:      []*intelligencev1.Recommendation{{CandidateIndex: 3, Confidence: 2}},
				FeatureSchemaVersion: 1,
				PolicyVersion:        req.GetPolicyVersion(),
				ModelVersion:         &commonv1.ModelVersion{Name: "x", Version: "y"},
			}, nil
		}
		addr := startTestServer(t, "uds", svc)
		c, err := New(Config{Enabled: true, Addr: addr, Breaker: fallback.Config{FailureThreshold: 5}})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_, err = c.RecommendRoute(context.Background(), routeRequest())
		if err == nil || !errors.Is(err, fallback.ErrUnavailable) || fallback.Reason(err) != "invalid_response" {
			t.Fatalf("expected invalid_response, got %v (reason %q)", err, fallback.Reason(err))
		}
	})

	t.Run("grpc error and breaker open", func(t *testing.T) {
		svc := &testIntel{}
		svc.route = func(context.Context, *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
			return nil, status.Error(codes.Internal, "boom")
		}
		addr := startTestServer(t, "uds", svc)
		c, err := New(Config{
			Enabled: true, Addr: addr,
			Breaker: fallback.Config{FailureThreshold: 2, Cooldown: time.Minute},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		for i := 0; i < 2; i++ {
			_, err = c.RecommendRoute(context.Background(), routeRequest())
			if err == nil || !errors.Is(err, fallback.ErrUnavailable) || fallback.Reason(err) != "error" {
				t.Fatalf("call %d: got %v reason %q", i, err, fallback.Reason(err))
			}
		}
		if c.BreakerState() != fallback.Open {
			t.Fatalf("breaker state = %s want open", c.BreakerState())
		}
		_, err = c.RecommendRoute(context.Background(), routeRequest())
		if err == nil || fallback.Reason(err) != "breaker_open" {
			t.Fatalf("expected breaker_open, got %v reason %q", err, fallback.Reason(err))
		}
		if svc.calls.Load() != 2 {
			t.Fatalf("calls = %d want 2 (open breaker must skip Python)", svc.calls.Load())
		}
	})

	t.Run("embed invalid dim", func(t *testing.T) {
		svc := &testIntel{}
		svc.embed = func(_ context.Context, req *intelligencev1.EmbedRequest) (*intelligencev1.EmbedResponse, error) {
			resp := validEmbedResponse(req)
			resp.Dim = 383
			return resp, nil
		}
		addr := startTestServer(t, "tcp", svc)
		c, err := New(Config{Enabled: true, Addr: addr, Breaker: fallback.Config{FailureThreshold: 5}})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_, err = c.Embed(context.Background(), &intelligencev1.EmbedRequest{Texts: []string{"x"}})
		if err == nil || fallback.Reason(err) != "invalid_response" {
			t.Fatalf("expected invalid_response, got %v reason %q", err, fallback.Reason(err))
		}
	})
}

func TestClientSemaphoreSkipsWithoutQueueing(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	svc := &testIntel{}
	svc.route = func(ctx context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return validRouteResponse(req), nil
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	addr := startTestServer(t, "uds", svc)
	c, err := New(Config{
		Enabled: true, Addr: addr, RouteTimeout: time.Second, MaxInflight: 1,
		Breaker: fallback.Config{FailureThreshold: 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	done := make(chan error, 1)
	go func() {
		_, err := c.RecommendRoute(context.Background(), routeRequest())
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("first call did not reach server")
	}
	start := time.Now()
	_, err = c.RecommendRoute(context.Background(), routeRequest())
	elapsed := time.Since(start)
	if err == nil || fallback.Reason(err) != "max_inflight" {
		t.Fatalf("expected max_inflight, got %v reason %q", err, fallback.Reason(err))
	}
	if elapsed > 100*time.Millisecond {
		t.Fatalf("excess call waited %s instead of skipping immediately", elapsed)
	}
	if svc.calls.Load() != 1 {
		t.Fatalf("server calls = %d want 1", svc.calls.Load())
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first call failed: %v", err)
	}
}
