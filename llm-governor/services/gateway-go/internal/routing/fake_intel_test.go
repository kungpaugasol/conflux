package routing_test

import (
	"context"
	"math"
	"net"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	intelligencev1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/contracts"
	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

type fakeIntel struct {
	intelligencev1.UnimplementedIntelligenceServiceServer

	calls    atomic.Int64
	embeds   atomic.Int64
	mu       sync.Mutex
	handler  func(context.Context, *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error)
	requests []*intelligencev1.RouteRequest
}

func (f *fakeIntel) SetHandler(handler func(context.Context, *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error)) {
	f.mu.Lock()
	f.handler = handler
	f.mu.Unlock()
}

func (f *fakeIntel) Calls() int64 {
	return f.calls.Load()
}

func (f *fakeIntel) Requests() []*intelligencev1.RouteRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*intelligencev1.RouteRequest, len(f.requests))
	copy(out, f.requests)
	return out
}

func (f *fakeIntel) RecommendRoute(ctx context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
	f.calls.Add(1)
	f.mu.Lock()
	handler := f.handler
	f.requests = append(f.requests, req)
	f.mu.Unlock()
	if handler != nil {
		return handler(ctx, req)
	}
	return heuristicRoute(req), nil
}

func (f *fakeIntel) Embed(_ context.Context, req *intelligencev1.EmbedRequest) (*intelligencev1.EmbedResponse, error) {
	f.embeds.Add(1)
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
	}, nil
}

func (f *fakeIntel) Health(context.Context, *intelligencev1.HealthRequest) (*intelligencev1.HealthResponse, error) {
	return &intelligencev1.HealthResponse{
		Healthy:      true,
		Status:       "ok",
		ModelVersion: &commonv1.ModelVersion{Name: "heuristic", Version: "heuristic-v0"},
	}, nil
}

type fakeServer struct {
	server *grpc.Server
	fake   *fakeIntel
	addr   string
	path   string
}

func startFakeIntel(t testing.TB, transport string, fake *fakeIntel) *fakeServer {
	t.Helper()
	if fake == nil {
		fake = &fakeIntel{}
	}
	var listener net.Listener
	var err error
	var path, addr string
	switch transport {
	case "uds":
		path = filepath.Join(t.TempDir(), "intel.sock")
		listener, err = net.Listen("unix", path)
		addr = "unix://" + path
	case "tcp":
		listener, err = net.Listen("tcp", "127.0.0.1:0")
		addr = "tcp://" + listener.Addr().String()
	default:
		t.Fatalf("unknown transport %q", transport)
	}
	if err != nil {
		t.Fatalf("listen %s: %v", transport, err)
	}
	server := grpc.NewServer()
	intelligencev1.RegisterIntelligenceServiceServer(server, fake)
	go func() { _ = server.Serve(listener) }()
	fs := &fakeServer{server: server, fake: fake, addr: addr, path: path}
	t.Cleanup(fs.Stop)
	return fs
}

func (s *fakeServer) Stop() {
	if s == nil || s.server == nil {
		return
	}
	s.server.Stop()
	s.server = nil
}

func heuristicRoute(req *intelligencev1.RouteRequest) *intelligencev1.RouteResponse {
	features := req.GetFeatures()
	qualityTiers := map[string]float64{"cheap": 0.55, "fast": 0.72, "standard": 0.80, "big": 0.95}
	complexity := 0.0
	if features.GetHasCode() {
		complexity += 1.0
	}
	if features.GetHasTools() {
		complexity += 0.5
	}
	if int32(features.GetLengthBucket()) >= 3 {
		complexity += 1.0
	}
	if int(features.GetPromptTokensUpperBound())+int(features.GetCompletionTokensUpperBound()) >= 2048 {
		complexity += 0.5
	}
	if features.GetMessageCount() >= 6 {
		complexity += 0.25
	}
	qualityWeight := 0.35
	if complexity >= 1.5 {
		qualityWeight = 0.78
	} else if complexity >= 0.75 {
		qualityWeight = 0.55
	}
	costWeight := 1.0 - qualityWeight
	requiredContext := int(features.GetPromptTokensLowerBound()) + int(features.GetCompletionTokensLowerBound())
	candidates := req.GetCandidates()
	var maxCost int64
	for _, candidate := range candidates {
		if candidate.GetEstCostMicroUsd() > maxCost {
			maxCost = candidate.GetEstCostMicroUsd()
		}
	}
	recommendations := make([]*intelligencev1.Recommendation, 0, len(candidates))
	for index, candidate := range candidates {
		quality, ok := qualityTiers[candidate.GetModel()]
		if !ok {
			quality = qualityTiers[candidate.GetProvider()+"/"+candidate.GetModel()]
		}
		if !ok {
			quality = 0.5
		}
		quality = math.Max(0, math.Min(1, quality))
		costComponent := 1.0
		if maxCost > 0 {
			costComponent = 1.0 - float64(candidate.GetEstCostMicroUsd())/float64(maxCost)
		}
		score := qualityWeight*quality + costWeight*costComponent
		if candidate.GetContextLimit() > 0 && int(candidate.GetContextLimit()) < requiredContext {
			score *= 0.25
		}
		confidence := math.Min(0.85, math.Max(0.05, 0.35+0.5*score))
		recommendations = append(recommendations, &intelligencev1.Recommendation{
			CandidateIndex:  uint32(index),
			Score:           round6(score),
			Confidence:      round6(confidence),
			EstCostMicroUsd: candidate.GetEstCostMicroUsd(),
			EstQuality:      round6(quality),
		})
	}
	sort.SliceStable(recommendations, func(i, j int) bool {
		if recommendations[i].Score != recommendations[j].Score {
			return recommendations[i].Score > recommendations[j].Score
		}
		return recommendations[i].CandidateIndex < recommendations[j].CandidateIndex
	})
	if len(recommendations) > 1 {
		margin := recommendations[0].Score - recommendations[1].Score
		top := recommendations[0]
		top.Confidence = round6(math.Min(0.85, top.Confidence+0.15*math.Max(0, margin)))
	}
	return &intelligencev1.RouteResponse{
		Recommendations:      recommendations,
		ModelVersion:         &commonv1.ModelVersion{Name: "heuristic", Version: "heuristic-v0"},
		FeatureSchemaVersion: features.GetFeatureSchemaVersion(),
		PolicyVersion:        req.GetPolicyVersion(),
	}
}

func round6(value float64) float64 {
	return math.Round(value*1e6) / 1e6
}

func errorHandler(code codes.Code) func(context.Context, *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
	return func(context.Context, *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
		return nil, status.Error(code, "injected python failure")
	}
}

func slowHandler(delay time.Duration) func(context.Context, *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
	return func(ctx context.Context, req *intelligencev1.RouteRequest) (*intelligencev1.RouteResponse, error) {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
			return heuristicRoute(req), nil
		}
	}
}
