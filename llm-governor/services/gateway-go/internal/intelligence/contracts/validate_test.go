package intelligencev1

import (
	"math"
	"testing"

	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

func validRouteRequest() *RouteRequest {
	return &RouteRequest{
		Features: &Features{FeatureSchemaVersion: 1},
		Candidates: []*Candidate{
			{Provider: "p1", Model: "fast"},
			{Provider: "p2", Model: "cheap"},
		},
		PolicyVersion: "policy-v1",
	}
}

func validRouteResponse() *RouteResponse {
	return &RouteResponse{
		Recommendations: []*Recommendation{
			{CandidateIndex: 1, Score: 0.9, Confidence: 0.8, EstQuality: 0.7, EstCostMicroUsd: 10},
		},
		ModelVersion:         &commonv1.ModelVersion{Name: "heuristic", Version: "v0"},
		FeatureSchemaVersion: 1,
		PolicyVersion:        "policy-v1",
	}
}

func TestValidateRouteResponseRejectsInvalid(t *testing.T) {
	req := validRouteRequest()
	base := validRouteResponse()
	if err := ValidateRouteResponse(req, base); err != nil {
		t.Fatalf("valid response rejected: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*RouteResponse)
	}{
		{"schema echo", func(r *RouteResponse) { r.FeatureSchemaVersion = 2 }},
		{"policy echo", func(r *RouteResponse) { r.PolicyVersion = "other" }},
		{"missing model version", func(r *RouteResponse) { r.ModelVersion = nil }},
		{"empty model version", func(r *RouteResponse) { r.ModelVersion = &commonv1.ModelVersion{} }},
		{"empty recommendations", func(r *RouteResponse) { r.Recommendations = nil }},
		{"index out of range", func(r *RouteResponse) { r.Recommendations[0].CandidateIndex = 2 }},
		{"nan score", func(r *RouteResponse) { r.Recommendations[0].Score = math.NaN() }},
		{"inf score", func(r *RouteResponse) { r.Recommendations[0].Score = math.Inf(1) }},
		{"confidence above one", func(r *RouteResponse) { r.Recommendations[0].Confidence = 1.01 }},
		{"confidence below zero", func(r *RouteResponse) { r.Recommendations[0].Confidence = -0.01 }},
		{"nan confidence", func(r *RouteResponse) { r.Recommendations[0].Confidence = math.NaN() }},
		{"nan quality", func(r *RouteResponse) { r.Recommendations[0].EstQuality = math.NaN() }},
		{"negative cost", func(r *RouteResponse) { r.Recommendations[0].EstCostMicroUsd = -1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := validRouteResponse()
			tt.mutate(resp)
			if err := ValidateRouteResponse(req, resp); err == nil {
				t.Fatal("invalid response accepted")
			}
		})
	}
	if err := ValidateRouteResponse(nil, validRouteResponse()); err == nil {
		t.Fatal("nil request accepted")
	}
	if err := ValidateRouteResponse(&RouteRequest{PolicyVersion: "p"}, validRouteResponse()); err == nil {
		t.Fatal("missing request features accepted")
	}
}

func validEmbedRequest() *EmbedRequest {
	return &EmbedRequest{Texts: []string{"alpha", "beta"}}
}

func validEmbedResponse() *EmbedResponse {
	vec := func() *Vector {
		values := make([]float32, EmbeddingDim)
		values[0] = 1
		return &Vector{Values: values}
	}
	return &EmbedResponse{
		Vectors:      []*Vector{vec(), vec()},
		Dim:          EmbeddingDim,
		ModelVersion: &commonv1.ModelVersion{Name: "fake-hash", Version: "fake-v1"},
	}
}

func TestValidateEmbedResponseRejectsInvalid(t *testing.T) {
	req := validEmbedRequest()
	if err := ValidateEmbedResponse(req, validEmbedResponse()); err != nil {
		t.Fatalf("valid embed response rejected: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*EmbedResponse)
	}{
		{"wrong dim", func(r *EmbedResponse) { r.Dim = 383 }},
		{"wrong vector length", func(r *EmbedResponse) { r.Vectors[0].Values = r.Vectors[0].Values[:10] }},
		{"nan value", func(r *EmbedResponse) { r.Vectors[0].Values[3] = float32(math.NaN()) }},
		{"inf value", func(r *EmbedResponse) { r.Vectors[1].Values[4] = float32(math.Inf(1)) }},
		{"missing model version", func(r *EmbedResponse) { r.ModelVersion = nil }},
		{"empty model version", func(r *EmbedResponse) { r.ModelVersion = &commonv1.ModelVersion{} }},
		{"vector count mismatch", func(r *EmbedResponse) { r.Vectors = r.Vectors[:1] }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := validEmbedResponse()
			tt.mutate(resp)
			if err := ValidateEmbedResponse(req, resp); err == nil {
				t.Fatal("invalid embed response accepted")
			}
		})
	}
}
