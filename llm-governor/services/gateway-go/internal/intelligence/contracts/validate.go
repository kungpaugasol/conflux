package intelligencev1

import (
	"fmt"
	"math"
)

// EmbeddingDim is the fixed advisory embedding dimensionality enforced on
// every EmbedResponse.
const EmbeddingDim = 384

// ValidateRouteResponse checks every field the gateway relies on before an
// advisory recommendation may be considered.
func ValidateRouteResponse(req *RouteRequest, resp *RouteResponse) error {
	if req == nil {
		return fmt.Errorf("intelligence: route request must not be nil")
	}
	if req.Features == nil {
		return fmt.Errorf("intelligence: route request features must be set")
	}
	if resp == nil {
		return fmt.Errorf("intelligence: route response must not be nil")
	}
	if resp.GetFeatureSchemaVersion() == 0 ||
		resp.GetFeatureSchemaVersion() != req.Features.GetFeatureSchemaVersion() {
		return fmt.Errorf("intelligence: feature_schema_version echo mismatch: got %d want %d",
			resp.GetFeatureSchemaVersion(), req.Features.GetFeatureSchemaVersion())
	}
	if resp.GetPolicyVersion() != req.GetPolicyVersion() {
		return fmt.Errorf("intelligence: policy_version echo mismatch: got %q want %q",
			resp.GetPolicyVersion(), req.GetPolicyVersion())
	}
	mv := resp.GetModelVersion()
	if mv == nil || mv.GetName() == "" || mv.GetVersion() == "" {
		return fmt.Errorf("intelligence: model_version must be present")
	}
	if len(resp.GetRecommendations()) == 0 {
		return fmt.Errorf("intelligence: route response has no recommendations")
	}
	candidateCount := len(req.GetCandidates())
	for i, rec := range resp.GetRecommendations() {
		if rec == nil {
			return fmt.Errorf("intelligence: recommendation[%d] must not be nil", i)
		}
		idx := int(rec.GetCandidateIndex())
		if idx < 0 || idx >= candidateCount {
			return fmt.Errorf("intelligence: recommendation[%d] candidate_index %d out of range [0,%d)",
				i, idx, candidateCount)
		}
		if !finite(rec.GetScore()) {
			return fmt.Errorf("intelligence: recommendation[%d] score is not finite", i)
		}
		if !finite(rec.GetConfidence()) {
			return fmt.Errorf("intelligence: recommendation[%d] confidence is not finite", i)
		}
		if rec.GetConfidence() < 0 || rec.GetConfidence() > 1 {
			return fmt.Errorf("intelligence: recommendation[%d] confidence %v outside [0,1]",
				i, rec.GetConfidence())
		}
		if !finite(rec.GetEstQuality()) {
			return fmt.Errorf("intelligence: recommendation[%d] est_quality is not finite", i)
		}
		if rec.GetEstCostMicroUsd() < 0 {
			return fmt.Errorf("intelligence: recommendation[%d] est_cost_micro_usd must be non-negative", i)
		}
	}
	return nil
}

// ValidateEmbedResponse checks dimensionality, model presence, and vector
// finiteness for every embedding response.
func ValidateEmbedResponse(req *EmbedRequest, resp *EmbedResponse) error {
	if req == nil {
		return fmt.Errorf("intelligence: embed request must not be nil")
	}
	if resp == nil {
		return fmt.Errorf("intelligence: embed response must not be nil")
	}
	if resp.GetDim() != EmbeddingDim {
		return fmt.Errorf("intelligence: embedding dim %d must equal %d", resp.GetDim(), EmbeddingDim)
	}
	mv := resp.GetModelVersion()
	if mv == nil || mv.GetName() == "" || mv.GetVersion() == "" {
		return fmt.Errorf("intelligence: model_version must be present")
	}
	if len(resp.GetVectors()) != len(req.GetTexts()) {
		return fmt.Errorf("intelligence: vector count %d does not match text count %d",
			len(resp.GetVectors()), len(req.GetTexts()))
	}
	for i, vector := range resp.GetVectors() {
		if vector == nil {
			return fmt.Errorf("intelligence: vector[%d] must not be nil", i)
		}
		if len(vector.GetValues()) != EmbeddingDim {
			return fmt.Errorf("intelligence: vector[%d] length %d must equal %d",
				i, len(vector.GetValues()), EmbeddingDim)
		}
		for j, value := range vector.GetValues() {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return fmt.Errorf("intelligence: vector[%d][%d] is not finite", i, j)
			}
		}
	}
	return nil
}

func finite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}
