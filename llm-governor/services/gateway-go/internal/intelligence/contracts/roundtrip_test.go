package intelligencev1

import (
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/pkg/contracts/common/commonv1"
)

func TestFeaturesRoundTripPreservesSchemaVersion(t *testing.T) {
	in := &Features{
		FeatureSchemaVersion:        3,
		PromptTokensLowerBound:      10,
		PromptTokensUpperBound:      100,
		CompletionTokensLowerBound:  5,
		CompletionTokensUpperBound:  50,
		MessageCount:                2,
		HasCode:                     true,
		HasTools:                    false,
		LanguageHint:                LanguageHint_LANGUAGE_HINT_GO,
		LengthBucket:                LengthBucket_LENGTH_BUCKET_SHORT,
		TenantTags:                  []string{"tier:pro", "region:us"},
	}
	raw, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out Features
	if err := proto.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.GetFeatureSchemaVersion() != in.GetFeatureSchemaVersion() {
		t.Fatalf("feature_schema_version=%d want %d", out.GetFeatureSchemaVersion(), in.GetFeatureSchemaVersion())
	}
	if !proto.Equal(&out, in) {
		t.Fatalf("round trip mismatch: got %+v want %+v", &out, in)
	}
	if err := out.Validate(); err != nil {
		t.Fatalf("valid features rejected: %v", err)
	}
	if err := (&Features{}).Validate(); err == nil {
		t.Fatal("feature_schema_version=0 was not rejected")
	}
	var nilFeatures *Features
	if err := nilFeatures.Validate(); err == nil {
		t.Fatal("nil features were not rejected")
	}
}

func TestRouteRequestUsesCommonCorrelationContext(t *testing.T) {
	in := &RouteRequest{
		Ctx: &commonv1.CorrelationContext{RequestId: "req-1", TenantId: "tenant-a"},
		Features: &Features{FeatureSchemaVersion: 1},
		Candidates: []*Candidate{{
			Provider:        "p1",
			Model:           "fast",
			EstCostMicroUsd: 42,
			ContextLimit:    8192,
		}},
		PolicyVersion: "policy-v1",
	}
	raw, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out RouteRequest
	if err := proto.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !proto.Equal(&out, in) {
		t.Fatalf("round trip mismatch: got %+v want %+v", &out, in)
	}
}
