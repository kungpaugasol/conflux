package metadata

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func intPtr(v int) *int { return &v }

func TestExtract(t *testing.T) {
	tests := []struct {
		name    string
		facts   RequestFacts
		headers map[string]string
		want    RequestMeta
		wantErr bool
	}{
		{
			name:  "full metadata",
			facts: RequestFacts{Model: "mock-gpt-4o", Stream: true, MaxTokens: intPtr(256), MessageCount: 3},
			headers: map[string]string{
				HeaderRequestID: "req-123",
				HeaderTags:      "team-a, prod,team-a, ",
				HeaderMaxCost:   "5000",
			},
			want: RequestMeta{
				Model: "mock-gpt-4o", Stream: true, MaxTokens: 256, HasMaxTokens: true,
				MessageCount: 3, RequestID: "req-123", Tags: []string{"team-a", "prod"},
				MaxCostMicros: 5000, HasMaxCost: true,
			},
		},
		{
			name:  "minimal metadata",
			facts: RequestFacts{Model: "m", MessageCount: 1},
			want:  RequestMeta{Model: "m", MessageCount: 1},
		},
		{
			name:    "invalid max cost",
			facts:   RequestFacts{Model: "m"},
			headers: map[string]string{HeaderMaxCost: "1.5"},
			wantErr: true,
		},
		{
			name:    "zero max cost",
			facts:   RequestFacts{Model: "m"},
			headers: map[string]string{HeaderMaxCost: "0"},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			for k, v := range tt.headers {
				r.Header.Set(k, v)
			}
			got, err := Extract(r, tt.facts)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestContextRoundTrip(t *testing.T) {
	meta := RequestMeta{TenantID: "t1", APIKeyID: "k1", Model: "m"}.WithIdentity("t2", "k2")
	if meta.TenantID != "t2" || meta.APIKeyID != "k2" {
		t.Fatalf("identity override failed: %+v", meta)
	}
	ctx := WithContext(context.Background(), meta)
	got, ok := FromContext(ctx)
	if !ok || !reflect.DeepEqual(got, meta) {
		t.Fatalf("context round trip failed: ok=%v got=%+v", ok, got)
	}
	if _, ok := MetaFromContext(context.Background()); ok {
		t.Fatal("expected missing metadata")
	}
}
