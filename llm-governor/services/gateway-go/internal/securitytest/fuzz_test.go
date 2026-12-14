package securitytest_test

import (
	"encoding/json"
	"testing"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
)

func FuzzExactKeyCrossTenantCollision(f *testing.F) {
	f.Add("tenant-a", "tenant-b", "1", "standard", "policy-v1", `"hi"`)
	f.Add("a:b", "a", "1|m:x:1", "standard", "p", `{"nested":true}`)
	f.Fuzz(func(t *testing.T, tenantA, tenantB, epoch, model, policy, content string) {
		if tenantA == tenantB {
			return
		}
		params := map[string]json.RawMessage{
			"temperature": json.RawMessage(`0`),
			"max_tokens":  json.RawMessage(`16`),
		}
		msg := []exactcache.Message{{Role: "user", Content: json.RawMessage(mustJSON(content))}}
		keyA, err := exactcache.BuildKey(exactcache.KeyInput{
			TenantID: tenantA, CacheEpoch: epoch, RequestedModel: model, PolicyVersion: policy,
			Params: params, Messages: msg,
		})
		if err != nil {
			t.Fatal(err)
		}
		keyB, err := exactcache.BuildKey(exactcache.KeyInput{
			TenantID: tenantB, CacheEpoch: epoch, RequestedModel: model, PolicyVersion: policy,
			Params: params, Messages: msg,
		})
		if err != nil {
			t.Fatal(err)
		}
		if keyA == keyB {
			t.Fatalf("cross-tenant key collision for %q and %q", tenantA, tenantB)
		}
	})
}

func mustJSON(text string) string {
	data, err := json.Marshal(text)
	if err != nil {
		panic(err)
	}
	return string(data)
}
