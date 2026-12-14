package exact

import (
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/authorization"
)

func TestTenantCacheConfigParsing(t *testing.T) {
	doc := `{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-a",
			"key_sha256": "b15d57ed82a0b3fb74ea0a8319547a3377c2888f773019de2e5c8f7466cfe709",
			"allowed_models": ["*"],
			"cache_nondeterministic": true,
			"cache_tools": true,
			"cache_ttl_seconds": 42
		}]
	}`
	store, err := authorization.Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	tenant, ok := store.GetTenant("tenant-a")
	if !ok {
		t.Fatal("tenant missing")
	}
	if !tenant.Cache.Configured || !tenant.Cache.Enabled || !tenant.Cache.NonDeterministic || !tenant.Cache.AllowTools || tenant.Cache.TTLSeconds != 42 {
		t.Fatalf("cache settings = %+v", tenant.Cache)
	}

	disabled := `{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-b",
			"key_sha256": "b15d57ed82a0b3fb74ea0a8319547a3377c2888f773019de2e5c8f7466cfe709",
			"allowed_models": ["*"],
			"cache": {"enabled": false, "allow_tools": true, "ttl_seconds": 9}
		}]
	}`
	store2, err := authorization.Parse([]byte(disabled))
	if err != nil {
		t.Fatal(err)
	}
	tenant2, ok := store2.GetTenant("tenant-b")
	if !ok {
		t.Fatal("tenant-b missing")
	}
	if !tenant2.Cache.Configured || tenant2.Cache.Enabled || !tenant2.Cache.AllowTools || tenant2.Cache.TTLSeconds != 9 {
		t.Fatalf("nested cache settings = %+v", tenant2.Cache)
	}
}
