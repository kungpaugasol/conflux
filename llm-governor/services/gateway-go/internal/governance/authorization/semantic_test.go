package authorization

import "testing"

func TestTenantSemanticCacheSettingsDefaultOffAndOverride(t *testing.T) {
	defaultDoc := `{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-default",
			"key_sha256": "b15d57ed82a0b3fb74ea0a8319547a3377c2888f773019de2e5c8f7466cfe709",
			"allowed_models": ["*"]
		}]
	}`
	store, err := Parse([]byte(defaultDoc))
	if err != nil {
		t.Fatal(err)
	}
	tenant, ok := store.GetTenant("tenant-default")
	if !ok {
		t.Fatal("tenant missing")
	}
	if tenant.Cache.SemanticEnabled || tenant.Cache.SemanticThreshold != 0 {
		t.Fatalf("semantic defaults not off: %+v", tenant.Cache)
	}

	nestedDoc := `{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-nested",
			"key_sha256": "b15d57ed82a0b3fb74ea0a8319547a3377c2888f773019de2e5c8f7466cfe709",
			"allowed_models": ["*"],
			"cache": {"enabled": true, "semantic": {"enabled": true, "threshold": 0.91}}
		}]
	}`
	nested, err := Parse([]byte(nestedDoc))
	if err != nil {
		t.Fatal(err)
	}
	tn, _ := nested.GetTenant("tenant-nested")
	if !tn.Cache.SemanticEnabled || tn.Cache.SemanticThreshold != 0.91 {
		t.Fatalf("nested semantic settings = %+v", tn.Cache)
	}

	invalid := `{
		"version": "tenants-v1",
		"tenants": [{
			"id": "tenant-bad",
			"key_sha256": "b15d57ed82a0b3fb74ea0a8319547a3377c2888f773019de2e5c8f7466cfe709",
			"allowed_models": ["*"],
			"cache_semantic_threshold": 1.5
		}]
	}`
	if _, err := Parse([]byte(invalid)); err == nil {
		t.Fatal("expected invalid semantic threshold error")
	}
}
