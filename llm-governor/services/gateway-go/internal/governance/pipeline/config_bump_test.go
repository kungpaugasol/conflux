package pipeline_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/governance/pipeline"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/testredis"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestConfigLoadBumpsScopedEpochsOnPolicyAndModelChange(t *testing.T) {
	server, err := testredis.Start()
	if err != nil {
		t.Skipf("redis unavailable: %v", err)
	}
	t.Cleanup(server.Stop)
	dir := t.TempDir()
	sum := sha256.Sum256([]byte("config-bump-key"))
	tenantsPath := filepath.Join(dir, "tenants.json")
	pricingPath := filepath.Join(dir, "pricing.json")
	policyPath := filepath.Join(dir, "policy.json")
	tenantsV1 := `{"version":"t1","tenants":[{"id":"tenant-a","key_sha256":"` + hex.EncodeToString(sum[:]) + `","allowed_models":["standard","fast"],"cache_enabled":true}]}`
	tenantsV2 := `{"version":"t2","tenants":[{"id":"tenant-a","key_sha256":"` + hex.EncodeToString(sum[:]) + `","allowed_models":["standard"],"cache_enabled":true}]}`
	pricing := `{"version":"p1","models":{"fast":{"provider":"p1","input_microdollars_per_million_tokens":1000000,"output_microdollars_per_million_tokens":2000000}}}`
	policyV1 := `{"version":"policy-v1","strategy":"static","static_map":{"standard":"fast"},"fallback_chain":["fast"],"context_windows":{"fast":100000}}`
	policyV2 := `{"version":"policy-v2","strategy":"static","static_map":{"standard":"fast"},"fallback_chain":["fast"],"context_windows":{"fast":100000}}`
	writeFile(t, tenantsPath, tenantsV1)
	writeFile(t, pricingPath, pricing)
	writeFile(t, policyPath, policyV1)

	prefix := "test:config-bump:epoch:" + time.Now().Format("150405.000000000") + ":"
	t.Setenv("CONFIG_TENANTS_PATH", tenantsPath)
	t.Setenv("CONFIG_PRICING_PATH", pricingPath)
	t.Setenv("CONFIG_POLICY_PATH", policyPath)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("CACHE_REDIS_ADDR", server.Addr)
	t.Setenv("CACHE_KEY_PREFIX", "test:config-bump:exact:")
	t.Setenv("CACHE_EPOCH_PREFIX", prefix)
	t.Setenv("CACHE_EPOCH", "1")
	t.Setenv("INTEL_ENABLED", "false")
	t.Setenv("SEMANTIC_ENABLED", "false")
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	pipe1, err := pipeline.BuildFromEnv(logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pipe1.Close() })
	client := redis.NewClient(&redis.Options{Addr: server.Addr})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	baseKey := prefix + "tenant-a"
	policyKey := baseKey + ":policy_version"
	fastKey := baseKey + ":model:fast"
	if n, _ := client.Exists(ctx, policyKey, fastKey).Result(); n != 0 {
		t.Fatalf("baseline config load unexpectedly bumped scoped epochs: n=%d", n)
	}

	writeFile(t, tenantsPath, tenantsV2)
	writeFile(t, policyPath, policyV2)
	pipe2, err := pipeline.BuildFromEnv(logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pipe2.Close() })
	if v, err := client.Get(ctx, policyKey).Int64(); err != nil || v != 1 {
		t.Fatalf("policy_version epoch=%d err=%v want 1", v, err)
	}
	if v, err := client.Get(ctx, fastKey).Int64(); err != nil || v != 1 {
		t.Fatalf("deprecated model epoch=%d err=%v want 1", v, err)
	}
	// Unchanged reload must not bump again.
	pipe3, err := pipeline.BuildFromEnv(logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pipe3.Close() })
	if v, _ := client.Get(ctx, policyKey).Int64(); v != 1 {
		t.Fatalf("policy_version epoch bumped on unchanged reload: %d", v)
	}
	if v, _ := client.Get(ctx, fastKey).Int64(); v != 1 {
		t.Fatalf("model epoch bumped on unchanged reload: %d", v)
	}
}
