package exact_test

import (
	"context"
	"testing"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
)

func TestPipelineCacheStatsCountersAndSavedCost(t *testing.T) {
	h := newCacheHarness(t, cacheHarnessOptions{provider: &testProvider{name: "p1"}})
	const warmBody = `{"model":"standard","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":16}`
	first := h.post(t, warmBody, nil)
	if first.Code != 200 {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	h.waitPopulate(t)
	hit := h.post(t, warmBody, nil)
	if hit.Code != 200 {
		t.Fatalf("hit status=%d body=%s", hit.Code, hit.Body.String())
	}
	bypass := h.post(t, warmBody, map[string]string{exactcache.CacheHeader: "bypass"})
	if bypass.Code != 200 {
		t.Fatalf("bypass status=%d body=%s", bypass.Code, bypass.Body.String())
	}
	skip := h.post(t, `{"model":"standard","messages":[{"role":"user","content":"hi"}],"temperature":0.7,"max_tokens":16}`, nil)
	if skip.Code != 200 {
		t.Fatalf("skip status=%d body=%s", skip.Code, skip.Body.String())
	}
	stats := h.pipe.CacheStats("tenant-a")
	if stats.Hits < 1 || stats.HitsExact < 1 {
		t.Fatalf("hits not counted: %+v", stats)
	}
	if stats.Misses < 1 || stats.MissesExact < 1 {
		t.Fatalf("misses not counted: %+v", stats)
	}
	if stats.Bypass != 1 {
		t.Fatalf("bypass=%d want 1: %+v", stats.Bypass, stats)
	}
	if stats.SkipReasons["nondeterministic"] != 1 {
		t.Fatalf("skip reasons=%v want nondeterministic=1", stats.SkipReasons)
	}
	if stats.SavedCostEstimate <= 0 {
		t.Fatalf("saved cost estimate=%d want >0", stats.SavedCostEstimate)
	}
	if other := h.pipe.CacheStats("tenant-other"); other.Hits != 0 || other.Misses != 0 {
		t.Fatalf("tenant isolation violated in stats: %+v", other)
	}
}

func TestPipelineInvalidateCacheScopes(t *testing.T) {
	h := newCacheHarness(t, cacheHarnessOptions{provider: &testProvider{name: "p1"}})
	ctx := context.Background()
	first, err := h.pipe.InvalidateCache(ctx, "tenant-a", invalidation.ScopeModel, "fast")
	if err != nil || first == "" {
		t.Fatalf("model invalidate epoch=%q err=%v", first, err)
	}
	second, err := h.pipe.InvalidateCache(ctx, "tenant-a", invalidation.ScopePolicyVersion, "")
	if err != nil || second == first {
		t.Fatalf("policy invalidate epoch=%q err=%v", second, err)
	}
	all, err := h.pipe.InvalidateCache(ctx, "tenant-a", invalidation.ScopeAll, "")
	if err != nil || all == second {
		t.Fatalf("all invalidate epoch=%q err=%v", all, err)
	}
	if _, err := h.pipe.InvalidateCache(ctx, "tenant-a", invalidation.ScopeModel, ""); err == nil {
		t.Fatal("expected target required error")
	}
	if _, err := h.pipe.InvalidateCache(ctx, "", invalidation.ScopeAll, ""); err == nil {
		t.Fatal("expected tenant required error")
	}
	found := false
	for _, decision := range h.sink.snapshot() {
		if decision.Stage == "admin_cache_invalidate" && decision.TenantID == "tenant-a" && decision.Allowed {
			found = true
		}
	}
	if !found {
		t.Fatal("missing audit event for admin invalidate")
	}
}
