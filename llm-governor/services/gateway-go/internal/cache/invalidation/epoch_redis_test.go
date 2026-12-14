package invalidation_test

import (
	"context"
	"testing"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/invalidation"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/testredis"
)

func TestRedisEpochPersistsAndInvalidatesScopes(t *testing.T) {
	server, err := testredis.Start()
	if err != nil {
		t.Skipf("redis unavailable: %v", err)
	}
	t.Cleanup(server.Stop)
	prefix := "conflux:test:epoch:" + time.Now().Format("150405.000000000") + ":"
	tracker := invalidation.NewRedisEpoch(invalidation.RedisEpochOptions{
		Addr: server.Addr, Prefix: prefix, OpTimeout: time.Second, PoolSize: 4,
	})
	t.Cleanup(func() { _ = tracker.Close() })
	ctx := context.Background()
	if got := tracker.EpochFor(ctx, "tenant-a", "fast", "pv1"); got != "1" {
		t.Fatalf("initial epoch=%q", got)
	}
	allEpoch, err := tracker.InvalidateScope(ctx, "tenant-a", invalidation.ScopeAll, "")
	if err != nil {
		t.Fatal(err)
	}
	if allEpoch != "2" || tracker.EpochFor(ctx, "tenant-a", "fast", "pv1") != "2" {
		t.Fatalf("all bump epoch=%q effective=%q", allEpoch, tracker.EpochFor(ctx, "tenant-a", "fast", "pv1"))
	}
	modelEpoch, err := tracker.InvalidateScope(ctx, "tenant-a", invalidation.ScopeModel, "fast")
	if err != nil {
		t.Fatal(err)
	}
	if modelEpoch == "2" || tracker.EpochFor(ctx, "tenant-a", "cheap", "pv1") == modelEpoch {
		t.Fatalf("model bump leaked: fast=%q cheap=%q", modelEpoch, tracker.EpochFor(ctx, "tenant-a", "cheap", "pv1"))
	}
	if _, err := tracker.InvalidateScope(ctx, "tenant-a", invalidation.ScopePolicyVersion, ""); err != nil {
		t.Fatal(err)
	}

	second := invalidation.NewRedisEpoch(invalidation.RedisEpochOptions{
		Addr: server.Addr, Prefix: prefix, OpTimeout: time.Second, PoolSize: 4,
	})
	t.Cleanup(func() { _ = second.Close() })
	if second.EpochFor(ctx, "tenant-a", "fast", "pv1") != tracker.EpochFor(ctx, "tenant-a", "fast", "pv1") {
		t.Fatal("epoch bump not persisted in Redis")
	}
	if second.EpochFor(ctx, "tenant-b", "fast", "pv1") != "1" {
		t.Fatal("tenant-b epoch changed")
	}

	if bumped, err := second.ReconcileConfig(ctx, "tenant-a", []string{"fast", "cheap"}, "pv1"); err != nil || len(bumped) != 0 {
		t.Fatalf("baseline reconcile bumped=%v err=%v", bumped, err)
	}
	bumped, err := second.ReconcileConfig(ctx, "tenant-a", []string{"fast"}, "pv2")
	if err != nil {
		t.Fatal(err)
	}
	if len(bumped) != 2 || bumped[0] != "policy_version" || bumped[1] != "model:cheap" {
		t.Fatalf("reconcile bumped=%v", bumped)
	}
}

func TestRedisEpochFailureDegradesReadsToEmpty(t *testing.T) {
	tracker := invalidation.NewRedisEpoch(invalidation.RedisEpochOptions{
		Addr: "127.0.0.1:1", Prefix: "conflux:test:epoch-fail:", OpTimeout: 20 * time.Millisecond,
	})
	t.Cleanup(func() { _ = tracker.Close() })
	if got := tracker.EpochFor(context.Background(), "tenant-a", "fast", "pv1"); got != "" {
		t.Fatalf("expected empty epoch on failure, got %q", got)
	}
}
