package invalidation

import (
	"context"
	"errors"
	"testing"
)

func TestMemoryEpochInvalidateChangesEpoch(t *testing.T) {
	tracker := NewMemoryEpoch("1")
	first := tracker.Epoch("tenant-a")
	if first != "1" {
		t.Fatalf("initial epoch = %q", first)
	}
	if tracker.Epoch("tenant-b") != "1" {
		t.Fatal("tenant-b should start at base epoch")
	}
	next := tracker.Invalidate("tenant-a")
	if next == first || next != "1-1" {
		t.Fatalf("invalidated epoch = %q", next)
	}
	if tracker.Epoch("tenant-a") != next {
		t.Fatal("epoch bump not visible")
	}
	if tracker.Epoch("tenant-b") != "1" {
		t.Fatal("tenant-b epoch should not change")
	}
}

func TestMemoryEpochScopedInvalidationAndReconcile(t *testing.T) {
	tracker := NewMemoryEpoch("1")
	ctx := context.Background()
	base, err := tracker.InvalidateScope(ctx, "tenant-a", ScopeModel, "fast")
	if err != nil {
		t.Fatal(err)
	}
	if base == tracker.EpochFor(ctx, "tenant-a", "other", "pv1") {
		t.Fatalf("model bump affected other model: %q", base)
	}
	if tracker.EpochFor(ctx, "tenant-a", "fast", "pv1") == tracker.Epoch("tenant-a") {
		t.Fatal("model-scoped epoch did not change")
	}
	policyBefore := tracker.EpochFor(ctx, "tenant-a", "fast", "pv1")
	if _, err := tracker.InvalidateScope(ctx, "tenant-a", ScopePolicyVersion, ""); err != nil {
		t.Fatal(err)
	}
	if tracker.EpochFor(ctx, "tenant-a", "fast", "pv1") == policyBefore {
		t.Fatal("policy_version scope did not change effective epoch")
	}
	if _, err := tracker.InvalidateScope(ctx, "tenant-a", ScopeModel, ""); !errors.Is(err, ErrTargetRequired) {
		t.Fatalf("model scope without target err=%v", err)
	}
	if _, err := tracker.InvalidateScope(ctx, "", ScopeAll, ""); !errors.Is(err, ErrTenantRequired) {
		t.Fatalf("missing tenant err=%v", err)
	}

	reconciler := NewMemoryEpoch("1")
	if bumped, err := reconciler.ReconcileConfig(ctx, "t1", []string{"fast", "cheap"}, "pv1"); err != nil || len(bumped) != 0 {
		t.Fatalf("first reconcile bumped=%v err=%v", bumped, err)
	}
	bumped, err := reconciler.ReconcileConfig(ctx, "t1", []string{"fast"}, "pv2")
	if err != nil {
		t.Fatal(err)
	}
	if len(bumped) != 2 || bumped[0] != "policy_version" || bumped[1] != "model:cheap" {
		t.Fatalf("bumped=%v", bumped)
	}
	if reconciler.EpochFor(ctx, "t1", "fast", "pv2") == reconciler.EpochFor(ctx, "t1", "cheap", "pv2") {
		t.Fatal("deprecated model epoch should differ from retained model")
	}
}
