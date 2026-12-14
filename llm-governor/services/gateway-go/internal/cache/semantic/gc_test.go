package semantic_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func insertGCRow(t *testing.T, store semantic.Store, tenant, epoch string, expires time.Time, marker string) {
	t.Helper()
	temp := 0.0
	maxTokens := 16
	req := &interfaces.Request{
		Model:    "standard",
		Messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"gc row ` + marker + `"`)}},
		Params:   interfaces.Params{Temperature: &temp, MaxTokens: &maxTokens},
	}
	input, ok, err := semantic.BuildRequestInput(tenant, epoch, "standard", req)
	if err != nil || !ok {
		t.Fatalf("build input ok=%v err=%v", ok, err)
	}
	entry := exactcache.NewEntry(&interfaces.Response{
		Model: "fast", Role: "assistant", Content: "gc response", FinishReason: "stop",
	}, "fast", time.Now().UTC())
	blob, err := exactcache.EncodeEntry(entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Insert(context.Background(), semantic.InsertInput{
		TenantID: tenant, CacheEpoch: epoch, PartitionHash: input.Partition.Hash(),
		Embedding: unitVector(0), EmbeddingModelName: "fake-hash", EmbeddingModelVersion: "fake-v1",
		ServedModel: "fast", ResponseBlob: blob, Usage: entry.Usage,
		CreatedAt: time.Now().UTC().Add(-time.Hour), ExpiresAt: expires,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresGCDDeletesExpiredAndStaleEpochInBoundedBatches(t *testing.T) {
	store, pool := openTestStore(t)
	now := time.Now().UTC()
	insertGCRow(t, store, "tenant-a", "1", now.Add(time.Hour), "fresh")
	insertGCRow(t, store, "tenant-a", "1", now.Add(-time.Minute), "expired-1")
	insertGCRow(t, store, "tenant-a", "1", now.Add(-time.Minute), "expired-2")
	insertGCRow(t, store, "tenant-a", "old", now.Add(time.Hour), "stale-1")
	insertGCRow(t, store, "tenant-a", "old|p:9", now.Add(time.Hour), "stale-2")
	insertGCRow(t, store, "tenant-b", "old", now.Add(time.Hour), "other-tenant")

	gc := semantic.NewGC(semantic.GCOptions{
		Store: store,
		Tenants: func() map[string]string {
			return map[string]string{"tenant-a": "1"}
		},
		BatchSize:  2,
		MaxBatches: 2,
		Now:        func() time.Time { return now },
	})
	ctx := context.Background()
	deleted, err := gc.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 4 {
		t.Fatalf("bounded batch deleted=%d, want 4 (2 batches x 2)", deleted)
	}
	var remaining int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM semantic_cache_entries WHERE tenant_id = 'tenant-a'`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 1 {
		t.Fatalf("remaining tenant-a rows=%d, want 1 fresh row", remaining)
	}
	var other int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM semantic_cache_entries WHERE tenant_id = 'tenant-b'`).Scan(&other); err != nil {
		t.Fatal(err)
	}
	if other != 1 {
		t.Fatalf("tenant-b rows=%d, want 1 untouched", other)
	}
	// Second pass removes any leftovers if there were more than max batches.
	deleted, err = gc.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 0 {
		t.Fatalf("final pass deleted=%d, want 0", deleted)
	}
}
