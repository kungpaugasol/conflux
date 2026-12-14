package semantic_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func TestMigrationAppliesOnEmptyDBAndRerunsIdempotently(t *testing.T) {
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, testDSN())
	if err != nil {
		t.Fatal(err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := admin.Ping(pingCtx); err != nil {
		admin.Close()
		t.Skipf("postgres unavailable: %v", err)
	}
	defer admin.Close()

	dbName := fmt.Sprintf("semantic_mig_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, `DROP DATABASE IF EXISTS `+quoteIdent(dbName)+` WITH (FORCE)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+quoteIdent(dbName)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), `DROP DATABASE IF EXISTS `+quoteIdent(dbName)+` WITH (FORCE)`)
	})

	cfg, err := pgxpool.ParseConfig(testDSN())
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = dbName
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := semantic.ApplyMigrations(ctx, pool, migrationsDir(t)); err != nil {
			pool.Close()
			t.Fatalf("apply run %d: %v", i+1, err)
		}
	}
	var (
		regclass string
		policies int
		indexes  int
		rls      string
	)
	if err := pool.QueryRow(ctx, `SELECT 'semantic_cache_entries'::regclass::text`).Scan(&regclass); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_policies WHERE tablename = 'semantic_cache_entries'`).Scan(&policies); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_indexes WHERE tablename = 'semantic_cache_entries'`).Scan(&indexes); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT (relrowsecurity AND relforcerowsecurity)::text FROM pg_class WHERE relname = 'semantic_cache_entries'`).Scan(&rls); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	pool.Close()
	if policies < 1 || indexes < 2 || !strings.HasPrefix(rls, "t") {
		t.Fatalf("schema incomplete: regclass=%s policies=%d indexes=%d rls=%s", regclass, policies, indexes, rls)
	}
}

func TestRLSBlocksCrossTenantReadWithoutTenantFilter(t *testing.T) {
	store, pool := openTestStore(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'semantic_rls_test') THEN
        CREATE ROLE semantic_rls_test LOGIN PASSWORD 'semantic_rls_test' NOSUPERUSER NOBYPASSRLS;
    ELSE
        ALTER ROLE semantic_rls_test WITH LOGIN PASSWORD 'semantic_rls_test' NOSUPERUSER NOBYPASSRLS;
    END IF;
END
$$;
GRANT USAGE ON SCHEMA public TO semantic_rls_test;
GRANT SELECT, INSERT, UPDATE, DELETE ON semantic_cache_entries TO semantic_rls_test;
GRANT USAGE, SELECT ON SEQUENCE semantic_cache_entries_id_seq TO semantic_rls_test;`); err != nil {
		t.Fatal(err)
	}
	insertEntry(t, store, "tenant-a", "1", "standard", baseRequest(), unitVector(0), "fake-hash", "fake-v1", "tenant-a response")
	insertEntry(t, store, "tenant-b", "1", "standard", baseRequest(), unitVector(0), "fake-hash", "fake-v1", "tenant-b response")
	var idA, idB int64
	if err := pool.QueryRow(ctx, `SELECT id FROM semantic_cache_entries WHERE tenant_id = 'tenant-a' LIMIT 1`).Scan(&idA); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT id FROM semantic_cache_entries WHERE tenant_id = 'tenant-b' LIMIT 1`).Scan(&idB); err != nil {
		t.Fatal(err)
	}

	cfg, err := pgxpool.ParseConfig(testDSN())
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.User = "semantic_rls_test"
	cfg.ConnConfig.Password = "semantic_rls_test"
	restricted, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restricted.Close()
	tx, err := restricted.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', 'tenant-b', true)`); err != nil {
		t.Fatal(err)
	}
	var forgedCount int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM semantic_cache_entries WHERE id = $1`, idA).Scan(&forgedCount); err != nil {
		t.Fatal(err)
	}
	if forgedCount != 0 {
		t.Fatalf("RLS leaked tenant-a row to tenant-b: count=%d", forgedCount)
	}
	var explicitForged int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM semantic_cache_entries WHERE tenant_id = 'tenant-a'`).Scan(&explicitForged); err != nil {
		t.Fatal(err)
	}
	if explicitForged != 0 {
		t.Fatalf("RLS leaked forged tenant filter rows: count=%d", explicitForged)
	}
	var visible int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM semantic_cache_entries`).Scan(&visible); err != nil {
		t.Fatal(err)
	}
	if visible != 1 {
		t.Fatalf("tenant-b unfiltered read saw %d rows, want 1", visible)
	}
	var onlyID int64
	if err := tx.QueryRow(ctx, `SELECT id FROM semantic_cache_entries`).Scan(&onlyID); err != nil {
		t.Fatal(err)
	}
	if onlyID != idB {
		t.Fatalf("tenant-b saw id %d, want %d", onlyID, idB)
	}
}

func TestSemanticIdenticalEmbeddingHitAndBelowThresholdMiss(t *testing.T) {
	store, _ := openTestStore(t)
	base := baseRequest()
	insertEntry(t, store, "tenant-a", "1", "standard", base, unitVector(0), "fake-hash", "fake-v1", "cached answer")

	hitRuntime := newTestRuntime(t, store, funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
		return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
	}))
	variant := baseRequest()
	variant.Messages = append([]interfaces.Message(nil), base.Messages...)
	variant.Messages[len(variant.Messages)-1] = interfaces.Message{Role: "user", Content: json.RawMessage(`"hello there friend"`)}
	input, ok, err := semantic.BuildRequestInput("tenant-a", "1", "standard", variant)
	if err != nil || !ok {
		t.Fatalf("variant input ok=%v err=%v", ok, err)
	}
	result := hitRuntime.Lookup(context.Background(), semantic.LookupInput{
		TenantID:       "tenant-a",
		CacheEpoch:     "1",
		RequestedModel: "standard",
		PartitionHash:  input.Partition.Hash(),
		FinalUserText:  input.FinalUserText,
		Threshold:      0.95,
	})
	if !result.Hit || result.Entry == nil || result.Entry.Response.Content != "cached answer" {
		t.Fatalf("identical embedding lookup = %+v", result)
	}
	if result.Reason != "semantic_hit" {
		t.Fatalf("reason = %q", result.Reason)
	}

	missRuntime := newTestRuntime(t, store, funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
		return semantic.Embedding{Values: unitVector(1), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
	}))
	miss := missRuntime.Lookup(context.Background(), semantic.LookupInput{
		TenantID:       "tenant-a",
		CacheEpoch:     "1",
		RequestedModel: "standard",
		PartitionHash:  input.Partition.Hash(),
		FinalUserText:  input.FinalUserText,
		Threshold:      0.95,
	})
	if miss.Hit {
		t.Fatalf("below-floor lookup unexpectedly hit: %+v", miss)
	}
	if miss.Reason != "below_threshold" {
		t.Fatalf("miss reason = %q, want below_threshold", miss.Reason)
	}
}

func TestSemanticPartitionMismatchMisses(t *testing.T) {
	store, _ := openTestStore(t)
	base := baseRequest()
	insertEntry(t, store, "tenant-a", "1", "standard", base, unitVector(0), "fake-hash", "fake-v1", "cached answer")

	tests := []struct {
		name           string
		tenantID       string
		epoch          string
		requestedModel string
		req            *interfaces.Request
		embeddingModel string
		embeddingVer   string
	}{
		{
			name:           "tenant_id",
			tenantID:       "tenant-b",
			epoch:          "1",
			requestedModel: "standard",
			req:            baseRequest(),
			embeddingModel: "fake-hash",
			embeddingVer:   "fake-v1",
		},
		{
			name:           "cache_epoch",
			tenantID:       "tenant-a",
			epoch:          "2",
			requestedModel: "standard",
			req:            baseRequest(),
			embeddingModel: "fake-hash",
			embeddingVer:   "fake-v1",
		},
		{
			name:           "requested_model",
			tenantID:       "tenant-a",
			epoch:          "1",
			requestedModel: "other-model",
			req:            baseRequest(),
			embeddingModel: "fake-hash",
			embeddingVer:   "fake-v1",
		},
		{
			name:           "params_hash",
			tenantID:       "tenant-a",
			epoch:          "1",
			requestedModel: "standard",
			req: func() *interfaces.Request {
				r := baseRequest()
				diff := 0.5
				r.Params.Temperature = &diff
				return r
			}(),
			embeddingModel: "fake-hash",
			embeddingVer:   "fake-v1",
		},
		{
			name:           "system_prompt_hash",
			tenantID:       "tenant-a",
			epoch:          "1",
			requestedModel: "standard",
			req: func() *interfaces.Request {
				r := baseRequest()
				r.Messages = append([]interfaces.Message(nil), r.Messages...)
				r.Messages[0] = interfaces.Message{Role: "system", Content: json.RawMessage(`"be verbose"`)}
				return r
			}(),
			embeddingModel: "fake-hash",
			embeddingVer:   "fake-v1",
		},
		{
			name:           "history_hash",
			tenantID:       "tenant-a",
			epoch:          "1",
			requestedModel: "standard",
			req: func() *interfaces.Request {
				r := baseRequest()
				r.Messages = append([]interfaces.Message(nil), r.Messages...)
				r.Messages[2] = interfaces.Message{Role: "assistant", Content: json.RawMessage(`"different history answer"`)}
				return r
			}(),
			embeddingModel: "fake-hash",
			embeddingVer:   "fake-v1",
		},
		{
			name:           "embedding_model_version",
			tenantID:       "tenant-a",
			epoch:          "1",
			requestedModel: "standard",
			req:            baseRequest(),
			embeddingModel: "fake-hash",
			embeddingVer:   "fake-v2",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runtime := newTestRuntime(t, nonClosingStore{Store: store}, funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
				return semantic.Embedding{
					Values:       unitVector(0),
					ModelName:    tc.embeddingModel,
					ModelVersion: tc.embeddingVer,
				}, nil
			}))
			input, ok, err := semantic.BuildRequestInput(tc.tenantID, tc.epoch, tc.requestedModel, tc.req)
			if err != nil || !ok {
				t.Fatalf("build input ok=%v err=%v", ok, err)
			}
			result := runtime.Lookup(context.Background(), semantic.LookupInput{
				TenantID:       tc.tenantID,
				CacheEpoch:     tc.epoch,
				RequestedModel: tc.requestedModel,
				PartitionHash:  input.Partition.Hash(),
				FinalUserText:  input.FinalUserText,
				Threshold:      0.95,
			})
			if result.Hit {
				t.Fatalf("partition mismatch %s unexpectedly hit: %+v", tc.name, result)
			}
			if result.Reason != "below_threshold" {
				t.Fatalf("partition mismatch %s reason = %q, want below_threshold", tc.name, result.Reason)
			}
		})
	}
}

func TestSemanticEmbedTimeoutDegradesToMiss(t *testing.T) {
	store, _ := openTestStore(t)
	runtime, err := semantic.NewRuntime(semantic.Options{
		Store: store,
		Embedder: funcEmbedder(func(ctx context.Context, _ string) (semantic.Embedding, error) {
			select {
			case <-ctx.Done():
				return semantic.Embedding{}, ctx.Err()
			case <-time.After(time.Second):
				return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
			}
		}),
		Threshold:     0.95,
		EmbedTimeout:  15 * time.Millisecond,
		SearchTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	input, ok, err := semantic.BuildRequestInput("tenant-a", "1", "standard", baseRequest())
	if err != nil || !ok {
		t.Fatal(err)
	}
	start := time.Now()
	result := runtime.Lookup(context.Background(), semantic.LookupInput{
		TenantID:       "tenant-a",
		CacheEpoch:     "1",
		RequestedModel: "standard",
		PartitionHash:  input.Partition.Hash(),
		FinalUserText:  input.FinalUserText,
		Threshold:      0.95,
	})
	if result.Hit {
		t.Fatal("timed out embed unexpectedly hit")
	}
	if result.Reason != "embed_timeout" {
		t.Fatalf("reason = %q, want embed_timeout", result.Reason)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("embed timeout took %s", elapsed)
	}
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
