package semantic_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

const defaultTestDSN = "postgres://conflux:conflux@127.0.0.1:5432/conflux?sslmode=disable"

type funcEmbedder func(ctx context.Context, text string) (semantic.Embedding, error)

func (f funcEmbedder) Embed(ctx context.Context, text string) (semantic.Embedding, error) {
	return f(ctx, text)
}

func testDSN() string {
	if value := os.Getenv("SEMANTIC_TEST_POSTGRES_DSN"); value != "" {
		return value
	}
	return defaultTestDSN
}

func migrationsDir(t testing.TB) string {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "..", "..", "database", "migrations")
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	return abs
}

func openTestPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, testDSN())
	if err != nil {
		t.Fatalf("parse test postgres: %v", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		t.Skipf("postgres unavailable at %s: %v", testDSN(), err)
	}
	if err := semantic.ApplyMigrations(ctx, pool, migrationsDir(t)); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	truncateEntries(t, pool)
	return pool
}

func truncateEntries(t testing.TB, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `TRUNCATE semantic_cache_entries RESTART IDENTITY`); err != nil {
		t.Fatal(err)
	}
}

func openTestStore(t testing.TB) (*semantic.PostgresStore, *pgxpool.Pool) {
	t.Helper()
	pool := openTestPool(t)
	store, err := semantic.NewPostgresStore(semantic.PostgresOptions{
		DSN:       testDSN(),
		PoolSize:  4,
		OpTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store, pool
}

func unitVector(axis int) []float32 {
	v := make([]float32, semantic.EmbeddingDim)
	if axis >= 0 && axis < len(v) {
		v[axis] = 1
	}
	return v
}

func baseRequest() *interfaces.Request {
	temp := 0.0
	maxTokens := 16
	return &interfaces.Request{
		Model: "standard",
		Messages: []interfaces.Message{
			{Role: "system", Content: json.RawMessage(`"be concise"`)},
			{Role: "user", Content: json.RawMessage(`"previous question"`)},
			{Role: "assistant", Content: json.RawMessage(`"previous answer"`)},
			{Role: "user", Content: json.RawMessage(`"hello world"`)},
		},
		Params: interfaces.Params{Temperature: &temp, MaxTokens: &maxTokens},
	}
}

func insertEntry(t testing.TB, store semantic.Store, tenantID, epoch, requestedModel string, req *interfaces.Request, vec []float32, modelName, modelVersion, content string) {
	t.Helper()
	insertEntryWithServed(t, store, tenantID, epoch, requestedModel, req, vec, modelName, modelVersion, "fast", content)
}

func insertEntryWithServed(t testing.TB, store semantic.Store, tenantID, epoch, requestedModel string, req *interfaces.Request, vec []float32, modelName, modelVersion, servedModel, content string) {
	t.Helper()
	input, ok, err := semantic.BuildRequestInput(tenantID, epoch, requestedModel, req)
	if err != nil || !ok {
		t.Fatalf("build request input ok=%v err=%v", ok, err)
	}
	entry := exactcache.NewEntry(&interfaces.Response{
		ID:           "chatcmpl-semantic",
		Object:       "chat.completion",
		Created:      1700000000,
		Model:        servedModel,
		Role:         "assistant",
		Content:      content,
		FinishReason: "stop",
		Usage:        interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, servedModel, time.Now().UTC())
	blob, err := exactcache.EncodeEntry(entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Insert(context.Background(), semantic.InsertInput{
		TenantID:              tenantID,
		CacheEpoch:            epoch,
		PartitionHash:         input.Partition.Hash(),
		Embedding:             vec,
		EmbeddingModelName:    modelName,
		EmbeddingModelVersion: modelVersion,
		ServedModel:           servedModel,
		ResponseBlob:          blob,
		Usage:                 entry.Usage,
		CreatedAt:             time.Now().UTC(),
		ExpiresAt:             time.Now().UTC().Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
}

type nonClosingStore struct{ semantic.Store }

func (nonClosingStore) Close() {}

func newTestRuntime(t testing.TB, store semantic.Store, embedder semantic.Embedder) *semantic.Runtime {
	t.Helper()
	runtime, err := semantic.NewRuntime(semantic.Options{
		Store:         store,
		Embedder:      embedder,
		Threshold:     0.95,
		EmbedTimeout:  50 * time.Millisecond,
		SearchTimeout: 500 * time.Millisecond,
		DefaultTTL:    time.Minute,
		Workers:       1,
		QueueCapacity: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	return runtime
}
