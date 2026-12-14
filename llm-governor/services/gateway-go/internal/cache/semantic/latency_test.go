package semantic_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	exactcache "github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/exact"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/intelligence/client"
	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func percentileMicros(samples []time.Duration, pct float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	values := make([]float64, len(samples))
	for i, d := range samples {
		values[i] = float64(d) / float64(time.Microsecond)
	}
	sort.Float64s(values)
	idx := int(float64(len(values)-1) * pct)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(values) {
		idx = len(values) - 1
	}
	return values[idx]
}

func TestPhase6SemanticLatencyReport(t *testing.T) {
	if os.Getenv("WRITE_PHASE6_LATENCY") != "1" {
		t.Skip("set WRITE_PHASE6_LATENCY=1 to run latency report")
	}
	ctx := context.Background()
	store, _ := openTestStore(t)
	backend := "in-process-fake"
	var embedder semantic.Embedder
	if addr := strings.TrimSpace(os.Getenv("SEMANTIC_BENCH_EMBED_ADDR")); addr != "" {
		clientCfg := client.Config{
			Enabled:      true,
			Addr:         addr,
			RouteTimeout: 20 * time.Millisecond,
			EmbedTimeout: 23 * time.Millisecond,
			MaxInflight:  64,
		}
		intelClient, err := client.New(clientCfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = intelClient.Close() })
		embedder = semantic.ClientEmbedder{Client: intelClient, Timeout: 23 * time.Millisecond}
		backend = "grpc-fake@23ms"
	} else {
		embedder = funcEmbedder(func(context.Context, string) (semantic.Embedding, error) {
			return semantic.Embedding{Values: unitVector(0), ModelName: "fake-hash", ModelVersion: "fake-v1"}, nil
		})
	}
	runtime := newTestRuntime(t, store, embedder)

	temp := 0.0
	maxTokens := 16
	req := &interfaces.Request{
		Model:    "standard",
		Messages: []interfaces.Message{{Role: "user", Content: json.RawMessage(`"latency sample query"`)}},
		Params:   interfaces.Params{Temperature: &temp, MaxTokens: &maxTokens},
	}
	input, ok, err := semantic.BuildRequestInput("tenant-a", "1", "standard", req)
	if err != nil || !ok {
		t.Fatalf("input ok=%v err=%v", ok, err)
	}
	embedding, embedLatency, reason := runtime.EmbedText(ctx, input.FinalUserText)
	if reason != "" {
		t.Fatalf("warmup embed failed: %s", reason)
	}
	_ = embedLatency
	entry := exactcache.NewEntry(&interfaces.Response{
		ID:           "chatcmpl-latency",
		Object:       "chat.completion",
		Created:      1700000000,
		Model:        "fast",
		Role:         "assistant",
		Content:      "latency response",
		FinishReason: "stop",
		Usage:        interfaces.Usage{PromptTokens: 10, CompletionTokens: 8, TotalTokens: 18},
	}, "fast", time.Now().UTC())
	blob, err := exactcache.EncodeEntry(entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Insert(ctx, semantic.InsertInput{
		TenantID:              "tenant-a",
		CacheEpoch:            "1",
		PartitionHash:         input.Partition.Hash(),
		Embedding:             embedding.Values,
		EmbeddingModelName:    embedding.ModelName,
		EmbeddingModelVersion: embedding.ModelVersion,
		ServedModel:           "fast",
		ResponseBlob:          blob,
		Usage:                 entry.Usage,
		CreatedAt:             time.Now().UTC(),
		ExpiresAt:             time.Now().UTC().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	lookupInput := semantic.LookupInput{
		TenantID:       "tenant-a",
		CacheEpoch:     "1",
		RequestedModel: "standard",
		PartitionHash:  input.Partition.Hash(),
		FinalUserText:  input.FinalUserText,
		Threshold:      0.95,
	}
	for i := 0; i < 50; i++ {
		res := runtime.Lookup(ctx, lookupInput)
		if !res.Hit {
			t.Fatalf("warmup lookup missed: %+v", res)
		}
	}
	const iterations = 200
	embedSamples := make([]time.Duration, 0, iterations)
	searchSamples := make([]time.Duration, 0, iterations)
	totalSamples := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		res := runtime.Lookup(ctx, lookupInput)
		if !res.Hit {
			t.Fatalf("lookup %d missed: %+v", i, res)
		}
		embedSamples = append(embedSamples, res.EmbedLatency)
		searchSamples = append(searchSamples, res.SearchLatency)
		totalSamples = append(totalSamples, res.TotalLatency)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := runtime.Wait(waitCtx); err != nil {
		t.Fatal(err)
	}

	line := func(name string, samples []time.Duration) string {
		return fmt.Sprintf("%-22s p50_us=%.2f p95_us=%.2f p99_us=%.2f samples=%d",
			name,
			percentileMicros(samples, 0.50),
			percentileMicros(samples, 0.95),
			percentileMicros(samples, 0.99),
			len(samples))
	}
	var b strings.Builder
	b.WriteString("Phase 6 semantic lookup latency report\n")
	b.WriteString("method=runtime.Lookup separate timers; total includes embed + vector search + lookup overhead\n")
	b.WriteString("embed_backend=" + backend + "\n")
	b.WriteString("semantic_embed_timeout=23ms\n")
	b.WriteString(fmt.Sprintf("iterations=%d warmup=50\n", iterations))
	b.WriteString(line("embed_latency", embedSamples) + "\n")
	b.WriteString(line("vector_search_latency", searchSamples) + "\n")
	b.WriteString(line("total_semantic_lookup", totalSamples) + "\n")
	outPath := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "caching", "phase6-semantic-latency.txt")
	if err := os.WriteFile(outPath, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(b.String())
}
