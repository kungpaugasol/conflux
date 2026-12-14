package semantic_test

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
)

type paraphraseDataset struct {
	Version string `json:"version"`
	Pairs   []struct {
		ID         string `json:"id"`
		Base       string `json:"base"`
		Paraphrase string `json:"paraphrase"`
	} `json:"pairs"`
	Negatives []struct {
		ID   string `json:"id"`
		Text string `json:"text"`
		Kind string `json:"kind"`
	} `json:"negatives"`
}

type replayFixture struct {
	Requests []struct {
		Name                      string   `json:"name"`
		TenantID                  string   `json:"tenant_id"`
		Model                     string   `json:"model"`
		MessageCount              int      `json:"message_count"`
		EstimatedPromptTokens     int      `json:"estimated_prompt_tokens"`
		EstimatedCompletionTokens int      `json:"estimated_completion_tokens"`
		Tags                      []string `json:"tags"`
	} `json:"requests"`
}

func loadParaphraseDataset(t testing.TB) paraphraseDataset {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "caching", "testdata", "paraphrase_pairs.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc paraphraseDataset
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Pairs) < 100 {
		t.Fatalf("paraphrase dataset has %d pairs, want >=100", len(doc.Pairs))
	}
	return doc
}

func loadReplayFixture(t testing.TB) replayFixture {
	t.Helper()
	path := filepath.Join("..", "..", "routing", "testdata", "replay_requests.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc replayFixture
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Requests) == 0 {
		t.Fatal("replay fixture has no requests")
	}
	return doc
}

func evalEmbed(text string) []float32 {
	values := make([]float64, semantic.EmbeddingDim)
	for _, token := range evalTokens(text) {
		h := fnv.New64a()
		_, _ = h.Write([]byte(token))
		sum := h.Sum64()
		idx := int(sum % uint64(semantic.EmbeddingDim))
		sign := 1.0
		if sum&(1<<63) != 0 {
			sign = -1.0
		}
		values[idx] += sign
	}
	var norm float64
	for _, value := range values {
		norm += value * value
	}
	out := make([]float32, len(values))
	if norm == 0 {
		return out
	}
	norm = math.Sqrt(norm)
	for i, value := range values {
		out[i] = float32(value / norm)
	}
	return out
}

func evalTokens(text string) []string {
	fields := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9')
	})
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		if field != "" {
			out = append(out, field)
		}
	}
	return out
}

func evalVectorLiteral(values []float32) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, value := range values {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(fmt.Sprintf("%g", value))
	}
	b.WriteByte(']')
	return b.String()
}

func TestParaphraseDatasetValid(t *testing.T) {
	doc := loadParaphraseDataset(t)
	if len(doc.Pairs) < 100 {
		t.Fatalf("pairs=%d", len(doc.Pairs))
	}
	seen := make(map[string]bool)
	for _, pair := range doc.Pairs {
		if pair.ID == "" || strings.TrimSpace(pair.Base) == "" || strings.TrimSpace(pair.Paraphrase) == "" {
			t.Fatalf("invalid pair: %+v", pair)
		}
		if pair.Base == pair.Paraphrase {
			t.Fatalf("pair %s is not a paraphrase", pair.ID)
		}
		if seen[pair.ID] {
			t.Fatalf("duplicate pair id %s", pair.ID)
		}
		seen[pair.ID] = true
	}
}

func TestPhase6SemanticRecallEval(t *testing.T) {
	if os.Getenv("WRITE_PHASE6_RECALL") != "1" {
		t.Skip("set WRITE_PHASE6_RECALL=1 to run recall evaluation")
	}
	ctx := context.Background()
	dataset := loadParaphraseDataset(t)
	replay := loadReplayFixture(t)
	pool := openTestPool(t)
	truncateEntries(t, pool)

	const (
		evalTenant  = "eval-tenant"
		evalEpoch   = "1"
		evalModel   = "eval-bow"
		evalVersion = "eval-v1"
	)

	insertEval := func(partition string, embedding []float32, blob []byte) int64 {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, evalTenant); err != nil {
			t.Fatal(err)
		}
		var id int64
		if err := tx.QueryRow(ctx, `
INSERT INTO semantic_cache_entries (
    tenant_id, cache_epoch, partition_hash, embedding,
    embedding_model_name, embedding_model_version, served_model,
    response_blob, usage, created_at, expires_at
) VALUES (
    $1, $2, $3, $4::vector,
    $5, $6, 'fast',
    $7, '{}'::jsonb, now(), now() + interval '1 hour'
) RETURNING id`,
			evalTenant, evalEpoch, partition, evalVectorLiteral(embedding),
			evalModel, evalVersion, blob,
		).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		return id
	}

	type queryCase struct {
		text      string
		partition string
	}
	pairExpected := make(map[string]int64, len(dataset.Pairs))
	var pairQueries []queryCase
	for _, pair := range dataset.Pairs {
		id := insertEval("pairs", evalEmbed(pair.Base), []byte("pair:"+pair.ID))
		pairExpected[pair.ID] = id
		pairQueries = append(pairQueries, queryCase{text: pair.Paraphrase, partition: "pairs"})
	}
	expectedPairIDs := make([]int64, len(dataset.Pairs))
	for i, pair := range dataset.Pairs {
		expectedPairIDs[i] = pairExpected[pair.ID]
	}
	replayQueries := make([]queryCase, 0, len(replay.Requests))
	expectedReplayIDs := make([]int64, 0, len(replay.Requests))
	for _, req := range replay.Requests {
		baseText := fmt.Sprintf("%s %s %s messages %d tokens %d %d tags %s",
			req.Name, req.TenantID, req.Model, req.MessageCount,
			req.EstimatedPromptTokens, req.EstimatedCompletionTokens, strings.Join(req.Tags, " "))
		partition := "replay-" + req.TenantID + "-" + req.Model
		id := insertEval(partition, evalEmbed(baseText), []byte("replay:"+req.Name))
		queryText := fmt.Sprintf("%s %s %s messages %d tokens %d %d tags %s",
			req.Name, req.TenantID, req.Model, req.MessageCount,
			req.EstimatedPromptTokens, req.EstimatedCompletionTokens, strings.Join(req.Tags, " "))
		replayQueries = append(replayQueries, queryCase{text: queryText, partition: partition})
		expectedReplayIDs = append(expectedReplayIDs, id)
	}
	negativeQueries := make([]string, 0, len(dataset.Negatives))
	for _, neg := range dataset.Negatives {
		negativeQueries = append(negativeQueries, neg.Text)
	}

	nearest := func(queryText, partition string, limit int, hnsw bool, ef int) (int64, float64) {
		t.Helper()
		embedding := evalEmbed(queryText)
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, evalTenant); err != nil {
			t.Fatal(err)
		}
		if hnsw {
			if _, err := tx.Exec(ctx, `SELECT set_config('hnsw.iterative_scan', 'relaxed_order', true)`); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, fmt.Sprintf(`SET LOCAL hnsw.ef_search = %d`, ef)); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
				t.Fatal(err)
			}
		} else {
			if _, err := tx.Exec(ctx, `SET LOCAL enable_indexscan = off`); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `SET LOCAL enable_bitmapscan = off`); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = on`); err != nil {
				t.Fatal(err)
			}
		}
		var id int64
		var similarity float64
		err = tx.QueryRow(ctx, `
SELECT id, 1 - (embedding <=> $1::vector) AS similarity
FROM semantic_cache_entries
WHERE tenant_id = $2
  AND cache_epoch = $3
  AND partition_hash = $4
  AND embedding_model_version = $5
  AND expires_at > now()
ORDER BY embedding <=> $1::vector
LIMIT 1`, evalVectorLiteral(embedding), evalTenant, evalEpoch, partition, evalVersion).Scan(&id, &similarity)
		if err != nil {
			t.Fatalf("nearest query failed: %v", err)
		}
		return id, similarity
	}

	efValues := []int{20, 40, 100}
	thresholds := []float64{0.90, 0.95, 0.98}
	exactPair := make([]int64, len(pairQueries))
	exactReplay := make([]int64, len(replayQueries))
	for i, q := range pairQueries {
		exactPair[i], _ = nearest(q.text, q.partition, 1, false, 0)
	}
	for i, q := range replayQueries {
		exactReplay[i], _ = nearest(q.text, q.partition, 1, false, 0)
	}

	type row struct {
		dataset        string
		ef             int
		threshold      float64
		recall         float64
		falseHitRate   float64
		exactMatchRate float64
		queries        int
	}
	var rows []row
	for _, ef := range efValues {
		pairRecallHits := 0
		pairExpectedHits := 0
		for i, q := range pairQueries {
			id, _ := nearest(q.text, q.partition, 1, true, ef)
			if id == exactPair[i] {
				pairRecallHits++
			}
			if id == expectedPairIDs[i] {
				pairExpectedHits++
			}
		}
		replayRecallHits := 0
		replayExpectedHits := 0
		for i, q := range replayQueries {
			id, _ := nearest(q.text, q.partition, 1, true, ef)
			if id == exactReplay[i] {
				replayRecallHits++
			}
			if id == expectedReplayIDs[i] {
				replayExpectedHits++
			}
		}
		for _, threshold := range thresholds {
			falseHits := 0
			for _, neg := range negativeQueries {
				_, sim := nearest(neg, "pairs", 1, true, ef)
				if sim >= threshold {
					falseHits++
				}
			}
			falseRate := float64(falseHits) / float64(len(negativeQueries))
			rows = append(rows, row{
				dataset:        "synthetic_pairs",
				ef:             ef,
				threshold:      threshold,
				recall:         float64(pairRecallHits) / float64(len(pairQueries)),
				falseHitRate:   falseRate,
				exactMatchRate: float64(pairExpectedHits) / float64(len(pairQueries)),
				queries:        len(pairQueries),
			})
			rows = append(rows, row{
				dataset:        "replay_fixture",
				ef:             ef,
				threshold:      threshold,
				recall:         float64(replayRecallHits) / float64(len(replayQueries)),
				falseHitRate:   falseRate,
				exactMatchRate: float64(replayExpectedHits) / float64(len(replayQueries)),
				queries:        len(replayQueries),
			})
		}
	}

	var b strings.Builder
	b.WriteString("Phase 6 semantic recall evaluation\n")
	b.WriteString("embedding=eval-bow:dim384 (deterministic bag-of-words used only for this eval)\n")
	b.WriteString("replay_fixture=internal/routing/testdata/replay_requests.json\n")
	b.WriteString("paraphrase_pairs=benchmarks/caching/testdata/paraphrase_pairs.json\n")
	b.WriteString(fmt.Sprintf("pairs=%d negatives=%d replay_requests=%d\n", len(dataset.Pairs), len(dataset.Negatives), len(replay.Requests)))
	b.WriteString("exact_scan=enable_indexscan off, enable_bitmapscan off, enable_seqscan on\n")
	b.WriteString("hnsw=enable_seqscan off, hnsw.iterative_scan=relaxed_order\n\n")
	b.WriteString("dataset          ef    threshold  recall@1  exact_match@1  false_hit_rate  queries\n")
	for _, r := range rows {
		b.WriteString(fmt.Sprintf("%-16s %-5d %-10.2f %-9.4f %-14.4f %-15.4f %d\n",
			r.dataset, r.ef, r.threshold, r.recall, r.exactMatchRate, r.falseHitRate, r.queries))
	}
	b.WriteString("\nno default chosen from this evaluation; report only\n")

	outPath := filepath.Join("..", "..", "..", "..", "..", "benchmarks", "caching", "phase6-semantic-recall.txt")
	if err := os.WriteFile(outPath, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Log(b.String())
}
