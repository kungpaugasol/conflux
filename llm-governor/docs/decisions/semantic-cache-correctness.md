# Semantic cache correctness (Phase 6)

## Partition rules
- A semantic entry is only comparable within the same hard partition:
  `tenant_id`, effective `cache_epoch`, `requested_model`, normalized request
  params hash, system-prompt hash, conversation history hash, and embedding
  model version. Final user text is never part of the stored partition or row.
- The effective epoch is the per-tenant Redis cache epoch plus optional
  model-scoped and policy-version-scoped epoch suffixes. Bumping any scope
  changes the partition/filter immediately for exact and semantic lookups.
- Both the SQL `tenant_id` predicate and Postgres row-level security enforce
  tenant isolation (`app.tenant_id`); a cache hit re-checks authorization for
  the stored served model before use.
- Final user text is sent to the embedder only. Redis values, Postgres rows,
  logs, and policy events contain response data/hashes only, never prompt text.
- Rows are filtered by `expires_at > now()`; background GC deletes expired and
  stale-epoch rows in bounded tenant-scoped batches.

## Threshold rationale
- Default cosine threshold is `0.95` (per-tenant override available).
- From `benchmarks/caching/phase6-semantic-recall.txt` (synthetic pairs and
  replay fixture): at `0.95`, recall@1 is `1.0000` and false_hit_rate is
  `0.0000`; at `0.90` false_hit_rate is `0.0500`; `0.98` adds no recall.
- That evaluation reports data only and chooses no default; `0.95` is the
  operational default in `SEMANTIC_THRESHOLD`. Phase 6 benchmark
  `benchmarks/baseline/phase6.txt` records actual paraphrase hit rate at that
  threshold rather than claiming a target.

## Known limits
- Recall numbers use a deterministic lexical bag-of-words embedder; production
  embedding drift/version changes invalidate by `embedding_model_version` and
  require re-embedding.
- Semantic matching is approximate and threshold-dependent: paraphrases whose
  cosine falls below `0.95` miss (see phase6.txt measured hit rate).
- Cache is an optimization only: Redis/Postgres/epoch failures degrade to a
  miss, never to a request error; authn, authz, rate limits, and budgets are
  never bypassed by cache hits.
- GC is best-effort and bounded per tick; stale rows may remain briefly after an
  epoch bump but are never served because every lookup filters on the epoch.
