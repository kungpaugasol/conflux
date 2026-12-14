CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS semantic_cache_entries (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    cache_epoch TEXT NOT NULL,
    partition_hash TEXT NOT NULL,
    embedding vector(384) NOT NULL,
    embedding_model_name TEXT NOT NULL,
    embedding_model_version TEXT NOT NULL,
    served_model TEXT NOT NULL,
    response_blob BYTEA NOT NULL,
    usage JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    hit_count BIGINT NOT NULL DEFAULT 0
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'semantic_cache_entries_embedding_dim_check'
          AND conrelid = 'semantic_cache_entries'::regclass
    ) THEN
        ALTER TABLE semantic_cache_entries
            ADD CONSTRAINT semantic_cache_entries_embedding_dim_check
            CHECK (vector_dims(embedding) = 384);
    END IF;
END
$$;

CREATE INDEX IF NOT EXISTS semantic_cache_entries_partition_idx
    ON semantic_cache_entries (tenant_id, cache_epoch, partition_hash, embedding_model_version);

CREATE INDEX IF NOT EXISTS semantic_cache_entries_embedding_hnsw_idx
    ON semantic_cache_entries USING hnsw (embedding vector_cosine_ops);

ALTER TABLE semantic_cache_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE semantic_cache_entries FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS semantic_cache_entries_tenant_isolation ON semantic_cache_entries;
CREATE POLICY semantic_cache_entries_tenant_isolation
    ON semantic_cache_entries
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
