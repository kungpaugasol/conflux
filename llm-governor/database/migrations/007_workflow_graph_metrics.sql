-- Phase 10 graph validation and cache-hit attribution columns.
-- Prompt/response content is never stored; costs are integer micro-USD.

ALTER TABLE workflows ADD COLUMN IF NOT EXISTS graph_invalid BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE workflows ADD COLUMN IF NOT EXISTS graph_error TEXT NOT NULL DEFAULT '';

ALTER TABLE executions ADD COLUMN IF NOT EXISTS saved_cost_micro_usd BIGINT NOT NULL DEFAULT 0
    CHECK (saved_cost_micro_usd >= 0);
ALTER TABLE executions ADD COLUMN IF NOT EXISTS cache_hit BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX IF NOT EXISTS usage_records_workflow_id_idx
    ON usage_records ((raw->>'workflow_id'))
    WHERE raw ? 'workflow_id';
