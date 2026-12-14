CREATE TABLE IF NOT EXISTS config_snapshots (
    sha256 TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    body TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS execution_events (
    event_id UUID NOT NULL,
    event_schema_version INTEGER NOT NULL,
    request_id TEXT,
    tenant_id TEXT NOT NULL DEFAULT '',
    key_id TEXT NOT NULL DEFAULT '',
    ts TIMESTAMPTZ NOT NULL,
    event_type TEXT NOT NULL,
    event_class TEXT NOT NULL,
    requested_model TEXT NOT NULL DEFAULT '',
    selected_provider TEXT NOT NULL DEFAULT '',
    selected_model TEXT NOT NULL DEFAULT '',
    features JSONB,
    quality_score DOUBLE PRECISION,
    quality_source TEXT CHECK (quality_source IS NULL OR quality_source IN ('judge', 'human')),
    quality_eval_version TEXT,
    payload JSONB NOT NULL,
    PRIMARY KEY (event_id, ts)
) PARTITION BY RANGE (ts);

CREATE INDEX IF NOT EXISTS execution_events_tenant_ts_idx
    ON execution_events (tenant_id, ts);
CREATE INDEX IF NOT EXISTS execution_events_request_id_idx
    ON execution_events (request_id);
CREATE INDEX IF NOT EXISTS execution_events_event_type_idx
    ON execution_events (event_type, ts);

CREATE OR REPLACE FUNCTION create_execution_event_partition(p_month DATE)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    month_start DATE := date_trunc('month', p_month)::date;
    month_end DATE := (date_trunc('month', p_month) + interval '1 month')::date;
    part_name TEXT := 'execution_events_' || to_char(month_start, 'YYYY_MM');
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF execution_events FOR VALUES FROM (%L) TO (%L)',
        part_name, month_start, month_end
    );
END
$$;

DO $$
BEGIN
    PERFORM create_execution_event_partition(date_trunc('month', now())::date);
    PERFORM create_execution_event_partition((date_trunc('month', now()) + interval '1 month')::date);
END
$$;

CREATE TABLE IF NOT EXISTS usage_records (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID,
    request_id TEXT,
    tenant_id TEXT NOT NULL DEFAULT '',
    key_id TEXT NOT NULL DEFAULT '',
    ts TIMESTAMPTZ NOT NULL DEFAULT now(),
    requested_model TEXT NOT NULL DEFAULT '',
    selected_provider TEXT NOT NULL DEFAULT '',
    selected_model TEXT NOT NULL DEFAULT '',
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    estimated_cost_micros BIGINT NOT NULL DEFAULT 0,
    actual_cost_micros BIGINT NOT NULL DEFAULT 0,
    reserved_cost_micros BIGINT NOT NULL DEFAULT 0,
    settled_cost_micros BIGINT NOT NULL DEFAULT 0,
    saved_cost_micros BIGINT NOT NULL DEFAULT 0,
    policy_version TEXT NOT NULL DEFAULT '',
    pricing_version TEXT NOT NULL DEFAULT '',
    cache_outcome TEXT NOT NULL DEFAULT '',
    provider_status INTEGER NOT NULL DEFAULT 0,
    error_kind TEXT NOT NULL DEFAULT '',
    retries INTEGER NOT NULL DEFAULT 0,
    latency_total_micros BIGINT NOT NULL DEFAULT 0,
    latency_time_to_first_token_micros BIGINT NOT NULL DEFAULT 0,
    latency_provider_micros BIGINT NOT NULL DEFAULT 0,
    raw JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS usage_records_tenant_ts_idx ON usage_records (tenant_id, ts);
CREATE INDEX IF NOT EXISTS usage_records_request_id_idx ON usage_records (request_id);
CREATE UNIQUE INDEX IF NOT EXISTS usage_records_event_id_uidx ON usage_records (event_id) WHERE event_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS routing_history (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID,
    request_id TEXT,
    tenant_id TEXT NOT NULL DEFAULT '',
    ts TIMESTAMPTZ NOT NULL DEFAULT now(),
    requested_model TEXT NOT NULL DEFAULT '',
    selected_provider TEXT NOT NULL DEFAULT '',
    selected_model TEXT NOT NULL DEFAULT '',
    strategy TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    fallback_chain JSONB NOT NULL DEFAULT '[]'::jsonb,
    advisor_used BOOLEAN NOT NULL DEFAULT false,
    advisor_model_version TEXT NOT NULL DEFAULT '',
    confidence DOUBLE PRECISION NOT NULL DEFAULT 0,
    ml_eligible BOOLEAN NOT NULL DEFAULT false,
    policy_version TEXT NOT NULL DEFAULT '',
    pricing_version TEXT NOT NULL DEFAULT '',
    feature_schema_version INTEGER NOT NULL DEFAULT 0,
    router_config_version TEXT NOT NULL DEFAULT '',
    policy_config_sha256 TEXT NOT NULL DEFAULT '',
    pricing_config_sha256 TEXT NOT NULL DEFAULT '',
    routing_inputs JSONB NOT NULL DEFAULT '{}'::jsonb,
    features JSONB NOT NULL DEFAULT '{}'::jsonb,
    quality_score DOUBLE PRECISION,
    quality_source TEXT CHECK (quality_source IS NULL OR quality_source IN ('judge', 'human')),
    quality_eval_version TEXT
);
CREATE INDEX IF NOT EXISTS routing_history_tenant_ts_idx ON routing_history (tenant_id, ts);
CREATE INDEX IF NOT EXISTS routing_history_request_id_idx ON routing_history (request_id);
CREATE UNIQUE INDEX IF NOT EXISTS routing_history_event_id_uidx ON routing_history (event_id) WHERE event_id IS NOT NULL;

CREATE OR REPLACE VIEW routing_training_view AS
SELECT
    r.event_id,
    r.request_id,
    r.tenant_id,
    r.ts,
    r.features,
    r.selected_provider,
    r.selected_model AS chosen_model,
    r.strategy,
    r.reason,
    r.advisor_used,
    r.confidence,
    r.policy_version,
    r.pricing_version,
    r.feature_schema_version,
    COALESCE(u.prompt_tokens, 0) AS prompt_tokens,
    COALESCE(u.completion_tokens, 0) AS completion_tokens,
    COALESCE(u.actual_cost_micros, 0) AS actual_cost_micros,
    u.provider_status,
    u.error_kind,
    u.retries,
    COALESCE(u.latency_total_micros, 0) AS latency_total_micros,
    COALESCE(u.latency_time_to_first_token_micros, 0) AS latency_time_to_first_token_micros,
    COALESCE(u.latency_provider_micros, 0) AS latency_provider_micros,
    r.quality_score,
    r.quality_source,
    r.quality_eval_version
FROM routing_history r
LEFT JOIN LATERAL (
    SELECT * FROM usage_records u2
    WHERE u2.request_id = r.request_id
    ORDER BY u2.ts DESC
    LIMIT 1
) u ON true;

CREATE OR REPLACE VIEW tenant_spend_daily AS
SELECT
    tenant_id,
    date_trunc('day', ts)::date AS day,
    count(*)::bigint AS requests,
    COALESCE(sum(prompt_tokens), 0)::bigint AS prompt_tokens,
    COALESCE(sum(completion_tokens), 0)::bigint AS completion_tokens,
    COALESCE(sum(actual_cost_micros), 0)::bigint AS actual_cost_micros,
    COALESCE(sum(saved_cost_micros), 0)::bigint AS saved_cost_micros
FROM usage_records
GROUP BY tenant_id, date_trunc('day', ts)::date;
