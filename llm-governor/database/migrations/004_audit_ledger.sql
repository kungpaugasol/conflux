-- Phase 7 audit ledger: per-tenant hash chains, signed checkpoints, external
-- anchoring metadata, retention procedure, and database hardening.

CREATE TABLE IF NOT EXISTS audit_ledger (
    tenant_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    event_id UUID NOT NULL,
    event_schema_version INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, seq),
    CONSTRAINT audit_ledger_tenant_event_unique UNIQUE (tenant_id, event_id)
);
CREATE INDEX IF NOT EXISTS audit_ledger_tenant_ts_idx ON audit_ledger (tenant_id, ts);
CREATE INDEX IF NOT EXISTS audit_ledger_event_id_idx ON audit_ledger (event_id);

CREATE TABLE IF NOT EXISTS audit_checkpoints (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    head_hash TEXT NOT NULL,
    checkpoint_time TIMESTAMPTZ NOT NULL,
    key_id TEXT NOT NULL,
    signature TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'periodic' CHECK (kind IN ('periodic', 'retention'))
);
CREATE INDEX IF NOT EXISTS audit_checkpoints_tenant_seq_idx
    ON audit_checkpoints (tenant_id, seq DESC, checkpoint_time DESC);

CREATE TABLE IF NOT EXISTS audit_anchors (
    anchor_seq BIGINT PRIMARY KEY,
    anchor_time TIMESTAMPTZ NOT NULL,
    root TEXT NOT NULL,
    tenant_count INTEGER NOT NULL,
    key_id TEXT NOT NULL,
    signature TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_anchor_leaves (
    anchor_seq BIGINT NOT NULL REFERENCES audit_anchors(anchor_seq),
    tenant_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    head_hash TEXT NOT NULL,
    leaf_hash TEXT NOT NULL,
    leaf_index INTEGER NOT NULL,
    proof JSONB NOT NULL,
    PRIMARY KEY (anchor_seq, tenant_id)
);
CREATE INDEX IF NOT EXISTS audit_anchor_leaves_tenant_idx
    ON audit_anchor_leaves (tenant_id, anchor_seq DESC);

CREATE TABLE IF NOT EXISTS audit_verification_results (
    tenant_id TEXT PRIMARY KEY,
    verified_at TIMESTAMPTZ NOT NULL,
    passed BOOLEAN NOT NULL,
    first_bad_seq BIGINT,
    reason TEXT NOT NULL DEFAULT ''
);

CREATE OR REPLACE FUNCTION reject_audit_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE'
       AND TG_TABLE_NAME = 'audit_ledger'
       AND COALESCE(current_setting('conflux.retention_purge', true), '') = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'audit tables are append-only: % is rejected on %', TG_OP, TG_TABLE_NAME;
END
$$;

DROP TRIGGER IF EXISTS audit_ledger_no_mutation ON audit_ledger;
CREATE TRIGGER audit_ledger_no_mutation
    BEFORE UPDATE OR DELETE ON audit_ledger
    FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

DROP TRIGGER IF EXISTS audit_checkpoints_no_mutation ON audit_checkpoints;
CREATE TRIGGER audit_checkpoints_no_mutation
    BEFORE UPDATE OR DELETE ON audit_checkpoints
    FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

DROP TRIGGER IF EXISTS audit_anchors_no_mutation ON audit_anchors;
CREATE TRIGGER audit_anchors_no_mutation
    BEFORE UPDATE OR DELETE ON audit_anchors
    FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

DROP TRIGGER IF EXISTS audit_anchor_leaves_no_mutation ON audit_anchor_leaves;
CREATE TRIGGER audit_anchor_leaves_no_mutation
    BEFORE UPDATE OR DELETE ON audit_anchor_leaves
    FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'audit_writer') THEN
        BEGIN
            CREATE ROLE audit_writer NOLOGIN;
        EXCEPTION WHEN duplicate_object THEN
            NULL;
        END;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA public TO audit_writer;
GRANT INSERT, SELECT ON audit_ledger, audit_checkpoints, audit_anchors, audit_anchor_leaves TO audit_writer;
GRANT INSERT, SELECT ON execution_events, usage_records, routing_history, config_snapshots TO audit_writer;
REVOKE UPDATE, DELETE, TRUNCATE ON audit_ledger, audit_checkpoints, audit_anchors, audit_anchor_leaves FROM audit_writer;
REVOKE UPDATE, DELETE, TRUNCATE ON execution_events, usage_records, routing_history, config_snapshots FROM audit_writer;

CREATE OR REPLACE FUNCTION purge_audit_ledger(
    p_tenant TEXT,
    p_actor TEXT DEFAULT 'system'
)
RETURNS BIGINT
LANGUAGE plpgsql
AS $$
DECLARE
    cp RECORD;
    tail RECORD;
    v_seq BIGINT;
    v_prev TEXT;
    v_event_id UUID;
    v_ts TIMESTAMPTZ := now();
    v_payload TEXT;
    v_hash TEXT;
    deleted BIGINT := 0;
BEGIN
    IF p_tenant IS NULL OR btrim(p_tenant) = '' THEN
        RAISE EXCEPTION 'audit retention: tenant is required';
    END IF;

    PERFORM pg_advisory_xact_lock(hashtextextended(p_tenant, 0));

    SELECT seq, head_hash, checkpoint_time, key_id, signature
      INTO cp
      FROM audit_checkpoints
     WHERE tenant_id = p_tenant AND kind = 'retention'
     ORDER BY seq DESC, checkpoint_time DESC, id DESC
     LIMIT 1;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'audit retention refused: no signed retention checkpoint for tenant %', p_tenant;
    END IF;
    IF cp.signature IS NULL OR btrim(cp.signature) = '' OR cp.key_id IS NULL OR btrim(cp.key_id) = '' THEN
        RAISE EXCEPTION 'audit retention refused: retention checkpoint missing signature or key_id';
    END IF;

    PERFORM set_config('conflux.retention_purge', 'on', true);
    DELETE FROM audit_ledger WHERE tenant_id = p_tenant AND seq <= cp.seq;
    GET DIAGNOSTICS deleted = ROW_COUNT;
    PERFORM set_config('conflux.retention_purge', 'off', true);

    SELECT seq, entry_hash
      INTO tail
      FROM audit_ledger
     WHERE tenant_id = p_tenant
     ORDER BY seq DESC
     LIMIT 1;
    IF FOUND THEN
        v_seq := tail.seq + 1;
        v_prev := tail.entry_hash;
    ELSE
        v_seq := cp.seq + 1;
        v_prev := cp.head_hash;
    END IF;

    v_event_id := md5(random()::text || clock_timestamp()::text || clock_timestamp()::text)::uuid;
    v_payload := json_build_object(
        'event_schema_version', 1,
        'event_id', v_event_id::text,
        'tenant_id', p_tenant,
        'timestamp', to_char(v_ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
        'event_type', 'admin.retention',
        'admin', json_build_object(
            'action', 'retention_purge',
            'actor', COALESCE(p_actor, 'system'),
            'scope', 'audit_ledger',
            'rows_dropped', deleted,
            'range_start', cp.seq::text
        )
    )::text;
    v_hash := encode(sha256(convert_to(v_prev || v_payload, 'UTF8')), 'hex');

    INSERT INTO audit_ledger (
        tenant_id, seq, event_id, event_schema_version, event_type, ts,
        prev_hash, entry_hash, payload
    ) VALUES (
        p_tenant, v_seq, v_event_id, 1, 'admin.retention', v_ts,
        v_prev, v_hash, v_payload
    );
    RETURN deleted;
END
$$;
