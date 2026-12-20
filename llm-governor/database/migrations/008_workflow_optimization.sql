-- Phase 10 workflow optimization lifecycle persistence.
-- Stores recommendation state, decision/audit metadata, and published
-- orchestrator directives. Prompt/response content is never stored.

ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS type TEXT NOT NULL DEFAULT 'advisory';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS target_agent_id TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS target_task_type TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS target_model TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS directive TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS affected_executions BIGINT NOT NULL DEFAULT 0;
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS proposed_graph JSONB;
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'pending';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS decision TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS actor TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS decision_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS refusal_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS policy_version TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS policy_snapshot_sha256 TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS previous_policy_version TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS previous_policy_snapshot_sha256 TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS holdout BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS directive_id TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS approved_by TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS decided_at TIMESTAMPTZ;
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS applied_at TIMESTAMPTZ;
ALTER TABLE recommendations ADD COLUMN IF NOT EXISTS rolled_back_at TIMESTAMPTZ;

ALTER TABLE recommendation_decisions DROP CONSTRAINT IF EXISTS recommendation_decisions_decision_check;
ALTER TABLE recommendation_decisions ADD CONSTRAINT recommendation_decisions_decision_check
    CHECK (decision IN ('approved', 'rejected', 'deferred', 'applied', 'rolled_back'));
ALTER TABLE recommendation_decisions ADD COLUMN IF NOT EXISTS actor_key_id TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendation_decisions ADD COLUMN IF NOT EXISTS via TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendation_decisions ADD COLUMN IF NOT EXISTS analyzer_version TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendation_decisions ADD COLUMN IF NOT EXISTS rule_set_version TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendation_decisions ADD COLUMN IF NOT EXISTS input_graph_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendation_decisions ADD COLUMN IF NOT EXISTS policy_version TEXT NOT NULL DEFAULT '';
ALTER TABLE recommendation_decisions ADD COLUMN IF NOT EXISTS policy_snapshot_sha256 TEXT NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS workflow_directives (
    tenant_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    directive_id TEXT NOT NULL,
    recommendation_id TEXT NOT NULL,
    type TEXT NOT NULL,
    summary TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    policy_version TEXT NOT NULL DEFAULT '',
    policy_snapshot_sha256 TEXT NOT NULL DEFAULT '',
    evidence JSONB NOT NULL DEFAULT '[]'::jsonb,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    rolled_back_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, workflow_id, directive_id)
);
CREATE INDEX IF NOT EXISTS workflow_directives_tenant_workflow_idx
    ON workflow_directives (tenant_id, workflow_id);
