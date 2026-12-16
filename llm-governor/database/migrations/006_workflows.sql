-- Phase 10 workflow intelligence: tenant-scoped workflow state, graph,
-- recommendations, decisions, and evaluations. Prompt/response content is
-- never stored here; only per-tenant HMAC hashes and integer micro-USD costs.

CREATE TABLE IF NOT EXISTS workflows (
    tenant_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'created'
        CHECK (status IN ('created', 'running', 'completed', 'failed', 'cancelled', 'timed_out')),
    truncated BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_event_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, workflow_id)
);
CREATE INDEX IF NOT EXISTS workflows_tenant_workflow_idx ON workflows (tenant_id, workflow_id);

CREATE TABLE IF NOT EXISTS agents (
    tenant_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, workflow_id, agent_id)
);
CREATE INDEX IF NOT EXISTS agents_tenant_workflow_idx ON agents (tenant_id, workflow_id);

CREATE TABLE IF NOT EXISTS tasks (
    tenant_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, workflow_id, task_id)
);
CREATE INDEX IF NOT EXISTS tasks_tenant_workflow_idx ON tasks (tenant_id, workflow_id);

CREATE TABLE IF NOT EXISTS executions (
    tenant_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    agent_id TEXT NOT NULL DEFAULT '',
    task_id TEXT NOT NULL DEFAULT '',
    parent_execution_id TEXT NOT NULL DEFAULT '',
    depends_on JSONB NOT NULL DEFAULT '[]'::jsonb,
    retry_of TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    provider TEXT NOT NULL DEFAULT '',
    input_tokens BIGINT NOT NULL DEFAULT 0 CHECK (input_tokens >= 0),
    output_tokens BIGINT NOT NULL DEFAULT 0 CHECK (output_tokens >= 0),
    cost_micro_usd BIGINT NOT NULL DEFAULT 0 CHECK (cost_micro_usd >= 0),
    latency_ms BIGINT NOT NULL DEFAULT 0 CHECK (latency_ms >= 0),
    queue_wait_ms BIGINT NOT NULL DEFAULT 0 CHECK (queue_wait_ms >= 0),
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'running', 'completed', 'failed', 'skipped', 'conditional', 'retried', 'cancelled', 'timed_out')),
    message_hashes JSONB NOT NULL DEFAULT '[]'::jsonb,
    input_hash TEXT NOT NULL DEFAULT '',
    output_hash TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ,
    ended_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, execution_id),
    CONSTRAINT executions_tenant_execution_unique UNIQUE (tenant_id, execution_id)
);
CREATE INDEX IF NOT EXISTS executions_tenant_workflow_idx ON executions (tenant_id, workflow_id);

CREATE TABLE IF NOT EXISTS workflow_edges (
    tenant_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    from_node TEXT NOT NULL,
    to_node TEXT NOT NULL,
    edge_type TEXT NOT NULL
        CHECK (edge_type IN ('delegation', 'dependency', 'handoff', 'info_transfer', 'retry_of', 'conditional')),
    origin TEXT NOT NULL
        CHECK (origin IN ('declared', 'inferred')),
    transferred_tokens BIGINT NOT NULL DEFAULT 0 CHECK (transferred_tokens >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, workflow_id, from_node, to_node, edge_type, origin)
);
CREATE INDEX IF NOT EXISTS workflow_edges_tenant_workflow_idx ON workflow_edges (tenant_id, workflow_id);

CREATE TABLE IF NOT EXISTS recommendations (
    tenant_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    recommendation_id TEXT NOT NULL,
    original_strategy TEXT NOT NULL DEFAULT '',
    proposed_strategy TEXT NOT NULL DEFAULT '',
    expected_cost_delta_micro_usd BIGINT NOT NULL DEFAULT 0,
    expected_cost_delta_low_micro_usd BIGINT NOT NULL DEFAULT 0,
    expected_cost_delta_high_micro_usd BIGINT NOT NULL DEFAULT 0,
    expected_latency_delta_ms BIGINT NOT NULL DEFAULT 0,
    expected_latency_delta_low_ms BIGINT NOT NULL DEFAULT 0,
    expected_latency_delta_high_ms BIGINT NOT NULL DEFAULT 0,
    quality_risk TEXT NOT NULL DEFAULT 'low'
        CHECK (quality_risk IN ('low', 'medium', 'high')),
    quality_impact_note TEXT NOT NULL DEFAULT '',
    confidence DOUBLE PRECISION NOT NULL DEFAULT 0,
    confidence_kind TEXT NOT NULL DEFAULT 'rule'
        CHECK (confidence_kind IN ('rule', 'calibrated')),
    explanation TEXT NOT NULL DEFAULT '',
    evidence JSONB NOT NULL DEFAULT '[]'::jsonb,
    approval_level TEXT NOT NULL DEFAULT 'ADVISORY_ONLY'
        CHECK (approval_level IN ('ADVISORY_ONLY', 'TENANT_APPROVAL', 'POLICY_AUTOMATED')),
    execution_mode TEXT NOT NULL DEFAULT 'ADVISORY'
        CHECK (execution_mode IN ('ADVISORY', 'GATEWAY_ENFORCED', 'ORCHESTRATOR_DIRECTIVE')),
    analyzer_version TEXT NOT NULL DEFAULT '',
    rule_set_version TEXT NOT NULL DEFAULT '',
    input_graph_hash TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, workflow_id, recommendation_id)
);
CREATE INDEX IF NOT EXISTS recommendations_tenant_workflow_idx ON recommendations (tenant_id, workflow_id);

CREATE TABLE IF NOT EXISTS recommendation_decisions (
    tenant_id TEXT NOT NULL,
    decision_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    recommendation_id TEXT NOT NULL,
    decision TEXT NOT NULL CHECK (decision IN ('approved', 'rejected', 'deferred')),
    actor TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, decision_id)
);
CREATE INDEX IF NOT EXISTS recommendation_decisions_tenant_workflow_idx ON recommendation_decisions (tenant_id, workflow_id);

CREATE TABLE IF NOT EXISTS evaluations (
    tenant_id TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    input_graph_hash TEXT NOT NULL DEFAULT '',
    analyzer_version TEXT NOT NULL DEFAULT '',
    rule_set_version TEXT NOT NULL DEFAULT '',
    findings JSONB NOT NULL DEFAULT '[]'::jsonb,
    result JSONB NOT NULL DEFAULT '{}'::jsonb,
    total_cost_micro_usd BIGINT NOT NULL DEFAULT 0,
    total_latency_ms BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, evaluation_id)
);
CREATE INDEX IF NOT EXISTS evaluations_tenant_workflow_idx ON evaluations (tenant_id, workflow_id);
