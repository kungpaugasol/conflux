-- Phase 10 workflow evaluation persistence columns.
-- Evaluations store measured-vs-predicted metadata only; prompt/response
-- content is never stored and money values are integer micro-USD.

ALTER TABLE evaluations ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'analysis';
ALTER TABLE evaluations ADD COLUMN IF NOT EXISTS recommendation_id TEXT NOT NULL DEFAULT '';
ALTER TABLE evaluations ADD COLUMN IF NOT EXISTS regression BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE evaluations ADD COLUMN IF NOT EXISTS evidence_links JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE INDEX IF NOT EXISTS evaluations_tenant_workflow_kind_idx
    ON evaluations (tenant_id, workflow_id, kind);
CREATE INDEX IF NOT EXISTS evaluations_tenant_recommendation_idx
    ON evaluations (tenant_id, recommendation_id);
