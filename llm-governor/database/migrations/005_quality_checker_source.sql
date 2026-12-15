-- Phase 8: checker-scored quality labels for routing training.
ALTER TABLE execution_events
    DROP CONSTRAINT IF EXISTS execution_events_quality_source_check;
ALTER TABLE execution_events
    ADD CONSTRAINT execution_events_quality_source_check
    CHECK (quality_source IS NULL OR quality_source IN ('checker', 'judge', 'human'));

ALTER TABLE routing_history
    DROP CONSTRAINT IF EXISTS routing_history_quality_source_check;
ALTER TABLE routing_history
    ADD CONSTRAINT routing_history_quality_source_check
    CHECK (quality_source IS NULL OR quality_source IN ('checker', 'judge', 'human'));
