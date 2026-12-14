# Event and Audit Retention

Defaults (configurable via environment):

- `EXECUTION_EVENT_RETENTION_DAYS=90`: telemetry/execution event partitions.
- `AUDIT_RETENTION_DAYS=365`: partitions containing audit-class events are
  retained until this longer window.

The partition manager runs in the gateway, creates the current and next month
`execution_events` partitions ahead of time, and calls
`drop_expired_event_partitions()`. A partition is dropped only when it is fully
expired; partially overlapping partitions are kept. Dropping emits an
audit-class `admin.retention` event containing actor, scope, dropped month
range, and rows dropped. Per-tenant spend accounting is `tenant_spend_daily`.

Audit ledger rows are never deleted by the partition manager. `purge_audit_ledger`
is the only ledger delete path: it requires a signed retention checkpoint
(created with `AUDIT_RETENTION_DAYS` and written to the anchor sink), deletes only
the per-tenant prefix up to that checkpoint, and appends an audit-class
`admin.retention` event inside the chain. `auditverify` starts from the latest
retention checkpoint.
