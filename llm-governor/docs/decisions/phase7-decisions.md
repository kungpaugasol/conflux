# Phase 7 Observability and Audit Decisions

1. **Failure mode default:** `AUDIT_FAILURE_MODE=degrade`; regulated deployments set `fail_closed`, which rejects requests with 503 `audit_unavailable` before any provider call. Audit failure after the first streamed byte completes the response and records an `audit.gap` marker plus `audit_gap_total`.
2. **Tamper-evident ledger:** per-tenant hash chains, Ed25519 checkpoints, and external Merkle anchors are defined in `audit-ledger.md`; WAL CRC32 detects torn writes only. Wording is tamper-evident, never immutable or tamper-proof.
3. **WAL storage:** local segmented WAL with length-prefixed CRC32 records and group-commit fsync (default 50ms); WAL is bounded by `EVENT_WAL_MAX_BYTES`.
4. **Per-tenant chain:** events are chained per tenant with `pg_advisory_xact_lock`; no sharding is implemented (see `audit-ledger.md` for the trigger rule).
5. **Metrics boundary:** Prometheus/OTLP carries counters, histograms, and bounded labels only; tenant accounting lives in Postgres (`tenant_spend_daily`). No prompt/response content or keys in metrics.
6. **Decision replay:** routing decisions store typed `routing_inputs`, candidate estimates, breaker states, feature snapshot, advisor recommendation, version fields, and SHA-256 hashes of policy/pricing configs.
7. **Quality signal:** `quality_score`, `quality_source`, and `quality_eval_version` are nullable training-bridge columns; scoring is Phase 8 sampled budget work (see `quality-signal.md`).
8. **Retention:** defaults are 90 days for execution events and 365 days for audit records; event partitions drop only when fully expired; ledger rows purge only via `purge_audit_ledger` after a signed retention checkpoint and emit `admin.retention` inside the chain.
