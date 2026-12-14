# Metrics and audit boundaries (Phase 7)

- Prometheus = low-cardinality runtime health: latency histograms, request/outcome counters, cache hit/miss/skip, breaker state, budget reserved/settled and cache saved micro-USD totals, intelligence latency/fallbacks, event queue/WAL/shipper/anchor gauges, and audit counters.
- Postgres = per-tenant accounting and durable audit: `tenant_spend_daily` view and execution/audit event tables. Money and per-tenant reporting are not Prometheus series.
- `tenant_id` metric label is OFF by default (`METRICS_TENANT_LABEL=false`); opt-in adds only `tenant_id`.
- Never label metrics by `request_id`, `key_id`, prompt text, response text, API keys, or Authorization headers.
- Label values are bounded by allowlists (outcome, cache, code, layer, reason, method); unknown values map to `other`.
- Traces carry `request_id`, `tenant_id`, `provider`, `model`, `cache_outcome`, and `decision_strategy`; hashes only, never content or keys.
- `make metrics-lint` runs `TestMetricLabelCardinalityBounded`; CI runs it on every push/PR.
