# Phase 4 Governance Decisions and Known Limitations

## Status

Accepted for Phase 4 (Session A: governance engine core).

## Decisions

- **Budget exhaustion uses HTTP 402.** Budget denials return status `402 Payment Required` with OpenAI error code `budget_exceeded` (type `insufficient_quota`). HTTP 429 is reserved for rate limiting (`rate_limit_exceeded`) and carries `Retry-After`, because OpenAI SDKs automatically retry 429 responses and would retry-storm against a hard budget limit.
- **Money is integer micro-dollars.** Pricing uses JSON integers in micro-dollars per 1,000,000 tokens and int64 arithmetic with conservative round-up. No float64 values are used for money.
- **Pricing and tenant policy files carry version strings.** Both loaders reject configs without a non-empty `version`, supporting later audit reporting of model and policy versions.
- **Fail closed.** Any authentication, authorization, budget, rate-limit, or configuration error rejects the request before provider execution.

## Known limitation: in-memory BudgetStore is single-node only

`internal/governance/budgets.MemoryStore` keeps daily/monthly spend, reservations, and limits in process memory behind a mutex. It is correct only for a single gateway replica. With multiple replicas behind a load balancer, each replica has an independent ledger and the aggregate spend can exceed tenant limits.

**This implementation must not be used for multi-replica or horizontally scaled deployments.** Before any horizontal scaling claim, Phase 6 must implement the shared `BudgetStore` backed by Redis with an atomic Lua reservation/settle/release script (and shared rate-limit buckets as required). The `BudgetStore` and `RateLimiter` interfaces are intentionally defined so those implementations can replace the in-memory stores.

## Deferred to later phases

- Exact tokenizer-backed estimators replace the conservative upper-bound estimator.
- A shared Redis `BudgetStore` and `RateLimiter` (Phase 6).
- Audit ledger persistence and policy decision sink (Phase 7).
