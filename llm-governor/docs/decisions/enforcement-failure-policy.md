# Enforcement failure policy (Phase 6)

Cache is an optimization. Authn, authz, rate limits, and hard budgets are never
bypassed, and cache failures degrade to a miss rather than an error.

- Budget backend (Redis) error: fail closed. Reject before any provider call
  with HTTP 503 and OpenAI error code `budget_unavailable` (type `server_error`).
  Hard budgets are never bypassed. Reservation records carry a TTL and expired
  reservations are reconciled by an idempotent atomic sweeper safe across
  replicas, so crashed replicas cannot leak budget permanently.
- Rate-limit backend (Redis) error: fall back to the local in-memory limiter at
  the configured per-node tenant limit. It never becomes unlimited and still
  returns 429 with Retry-After.
- Exact cache backend error: treat as a miss and continue through authn, authz,
  rate limit, and budget reservation before any provider call.
- Default stores remain local memory (`BUDGET_STORE=memory`,
  `RATELIMIT_STORE=memory`). Redis is opt-in per store.
- Rate-limit retry delays are computed server-side in Redis Lua from the
  atomic token buckets; concurrent replicas share one atomic decision.
