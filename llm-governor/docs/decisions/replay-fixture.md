# Routing replay fixture schema

`services/gateway-go/internal/routing/testdata/replay_requests.json` is the
committed deterministic routing workload.

- `requests`: at least 50 entries. Each has legacy routing inputs
  (`name`, `tenant_id`, `model`, `message_count`, token estimates,
  `allowed_models`, optional `open_breakers`) plus:
  - `features`: typed `intelligence.v1.Features` fields (`feature_schema_version`
    must be non-zero, token bounds, message count, `has_code`, `has_tools`,
    `language_hint` and `length_bucket` enum names, `tenant_tags`). Never prompt text.
  - `candidate_set`: typed candidates (`provider`, `model`,
    `est_cost_micro_usd`, `context_limit`).
  - `deterministic_choice`: expected static-policy decision
    (`provider`, `model`, `reason`, `policy_version`, optional `fallbacks`).
- `scenarios`: policy, candidate list, and one `expected` decision per request
  for the static, cheapest-eligible, and fixed-fallback-chain strategies.
