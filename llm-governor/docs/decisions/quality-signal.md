# Quality Signal Decision

Phase 7 defines the training bridge and nullable quality columns on
`routing_training_view` (`quality_score`, `quality_source`,
`quality_eval_version`) but does not implement scoring.

Phase 8 will implement sampled response quality scoring under a fixed budget:

- Sampling is stratified by route/model to avoid biasing one provider or model.
- A hard daily token cap bounds judge/evaluation token spend; exhaustion stops
  scoring for the day without affecting request serving.
- Scoring runs asynchronously off the request path and writes only scores and
  version identifiers, never prompt or response content.
- `quality_source` is `judge` or `human`; `quality_eval_version` records the
  rubric/evaluator version so scores remain reproducible and comparable.
