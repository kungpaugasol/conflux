# Quality Signal Decision

Phase 7 defines the training bridge and nullable quality columns on
`routing_training_view` (`quality_score`, `quality_source`,
`quality_eval_version`) but does not implement scoring.

Phase 8 benchmarking labels objective tasks with deterministic checkers:

- `quality_source` accepts `checker`, `judge`, or `human`; `checker` scores are
  0/1 from exact, regex, JSON-schema, or sandboxed unit-test runners.
- `quality_eval_version` records dataset and checker version so scores remain
  reproducible and comparable; judge results carry a versioned rubric.
- Benchmark labeling runs through the gateway at temperature 0, records model
  digests/tags/server versions, and writes only scores and version identifiers
  to `routing_training_view`, never prompt or response content.
- Open-ended judged tasks are scored pairwise with position swaps and are
  excluded from checker labeling; human agreement is reported only when a human
  labeling file is supplied.

Production sampled scoring under a hard daily token cap remains separate from
the committed benchmark run; no sampled scorer or budget enforcement is claimed
by Phase 8.
