# Quality and cost benchmarks (Phase 8)

Generated from committed raw results by `make bench-quality`. Every cost number below is derived from prices labelled **synthetic, tier-proportional, not real vendor pricing**.

## Methodology

- Source commit: `b9db13f0b43e3b65ad370623e7ae9e3c6e6b5e7b`; tracked tree clean: `True`. Environment: Intel(R) Xeon(R) W-2123 CPU @ 3.60GHz, 8 cores, 33303973888 bytes RAM, kernel `7.3.7-2-cachyos`, CPU governor `powersave`, Go `go version go1.27.4-X:nodwarf5 linux/amd64`, Python `3.14.10`, Docker `29.10.1`. Container limits: `{"cpu_max": "unavailable", "memory_current": "unavailable", "memory_max": "unavailable", "pids_max": "unavailable"}`.
- Dataset: authored tasks in `benchmarks/routing/testdata/quality_tasks.jsonl`; split is SHA-256(task_id) 60/20/20; objective checkers are exact, regex, JSON schema, and Docker-sandboxed Python unit tests with a timeout. Judged open-ended tasks are separate and excluded from checker scoring and baseline accuracy/oracle.
- Labeling dogfoods the gateway at temperature 0 with seed 0; Phase 7 routing events populate `routing_training_view`; checker scores are written with `quality_source='checker'` and a dataset/checker versioned `quality_eval_version`.
- Pricing version `quality-pricing-synthetic-v1`: **synthetic, tier-proportional, not real vendor pricing** (synthetic, tier-proportional, not real vendor pricing). Models are local OpenAI-compatible Ollama endpoints used through the gateway's generic provider.
- Strategy latency uses open-loop constant-arrival-rate load at 4.0 rps, measures completion from the intended scheduled start (no coordinated omission), discards 2 warmup requests per run, records base-2 HDR histograms (3 significant digits), and reports median/min-max across 5 runs. A cell is flagged `UNSTABLE` when p50 CV across runs exceeds 10%.

## Models

| role | model | params | digest | server | seed | temp |
|---|---|---|---|---|---:|---:|
| small | `deepseek-coder:latest` | 1B | `3ddd2d3fc8d2b5fe` | 0.40.19 | 0 | 0.0 |
| medium | `qwen2.5-coder:7b` | 7.6B | `dae161e27b0e90dd` | 0.40.19 | 0 | 0.0 |
| large | `llama3.1:8b` | 8.0B | `46e0c10c039e0191` | 0.40.19 | 0 | 0.0 |

## Dataset coverage and labels

- Total runs through gateway: 1005 (915 checker-labeled objective runs + 90 judged unscored runs).
- Objective labels by split: train=513, val=195, test=207; by tier: {"1": 240, "2": 240, "3": 240, "4": 195}.
- `routing_training_view` coverage assertion passed: `True`; missing=0, mismatches=0.

### Per-model test-split quality and synthetic cost

| role | model | accuracy (Wilson 95% CI) | synthetic cost (micro-USD) |
|---|---|---|---:|
| small | `deepseek-coder:latest` | 0.1884 [0.1135, 0.2961] | 1623 |
| medium | `qwen2.5-coder:7b` | 0.6957 [0.5792, 0.7915] | 2437 |
| large | `llama3.1:8b` | 0.4928 [0.3783, 0.6079] | 6817 |

_Costs use synthetic, tier-proportional, not real vendor pricing._

## Static strategy baselines and oracle

Test split objective tasks: 69. Heuristics version `quality-baselines-v1`: Predeclared static strategies. Model max_tier values are heuristic eligibility thresholds, not measured quality claims.

| strategy | accuracy (Wilson 95% CI) | synthetic cost (micro-USD) | latency p50 ms median (min-max) | latency p99 ms median (min-max) | flag |
|---|---|---:|---|---|---|
| always-small | 0.1884 [0.1135, 0.2961] | 1623 | 93.344 (92.128-94.944) | 99.680 (98.656-3615.744) | stable |
| always-medium | 0.6957 [0.5792, 0.7915] | 2437 | 230.976 (226.752-4614.144) | 829.184 (686.336-9072.640) | UNSTABLE |
| always-large | 0.4928 [0.3783, 0.6079] | 6817 | 316.288 (311.936-1844.736) | 1153.536 (1042.688-4388.864) | UNSTABLE |
| cheapest-eligible | 0.5217 [0.4059, 0.6353] | 2738 | 1884.672 (1858.048-2044.416) | 6518.784 (6338.560-6895.616) | stable |
| tier-rule | 0.4348 [0.3243, 0.5521] | 2582 | 2509.824 (2397.184-2520.064) | 9261.056 (8974.336-9465.856) | stable |
| oracle (upper bound) | 0.7246 [0.6095, 0.8161] | 1824 | n/a | n/a | n/a |

Oracle definition: per task, cheapest model whose checker score is 1; unsolved tasks have no correct model. Solved 50/69 tasks; 19 had no correct model. Oracle synthetic cost sums the cheapest correct model only for solved tasks. Cost-quality Pareto points are in `benchmarks/results/<date>-quality/pareto.json` and `baselines.json`; all costs are **synthetic, tier-proportional, not real vendor pricing**.

## Pairwise judge (open-ended subset)

- Rubric `judge-rubric-v1`; judge role/model: large = `llama3.1:8b` (8.0B).
- Comparisons: 90 across 30 tasks, with both position orders (180 judge calls). Position consistency: 0.2111 [0.1395, 0.3063]. Position counts: {"A_wins": 135, "B_wins": 14, "ties": 31}.
- Judge self-preference probe: 7 wins, 0 losses, 53 ties across 60 comparisons involving the judge model; win rate excluding ties = 1.0.
- Judge-human agreement is **not reported**: no human labels supplied; template committed with empty preferred fields. The 30-item template is `benchmarks/results/2026-12-15-quality/judge_human_template.jsonl` with blank `preferred` fields.
- Limitations: the judge is a local 8.0B model (not a frontier judge), may prefer its own outputs, and the open-ended subset is small (30 tasks).

## Limitations

- Tasks are authored synthetic tasks; results do not establish performance on production traffic or external benchmarks.
- Synthetic tier-proportional prices are illustrative only and are not real vendor pricing; cost conclusions are conditional on these prices.
- Local model digests and server version are environment-specific; rerunning on different hardware, quantization, or Ollama versions can change results. The roster is constrained by local hardware (1B, 7.6B, and 8B models); medium and large differ only modestly in parameter count.
- Strategy latency is measured at a single offered rate with short latency-probe outputs; it is not a saturation study. Any `UNSTABLE` flag means p50 CV > 10% across the five runs.
- Checker scoring is objective but limited to the specified checker semantics; it does not measure style or open-ended quality. Judged tasks use pairwise judging only.
