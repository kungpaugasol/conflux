# ML Routing Promotion Decision

Decision: **not promoted**.

Promotion gate (all required):
1. Offline cost reduction with bootstrap CI excluding zero.
2. Non-inferiority on task quality with predeclared margin accuracy delta >= -0.02.
3. Calibration acceptable: max role ECE <= 0.10 on validation.

Results (test split accessed once; test tasks 69):
- ML calibrated accuracy 0.695652, synthetic cost 2437 micro-USD.
- Best deterministic baseline `always-medium` accuracy 0.695652, synthetic cost 2437 micro-USD.
- Cost difference (ML - baseline) 0.0 micro-USD, 95% CI [0.0, 0.0], excludes zero: False.
- Accuracy difference 0.0, 95% CI [0.0, 0.0], non-inferiority passes: True.
- McNemar: b=0, c=0, exact p=1.0.
- Calibration: max ECE 0.236091 (criterion 0.1), acceptable: False; ECE is optimistic (fitted and scored on validation).

Consequences:
- `ml_eligible` is **not enabled**.
- Thresholds are not enabled based on poor calibration; `ADVISOR_MODE` remains default `off`.
- Offline shadow-mode path is available for future controlled evaluation only.
- No online adaptive reward loop is used.

Evidence: `benchmarks/routing/results/2026-12-15-router/evaluation.json`,
`benchmarks/routing/results/2026-12-15-training/training_report.json`,
`benchmarks/routing/results/2026-12-15-router/test_split_access.log`.
