# Phase 10 Workflow Detector Evaluation

Targets stated before running the fixed evaluation seeds:
- Recall >= 0.95 per injected inefficiency type
- Clean-workflow false-positive rate <= 0.05

- Seed: `20261220`
- Workflow count: `600` (clean workflows: `100`)
- Generator version: `workflow-generator-v1`
- Tuning uses separate tuning seeds; thresholds are not tuned on this evaluation seed.

## Per-rule table

| Rule family | Positives | Predicted | Precision | Recall | Clean FP rate |
|---|---:|---:|---:|---:|---:|
| duplication | 200 | 200 | 1.0000 | 1.0000 | 0.0000 |
| handoffs | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |
| dependencies | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |
| bottlenecks | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |

## Per-injected-type table

| Injected type | Positives | Detected | Precision | Recall | Clean FP rate |
|---|---:|---:|---:|---:|---:|
| duplicate_call | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |
| redundant_handoff | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |
| excess_context | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |
| unnecessary_sequencing | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |
| bottleneck | 100 | 100 | 1.0000 | 1.0000 | 0.0000 |

## Clean workflow false positives

- Clean workflows: 100
- Clean workflows with any finding: 0
- Clean-workflow FP rate: 0.0000
- Recall target pass: True
- Clean FP target pass: True
