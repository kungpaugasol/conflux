"""Evaluation engine for workflow intelligence benchmarks and regression checks."""

from __future__ import annotations

from evaluation.baseline_comparison import (
    DEFAULT_BOOTSTRAP_RESAMPLES,
    DEFAULT_BOOTSTRAP_SEED,
    DEFAULT_NON_INFERIORITY_MARGIN,
    compare_paired_tasks,
    paired_bootstrap_ci,
    paired_comparison,
)
from evaluation.calibration import (
    apply_calibration,
    calibration_report,
    rule_for_recommendation,
)
from evaluation.quality_evaluator import (
    JudgeConfig,
    evaluate_paired_task,
    evaluate_task,
    load_evaluation_tasks,
    quality_eval_version,
)
from evaluation.regression_detection import (
    RollbackClient,
    detect_offline_regression,
    detect_online_regression,
    handle_regression,
    is_holdout,
)

__all__ = [
    "DEFAULT_BOOTSTRAP_RESAMPLES",
    "DEFAULT_BOOTSTRAP_SEED",
    "DEFAULT_NON_INFERIORITY_MARGIN",
    "JudgeConfig",
    "RollbackClient",
    "apply_calibration",
    "calibration_report",
    "compare_paired_tasks",
    "detect_offline_regression",
    "detect_online_regression",
    "evaluate_paired_task",
    "evaluate_task",
    "handle_regression",
    "is_holdout",
    "load_evaluation_tasks",
    "paired_bootstrap_ci",
    "paired_comparison",
    "quality_eval_version",
    "rule_for_recommendation",
]
