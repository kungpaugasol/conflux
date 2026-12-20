from __future__ import annotations

from decimal import Decimal

import pytest

from evaluation.baseline_comparison import (
    compare_paired_tasks,
    mcnemar_exact,
    paired_bootstrap_ci,
    paired_comparison,
)
from evaluation.calibration import apply_calibration, calibration_report, rule_for_recommendation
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
    evaluate_detector_cases,
    handle_regression,
    is_holdout,
)
from evaluation.serde import dumps
from workflow.v1 import workflow_pb2


def _paired_rows(cost_delta=-20, latency_delta=-40.0, token_delta=-10, quality="same"):
    rows = []
    for index in range(10):
        base_passed = index < 8
        if quality == "same":
            opt_passed = base_passed
        elif quality == "drop":
            opt_passed = False
        elif quality == "improve":
            opt_passed = True
        else:
            opt_passed = base_passed
        rows.append(
            {
                "task_id": f"t-{index:02d}",
                "baseline": {
                    "tokens": 100,
                    "cost_micro_usd": 1000 + index,
                    "latency_ms": 100.0 + index,
                    "passed": base_passed,
                },
                "optimized": {
                    "tokens": 100 + token_delta,
                    "cost_micro_usd": 1000 + index + cost_delta,
                    "latency_ms": 100.0 + index + latency_delta,
                    "passed": opt_passed,
                },
            }
        )
    return rows


def test_paired_comparison_math_on_known_data() -> None:
    rows = _paired_rows()
    result = compare_paired_tasks(rows, non_inferiority_margin=-0.02, resamples=2000, seed=7)
    assert result["tasks"] == 10
    assert result["tokens"]["baseline_total"] == 1000
    assert result["tokens"]["optimized_total"] == 900
    assert result["tokens"]["delta_total"] == -100
    assert result["cost"]["baseline_total_micro_usd"] == 10045
    assert result["cost"]["optimized_total_micro_usd"] == 9845
    assert result["cost"]["delta_total_micro_usd"] == -200
    assert result["cost"]["delta_mean_micro_usd"] == Decimal(-20)
    assert result["cost"]["delta_mean_ci95_low_micro_usd"] == Decimal(-20)
    assert result["cost"]["delta_mean_ci95_high_micro_usd"] == Decimal(-20)
    assert result["cost"]["reduction_significant"] is True
    assert result["latency"]["delta_total_ms"] == -400.0
    assert result["quality"]["baseline_accuracy"] == 0.8
    assert result["quality"]["optimized_accuracy"] == 0.8
    assert result["quality"]["accuracy_delta"] == 0.0
    assert result["quality"]["non_inferiority_pass"] is True
    assert result["quality"]["mcnemar"]["discordant_pairs"] == 0
    assert result["declared_before_run"] is True
    assert result["non_inferiority_margin"] == -0.02

    improved = compare_paired_tasks(_paired_rows(quality="improve"), resamples=500, seed=7)
    assert improved["quality"]["accuracy_delta"] == pytest.approx(0.2)
    assert improved["quality"]["mcnemar"]["optimized_correct_baseline_wrong"] == 2
    assert improved["quality"]["mcnemar"]["optimized_wrong_baseline_correct"] == 0
    assert improved["quality"]["mcnemar"]["exact_two_sided_p_value"] == pytest.approx(0.5)

    degraded = compare_paired_tasks(_paired_rows(quality="drop"), resamples=500, seed=7)
    assert degraded["quality"]["accuracy_delta"] == pytest.approx(-0.8)
    assert degraded["quality"]["non_inferiority_pass"] is False
    assert degraded["quality"]["mcnemar"]["optimized_wrong_baseline_correct"] == 8
    assert degraded["quality"]["mcnemar"]["exact_two_sided_p_value"] == pytest.approx(0.007812)


def test_paired_comparison_supports_mappings_and_rejects_float_money() -> None:
    baseline = {"t-1": {"tokens": 10, "cost_micro_usd": 5, "latency_ms": 10, "passed": True}}
    optimized = {"t-1": {"tokens": 8, "cost_micro_usd": 4, "latency_ms": 8, "passed": True}}
    result = paired_comparison(baseline, optimized, resamples=50)
    assert result["cost"]["delta_total_micro_usd"] == -1
    with pytest.raises((TypeError, ValueError)):
        compare_paired_tasks(
            [
                {
                    "task_id": "t",
                    "baseline": {"tokens": 1, "cost_micro_usd": 1.5, "latency_ms": 1, "passed": True},
                    "optimized": {"tokens": 1, "cost_micro_usd": 1, "latency_ms": 1, "passed": True},
                }
            ],
            resamples=10,
        )
    exact = paired_bootstrap_ci([Decimal("1.5"), Decimal("2.5"), Decimal("3.0")], resamples=100, seed=1, exact=True)
    assert isinstance(exact["mean"], Decimal)
    assert Decimal(2) <= exact["mean"] <= Decimal("2.5")
    assert mcnemar_exact(0, 0) == 1.0


def test_quality_evaluator_checker_first_versioned_judge_and_proxy() -> None:
    tasks = load_evaluation_tasks(split="test", seed=20261220, count=8)
    assert len(tasks) == 8
    assert all(not task["judged"] for task in tasks)
    assert all(task["checker"]["type"] in {"exact", "regex", "json_schema"} for task in tasks)
    assert quality_eval_version().startswith("quality-eval-v1")
    exact_task = next(task for task in tasks if task["checker"]["type"] == "exact")
    expected = exact_task["checker"]["expected"]
    passed = evaluate_task(exact_task, f" {expected} ")
    failed = evaluate_task(exact_task, "definitely-wrong")
    assert passed["mode"] == "checker" and passed["proxy"] is False and passed["passed"] is True
    assert failed["passed"] is False
    judged_task = {"task_id": "j-no-judge", "judged": True, "checker": None, "tier": 4}
    assert evaluate_task(judged_task, "answer")["excluded"] is True


def test_quality_evaluator_judged_subset_position_swap_proxy() -> None:
    judged_task = {"task_id": "j-1", "judged": True, "checker": None, "tier": 4}
    no_judge = evaluate_paired_task(judged_task, "baseline answer", "optimized answer")
    assert no_judge["proxy"] is True and no_judge["excluded"] is True
    assert no_judge["baseline_passed"] is None

    def unbiased(task, first, second, *, swap=False, single=False):
        del task, swap
        if single:
            return "GOOD" in first
        return "a" if "GOOD" in first else "b"

    judge = JudgeConfig(version="judge-v1", model="local-judge", fn=unbiased)
    result = evaluate_paired_task(judged_task, "BAD", "GOOD", judge=judge)
    assert result["proxy"] is True and result["optimized_passed"] is True
    assert result["position_swap_consistent"] is True
    assert "judge=judge-v1" in quality_eval_version(judge)
    assert "judge=judge-v1" in result["quality_eval_version"]

    def biased(task, first, second, *, swap=False, single=False):
        del task, first, second, swap, single
        return "a"

    biased_result = evaluate_paired_task(judged_task, "GOOD", "BAD", judge=JudgeConfig(version="judge-v1", fn=biased))
    assert biased_result["winner"] == "tie"
    assert biased_result["position_swap_consistent"] is False


def test_regression_detector_sensitivity_and_specificity() -> None:
    good = compare_paired_tasks(_paired_rows(), resamples=400, seed=7)
    quality_bad = compare_paired_tasks(_paired_rows(quality="drop"), resamples=400, seed=7)
    cost_bad = compare_paired_tasks(_paired_rows(cost_delta=100), resamples=400, seed=7)
    latency_bad = compare_paired_tasks(_paired_rows(latency_delta=40.0), resamples=400, seed=7)
    slightly_worse = compare_paired_tasks(_paired_rows(cost_delta=5), resamples=400, seed=7)
    cases = [
        {"name": "benefit", "expected_regression": False, "comparison": good},
        {"name": "quality_drop", "expected_regression": True, "comparison": quality_bad},
        {"name": "cost_increase", "expected_regression": True, "comparison": cost_bad},
        {"name": "latency_increase", "expected_regression": True, "comparison": latency_bad},
    ]
    report = evaluate_detector_cases(cases)
    assert report["sensitivity"] >= 0.99
    assert report["specificity"] >= 0.99
    signal = detect_offline_regression(quality_bad)
    assert signal["regression"] is True
    assert "quality_non_inferiority_failed" in signal["signals"]
    assert signal["recommended_action"] == "rollback"
    clean = detect_offline_regression(good)
    assert clean["regression"] is False
    assert clean["signals"] == []
    cost_signal = detect_offline_regression(slightly_worse, cost_tolerance_micro_usd=10)
    assert cost_signal["regression"] is False


def test_online_regression_against_holdout_and_hysteresis() -> None:
    assert is_holdout("wf-x", 0) is False
    assert is_holdout("wf-x", 10000) is True
    holdout_ids = {wid for wid in (f"wf-online-{i}" for i in range(200)) if is_holdout(wid, 2000)}
    assert 10 <= len(holdout_ids) <= 80
    holdout_rows = []
    applied_rows = []
    for index in range(10):
        holdout_rows.append(
            {
                "task_id": f"t-{index}",
                "workflow_id": f"wf-holdout-{index}",
                "holdout": True,
                "tokens": 100,
                "cost_micro_usd": 100,
                "latency_ms": 100.0,
                "passed": True,
            }
        )
        applied_rows.append(
            {
                "task_id": f"t-{index}",
                "workflow_id": f"wf-applied-{index}",
                "holdout": False,
                "overlay_applied": True,
                "tokens": 50,
                "cost_micro_usd": 80,
                "latency_ms": 60.0,
                "passed": True,
            }
        )
    combined = detect_online_regression(applied_rows + holdout_rows, resamples=400, seed=3)
    assert combined["mode"] == "online_overlay_vs_holdout"
    assert combined["regression"] is False
    assert combined["comparison"]["cost"]["reduction_significant"] is True
    assert combined["online"]["holdout_runs"] == 10

    degraded_applied = [dict(row, passed=False) for row in applied_rows]
    degraded = detect_online_regression(degraded_applied, holdout_rows, resamples=400, seed=3)
    assert degraded["regression"] is True
    assert "quality_non_inferiority_failed" in degraded["signals"]


def test_regression_signal_calls_audited_rollback_hook() -> None:
    bad = detect_offline_regression(compare_paired_tasks(_paired_rows(quality="drop"), resamples=200, seed=1))
    calls = []

    def hook(*, workflow_id, tenant_id="", reason=""):
        calls.append((workflow_id, tenant_id, reason))
        return {
            "status_code": 200,
            "rolled_back": [
                {
                    "recommendation_id": "rec-1",
                    "decisions": [
                        {
                            "decision_id": "dec-1",
                            "decision": "rolled_back",
                            "actor": "regression:session-e",
                            "reason": reason,
                            "via": "rollback",
                        }
                    ],
                }
            ],
        }

    handled = handle_regression(bad, hook, workflow_id="wf-1", tenant_id="tenant-a")
    assert handled["rollback_called"] is True
    assert handled["success"] is True
    assert handled["audited"] is True
    assert handled["rolled_back_count"] == 1
    assert handled["audit"]["decisions"][0]["actor"] == "regression:session-e"
    assert len(calls) == 1 and calls[0][0] == "wf-1"
    good = detect_offline_regression(compare_paired_tasks(_paired_rows(), resamples=100, seed=1))
    skipped = handle_regression(good, hook, workflow_id="wf-1")
    assert skipped["rollback_called"] is False
    assert len(calls) == 1

    seen = []

    def transport(method, url, json=None, headers=None):
        seen.append((method, url, json, headers))
        return type("Response", (), {"status_code": 200, "json": lambda self: {"rolled_back": [{"recommendation_id": "rec-2"}]}})()

    client = RollbackClient("http://gateway:8080", "approve-key", transport=transport)
    result = client("wf-2", reason="regression")
    assert result["status_code"] == 200
    assert seen[0][0] == "POST"
    assert seen[0][1].endswith("/api/v1/workflows/wf-2/rollback")
    assert seen[0][3]["Authorization"] == "Bearer approve-key"


def test_calibration_reports_errors_and_relabels_only_when_reliable() -> None:
    observations = []
    for index in range(6):
        observations.append(
            {
                "rule": "duplicate_call",
                "predicted_cost_delta_micro_usd": -100,
                "measured_cost_delta_micro_usd": -100,
                "predicted_latency_delta_ms": -10,
                "measured_latency_delta_ms": -10,
                "predicted_interval": {"low": -120, "high": -80},
            }
        )
    for index in range(6):
        observations.append(
            {
                "rule": "bottleneck",
                "predicted_cost_delta_micro_usd": -100,
                "measured_cost_delta_micro_usd": 500 + index,
                "predicted_latency_delta_ms": -10,
                "measured_latency_delta_ms": 200 + index,
            }
        )
    report = calibration_report(observations)
    assert report["rules"]["duplicate_call"]["calibrated"] is True
    assert report["rules"]["duplicate_call"]["confidence_kind"] == "calibrated"
    assert report["rules"]["duplicate_call"]["cost_prediction_error_mae_micro_usd"] == Decimal(0)
    assert report["rules"]["bottleneck"]["calibrated"] is False
    assert report["rules"]["bottleneck"]["confidence_kind"] == "rule"
    assert report["calibrated_rules"] == ["duplicate_call"]
    assert "duplicate_call" in rule_for_recommendation(
        {"proposed_strategy": "deduplicate_and_reuse_canonical_result"}
    )
    recs = [
        workflow_pb2.Recommendation(
            recommendation_id="rec-dup",
            proposed_strategy="deduplicate_and_reuse_canonical_result",
            confidence_kind=workflow_pb2.CONFIDENCE_KIND_RULE,
        ),
        workflow_pb2.Recommendation(
            recommendation_id="rec-bot",
            proposed_strategy="split_or_offload_long_pole_execution",
            confidence_kind=workflow_pb2.CONFIDENCE_KIND_RULE,
        ),
    ]
    updated = apply_calibration(recs, report)
    assert recs[0].confidence_kind == workflow_pb2.CONFIDENCE_KIND_CALIBRATED
    assert recs[1].confidence_kind == workflow_pb2.CONFIDENCE_KIND_RULE
    assert updated[0]["confidence_kind"] == "calibrated"
    assert dumps(report)
