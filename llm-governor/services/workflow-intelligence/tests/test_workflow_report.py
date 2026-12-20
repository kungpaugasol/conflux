from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
BENCH_WF = ROOT / "benchmarks" / "workflow"
if str(BENCH_WF) not in sys.path:
    sys.path.insert(0, str(BENCH_WF))

from runner import report as report_module

from evaluation.baseline_comparison import compare_paired_tasks


def _comparison(quality_drop: bool = False) -> dict:
    rows = []
    for index in range(6):
        base_passed = index < 5
        opt_passed = False if quality_drop else base_passed
        rows.append(
            {
                "task_id": f"t-{index}",
                "baseline": {
                    "tokens": 100,
                    "cost_micro_usd": 1000,
                    "latency_ms": 100.0,
                    "passed": base_passed,
                },
                "optimized": {
                    "tokens": 50,
                    "cost_micro_usd": 700,
                    "latency_ms": 60.0,
                    "passed": opt_passed,
                },
            }
        )
    return compare_paired_tasks(rows, resamples=100, seed=7)


def _fixture():
    commit = "a" * 40
    good = _comparison()
    bad = _comparison(quality_drop=True)
    acceptance = {
        "commit_hash": commit,
        "all_injected_detected": True,
        "measured_benefit_verified": True,
        "injected": [
            {
                "label": "duplicate_call",
                "workflow_id": "wf-1",
                "reconstructed_executions": 4,
                "reconstructed_edges": 3,
                "finding_count": 1,
                "detected": True,
                "recommendation_count": 2,
            }
        ],
        "approval": {
            "primary_recommendation_id": "rec-primary",
            "primary_type": "duplicate_suppression",
            "secondary_recommendation_id": "rec-secondary",
            "secondary_type": "handoff_reduction",
        },
        "evaluation_api": {
            "workflow_evaluation_id": "weval-1",
            "recommendation_evaluation_id": "weval-1",
        },
    }
    paired = {
        "comparison": good,
        "quality_eval_version": "quality-eval-v1;dataset=x;checker=1",
        "commit_hash": commit,
    }
    online_signal = {
        "regression": False,
        "signals": [],
        "online": {"applied_runs": 6, "holdout_runs": 6, "holdout_workflow_count": 6},
        "comparison": good,
    }
    online = {"signal": online_signal, "commit_hash": commit}
    regression_signal = {
        "regression": True,
        "signals": ["quality_non_inferiority_failed"],
    }
    regression = {
        "comparison": bad,
        "signal": regression_signal,
        "rollback": {
            "rollback_called": True,
            "rolled_back_count": 1,
            "audited": True,
        },
        "commit_hash": commit,
    }
    calibration = {
        "report": {
            "rules": {
                "duplicate_call": {
                    "samples": 1,
                    "cost_prediction_error_mae_micro_usd": "10",
                    "cost_prediction_error_mean_micro_usd": "-10",
                    "latency_prediction_error_mae_ms": "1.5",
                    "relative_cost_mae": "0.1",
                    "sign_agreement": "1.0",
                    "interval_coverage": None,
                    "confidence_kind": "rule",
                }
            },
            "calibrated_rules": [],
            "rule_confidence_rules": ["duplicate_call"],
        },
        "relabel_summary": {"calibrated_count": 0},
        "commit_hash": commit,
    }
    return acceptance, paired, regression, online, calibration


def test_workflow_report_generation(tmp_path: Path) -> None:
    acceptance, paired, regression, online, calibration = _fixture()
    report, claims = report_module.build_report(
        acceptance, paired, regression, online, calibration
    )
    assert "## Methodology" in report
    assert "## Acceptance criteria mapping" in report
    for criterion in [f"C{index}" for index in range(1, 10)]:
        assert f"| {criterion} |" in report
    assert "Paired baseline vs optimized comparison" in report
    assert "McNemar" in report
    assert "Holdout comparison" in report
    assert "Quality-degrading optimization and automatic rollback" in report
    assert "Calibration of predicted deltas" in report
    assert "synthetic" in report.lower() and "scripted" in report.lower()
    assert "local" in report.lower() and "single machine" in report.lower()
    assert "synthetic prices" in report.lower()
    assert "regression detected: **true**" in report.lower()
    assert "audited: **true**" in report.lower()
    mapped = {token for row in claims for token in str(row["numbers"]).split()}
    for token in report_module.extract_numeric_tokens(report):
        assert token in mapped
    claims_doc = report_module.render_claims_mapping(claims)
    assert "| claim_id | claim | result_file | commit_hash | numbers |" in claims_doc
    assert "a" * 40 in claims_doc
    report_path = tmp_path / "report.md"
    claims_path = tmp_path / "claims.md"
    report_module.write_report(report, claims, report_path=report_path, claims_path=claims_path)
    assert report_path.exists() and claims_path.exists()
    assert "Workflow Intelligence Evaluation" in report_path.read_text(encoding="utf-8")
