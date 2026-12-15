"""Train per-model P(correct | typed features) predictors with calibration.

Train split only is used for fitting; validation split only is used for
calibration and threshold selection. The test split is never loaded here.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from evaluation.quality.env import environment_fingerprint, write_json
from routing.features import FEATURE_NAMES, RoutingFeatures
from routing.models.artifact import (
    ROLES,
    RoleModel,
    RouterArtifact,
    compute_training_data_sha256,
)
from routing.models.calibration import PlattCalibrator
from training.pipelines.calibration import brier_score, log_loss, reliability_curve
from training.pipelines.view import SplitAccessTracker, TrainingRow, load_view

ROOT = Path(__file__).resolve().parents[4]
VIEW_PATH = (
    ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training"
    / "routing_training_view.jsonl"
)
ARTIFACT_PATH = (
    ROOT / "services" / "intelligence-python" / "routing" / "models" / "artifacts"
    / "ml-router-v1.json"
)
REPORT_PATH = (
    ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training"
    / "training_report.json"
)
ACCESS_LOG_PATH = (
    ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training"
    / "split_access_training.jsonl"
)
MODELS_CFG = ROOT / "benchmarks" / "config" / "quality-models.json"
SEED = 0
NON_INFERIORITY_MARGIN = -0.02
TAU_GRID = [round(i / 100.0, 2) for i in range(101)]
MODEL_VERSION = "ml-router-v1"


def _xy(rows: list[TrainingRow]) -> tuple[np.ndarray, np.ndarray]:
    features = np.asarray([row.features.vector() for row in rows], dtype=float)
    labels = np.asarray([1 if row.correct else 0 for row in rows], dtype=int)
    return features, labels


def _fit_estimators(
    x_train: np.ndarray, y_train: np.ndarray
) -> dict[str, Any]:
    logistic = Pipeline(
        [
            ("scale", StandardScaler()),
            (
                "model",
                LogisticRegression(max_iter=2000, random_state=SEED, solver="lbfgs"),
            ),
        ]
    )
    logistic.fit(x_train, y_train)
    boosting = GradientBoostingClassifier(
        n_estimators=60,
        max_depth=2,
        learning_rate=0.05,
        random_state=SEED,
    )
    boosting.fit(x_train, y_train)
    return {"logistic_regression": logistic, "gradient_boosting": boosting}


def _raw_probs(estimator: Any, rows: list[TrainingRow]) -> list[float]:
    x = np.asarray([row.features.vector() for row in rows], dtype=float)
    proba = estimator.predict_proba(x)[:, 1]
    return [float(min(1.0, max(0.0, value))) for value in proba]


def _metrics(y_true: list[int], probs: list[float]) -> dict[str, Any]:
    y_float = [float(v) for v in y_true]
    curve = reliability_curve(y_float, probs)
    return {
        "log_loss": round(log_loss(y_float, probs), 6),
        "brier": round(brier_score(y_float, probs), 6),
        "ece": curve["ece"],
        "accuracy_at_0_5": round(
            sum(1 for y, p in zip(y_true, probs) if (p >= 0.5) == bool(y)) / max(1, len(y_true)),
            6,
        ),
        "reliability_curve": curve,
    }


def _select_tau(
    artifact: RouterArtifact, val_rows: list[TrainingRow]
) -> tuple[float, dict[str, Any]]:
    tasks: dict[str, dict[str, TrainingRow]] = {}
    for row in val_rows:
        tasks.setdefault(row.task_id, {})[row.model_role] = row
    feature_by_task: dict[str, RoutingFeatures] = {}
    probs_by_task: dict[str, dict[str, float]] = {}
    costs_by_task: dict[str, dict[str, int]] = {}
    correct_by_task: dict[str, dict[str, int]] = {}
    for task_id, role_rows in tasks.items():
        if not all(role in role_rows for role in ROLES):
            continue
        features = role_rows["medium"].features
        feature_by_task[task_id] = features
        probs_by_task[task_id] = artifact.probabilities(features)
        costs_by_task[task_id] = {role: role_rows[role].cost_micros for role in ROLES}
        correct_by_task[task_id] = {
            role: 1 if role_rows[role].correct else 0 for role in ROLES
        }
    task_ids = sorted(feature_by_task)
    if not task_ids:
        raise RuntimeError("validation split has no complete task rows")

    baseline_acc = sum(correct_by_task[t]["medium"] for t in task_ids) / len(task_ids)
    baseline_cost = sum(costs_by_task[t]["medium"] for t in task_ids)
    candidates: list[dict[str, Any]] = []
    for tau in TAU_GRID:
        correct = 0
        total_cost = 0
        role_counts = {role: 0 for role in ROLES}
        for task_id in task_ids:
            decision = artifact.select_role(
                probs_by_task[task_id], costs_by_task[task_id], tau=tau
            )
            role = decision["role"]
            role_counts[role] += 1
            correct += correct_by_task[task_id][role]
            total_cost += costs_by_task[task_id][role]
        accuracy = correct / len(task_ids)
        candidates.append(
            {
                "tau": tau,
                "accuracy": round(accuracy, 6),
                "correct": correct,
                "tasks": len(task_ids),
                "total_cost_micros": total_cost,
                "mean_cost_micros": round(total_cost / len(task_ids), 3),
                "role_counts": role_counts,
                "meets_non_inferiority": accuracy >= baseline_acc + NON_INFERIORITY_MARGIN,
            }
        )
    feasible = [c for c in candidates if c["meets_non_inferiority"]]
    if feasible:
        # Cheapest among feasible; prefer smaller tau on ties for stability.
        selected = min(
            feasible, key=lambda c: (c["total_cost_micros"], -c["accuracy"], c["tau"])
        )
        rule = (
            "min validation total synthetic cost subject to validation accuracy "
            f">= always-medium validation accuracy {baseline_acc:.6f} + "
            f"({NON_INFERIORITY_MARGIN})"
        )
    else:
        selected = min(
            candidates, key=lambda c: (-c["accuracy"], c["total_cost_micros"], c["tau"])
        )
        rule = "no tau met non-inferiority; maximize validation accuracy then minimize cost"
    summary = {
        "selection_rule": rule,
        "non_inferiority_margin_accuracy_delta": NON_INFERIORITY_MARGIN,
        "validation_tasks": len(task_ids),
        "baseline_always_medium": {
            "accuracy": round(baseline_acc, 6),
            "total_cost_micros": baseline_cost,
            "mean_cost_micros": round(baseline_cost / len(task_ids), 3),
        },
        "selected": selected,
        "tau_grid": candidates,
    }
    return float(selected["tau"]), summary


def main() -> int:
    started = time.monotonic()
    tracker = SplitAccessTracker()
    train_view = load_view(
        VIEW_PATH, split="train", purpose="training", tracker=tracker
    )
    val_view = load_view(
        VIEW_PATH,
        split="val",
        purpose="calibration_and_tau_selection",
        tracker=tracker,
    )
    if tracker.test_access_count() != 0:
        raise RuntimeError("training must not access the test split")

    models_cfg = json.loads(MODELS_CFG.read_text(encoding="utf-8"))
    model_labels = {
        role: str(models_cfg["models"][role]["label"]) for role in ROLES
    }
    model_providers = {
        role: str(models_cfg["models"][role]["provider"]) for role in ROLES
    }

    per_role: dict[str, RoleModel] = {}
    training_report_roles: dict[str, Any] = {}
    for role in ROLES:
        train_rows = [row for row in train_view.rows if row.model_role == role]
        val_rows = [row for row in val_view.rows if row.model_role == role]
        if not train_rows or not val_rows:
            raise RuntimeError(f"missing rows for role {role}")
        x_train, y_train = _xy(train_rows)
        y_val = [1 if row.correct else 0 for row in val_rows]
        estimators = _fit_estimators(x_train, y_train)
        family_reports: dict[str, Any] = {}
        fitted: dict[str, tuple[Any, Any, dict[str, Any]]] = {}
        for family, estimator in estimators.items():
            raw_val = _raw_probs(estimator, val_rows)
            # Predeclared primary calibration: Platt sigmoid fitted on validation.
            # Isotonic was rejected as a selector because in-sample validation
            # ECE is trivially zero when fitted and scored on the same split.
            calibrators = {
                "platt_sigmoid": PlattCalibrator.fit(raw_val, y_val),
            }
            calibrator_reports: dict[str, Any] = {}
            best_cal_name = ""
            best_cal_metrics: dict[str, Any] = {}
            best_cal = None
            for cal_name, calibrator in calibrators.items():
                calibrated_val = calibrator.predict(raw_val)
                metrics = _metrics(y_val, calibrated_val)
                calibrator_reports[cal_name] = {
                    "calibrated": metrics,
                    "calibrator": calibrator.to_dict(),
                }
                if best_cal is None or (
                    metrics["log_loss"],
                    metrics["brier"],
                    cal_name,
                ) < (
                    best_cal_metrics["log_loss"],
                    best_cal_metrics["brier"],
                    best_cal_name,
                ):
                    best_cal = calibrator
                    best_cal_name = cal_name
                    best_cal_metrics = metrics
            if best_cal is None:
                raise RuntimeError(f"no calibrator fitted for {role}/{family}")
            fitted[family] = (estimator, best_cal, best_cal_metrics)
            family_reports[family] = {
                "raw": _metrics(y_val, raw_val),
                "calibrated": best_cal_metrics,
                "selected_calibrator": best_cal_name,
                "calibrators": calibrator_reports,
            }
        selected_family = min(
            family_reports,
            key=lambda name: (
                family_reports[name]["calibrated"]["log_loss"],
                family_reports[name]["calibrated"]["brier"],
                name,
            ),
        )
        estimator, calibrator, selected_metrics = fitted[selected_family]
        per_role[role] = RoleModel(
            role=role,
            family=selected_family,
            feature_names=tuple(FEATURE_NAMES),
            estimator=estimator,
            calibrator=calibrator,
            metrics=family_reports[selected_family],
        )
        training_report_roles[role] = {
            "train_rows": len(train_rows),
            "val_rows": len(val_rows),
            "train_positives": int(sum(int(v) for v in y_train)),
            "val_positives": int(sum(y_val)),
            "families": family_reports,
            "selected_family": selected_family,
            "selected_calibrator": family_reports[selected_family]["selected_calibrator"],
            "selected_metrics": selected_metrics,
        }

    x_all = np.asarray([row.features.vector() for row in train_view.rows], dtype=float)
    y_all = np.asarray([1 if row.correct else 0 for row in train_view.rows], dtype=int)
    training_data_sha = compute_training_data_sha256(x_all.tolist(), y_all.tolist())

    artifact = RouterArtifact(
        model_version=MODEL_VERSION,
        feature_schema_version=1,
        seed=SEED,
        training_data_sha256=training_data_sha,
        view_sha256=train_view.sha256,
        tau=0.5,
        models=per_role,
        model_labels=model_labels,
        model_providers=model_providers,
        policy={
            "selection_rule": "cheapest model whose calibrated P(correct) >= tau",
            "fallback": "highest calibrated probability when no role reaches tau",
            "non_inferiority_margin_accuracy_delta": NON_INFERIORITY_MARGIN,
        },
        metadata={
            "trained_on": "train",
            "calibrated_on": "val",
            "test_split_used": False,
            "model_labels": model_labels,
            "model_providers": model_providers,
        },
    )
    tau, tau_report = _select_tau(artifact, val_view.rows)
    artifact.tau = tau
    artifact.policy["tau"] = tau
    artifact_sha = artifact.save(ARTIFACT_PATH)
    tracker.write_log(ACCESS_LOG_PATH)

    report = {
        "result_kind": "ml_routing_training_and_calibration",
        "model_version": MODEL_VERSION,
        "artifact_path": str(ARTIFACT_PATH.relative_to(ROOT)),
        "artifact_sha256": artifact_sha,
        "feature_schema_version": 1,
        "feature_names": list(FEATURE_NAMES),
        "seed": SEED,
        "training_data_sha256": training_data_sha,
        "view_path": str(VIEW_PATH.relative_to(ROOT)),
        "view_sha256": train_view.sha256,
        "train_rows": len(train_view.rows),
        "val_rows": len(val_view.rows),
        "test_rows": 0,
        "test_split_access_count": tracker.test_access_count(),
        "split_access_log": str(ACCESS_LOG_PATH.relative_to(ROOT)),
        "split_access_events": tracker.events,
        "calibration": {
            "fit_split": "val",
            "method": "platt_sigmoid",
            "acceptable_criterion": "max role ECE <= 0.10 on validation split",
            "note": "ECE is measured on the same validation split used to fit calibration and is therefore optimistic; raw ECE is reported too.",
        },
        "roles": training_report_roles,
        "tau_selection": tau_report,
        "selected_tau": tau,
        "environment": environment_fingerprint(),
        "elapsed_seconds": round(time.monotonic() - started, 3),
    }
    write_json(REPORT_PATH, report)
    print(f"wrote artifact {ARTIFACT_PATH.relative_to(ROOT)} sha256={artifact_sha}")
    print(f"selected_tau={tau}")
    for role in ROLES:
        metrics = training_report_roles[role]["families"][
            training_report_roles[role]["selected_family"]
        ]["calibrated"]
        print(
            f"  {role}: {training_report_roles[role]['selected_family']} "
            f"ece={metrics['ece']} log_loss={metrics['log_loss']}"
        )
    print(f"test_split_access_count={tracker.test_access_count()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
