"""Offline replay evaluation of calibrated ML routing against baselines.

Train/calibration/threshold selection happen in training.pipelines.train (train
and val splits only). This module touches the test split exactly once for the
final report and writes a split-access log proving the single access.
"""

from __future__ import annotations

import json
import math
import random
import sys
import time
from pathlib import Path
from typing import Any

SERVICE_ROOT = Path(__file__).resolve().parents[2]
if str(SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVICE_ROOT))

from evaluation.quality.env import environment_fingerprint, wilson_interval, write_json
from routing.inference import Predictor, SklearnArtifactLoader
from routing.models.artifact import ROLES, RouterArtifact
from training.pipelines.view import SplitAccessTracker, TrainingRow, load_view

ROOT = Path(__file__).resolve().parents[4]
RESULTS_DIR = ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-router"
VIEW_PATH = (
    ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training"
    / "routing_training_view.jsonl"
)
ARTIFACT_PATH = (
    ROOT / "services" / "intelligence-python" / "routing" / "models" / "artifacts"
    / "ml-router-v1.json"
)
TRAINING_REPORT_PATH = (
    ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training"
    / "training_report.json"
)
QUALITY_BASELINES_PATH = (
    ROOT / "benchmarks" / "results" / "2026-12-15-quality" / "baselines.json"
)
HEURISTICS_PATH = ROOT / "benchmarks" / "config" / "quality-heuristics.json"
MODELS_CFG_PATH = ROOT / "benchmarks" / "config" / "quality-models.json"
PRICING_CFG_PATH = ROOT / "benchmarks" / "config" / "quality-pricing.json"
ACCESS_LOG_PATH = RESULTS_DIR / "test_split_access.log"
TEST_ACCESS_LOG_PATH = RESULTS_DIR / "test_split_access.jsonl"
EVAL_PATH = RESULTS_DIR / "evaluation.json"
BOOTSTRAP_RESAMPLES = 10_000
BOOTSTRAP_SEED = 20261215
NON_INFERIORITY_MARGIN = -0.02
CALIBRATION_ECE_CRITERION = 0.10
DETERMINISTIC_STRATEGIES = (
    "always-small",
    "always-medium",
    "always-large",
    "cheapest-eligible",
    "tier-rule",
)


def _tasks_from_rows(rows: list[TrainingRow]) -> dict[str, dict[str, Any]]:
    tasks: dict[str, dict[str, Any]] = {}
    for row in rows:
        task = tasks.setdefault(
            row.task_id,
            {
                "task_id": row.task_id,
                "tier": row.tier,
                "features": row.features,
                "roles": {},
            },
        )
        task["roles"][row.model_role] = {
            "row": row,
            "cost_micros": row.cost_micros,
            "correct": 1 if row.correct else 0,
        }
    complete = {}
    for task_id, task in tasks.items():
        if all(role in task["roles"] for role in ROLES):
            complete[task_id] = task
    return complete


def _select_static_role(
    strategy: str,
    task: dict[str, Any],
    heuristics: dict[str, Any],
    pricing: dict[str, Any],
    model_labels: dict[str, str],
) -> str:
    cfg = heuristics["strategies"][strategy]
    kind = cfg["kind"]
    if kind == "always":
        return str(cfg["role"])
    if kind == "tier_rule":
        return str(cfg["mapping"][str(task["tier"])])
    if kind == "cheapest_eligible":
        candidates = []
        for role, role_cfg in pricing["models"].items():
            label = role_cfg.get("model", role)
            max_tier = int(
                next(
                    (
                        cfg_role.get("max_tier", 1)
                        for cfg_role in json.loads(MODELS_CFG_PATH.read_text())[
                            "models"
                        ].values()
                        if cfg_role["label"] == label
                    ),
                    1,
                )
            )
            if max_tier >= int(task["tier"]):
                price_score = int(
                    role_cfg["input_microdollars_per_million_tokens"]
                ) + int(role_cfg["output_microdollars_per_million_tokens"])
                candidates.append((price_score, label, role))
        if not candidates:
            raise RuntimeError(f"no eligible model for tier {task['tier']}")
        chosen_label = min(candidates)[1]
        for role, label in model_labels.items():
            if label == chosen_label:
                return role
        raise RuntimeError(f"cannot map eligible model {chosen_label} to role")
    raise ValueError(f"unknown strategy kind {kind}")


def _evaluate_strategy(
    strategy: str,
    tasks: dict[str, dict[str, Any]],
    *,
    heuristics: dict[str, Any],
    pricing: dict[str, Any],
    model_labels: dict[str, str],
    artifact: RouterArtifact | None = None,
) -> dict[str, Any]:
    correct_total = 0
    cost_total = 0
    role_counts = {role: 0 for role in ROLES}
    per_task = []
    for task_id in sorted(tasks):
        task = tasks[task_id]
        if strategy == "ml-calibrated":
            assert artifact is not None
            probs = artifact.probabilities(task["features"])
            costs = {
                role: task["roles"][role]["cost_micros"] for role in ROLES
            }
            decision = artifact.select_role(probs, costs, tau=artifact.tau)
            role = decision["role"]
        else:
            role = _select_static_role(
                strategy, task, heuristics, pricing, model_labels
            )
        chosen = task["roles"][role]
        correct_total += int(chosen["correct"])
        cost_total += int(chosen["cost_micros"])
        role_counts[role] += 1
        per_task.append(
            {
                "task_id": task_id,
                "role": role,
                "cost_micros": int(chosen["cost_micros"]),
                "correct": int(chosen["correct"]),
            }
        )
    n = len(tasks)
    return {
        "strategy": strategy,
        "tasks": n,
        "correct": correct_total,
        "accuracy": wilson_interval(correct_total, n),
        "synthetic_cost_micros": cost_total,
        "synthetic_cost_per_task_micros": round(cost_total / n, 3),
        "role_counts": role_counts,
        "per_task": per_task,
        "cost_basis": "synthetic, tier-proportional, not real vendor pricing",
        "cost_synthetic": True,
    }


def _evaluate_oracle(tasks: dict[str, dict[str, Any]]) -> dict[str, Any]:
    solved = 0
    cost_total = 0
    per_task = []
    for task_id in sorted(tasks):
        task = tasks[task_id]
        correct_roles = [
            (task["roles"][role]["cost_micros"], role)
            for role in ROLES
            if task["roles"][role]["correct"] == 1
        ]
        if correct_roles:
            cost, role = min(correct_roles)
            solved += 1
            cost_total += int(cost)
            per_task.append(
                {"task_id": task_id, "role": role, "cost_micros": cost, "correct": 1}
            )
        else:
            per_task.append(
                {"task_id": task_id, "role": None, "cost_micros": None, "correct": 0}
            )
    n = len(tasks)
    return {
        "strategy": "oracle",
        "definition": "per task, cheapest model whose checker score is 1; unsolved tasks have no correct model",
        "tasks": n,
        "solved": solved,
        "accuracy": wilson_interval(solved, n),
        "synthetic_cost_micros": cost_total,
        "synthetic_cost_per_solved_task_micros": round(cost_total / solved, 3)
        if solved
        else None,
        "role_counts": {
            role: sum(1 for row in per_task if row["role"] == role) for role in ROLES
        },
        "per_task": per_task,
        "cost_basis": "synthetic, tier-proportional, not real vendor pricing",
        "cost_synthetic": True,
    }


def _percentile(sorted_values: list[float], q: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, math.floor(q * (len(sorted_values) - 1))))
    return sorted_values[idx]


def _bootstrap_and_mcnemar(
    ml: dict[str, Any], baseline: dict[str, Any], *, margin: float
) -> dict[str, Any]:
    ml_by_task = {row["task_id"]: row for row in ml["per_task"]}
    base_by_task = {row["task_id"]: row for row in baseline["per_task"]}
    task_ids = sorted(set(ml_by_task) & set(base_by_task))
    cost_diffs = [
        float(ml_by_task[t]["cost_micros"] - base_by_task[t]["cost_micros"])
        for t in task_ids
    ]
    acc_diffs = [
        float(ml_by_task[t]["correct"] - base_by_task[t]["correct"])
        for t in task_ids
    ]
    n = len(task_ids)
    rng = random.Random(BOOTSTRAP_SEED)
    cost_means = []
    acc_means = []
    for _ in range(BOOTSTRAP_RESAMPLES):
        cost_sum = 0.0
        acc_sum = 0.0
        for _ in range(n):
            idx = rng.randrange(n)
            cost_sum += cost_diffs[idx]
            acc_sum += acc_diffs[idx]
        cost_means.append(cost_sum / n)
        acc_means.append(acc_sum / n)
    cost_sorted = sorted(cost_means)
    acc_sorted = sorted(acc_means)
    observed_cost = sum(cost_diffs) / n
    observed_acc = sum(acc_diffs) / n
    cost_ci = [_percentile(cost_sorted, 0.025), _percentile(cost_sorted, 0.975)]
    acc_ci = [_percentile(acc_sorted, 0.025), _percentile(acc_sorted, 0.975)]
    b = sum(
        1
        for t in task_ids
        if ml_by_task[t]["correct"] == 1 and base_by_task[t]["correct"] == 0
    )
    c = sum(
        1
        for t in task_ids
        if ml_by_task[t]["correct"] == 0 and base_by_task[t]["correct"] == 1
    )
    discordant = b + c
    if discordant == 0:
        mcnemar_p = 1.0
    else:
        tail = sum(
            math.comb(discordant, k) for k in range(min(b, c) + 1)
        ) / (2**discordant)
        mcnemar_p = min(1.0, 2.0 * tail)
    return {
        "baseline_strategy": baseline["strategy"],
        "tasks": n,
        "method": "paired task-level bootstrap over replay tasks",
        "resamples": BOOTSTRAP_RESAMPLES,
        "seed": BOOTSTRAP_SEED,
        "predeclared_non_inferiority_margin_accuracy_delta": margin,
        "cost_difference_micro_usd": {
            "definition": "ml-calibrated minus baseline per-task cost; negative favors ML",
            "observed_mean": round(observed_cost, 6),
            "observed_total": round(sum(cost_diffs), 6),
            "ci95_low": round(cost_ci[0], 6),
            "ci95_high": round(cost_ci[1], 6),
            "ci_excludes_zero": bool(cost_ci[0] > 0 or cost_ci[1] < 0),
            "cost_reduction_significant": bool(cost_ci[1] < 0),
        },
        "accuracy_difference": {
            "definition": "ml-calibrated minus baseline per-task correctness",
            "observed_mean": round(observed_acc, 6),
            "ci95_low": round(acc_ci[0], 6),
            "ci95_high": round(acc_ci[1], 6),
            "non_inferiority_pass": bool(acc_ci[0] > margin),
            "test": "95% paired-bootstrap CI lower bound > predeclared margin",
        },
        "mcnemar": {
            "ml_correct_baseline_wrong": b,
            "ml_wrong_baseline_correct": c,
            "discordant_pairs": discordant,
            "exact_two_sided_p_value": round(mcnemar_p, 6),
            "method": "exact binomial test on discordant pairs",
        },
    }


def _measure_ml_decision_latency(
    artifact: RouterArtifact, tasks: dict[str, dict[str, Any]], repeats: int = 2000
) -> dict[str, Any]:
    predictor = Predictor(
        artifact_loader=SklearnArtifactLoader(), artifact=artifact
    )
    task_ids = sorted(tasks)
    candidates = [
        {
            "provider": artifact.model_providers[role],
            "model": artifact.model_labels[role],
            "est_cost_micro_usd": 10,
            "context_limit": 32768,
        }
        for role in ROLES
    ]
    samples_ms: list[float] = []
    for idx in range(repeats):
        task = tasks[task_ids[idx % len(task_ids)]]
        features = task["features"].to_dict()
        started = time.perf_counter()
        predictor.recommend(features, candidates)
        samples_ms.append((time.perf_counter() - started) * 1000.0)
    samples_ms.sort()

    def pct(q: float) -> float:
        return round(_percentile(samples_ms, q), 4)

    return {
        "method": "in-process Predictor.recommend wall clock, repeated over replay tasks",
        "samples": repeats,
        "p50_ms": pct(0.50),
        "p90_ms": pct(0.90),
        "p99_ms": pct(0.99),
        "max_ms": round(samples_ms[-1], 4),
        "warmup_note": "in-process arm supports deterministic artifact loading; no network RPC",
    }


def _pareto_position(
    strategies: dict[str, dict[str, Any]], oracle: dict[str, Any]
) -> dict[str, Any]:
    implementable = list(strategies)
    positions: dict[str, Any] = {}
    for name in implementable:
        point = strategies[name]
        dominated_by = []
        for other in implementable:
            if other == name:
                continue
            other_point = strategies[other]
            if (
                other_point["accuracy"]["rate"] >= point["accuracy"]["rate"]
                and other_point["synthetic_cost_micros"]
                <= point["synthetic_cost_micros"]
                and (
                    other_point["accuracy"]["rate"] > point["accuracy"]["rate"]
                    or other_point["synthetic_cost_micros"]
                    < point["synthetic_cost_micros"]
                )
            ):
                dominated_by.append(other)
        oracle_dominates = (
            oracle["accuracy"]["rate"] >= point["accuracy"]["rate"]
            and oracle["synthetic_cost_micros"] <= point["synthetic_cost_micros"]
            and (
                oracle["accuracy"]["rate"] > point["accuracy"]["rate"]
                or oracle["synthetic_cost_micros"] < point["synthetic_cost_micros"]
            )
        )
        positions[name] = {
            "pareto_frontier_among_strategies": len(dominated_by) == 0,
            "dominated_by": dominated_by,
            "oracle_dominates": bool(oracle_dominates),
        }
    return positions


def main() -> int:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    tracker = SplitAccessTracker()
    val_view = load_view(
        VIEW_PATH,
        split="val",
        purpose="validation_best_baseline_selection",
        tracker=tracker,
    )
    test_view = load_view(
        VIEW_PATH,
        split="test",
        purpose="final_evaluation",
        tracker=tracker,
    )
    if tracker.test_access_count() != 1:
        raise RuntimeError("final evaluation must access the test split exactly once")
    tracker.write_log(ACCESS_LOG_PATH)
    tracker.write_log(TEST_ACCESS_LOG_PATH)

    artifact = RouterArtifact.load(ARTIFACT_PATH)
    heuristics = json.loads(HEURISTICS_PATH.read_text(encoding="utf-8"))
    pricing = json.loads(PRICING_CFG_PATH.read_text(encoding="utf-8"))
    models_cfg = json.loads(MODELS_CFG_PATH.read_text(encoding="utf-8"))
    model_labels = {
        role: str(models_cfg["models"][role]["label"]) for role in ROLES
    }
    session_b_baselines = json.loads(QUALITY_BASELINES_PATH.read_text(encoding="utf-8"))
    training_report = json.loads(TRAINING_REPORT_PATH.read_text(encoding="utf-8"))

    val_tasks = _tasks_from_rows(val_view.rows)
    val_metrics = {
        name: _evaluate_strategy(
            name,
            val_tasks,
            heuristics=heuristics,
            pricing=pricing,
            model_labels=model_labels,
        )
        for name in DETERMINISTIC_STRATEGIES
    }
    val_best = min(
        val_metrics,
        key=lambda name: (
            -val_metrics[name]["accuracy"]["rate"],
            val_metrics[name]["synthetic_cost_micros"],
            name,
        ),
    )
    test_tasks = _tasks_from_rows(test_view.rows)
    strategies: dict[str, dict[str, Any]] = {}
    for name in DETERMINISTIC_STRATEGIES:
        strategies[name] = _evaluate_strategy(
            name,
            test_tasks,
            heuristics=heuristics,
            pricing=pricing,
            model_labels=model_labels,
        )
    strategies["ml-calibrated"] = _evaluate_strategy(
        "ml-calibrated",
        test_tasks,
        heuristics=heuristics,
        pricing=pricing,
        model_labels=model_labels,
        artifact=artifact,
    )
    oracle = _evaluate_oracle(test_tasks)

    for name, metrics in strategies.items():
        latency: dict[str, Any] = {}
        if name in session_b_baselines["strategies"]:
            session_latency_block = session_b_baselines["strategies"][name]["latency"]
            latency = {
                "p50_ms_median": session_latency_block["p50_ms"]["median"],
                "p50_ms_min": session_latency_block["p50_ms"]["min"],
                "p50_ms_max": session_latency_block["p50_ms"]["max"],
                "p99_ms_median": session_latency_block["p99_ms"]["median"],
                "p99_ms_min": session_latency_block["p99_ms"]["min"],
                "p99_ms_max": session_latency_block["p99_ms"]["max"],
                "unstable": session_latency_block["p50_ms"].get("unstable", False),
                "source": "benchmarks/results/2026-12-15-quality/baselines.json",
                "method": "open-loop constant-arrival-rate at 4 rps, HDR base-2, warmup discarded, 5 runs",
            }
        elif name == "ml-calibrated":
            decision_latency = _measure_ml_decision_latency(artifact, test_tasks)
            role_p50 = {
                role: session_b_baselines["strategies"][f"always-{role}"]["latency"][
                    "p50_ms"
                ]["median"]
                for role in ROLES
            }
            role_p99 = {
                role: session_b_baselines["strategies"][f"always-{role}"]["latency"][
                    "p99_ms"
                ]["median"]
                for role in ROLES
            }
            counts = metrics["role_counts"]
            total = max(1, sum(counts.values()))
            latency = {
                "p50_ms_median": round(
                    sum(role_p50[r] * counts[r] for r in ROLES) / total, 3
                ),
                "p99_ms_median": round(
                    sum(role_p99[r] * counts[r] for r in ROLES) / total, 3
                ),
                "unstable": False,
                "source": "derived from Session B always-role latency weighted by test role counts",
                "method": "weighted composition of per-role open-loop latency; not a live ML-strategy RTT",
                "advisor_decision_latency": decision_latency,
            }
        metrics["latency"] = latency
    pareto = _pareto_position(strategies, oracle)
    for name, point in pareto.items():
        strategies[name]["pareto"] = point

    baseline = strategies[val_best]
    bootstrap = _bootstrap_and_mcnemar(
        strategies["ml-calibrated"], baseline, margin=NON_INFERIORITY_MARGIN
    )

    selected_ece = {
        role: training_report["roles"][role]["selected_metrics"]["ece"]
        for role in ROLES
    }
    max_ece = max(selected_ece.values())
    calibration_acceptable = max_ece <= CALIBRATION_ECE_CRITERION
    promotion_conditions = {
        "cost_reduction_ci_excludes_zero": bootstrap["cost_difference_micro_usd"][
            "cost_reduction_significant"
        ],
        "non_inferiority_pass": bootstrap["accuracy_difference"][
            "non_inferiority_pass"
        ],
        "calibration_acceptable": calibration_acceptable,
    }
    promoted = all(promotion_conditions.values())

    result = {
        "result_kind": "offline_router_replay_evaluation",
        "environment": environment_fingerprint(),
        "artifact_path": str(ARTIFACT_PATH.relative_to(ROOT)),
        "model_version": artifact.model_version,
        "artifact_training_data_sha256": artifact.training_data_sha256,
        "view_sha256": test_view.sha256,
        "feature_schema_version": artifact.feature_schema_version,
        "selected_tau": artifact.tau,
        "tau_selected_on": "val",
        "predeclared_settings": {
            "non_inferiority_margin_accuracy_delta": NON_INFERIORITY_MARGIN,
            "calibration_ece_criterion": CALIBRATION_ECE_CRITERION,
            "bootstrap_resamples": BOOTSTRAP_RESAMPLES,
            "bootstrap_seed": BOOTSTRAP_SEED,
            "best_deterministic_baseline_rule": "highest validation accuracy, tie lowest validation cost",
        },
        "test_split_usage": {
            "access_count": tracker.test_access_count(),
            "access_log": str(ACCESS_LOG_PATH.relative_to(ROOT)),
            "access_log_jsonl": str(TEST_ACCESS_LOG_PATH.relative_to(ROOT)),
            "events": tracker.events,
        },
        "validation_baseline_selection": {
            "selected_best_deterministic": val_best,
            "strategies": {
                name: {
                    "accuracy": m["accuracy"],
                    "synthetic_cost_micros": m["synthetic_cost_micros"],
                }
                for name, m in val_metrics.items()
            },
        },
        "test_tasks": len(test_tasks),
        "strategies": strategies,
        "oracle": oracle,
        "paired_comparison": bootstrap,
        "calibration": {
            "ece_by_role": selected_ece,
            "max_ece": max_ece,
            "criterion": CALIBRATION_ECE_CRITERION,
            "acceptable": calibration_acceptable,
            "reliability_curves_source": str(TRAINING_REPORT_PATH.relative_to(ROOT)),
            "note": "calibration fitted on validation split; ECE measured on the same validation split is optimistic",
        },
        "promotion_conditions": promotion_conditions,
        "decision": "promote_to_ml_eligible" if promoted else "not_promoted",
        "cost_basis": "synthetic, tier-proportional, not real vendor pricing",
        "cost_synthetic": True,
        "limitations": [
            "single machine",
            "offline replay over authored checker tasks, not live traffic",
            "local models with synthetic tier-proportional prices",
            "ML strategy latency is derived from per-role Session B latency, not a live ML RTT",
        ],
    }
    write_json(EVAL_PATH, result)
    print(f"wrote {EVAL_PATH.relative_to(ROOT)}")
    print(
        f"ml accuracy={strategies['ml-calibrated']['accuracy']['rate']} "
        f"cost={strategies['ml-calibrated']['synthetic_cost_micros']}"
    )
    print(
        f"baseline={baseline['strategy']} accuracy={baseline['accuracy']['rate']} "
        f"cost={baseline['synthetic_cost_micros']}"
    )
    print(f"decision={result['decision']} max_ece={max_ece}")
    print(f"test_split_access_count={tracker.test_access_count()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
