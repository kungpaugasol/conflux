#!/usr/bin/env python3
"""Ablation: deterministic vs heuristic-v0 vs calibrated ML advisor latency.

Reuses committed Session A C4/C5 performance cells for the live harness
comparison (deterministic routing vs heuristic-v0 advisor) and measures the
in-process advisor decision latency of the calibrated ML artifact against
heuristic-v0 over validation-split typed features. No test-split labels are
read here.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
PY_DIR = ROOT / "services" / "intelligence-python"
if str(PY_DIR) not in sys.path:
    sys.path.insert(0, str(PY_DIR))

from evaluation.quality.env import environment_fingerprint, median_min_max, write_json  # noqa: E402
from routing.inference import Predictor, SklearnArtifactLoader  # noqa: E402
from routing.models.artifact import ROLES, RouterArtifact  # noqa: E402
from training.pipelines.view import SplitAccessTracker, load_view  # noqa: E402

PERF_DIR = ROOT / "benchmarks" / "results" / "2026-12-14-perf"
RESULTS_DIR = ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-router"
EVAL_PATH = RESULTS_DIR / "evaluation.json"
VIEW_PATH = (
    ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training"
    / "routing_training_view.jsonl"
)
ARTIFACT_PATH = (
    ROOT / "services" / "intelligence-python" / "routing" / "models" / "artifacts"
    / "ml-router-v1.json"
)
OUT_PATH = RESULTS_DIR / "ablation.json"


def _live_c4_c5() -> dict[str, Any]:
    pairs = []
    for c4_path in sorted(PERF_DIR.glob("C4-*.json")):
        c5_path = PERF_DIR / c4_path.name.replace("C4-", "C5-", 1)
        if not c5_path.exists():
            continue
        c4 = json.loads(c4_path.read_text(encoding="utf-8"))
        c5 = json.loads(c5_path.read_text(encoding="utf-8"))
        c4_sum = c4["summary"]
        c5_sum = c5["summary"]
        metrics = {
            "workload": c4.get("workload"),
            "target_rps": c4.get("target_rps"),
            "c4_file": str(c4_path.relative_to(ROOT)),
            "c5_file": str(c5_path.relative_to(ROOT)),
            "c4_p50_ms_median": c4_sum["latency_ms"]["p50_ms"]["median"],
            "c5_p50_ms_median": c5_sum["latency_ms"]["p50_ms"]["median"],
            "p50_delta_ms": round(
                c5_sum["latency_ms"]["p50_ms"]["median"]
                - c4_sum["latency_ms"]["p50_ms"]["median"],
                3,
            ),
            "c4_p99_ms_median": c4_sum["latency_ms"]["p99_ms"]["median"],
            "c5_p99_ms_median": c5_sum["latency_ms"]["p99_ms"]["median"],
            "p99_delta_ms": round(
                c5_sum["latency_ms"]["p99_ms"]["median"]
                - c4_sum["latency_ms"]["p99_ms"]["median"],
                3,
            ),
            "c4_achieved_rps_median": c4_sum["achieved_rps"]["median"],
            "c5_achieved_rps_median": c5_sum["achieved_rps"]["median"],
            "c5_intelligence_fallback_rate_median": c5_sum.get(
                "intelligence_fallback_rate", {}
            ).get("median"),
        }
        pairs.append(metrics)
    if not pairs:
        raise RuntimeError("no matched C4/C5 Session A cells found")
    p50_deltas = [row["p50_delta_ms"] for row in pairs]
    p99_deltas = [row["p99_delta_ms"] for row in pairs]
    return {
        "description": (
            "Session A configuration C4 (deterministic routing) versus C5 "
            "(C4 + heuristic-v0 ML-assisted advisor) on matched workload/RPS cells"
        ),
        "matched_cells": len(pairs),
        "pairs": pairs,
        "summary": {
            "p50_delta_ms": median_min_max(p50_deltas),
            "p99_delta_ms": median_min_max(p99_deltas),
        },
        "source_hint": "benchmarks/results/2026-12-14-perf/C4-* and C5-*",
    }


def _microbench() -> dict[str, Any]:
    tracker = SplitAccessTracker()
    val_view = load_view(
        VIEW_PATH,
        split="val",
        purpose="ablation_advisor_latency_features",
        tracker=tracker,
    )
    artifact = RouterArtifact.load(ARTIFACT_PATH)
    tasks: dict[str, dict[str, Any]] = {}
    for row in val_view.rows:
        tasks.setdefault(row.task_id, row.features)
    task_ids = sorted(tasks)
    candidates = [
        {
            "provider": artifact.model_providers[role],
            "model": artifact.model_labels[role],
            "est_cost_micro_usd": 10 + index,
            "context_limit": 32768,
        }
        for index, role in enumerate(ROLES)
    ]
    heuristic = Predictor()
    ml = Predictor(artifact_loader=SklearnArtifactLoader(), artifact=artifact)
    repetitions = 2000
    results: dict[str, Any] = {}
    for name, predictor in (("heuristic-v0", heuristic), ("ml-calibrated", ml)):
        samples_us: list[float] = []
        model_versions = set()
        for idx in range(repetitions):
            features = tasks[task_ids[idx % len(task_ids)]].to_dict()
            started = time.perf_counter()
            decision = predictor.recommend(features, candidates)
            elapsed = (time.perf_counter() - started) * 1_000_000.0
            samples_us.append(elapsed)
            model_versions.add(
                f"{decision.model_version.name}/{decision.model_version.version}"
            )
        ordered = sorted(samples_us)

        def pct(q: float) -> float:
            index = min(
                len(ordered) - 1,
                max(0, int(q * (len(ordered) - 1))),
            )
            return round(ordered[index], 3)

        results[name] = {
            "model_version": sorted(model_versions)[0],
            "samples": repetitions,
            "p50_us": pct(0.50),
            "p90_us": pct(0.90),
            "p99_us": pct(0.99),
            "max_us": round(ordered[-1], 3),
        }
    results["p50_ratio_ml_over_heuristic"] = round(
        results["ml-calibrated"]["p50_us"] / results["heuristic-v0"]["p50_us"], 3
    )
    results["note"] = (
        "In-process Predictor.recommend latency over validation typed features; "
        "does not include gRPC transport or gateway overhead. Live gateway "
        "heuristic-v0 cost is the C5-C4 Session A comparison above."
    )
    return results


def main() -> int:
    live = _live_c4_c5()
    micro = _microbench()
    evaluation = json.loads(EVAL_PATH.read_text(encoding="utf-8"))
    experiment = {
        "result_kind": "c5_routing_ablation",
        "environment": environment_fingerprint(),
        "arms": {
            "deterministic": {
                "source": "Session A C4 cells",
                "latency": live["pairs"],
                "quality_cost_reference": {
                    strategy: {
                        "accuracy": evaluation["strategies"][strategy]["accuracy"],
                        "synthetic_cost_micros": evaluation["strategies"][strategy][
                            "synthetic_cost_micros"
                        ],
                    }
                    for strategy in ("always-medium",)
                },
            },
            "heuristic-v0": {
                "source": "Session A C5 cells + in-process microbenchmark",
                "live_vs_deterministic": live,
                "advisor_decision_latency": micro["heuristic-v0"],
            },
            "ml-calibrated": {
                "source": "Offline replay evaluation + in-process advisor microbenchmark",
                "offline_quality_cost": {
                    "accuracy": evaluation["strategies"]["ml-calibrated"]["accuracy"],
                    "synthetic_cost_micros": evaluation["strategies"]["ml-calibrated"][
                        "synthetic_cost_micros"
                    ],
                    "decision": evaluation["decision"],
                },
                "advisor_decision_latency": micro["ml-calibrated"],
                "live_c5_cell_not_measured": (
                    "Session A predates the ML artifact; no live C5 cell with the "
                    "calibrated artifact was run, so no live ML strategy latency is claimed."
                ),
            },
        },
        "advisor_decision_latency_comparison": micro,
        "live_c5_vs_deterministic_summary": live["summary"],
        "source_commit": environment_fingerprint()["commit_hash"],
    }
    write_json(OUT_PATH, experiment)
    print(f"wrote {OUT_PATH.relative_to(ROOT)}")
    print(
        f"matched C4/C5 cells={live['matched_cells']} "
        f"p50_delta_ms={live['summary']['p50_delta_ms']}"
    )
    print(
        f"in-process p50 us: heuristic-v0={micro['heuristic-v0']['p50_us']} "
        f"ml-calibrated={micro['ml-calibrated']['p50_us']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
