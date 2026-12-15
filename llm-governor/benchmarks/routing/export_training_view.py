#!/usr/bin/env python3
"""Export a committed routing_training_view snapshot from Session B results.

Session B labeled objective tasks through the gateway and wrote checker labels
into routing_history / routing_training_view. The raw committed artifacts from
that session are `benchmarks/results/2026-12-15-quality/quality_labels.jsonl`
and `benchmarks/routing/testdata/quality_tasks.jsonl`. This exporter materializes
one JSONL row per labeling run with the routing_training_view columns plus the
split/tier/task_id metadata needed for leakage-free splitting.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
PY_DIR = ROOT / "services" / "intelligence-python"
if str(PY_DIR) not in sys.path:
    sys.path.insert(0, str(PY_DIR))

from evaluation.quality.dataset import dataset_sha256, quality_eval_version  # noqa: E402
from evaluation.quality.env import environment_fingerprint, sha256_file, write_json  # noqa: E402
from routing.features import extract_features  # noqa: E402

QUALITY_DIR = ROOT / "benchmarks" / "results" / "2026-12-15-quality"
LABELS_PATH = QUALITY_DIR / "quality_labels.jsonl"
TASKS_PATH = ROOT / "benchmarks" / "routing" / "testdata" / "quality_tasks.jsonl"
MODELS_PATH = ROOT / "benchmarks" / "config" / "quality-models.json"
PRICING_PATH = ROOT / "benchmarks" / "config" / "quality-pricing.json"
OUT_DIR = ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training"
SNAPSHOT_PATH = OUT_DIR / "routing_training_view.jsonl"
MANIFEST_PATH = OUT_DIR / "manifest.json"


def max_tokens_for(task: dict[str, Any]) -> int:
    if task.get("judged"):
        return 128
    tier = int(task.get("tier", 1))
    if tier >= 4:
        return 256
    if tier == 3:
        return 128
    return 32


def main() -> int:
    tasks = {
        row["task_id"]: row
        for row in (json.loads(line) for line in TASKS_PATH.read_text().splitlines() if line.strip())
    }
    models_cfg = json.loads(MODELS_PATH.read_text())
    pricing = json.loads(PRICING_PATH.read_text())
    labels = [json.loads(line) for line in LABELS_PATH.read_text().splitlines() if line.strip()]
    provider_by_label = {
        cfg["label"]: cfg["provider"] for cfg in models_cfg["models"].values()
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, Any]] = []
    for index, row in enumerate(labels, 1):
        task = tasks[row["task_id"]]
        features = extract_features(
            task["prompt"], completion_tokens=max_tokens_for(task)
        )
        rows.append(
            {
                "event_id": row["request_id"],
                "request_id": row["request_id"],
                "tenant_id": "tenant-quality",
                "ts": "2026-12-15T00:00:00Z",
                "features": features.to_dict(),
                "selected_provider": provider_by_label.get(row["model_label"], ""),
                "chosen_model": row["model_label"],
                "strategy": "static",
                "reason": "requested_model",
                "advisor_used": False,
                "confidence": 0.0,
                "policy_version": "quality-policy-v1",
                "pricing_version": pricing["version"],
                "feature_schema_version": features.feature_schema_version,
                "prompt_tokens": row["prompt_tokens"],
                "completion_tokens": row["completion_tokens"],
                "actual_cost_micros": row["cost_micros"],
                "provider_status": 200,
                "error_kind": "",
                "retries": 0,
                "latency_total_micros": int(round(row["elapsed_ms"] * 1000)),
                "latency_time_to_first_token_micros": 0,
                "latency_provider_micros": int(round(row["elapsed_ms"] * 1000)),
                "quality_score": row["quality_score"],
                "quality_source": row["quality_source"],
                "quality_eval_version": row["quality_eval_version"],
                "task_id": row["task_id"],
                "split": row["split"],
                "tier": row["tier"],
                "model_role": row["model_role"],
            }
        )
    with SNAPSHOT_PATH.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    manifest = {
        "result_kind": "routing_training_view_export",
        "environment": environment_fingerprint(),
        "output": str(SNAPSHOT_PATH.relative_to(ROOT)),
        "output_sha256": sha256_file(SNAPSHOT_PATH),
        "rows": len(rows),
        "checker_labeled_rows": sum(1 for row in rows if row["quality_source"] == "checker"),
        "source_files": {
            str(LABELS_PATH.relative_to(ROOT)): sha256_file(LABELS_PATH),
            str(TASKS_PATH.relative_to(ROOT)): sha256_file(TASKS_PATH),
            str(MODELS_PATH.relative_to(ROOT)): sha256_file(MODELS_PATH),
            str(PRICING_PATH.relative_to(ROOT)): sha256_file(PRICING_PATH),
        },
        "dataset_sha256": dataset_sha256(TASKS_PATH),
        "quality_eval_version": quality_eval_version(TASKS_PATH),
        "feature_schema_version": 1,
        "note": (
            "routing_training_view-shaped snapshot exported from committed Session B "
            "raw results; features use the pinned typed feature extractor v1 only."
        ),
        "source_commit": environment_fingerprint()["commit_hash"],
    }
    write_json(MANIFEST_PATH, manifest)
    print(f"wrote {SNAPSHOT_PATH.relative_to(ROOT)} ({len(rows)} rows)")
    print(f"sha256={manifest['output_sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
