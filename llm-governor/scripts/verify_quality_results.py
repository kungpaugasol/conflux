#!/usr/bin/env python3
"""Validate committed Phase 8 quality benchmark result files without running models."""

from __future__ import annotations

import json
import sys
from pathlib import Path

REQUIRED_ENV = {"commit_hash", "cpu_model", "cores", "ram_bytes", "kernel", "go_version", "python_version", "cpu_governor", "container_limits"}
SYNTHETIC = "synthetic, tier-proportional, not real vendor pricing"


def fail(message: str) -> None:
    print(f"verify-quality-results: {message}", file=sys.stderr)
    raise SystemExit(1)


def check_env(payload: dict, path: Path) -> None:
    env = payload.get("environment")
    if not isinstance(env, dict):
        fail(f"{path}: missing environment fingerprint")
    missing = REQUIRED_ENV - set(env)
    if missing:
        fail(f"{path}: environment missing {sorted(missing)}")


def main() -> None:
    if len(sys.argv) != 2:
        fail("usage: verify_quality_results.py <results-dir>")
    root = Path(sys.argv[1])
    if not root.is_dir():
        fail(f"results directory missing: {root}")
    required = [
        "labeling.json", "judge_pairwise.json", "baselines.json", "pareto.json",
        "exact_cache.json", "semantic_cache.json", "semantic_false_hits.json", "manifest.json",
    ]
    for name in required:
        if not (root / name).is_file():
            fail(f"missing required result file: {name}")
    json_files = list(root.glob("*.json"))
    if not json_files:
        fail("no JSON result files")
    for path in json_files:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            fail(f"{path}: invalid JSON: {exc}")
        check_env(payload, path)
        if path.name in {"labeling.json", "judge_pairwise.json"}:
            continue
        if path.name not in {"manifest.json"} and "pricing_basis" in payload:
            if payload["pricing_basis"] != SYNTHETIC:
                fail(f"{path}: synthetic pricing label missing or wrong")
    labeling = json.loads((root / "labeling.json").read_text())
    if not labeling.get("coverage_assertion", {}).get("passed"):
        fail("labeling coverage assertion not passed")
    splits = labeling.get("coverage", {}).get("splits", {})
    if set(splits) != {"train", "val", "test"}:
        fail(f"labeling splits incomplete: {splits}")
    pareto = json.loads((root / "pareto.json").read_text())
    if not pareto.get("oracle") or not pareto.get("points"):
        fail("pareto.json missing oracle or points")
    if pareto.get("pricing_basis") != SYNTHETIC:
        fail("pareto.json missing synthetic pricing label")
    baselines = json.loads((root / "baselines.json").read_text())
    if len(baselines.get("strategies", {})) < 5:
        fail("expected at least five strategy baselines")
    for name, item in baselines["strategies"].items():
        lat = item.get("latency", {})
        runs = lat.get("runs", [])
        if len(runs) < 5:
            fail(f"strategy {name}: fewer than 5 latency runs")
        if lat.get("p50_ms", {}).get("unstable") != (lat.get("p50_ms", {}).get("cv_pct", 0) > 10):
            fail(f"strategy {name}: unstable flag inconsistent")
        if "histogram" not in runs[0]:
            fail(f"strategy {name}: HDR histogram missing")
        if not item.get("cost_basis"):
            fail(f"strategy {name}: synthetic cost label missing")
    exact = json.loads((root / "exact_cache.json").read_text())
    if exact.get("sample_size") != 100 or not exact.get("all_assertions_passed"):
        fail("exact cache assertions not passed or sample size != 100")
    sem = json.loads((root / "semantic_cache.json").read_text())
    if set(item["threshold"] for item in sem.get("results", [])) != {0.9, 0.95, 0.98}:
        fail("semantic threshold sweep incomplete")
    for item in sem["results"]:
        if "false_hit_rate" not in item or "hit_answer_correctness" not in item:
            fail(f"semantic threshold {item['threshold']}: missing truth metrics")
        lat = item["latency"]
        if len(lat["hit"]["runs"]) < 5 or len(lat["miss"]["runs"]) < 5:
            fail(f"semantic threshold {item['threshold']}: fewer than 5 latency runs")
        if "cost_basis" not in item or item["cost_basis"] != SYNTHETIC:
            fail(f"semantic threshold {item['threshold']}: synthetic cost label missing")
    hits = json.loads((root / "semantic_false_hits.json").read_text())
    if not hits.get("rows"):
        fail("semantic false-hit table missing rows")
    manifest = json.loads((root / "manifest.json").read_text())
    if len(manifest.get("files", [])) < 10:
        fail("manifest file list too short")
    print(f"verify-quality-results: ok ({len(json_files)} JSON files)")


if __name__ == "__main__":
    main()
