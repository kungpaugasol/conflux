#!/usr/bin/env python3
"""Validate Phase 8 benchmark result artifacts."""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

REQUIRED_ENV = [
    "git_commit",
    "cpu_model",
    "cpu_cores",
    "ram_bytes",
    "kernel",
    "gateway_go_version",
    "python_version",
    "cpu_governor",
    "isolation",
]


def fail(msg: str) -> None:
    print(f"verify_results: {msg}", file=sys.stderr)
    raise SystemExit(1)


def check_env(obj: dict, where: str) -> None:
    env = obj.get("environment")
    if not isinstance(env, dict):
        fail(f"{where}: missing environment fingerprint")
    for key in REQUIRED_ENV:
        if key not in env:
            fail(f"{where}: environment missing {key}")


def main() -> int:
    if len(sys.argv) != 2:
        fail("usage: verify_results.py <results-dir>")
    root = Path(sys.argv[1])
    if not root.is_dir():
        fail(f"results directory not found: {root}")
    summary_path = root / "summary.json"
    if not summary_path.exists():
        fail("summary.json missing")
    summary = json.loads(summary_path.read_text())
    check_env(summary, "summary.json")
    cells = summary.get("cells")
    if not isinstance(cells, list) or not cells:
        fail("summary.json has no cells")
    seen = set()
    for entry in cells:
        name = entry.get("file")
        if not name:
            fail("summary cell missing file link")
        path = root / name
        if not path.exists():
            fail(f"raw cell JSON missing: {name}")
        if name in seen:
            fail(f"duplicate cell file in summary: {name}")
        seen.add(name)
        cell = json.loads(path.read_text())
        check_env(cell, name)
        runs = cell.get("runs")
        if not isinstance(runs, list) or len(runs) < 5:
            fail(f"{name}: expected >=5 runs, got {0 if not isinstance(runs, list) else len(runs)}")
        if cell.get("runs_count") != len(runs):
            fail(f"{name}: runs_count mismatch")
        stability = cell.get("summary", {}).get("stability")
        if not isinstance(stability, dict) or "cv_percent" not in stability or "unstable" not in stability:
            fail(f"{name}: missing stability fields")
        cv = stability.get("cv_percent")
        if cv is not None and (math.isnan(cv) or math.isinf(cv)):
            fail(f"{name}: invalid CV")
        for run in runs:
            lg = run.get("loadgen")
            if not isinstance(lg, dict):
                fail(f"{name}: run missing loadgen payload")
            lat = lg.get("latency_ms", {})
            if lat.get("count", 0) > 0:
                for q in ("p50_ms", "p90_ms", "p99_ms", "p999_ms"):
                    v = lat.get(q)
                    if not isinstance(v, (int, float)) or math.isnan(v) or math.isinf(v):
                        fail(f"{name}: invalid latency {q}")
    for path in root.glob("*.json"):
        if path.name == "summary.json":
            continue
        obj = json.loads(path.read_text())
        check_env(obj, path.name)
    print(f"verify_results: ok ({len(seen)} cells, {len(list(root.glob('*.json')))} json files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
