from __future__ import annotations

import hashlib
import json
import math
import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[4]
SYNTHETIC_LABEL = "synthetic, tier-proportional, not real vendor pricing"


def _read(path: str) -> str | None:
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return None


def _cmd(args: list[str]) -> str | None:
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=5, check=False)
        if result.returncode == 0:
            return result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def git_state() -> dict[str, Any]:
    commit = _cmd(["git", "-C", str(ROOT), "rev-parse", "HEAD"]) or "unknown"
    status = _cmd(["git", "-C", str(ROOT), "status", "--porcelain", "--untracked-files=no"]) or ""
    return {"commit": commit, "tracked_tree_clean": status == "", "tracked_changes": status.splitlines()}


def environment_fingerprint() -> dict[str, Any]:
    cpu_model = None
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break
    except OSError:
        cpu_model = None
    governor = _read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor")
    mem_total = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                mem_total = int(line.split()[1]) * 1024
                break
    except OSError:
        pass
    cgroup = {}
    for key, path in {
        "memory_max": "/sys/fs/cgroup/memory.max",
        "memory_current": "/sys/fs/cgroup/memory.current",
        "cpu_max": "/sys/fs/cgroup/cpu.max",
        "pids_max": "/sys/fs/cgroup/pids.max",
    }.items():
        cgroup[key] = _read(path) or "unavailable"
    return {
        "commit_hash": git_state()["commit"],
        "tracked_tree_clean": git_state()["tracked_tree_clean"],
        "cpu_model": cpu_model or _cmd(["lscpu"]) or "unknown",
        "cores": os.cpu_count(),
        "ram_bytes": mem_total,
        "kernel": platform.release(),
        "platform": platform.platform(),
        "go_version": _cmd(["go", "version"]) or "unavailable",
        "python_version": sys.version.split()[0],
        "python_executable": sys.executable,
        "cpu_governor": governor or "unavailable",
        "container_limits": cgroup,
        "docker_version": _cmd(["docker", "version", "--format", "{{.Server.Version}}"]) or "unavailable",
    }


def wilson_interval(successes: int, trials: int, z: float = 1.959963984540054) -> dict[str, float]:
    if trials <= 0:
        return {"rate": 0.0, "low": 0.0, "high": 1.0, "successes": successes, "trials": trials}
    rate = successes / trials
    denom = 1.0 + z * z / trials
    center = (rate + z * z / (2 * trials)) / denom
    margin = z * math.sqrt((rate * (1 - rate) + z * z / (4 * trials)) / trials) / denom
    return {
        "rate": round(rate, 6),
        "low": round(max(0.0, center - margin), 6),
        "high": round(min(1.0, center + margin), 6),
        "successes": successes,
        "trials": trials,
    }


def median_min_max(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"median": None, "min": None, "max": None, "cv_pct": None}
    ordered = sorted(values)
    n = len(ordered)
    median = ordered[n // 2] if n % 2 == 1 else (ordered[n // 2 - 1] + ordered[n // 2]) / 2.0
    mean = sum(ordered) / n
    variance = sum((v - mean) ** 2 for v in ordered) / n if n > 1 else 0.0
    cv = (math.sqrt(variance) / mean * 100.0) if mean else 0.0
    return {
        "median": round(median, 6),
        "min": round(ordered[0], 6),
        "max": round(ordered[-1], 6),
        "cv_pct": round(cv, 3),
    }


def aggregate_cells(runs: list[dict[str, Any]], metric: str = "p50_ms") -> dict[str, Any]:
    values = [float(run[metric]) for run in runs]
    summary = median_min_max(values)
    summary["unstable"] = bool(summary["cv_pct"] is not None and summary["cv_pct"] > 10.0)
    summary["runs"] = values
    return summary


def synthetic_cost_fields() -> dict[str, Any]:
    return {"cost_basis": SYNTHETIC_LABEL, "cost_synthetic": True}


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()
