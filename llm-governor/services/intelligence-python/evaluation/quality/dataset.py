from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

DATASET_PATH = Path(__file__).resolve().parents[4] / "benchmarks" / "routing" / "testdata" / "quality_tasks.jsonl"
EVAL_VERSION = "quality-eval-v1"
REQUIRED_CHECKERS = {"exact", "regex", "json_schema", "unit_test"}


def split_for(task_id: str) -> str:
    value = int(hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:8], 16) / 0xFFFFFFFF
    if value < 0.60:
        return "train"
    if value < 0.80:
        return "val"
    return "test"


def dataset_sha256(path: Path = DATASET_PATH) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def quality_eval_version(path: Path = DATASET_PATH) -> str:
    return f"{EVAL_VERSION};dataset={dataset_sha256(path)[:16]};checker=1"


def load_tasks(path: Path = DATASET_PATH, *, validate: bool = True) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, 1):
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"line {line_no}: invalid JSON: {exc}") from exc
            rows.append(row)
    if validate:
        validate_tasks(rows)
    return rows


def validate_tasks(rows: list[dict[str, Any]]) -> None:
    if len(rows) < 300:
        raise ValueError("dataset must contain at least 300 tasks")
    ids: set[str] = set()
    objective = 0
    judged = 0
    tiers: set[int] = set()
    for row in rows:
        for key in ("task_id", "prompt", "tier", "checker", "split", "judged"):
            if key not in row:
                raise ValueError(f"task missing {key}: {row}")
        task_id = row["task_id"]
        if task_id in ids:
            raise ValueError(f"duplicate task_id: {task_id}")
        ids.add(task_id)
        if row["split"] != split_for(task_id):
            raise ValueError(f"split mismatch for {task_id}")
        if row["split"] not in {"train", "val", "test"}:
            raise ValueError(f"invalid split for {task_id}")
        if row["tier"] not in {1, 2, 3, 4}:
            raise ValueError(f"invalid tier for {task_id}")
        tiers.add(row["tier"])
        if row["judged"]:
            judged += 1
            if row["checker"] is not None:
                raise ValueError(f"judged task must not have checker: {task_id}")
        else:
            objective += 1
            checker = row["checker"]
            if not isinstance(checker, dict) or checker.get("type") not in REQUIRED_CHECKERS:
                raise ValueError(f"invalid checker for {task_id}: {checker}")
    if objective < 300:
        raise ValueError(f"only {objective} objective tasks; need at least 300")
    if judged > 50:
        raise ValueError(f"too many judged tasks: {judged}")
    if tiers != {1, 2, 3, 4}:
        raise ValueError(f"all four tiers required, got {sorted(tiers)}")
