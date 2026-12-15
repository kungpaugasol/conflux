"""Loader for the committed routing_training_view snapshot.

The snapshot is a committed export of the Postgres `routing_training_view`
columns produced from Session B raw results (see benchmarks/routing/
export_training_view.py). Training reads the train split only; calibration and
threshold selection read the val split; the test split is guarded and may be
loaded once by the final evaluation with an explicit access log.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from routing.features import FEATURE_SCHEMA_VERSIONS, InvalidFeatures, RoutingFeatures

SPLITS = frozenset({"train", "val", "test"})
REQUIRED_COLUMNS = (
    "request_id",
    "features",
    "chosen_model",
    "feature_schema_version",
    "quality_score",
    "quality_source",
    "quality_eval_version",
    "actual_cost_micros",
    "split",
)


class TrainingViewError(ValueError):
    """Raised when the training view snapshot is malformed or misused."""


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass
class SplitAccessTracker:
    """Records every split load and refuses repeated test-split access."""

    log_path: Path | None = None
    events: list[dict[str, Any]] = field(default_factory=list)

    def record(
        self,
        *,
        split: str,
        purpose: str,
        path: Path,
        data_sha256: str,
        rows: int,
    ) -> None:
        if split not in SPLITS:
            raise TrainingViewError(f"unknown split: {split}")
        if split == "test":
            prior = [e for e in self.events if e["split"] == "test"]
            if prior:
                raise TrainingViewError(
                    "test split access refused: already used once in this run"
                )
            if purpose != "final_evaluation":
                raise TrainingViewError(
                    "test split may only be loaded for final_evaluation"
                )
        self.events.append(
            {
                "timestamp": datetime.now(UTC).isoformat(),
                "split": split,
                "purpose": purpose,
                "path": str(path),
                "data_sha256": data_sha256,
                "rows": rows,
            }
        )

    def test_access_count(self) -> int:
        return sum(1 for event in self.events if event["split"] == "test")

    def train_only(self) -> bool:
        return all(event["split"] == "train" for event in self.events) and bool(
            self.events
        )

    def write_log(self, path: Path | None = None) -> Path:
        target = path or self.log_path
        if target is None:
            raise TrainingViewError("no access log path configured")
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("w", encoding="utf-8") as fh:
            for event in self.events:
                fh.write(json.dumps(event, sort_keys=True) + "\n")
        return target


@dataclass(frozen=True)
class TrainingRow:
    request_id: str
    task_id: str
    split: str
    tier: int | None
    model_role: str
    chosen_model: str
    selected_provider: str
    cost_micros: int
    prompt_tokens: int
    completion_tokens: int
    quality_score: float
    quality_source: str
    quality_eval_version: str
    features: RoutingFeatures

    @property
    def correct(self) -> bool:
        return self.quality_score >= 1.0


@dataclass(frozen=True)
class TrainingView:
    path: Path
    sha256: str
    rows: list[TrainingRow]

    def by_task(self) -> dict[str, dict[str, TrainingRow]]:
        out: dict[str, dict[str, TrainingRow]] = {}
        for row in self.rows:
            out.setdefault(row.task_id, {})[row.model_role] = row
        return out


def _validate_row(raw: dict[str, Any], line_no: int) -> TrainingRow:
    for column in REQUIRED_COLUMNS:
        if column not in raw:
            raise TrainingViewError(f"line {line_no}: missing column {column}")
    schema_version = raw.get("feature_schema_version")
    try:
        schema_int = int(schema_version)
    except (TypeError, ValueError) as exc:
        raise TrainingViewError(f"line {line_no}: invalid feature_schema_version") from exc
    if schema_int not in FEATURE_SCHEMA_VERSIONS:
        raise TrainingViewError(
            f"line {line_no}: unsupported feature_schema_version {schema_int}"
        )
    features_raw = raw.get("features")
    if not isinstance(features_raw, dict):
        raise TrainingViewError(f"line {line_no}: features must be an object")
    if int(features_raw.get("feature_schema_version", 0) or 0) != schema_int:
        raise TrainingViewError(
            f"line {line_no}: features feature_schema_version mismatch"
        )
    try:
        features = RoutingFeatures.from_mapping(features_raw)
    except InvalidFeatures as exc:
        raise TrainingViewError(f"line {line_no}: {exc}") from exc
    quality = raw.get("quality_score")
    if quality is None:
        raise TrainingViewError(f"line {line_no}: quality_score must be present")
    split = str(raw.get("split") or "")
    if split not in SPLITS:
        raise TrainingViewError(f"line {line_no}: invalid split {split!r}")
    task_id = str(raw.get("task_id") or "")
    if not task_id:
        raise TrainingViewError(f"line {line_no}: task_id is required")
    role = str(raw.get("model_role") or "")
    chosen_model = str(raw.get("chosen_model") or "")
    if not role:
        raise TrainingViewError(f"line {line_no}: model_role is required")
    return TrainingRow(
        request_id=str(raw["request_id"]),
        task_id=task_id,
        split=split,
        tier=None if raw.get("tier") is None else int(raw["tier"]),
        model_role=role,
        chosen_model=chosen_model,
        selected_provider=str(raw.get("selected_provider") or ""),
        cost_micros=int(raw.get("actual_cost_micros") or 0),
        prompt_tokens=int(raw.get("prompt_tokens") or 0),
        completion_tokens=int(raw.get("completion_tokens") or 0),
        quality_score=float(quality),
        quality_source=str(raw.get("quality_source") or ""),
        quality_eval_version=str(raw.get("quality_eval_version") or ""),
        features=features,
    )


def load_view(
    path: Path,
    *,
    split: str,
    purpose: str,
    tracker: SplitAccessTracker,
) -> TrainingView:
    if split not in SPLITS:
        raise TrainingViewError(f"unknown split: {split}")
    raw_rows: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, 1):
            line = line.strip()
            if not line:
                continue
            try:
                raw = json.loads(line)
            except json.JSONDecodeError as exc:
                raise TrainingViewError(f"line {line_no}: invalid JSON: {exc}") from exc
            raw_rows.append(raw)
    rows: list[TrainingRow] = []
    for line_no, raw in enumerate(raw_rows, 1):
        if raw.get("split") != split or raw.get("quality_source") != "checker":
            continue
        rows.append(_validate_row(raw, line_no))
    if not rows:
        raise TrainingViewError(f"split {split} has no checker-labeled rows")
    data_sha = sha256_file(path)
    tracker.record(
        split=split,
        purpose=purpose,
        path=path,
        data_sha256=data_sha,
        rows=len(rows),
    )
    return TrainingView(path=path, sha256=data_sha, rows=rows)
