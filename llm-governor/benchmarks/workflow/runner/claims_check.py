#!/usr/bin/env python3
"""Verify workflow report claims map to raw result files and recorded commits."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
REPORT = ROOT / "docs" / "benchmarks" / "workflow-intelligence.md"
CLAIMS = ROOT / "docs" / "benchmarks" / "workflow-claims.md"
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
REQUIRED_SECTIONS = (
    "## Methodology",
    "## Acceptance criteria mapping",
    "## Injected inefficiency reconstruction and detection",
    "## Paired baseline vs optimized comparison",
    "## Holdout comparison",
    "## Quality-degrading optimization and automatic rollback",
    "## Calibration of predicted deltas against measured deltas",
    "## Limitations",
)
REQUIRED_KEYWORDS = (
    "bootstrap",
    "mcnemar",
    "non-inferiority",
    "holdout",
    "regression",
    "rollback",
    "audited",
    "calibration",
    "synthetic",
    "scripted",
    "local",
    "synthetic prices",
    "single machine",
    "checker",
    "judge",
)


def _load_claim_utils() -> Any:
    path = ROOT / "benchmarks" / "routing" / "claim_utils.py"
    spec = importlib.util.spec_from_file_location("_phase8_claim_utils_check", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load claim_utils")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def extract_numeric_tokens(text: str) -> list[str]:
    return _load_claim_utils().extract_numeric_tokens(text)


def parse_claims(path: Path) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped.startswith("|") or stripped.startswith(("|---", "| claim_id")):
            continue
        cells = [cell.strip() for cell in stripped.strip("|").split("|")]
        if len(cells) < 5:
            continue
        rows.append(
            {
                "claim_id": cells[0],
                "claim": cells[1],
                "result_file": cells[2],
                "commit_hash": cells[3],
                "numbers": cells[4],
            }
        )
    return rows


def _result_has_commit(path: Path, commit: str) -> bool:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    found = False

    def collect(obj: object) -> None:
        nonlocal found
        if found:
            return
        if isinstance(obj, dict):
            for key, value in obj.items():
                if key in {"commit_hash", "git_commit", "source_commit"} and value == commit:
                    found = True
                    return
                if isinstance(value, (dict, list)):
                    collect(value)
        elif isinstance(obj, list):
            for item in obj:
                if isinstance(item, (dict, list)):
                    collect(item)

    collect(data)
    return found


def check() -> list[str]:
    errors: list[str] = []
    if not REPORT.exists():
        return [f"missing report {REPORT.relative_to(ROOT)}"]
    if not CLAIMS.exists():
        return [f"missing claims mapping {CLAIMS.relative_to(ROOT)}"]
    report_text = REPORT.read_text(encoding="utf-8")
    for section in REQUIRED_SECTIONS:
        if section not in report_text:
            errors.append(f"report missing section: {section}")
    for criterion in [f"C{index}" for index in range(1, 10)]:
        if f"| {criterion} |" not in report_text:
            errors.append(f"report criteria table missing {criterion}")
    lower = report_text.lower()
    for keyword in REQUIRED_KEYWORDS:
        if keyword.lower() not in lower:
            errors.append(f"report missing keyword: {keyword}")
    rows = parse_claims(CLAIMS)
    if not rows:
        errors.append("claims mapping has no rows")
    mapped_tokens: set[str] = set()
    for row in rows:
        result_path = ROOT / row["result_file"]
        if not result_path.exists():
            errors.append(f"{row['claim_id']}: result file missing: {row['result_file']}")
            continue
        if not COMMIT_RE.match(row["commit_hash"]):
            errors.append(f"{row['claim_id']}: invalid commit hash {row['commit_hash']!r}")
        elif not _result_has_commit(result_path, row["commit_hash"]):
            errors.append(
                f"{row['claim_id']}: commit {row['commit_hash']} not recorded in {row['result_file']}"
            )
        for token in row["numbers"].split():
            mapped_tokens.add(token)
    missing = []
    for token in extract_numeric_tokens(report_text):
        if token not in mapped_tokens:
            missing.append(token)
    if missing:
        errors.append("unmapped report numbers: " + ", ".join(sorted(set(missing))))
    return errors


def main() -> int:
    errors = check()
    if errors:
        for error in errors:
            print(f"workflow-claims-check: {error}", file=sys.stderr)
        return 1
    rows = parse_claims(CLAIMS)
    print(f"workflow-claims-check: ok ({len(rows)} claims)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
