#!/usr/bin/env python3
"""Fail if any README numeric claim lacks a claims.md mapping to a result file."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from claim_utils import extract_numeric_tokens  # noqa: E402

README_PATHS = [
    ROOT / "docs" / "benchmarks" / "README.md",
    ROOT.parent / "README.md",
]
CLAIMS_PATH = ROOT / "docs" / "benchmarks" / "claims.md"
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")


def _marked_regions(text: str) -> list[str]:
    regions = []
    pattern = re.compile(
        r"<!--\s*claims:begin(?::[a-z0-9_-]+)?\s*-->(.*?)<!--\s*claims:end(?::[a-z0-9_-]+)?\s*-->",
        re.DOTALL,
    )
    for match in pattern.finditer(text):
        regions.append(match.group(1))
    return regions


def _parse_claims(path: Path) -> list[dict[str, str]]:
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line.startswith("|") or line.startswith("|---") or line.startswith("| claim_id"):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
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
    candidates = []

    def collect(obj: object) -> None:
        if isinstance(obj, dict):
            for key, value in obj.items():
                if key in {"commit_hash", "git_commit", "source_commit"} and isinstance(
                    value, str
                ):
                    candidates.append(value)
                elif isinstance(value, (dict, list)):
                    collect(value)
        elif isinstance(obj, list):
            for item in obj:
                if isinstance(item, (dict, list)):
                    collect(item)

    collect(data)
    return commit in candidates


def main() -> int:
    if not CLAIMS_PATH.exists():
        print(f"claims-check: missing {CLAIMS_PATH.relative_to(ROOT)}", file=sys.stderr)
        return 1
    rows = _parse_claims(CLAIMS_PATH)
    mapped_tokens = set()
    errors = []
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
    missing: list[str] = []
    for readme in README_PATHS:
        if not readme.exists():
            errors.append(f"README missing: {readme}")
            continue
        regions = _marked_regions(readme.read_text(encoding="utf-8"))
        if not regions:
            errors.append(f"README has no claims marker region: {readme}")
            continue
        for region in regions:
            for token in extract_numeric_tokens(region):
                if token not in mapped_tokens:
                    missing.append(f"{readme.name}: {token}")
    if missing:
        errors.append("unmapped README numbers: " + ", ".join(sorted(set(missing))))
    if errors:
        for error in errors:
            print(f"claims-check: {error}", file=sys.stderr)
        return 1
    print(f"claims-check: ok ({len(rows)} claims, {len(mapped_tokens)} mapped numbers)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
