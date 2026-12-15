#!/usr/bin/env python3
"""Validate final report coverage, promotion doc, and test-split access proof."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOC = ROOT / "docs" / "benchmarks" / "README.md"
PROMOTION = ROOT / "docs" / "decisions" / "ml-routing-promotion.md"
CLAIMS = ROOT / "docs" / "benchmarks" / "claims.md"
ROOT_README = ROOT.parent / "README.md"
EVAL = ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-router" / "evaluation.json"
TRAIN_REPORT = (
    ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-training" / "training_report.json"
)
TEST_LOG = ROOT / "benchmarks" / "routing" / "results" / "2026-12-15-router" / "test_split_access.log"


def main() -> int:
    errors: list[str] = []
    for path in (DOC, PROMOTION, CLAIMS, ROOT_README, EVAL, TRAIN_REPORT, TEST_LOG):
        if not path.exists():
            errors.append(f"missing required file: {path}")
    if errors:
        for error in errors:
            print(f"reports-check: {error}", file=sys.stderr)
        return 1
    doc_text = DOC.read_text(encoding="utf-8")
    for config in ("C0", "C1", "C2", "C3", "C4", "C5", "C6a", "C6b"):
        if config not in doc_text:
            errors.append(f"final report missing configuration {config}")
    for keyword in (
        "latency",
        "p50",
        "p99",
        "throughput",
        "resource",
        "cache hit",
        "cost",
        "task quality",
        "accuracy",
        "limitations",
        "single machine",
        "mock upstream",
        "synthetic",
        "checker",
        "real traffic",
    ):
        if keyword.lower() not in doc_text.lower():
            errors.append(f"final report missing required metric/limitation keyword: {keyword}")
    promotion_text = PROMOTION.read_text(encoding="utf-8").splitlines()
    if len(promotion_text) > 40:
        errors.append(f"promotion doc has {len(promotion_text)} lines (max 40)")
    if "not promoted" not in PROMOTION.read_text(encoding="utf-8").lower() and "promote" not in PROMOTION.read_text(encoding="utf-8").lower():
        errors.append("promotion doc missing decision")
    root_lines = ROOT_README.read_text(encoding="utf-8").splitlines()
    try:
        start = next(i for i, line in enumerate(root_lines) if line.strip() == "## Results")
    except StopIteration:
        errors.append("root README missing ## Results section")
    else:
        end = next(
            (i for i in range(start + 1, len(root_lines)) if root_lines[i].startswith("## ")),
            len(root_lines),
        )
        section_lines = root_lines[start:end]
        if len(section_lines) > 25:
            errors.append(
                f"root README Results section has {len(section_lines)} lines (max 25)"
            )
    training = json.loads(TRAIN_REPORT.read_text(encoding="utf-8"))
    if training.get("test_split_access_count") != 0:
        errors.append("training accessed test split")
    if training.get("test_rows") != 0:
        errors.append("training used test rows")
    eval_data = json.loads(EVAL.read_text(encoding="utf-8"))
    usage = eval_data.get("test_split_usage", {})
    if usage.get("access_count") != 1:
        errors.append(f"evaluation test split access_count={usage.get('access_count')} (want 1)")
    test_lines = [
        json.loads(line)
        for line in TEST_LOG.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    test_access = [
        row
        for row in test_lines
        if row.get("split") == "test" and row.get("purpose") == "final_evaluation"
    ]
    if len(test_access) != 1:
        errors.append(f"test access log has {len(test_access)} final_evaluation test entries (want 1)")
    if errors:
        for error in errors:
            print(f"reports-check: {error}", file=sys.stderr)
        return 1
    print("reports-check: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
