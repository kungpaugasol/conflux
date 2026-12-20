"""Checker-first quality evaluation with an optional, versioned judge."""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from evaluation import phase8
from evaluation.serde import now_utc

CHECKER_TYPES = ("exact", "regex", "json_schema", "unit_test")
DEFAULT_TASK_COUNT = 24


@dataclass(frozen=True)
class JudgeConfig:
    version: str
    model: str = ""
    kind: str = "proxy"
    fn: Callable[..., Any] | None = None

    def compare(
        self, task: dict[str, Any], first: str, second: str, *, swap: bool = False
    ) -> str:
        if self.fn is not None:
            raw = self.fn(task, first, second, swap=swap)
        else:
            raw = _default_proxy_judge(task, first, second)
        value = str(raw).strip().lower()
        if value in {"a", "first", "left", "1"}:
            return "a"
        if value in {"b", "second", "right", "2"}:
            return "b"
        return "tie"

    def score(self, task: dict[str, Any], response: str) -> bool | None:
        if self.fn is None:
            return None
        raw = self.fn(task, response, None, single=True)
        if raw is None:
            return None
        return bool(raw)


def _default_proxy_judge(task: dict[str, Any], first: str, second: str) -> str:
    del task
    if first == second:
        return "tie"
    return "a" if len(first) >= len(second) else "b"


def quality_eval_version(judge: JudgeConfig | None = None) -> str:
    base = phase8.phase8_quality_eval_version()
    if judge is not None and str(judge.version).strip():
        return f"{base};judge={str(judge.version).strip()}"
    return base


def evaluate_task(
    task: dict[str, Any],
    response_text: str,
    *,
    judge: JudgeConfig | None = None,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    task_id = str(task.get("task_id", ""))
    if task.get("judged") and not isinstance(task.get("checker"), dict):
        if judge is None:
            return {
                "task_id": task_id,
                "passed": None,
                "mode": "judged",
                "proxy": True,
                "excluded": True,
                "reason": "judge_disabled",
                "quality_eval_version": quality_eval_version(None),
            }
        passed = judge.score(task, response_text)
        return {
            "task_id": task_id,
            "passed": passed,
            "mode": "judge_proxy",
            "proxy": True,
            "excluded": passed is None,
            "reason": "ok" if passed is not None else "judge_unavailable",
            "judge_version": judge.version,
            "quality_eval_version": quality_eval_version(judge),
        }
    result = phase8.check_response(task, response_text, timeout_seconds=timeout_seconds)
    passed = result.get("passed")
    return {
        "task_id": task_id,
        "passed": bool(passed) if passed is not None else None,
        "mode": "checker",
        "checker_type": (task.get("checker") or {}).get("type", ""),
        "proxy": False,
        "excluded": passed is None,
        "reason": str(result.get("reason", "")),
        "quality_eval_version": quality_eval_version(judge),
    }


def evaluate_paired_task(
    task: dict[str, Any],
    baseline_response: str,
    optimized_response: str,
    *,
    judge: JudgeConfig | None = None,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    task_id = str(task.get("task_id", ""))
    if not task.get("judged") or isinstance(task.get("checker"), dict):
        base = evaluate_task(task, baseline_response, timeout_seconds=timeout_seconds)
        opt = evaluate_task(task, optimized_response, timeout_seconds=timeout_seconds)
        return {
            "task_id": task_id,
            "mode": "checker",
            "proxy": False,
            "baseline_passed": base["passed"],
            "optimized_passed": opt["passed"],
            "baseline_reason": base["reason"],
            "optimized_reason": opt["reason"],
            "quality_eval_version": quality_eval_version(judge),
        }
    if judge is None:
        return {
            "task_id": task_id,
            "mode": "judged",
            "proxy": True,
            "excluded": True,
            "baseline_passed": None,
            "optimized_passed": None,
            "reason": "judge_disabled",
            "quality_eval_version": quality_eval_version(None),
        }
    forward = judge.compare(task, baseline_response, optimized_response, swap=False)
    reverse = judge.compare(task, optimized_response, baseline_response, swap=True)
    normalized_reverse = {"a": "b", "b": "a", "tie": "tie"}[reverse]
    consistent = forward == normalized_reverse
    winner = forward if consistent else "tie"
    winner_label = {"a": "baseline", "b": "optimized", "tie": "tie"}[winner]
    return {
        "task_id": task_id,
        "mode": "judge_proxy",
        "proxy": True,
        "excluded": False,
        "baseline_passed": winner_label == "baseline",
        "optimized_passed": winner_label == "optimized",
        "winner": winner_label,
        "position_swap_consistent": consistent,
        "position_swap_forward": forward,
        "position_swap_reverse": reverse,
        "judge_version": judge.version,
        "quality_eval_version": quality_eval_version(judge),
        "proxy_note": "judged subset is a pairwise position-swapped proxy, not ground truth",
    }


def load_evaluation_tasks(
    *,
    split: str | None = "test",
    seed: int = 20261220,
    count: int = DEFAULT_TASK_COUNT,
    tiers: tuple[int, ...] | None = None,
    checker_types: tuple[str, ...] = ("exact", "regex", "json_schema"),
    include_judged: bool = False,
    path: Any | None = None,
) -> list[dict[str, Any]]:
    rows = phase8.load_tasks(path) if path is not None else phase8.load_tasks(phase8.DATASET_PATH)
    candidates = []
    for row in rows:
        if not include_judged and row.get("judged"):
            continue
        if include_judged and not row.get("judged"):
            continue
        if split is not None and row.get("split") != split:
            continue
        if tiers is not None and int(row.get("tier", 0)) not in set(tiers):
            continue
        checker = row.get("checker")
        if not row.get("judged") and (
            not isinstance(checker, dict) or checker.get("type") not in checker_types
        ):
            continue
        candidates.append(row)
    candidates.sort(key=lambda item: str(item.get("task_id", "")))
    if count is not None and count < len(candidates):
        rng = random.Random(int(seed))
        selected = rng.sample(candidates, count)
        selected.sort(key=lambda item: str(item.get("task_id", "")))
        return selected
    return candidates


QUALITY_EVAL_VERSION = quality_eval_version()
evaluate_quality = evaluate_task
evaluate_quality_pair = evaluate_paired_task


def evaluation_metadata(judge: JudgeConfig | None = None) -> dict[str, Any]:
    return {
        "quality_eval_version": quality_eval_version(judge),
        "checker_first": True,
        "judge_optional": True,
        "judge_version": judge.version if judge else "",
        "judge_model": judge.model if judge else "",
        "proxy": bool(judge),
        "generated_at": now_utc(),
    }
