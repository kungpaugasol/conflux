"""Paired baseline-vs-optimized comparison with bootstrap CIs and McNemar."""

from __future__ import annotations

import math
import random
from decimal import Decimal
from typing import Any

from evaluation import phase8
from evaluation.serde import money_micros, now_utc

BOOTSTRAP_RESAMPLES = 10_000
BOOTSTRAP_SEED = 20261220
NON_INFERIORITY_MARGIN = -0.02
DEFAULT_BOOTSTRAP_RESAMPLES = BOOTSTRAP_RESAMPLES
DEFAULT_BOOTSTRAP_SEED = BOOTSTRAP_SEED
DEFAULT_NON_INFERIORITY_MARGIN = NON_INFERIORITY_MARGIN


def _percentile(sorted_values: list[Any], q: float) -> Any:
    if not sorted_values:
        return 0
    index = min(len(sorted_values) - 1, max(0, math.floor(q * (len(sorted_values) - 1))))
    return sorted_values[index]


def _as_passed(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, Decimal)):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "pass", "passed", "1", "yes"}:
            return True
        if lowered in {"false", "fail", "failed", "0", "no"}:
            return False
    return None


def _normalize_run(raw: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise TypeError("paired run entry must be an object")
    tokens_raw = raw.get("tokens", raw.get("total_tokens", 0))
    if isinstance(tokens_raw, bool) or not isinstance(tokens_raw, (int, float, Decimal)):
        raise TypeError("tokens must be numeric")
    tokens = int(tokens_raw)
    cost_raw = raw.get("cost_micro_usd", raw.get("cost_micros", raw.get("spend_micro_usd", 0)))
    cost = money_micros(cost_raw, "cost_micro_usd")
    latency_raw = raw.get("latency_ms", raw.get("latency", 0))
    if isinstance(latency_raw, bool) or not isinstance(latency_raw, (int, float, Decimal)):
        raise TypeError("latency_ms must be numeric")
    latency = float(latency_raw)
    passed = _as_passed(raw.get("passed", raw.get("correct", raw.get("quality"))))
    out: dict[str, Any] = {
        "tokens": tokens,
        "cost_micro_usd": cost,
        "latency_ms": latency,
        "passed": passed,
    }
    if "judged" in raw:
        out["judged"] = raw.get("judged")
    return out


def _normalize_pair(row: dict[str, Any], task_id: str = "") -> dict[str, Any]:
    if not isinstance(row, dict):
        raise TypeError("paired row must be an object")
    if isinstance(row.get("baseline"), dict) and isinstance(row.get("optimized"), dict):
        baseline = _normalize_run(row["baseline"])
        optimized = _normalize_run(row["optimized"])
        tid = str(row.get("task_id", task_id))
        pair: dict[str, Any] = {"task_id": tid, "baseline": baseline, "optimized": optimized}
        if "judged" in row:
            pair["judged"] = row["judged"]
        elif "judged" in baseline or "judged" in optimized:
            pair["judged"] = baseline.get("judged") or optimized.get("judged")
        return pair
    baseline_raw: dict[str, Any] = {}
    optimized_raw: dict[str, Any] = {}
    for key in ("tokens", "total_tokens", "cost_micro_usd", "cost_micros", "spend_micro_usd", "latency_ms", "latency", "passed", "correct", "quality", "judged"):
        if f"baseline_{key}" in row:
            baseline_raw[key] = row[f"baseline_{key}"]
        if f"optimized_{key}" in row:
            optimized_raw[key] = row[f"optimized_{key}"]
    if baseline_raw and optimized_raw:
        pair = {
            "task_id": str(row.get("task_id", task_id)),
            "baseline": _normalize_run(baseline_raw),
            "optimized": _normalize_run(optimized_raw),
        }
        if "judged" in row:
            pair["judged"] = row["judged"]
        return pair
    raise ValueError("paired row must contain baseline and optimized entries")


def _prepare_pairs(
    primary: Any, secondary: Any | None = None
) -> list[dict[str, Any]]:
    if secondary is None:
        if isinstance(primary, dict):
            if isinstance(primary.get("pairs"), list):
                return _prepare_pairs(primary["pairs"], None)
            if "baseline" in primary and "optimized" in primary:
                return [_normalize_pair(primary)]
            pairs = []
            for task_id in sorted(primary):
                pairs.append(_normalize_pair(primary[task_id], str(task_id)))
            return pairs
        if not isinstance(primary, list):
            raise ValueError("paired comparison needs a list or mapping of runs")
        if primary and isinstance(primary[0], dict) and "task_id" in primary[0] and (
            "cost_micro_usd" in primary[0] or "tokens" in primary[0]
        ) and "baseline" not in primary[0] and "baseline_cost_micro_usd" not in primary[0]:
            return _prepare_two_side_lists(primary, primary)
        return [_normalize_pair(row) for row in primary]

    def to_map(entries: Any) -> dict[str, dict[str, Any]]:
        if isinstance(entries, dict):
            return {str(key): value for key, value in entries.items()}
        if not isinstance(entries, list):
            raise TypeError("comparison inputs must be lists or mappings")
        mapped: dict[str, dict[str, Any]] = {}
        for index, item in enumerate(entries):
            if not isinstance(item, dict):
                raise TypeError("comparison entry must be an object")
            tid = str(item.get("task_id", f"task-{index}"))
            mapped[tid] = item
        return mapped

    left = to_map(primary)
    right = to_map(secondary)
    common = sorted(set(left) & set(right))
    if not common and isinstance(primary, list) and isinstance(secondary, list) and len(primary) == len(secondary):
        common = [f"task-{i}" for i in range(len(primary))]
        left = {f"task-{i}": item for i, item in enumerate(primary)}
        right = {f"task-{i}": item for i, item in enumerate(secondary)}
    pairs = []
    for tid in common:
        pairs.append(
            {
                "task_id": tid,
                "baseline": _normalize_run(left[tid]),
                "optimized": _normalize_run(right[tid]),
            }
        )
    return pairs


def _prepare_two_side_lists(
    primary: list[dict[str, Any]], secondary: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    by_id: dict[str, dict[str, Any]] = {}
    for item in primary:
        by_id[str(item.get("task_id", ""))] = item
    ordered = sorted(set(by_id) & {str(item.get("task_id", "")) for item in secondary})
    secondary_by_id = {str(item.get("task_id", "")): item for item in secondary}
    return [
        {
            "task_id": tid,
            "baseline": _normalize_run(by_id[tid]),
            "optimized": _normalize_run(secondary_by_id[tid]),
        }
        for tid in ordered
    ]


def mcnemar_exact(b: int, c: int) -> float:
    b = max(0, int(b))
    c = max(0, int(c))
    discordant = b + c
    if discordant == 0:
        return 1.0
    tail = sum(math.comb(discordant, k) for k in range(min(b, c) + 1)) / (2**discordant)
    return min(1.0, 2.0 * tail)


def mcnemar_test(baseline_passed: list[bool], optimized_passed: list[bool]) -> dict[str, Any]:
    if len(baseline_passed) != len(optimized_passed):
        raise ValueError("paired correctness lists must have equal length")
    b = sum(1 for base, opt in zip(baseline_passed, optimized_passed) if base is False and opt is True)
    c = sum(1 for base, opt in zip(baseline_passed, optimized_passed) if base is True and opt is False)
    discordant = b + c
    p_value = mcnemar_exact(b, c)
    return {
        "optimized_correct_baseline_wrong": b,
        "optimized_wrong_baseline_correct": c,
        "discordant_pairs": discordant,
        "exact_two_sided_p_value": round(p_value, 6),
        "p_value": p_value,
        "method": "exact binomial test on discordant pairs",
    }


def paired_bootstrap_ci(
    values: list[Any],
    *,
    resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    confidence: float = 0.95,
    exact: bool = False,
) -> dict[str, Any]:
    if not values:
        raise ValueError("bootstrap requires at least one value")
    n = len(values)
    rng = random.Random(int(seed))
    means: list[Any] = []
    if exact:
        decimals = [Decimal(v) for v in values]
        total = sum(decimals, Decimal(0))
        observed = total / Decimal(n)
        for _ in range(int(resamples)):
            acc = Decimal(0)
            for _ in range(n):
                acc += decimals[rng.randrange(n)]
            means.append(acc / Decimal(n))
    else:
        floats = [float(v) for v in values]
        observed = sum(floats) / n
        for _ in range(int(resamples)):
            acc = 0.0
            for _ in range(n):
                acc += floats[rng.randrange(n)]
            means.append(acc / n)
    ordered = sorted(means)
    alpha = (1.0 - confidence) / 2.0
    low = _percentile(ordered, alpha)
    high = _percentile(ordered, 1.0 - alpha)
    return {
        "mean": observed,
        "ci95_low": low,
        "ci95_high": high,
        "resamples": int(resamples),
        "seed": int(seed),
        "confidence": confidence,
    }


def _sum_money(values: list[Any]) -> Any:
    if all(isinstance(value, int) for value in values):
        return sum(values)
    return sum((Decimal(value) for value in values), Decimal(0))


def _money_mean(values: list[Any]) -> Decimal:
    return sum((Decimal(value) for value in values), Decimal(0)) / Decimal(len(values))


def _summarize_judged(judged_rows: list[dict[str, Any]]) -> dict[str, Any]:
    if not judged_rows:
        return {
            "evaluated_tasks": 0,
            "proxy": True,
            "note": "no judged subset supplied; checker-based evaluation only",
        }
    consistent = sum(1 for row in judged_rows if row.get("position_swap_consistent"))
    baseline_wins = sum(1 for row in judged_rows if row.get("winner") == "baseline")
    optimized_wins = sum(1 for row in judged_rows if row.get("winner") == "optimized")
    ties = sum(1 for row in judged_rows if row.get("winner") == "tie")
    versions = sorted({str(row.get("quality_eval_version", "")) for row in judged_rows if row.get("quality_eval_version")})
    return {
        "evaluated_tasks": len(judged_rows),
        "baseline_wins": baseline_wins,
        "optimized_wins": optimized_wins,
        "ties": ties,
        "position_swap_consistent": consistent,
        "position_swap_agreement_rate": round(consistent / len(judged_rows), 6),
        "proxy": True,
        "mode": "pairwise_judge_position_swap_proxy",
        "note": "judged subset is a proxy flagged separately from checker pass/fail",
        "quality_eval_version": versions[-1] if versions else "",
    }


def compare_paired_tasks(
    pairs: Any,
    optimized: Any | None = None,
    *,
    non_inferiority_margin: float = NON_INFERIORITY_MARGIN,
    resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    judged_results: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    normalized = _prepare_pairs(pairs, optimized)
    if not normalized:
        raise ValueError("paired comparison requires at least one paired task")
    task_ids = [pair["task_id"] for pair in normalized]
    n = len(normalized)
    token_diffs = [pair["optimized"]["tokens"] - pair["baseline"]["tokens"] for pair in normalized]
    cost_diffs = [pair["optimized"]["cost_micro_usd"] - pair["baseline"]["cost_micro_usd"] for pair in normalized]
    latency_diffs = [pair["optimized"]["latency_ms"] - pair["baseline"]["latency_ms"] for pair in normalized]
    exact_cost = not all(isinstance(value, int) for value in cost_diffs)

    quality_pairs = [
        pair
        for pair in normalized
        if pair["baseline"]["passed"] is not None and pair["optimized"]["passed"] is not None
    ]
    baseline_passed = [bool(pair["baseline"]["passed"]) for pair in quality_pairs]
    optimized_passed = [bool(pair["optimized"]["passed"]) for pair in quality_pairs]
    quality_diffs = [int(opt) - int(base) for base, opt in zip(baseline_passed, optimized_passed)]

    rng = random.Random(int(seed))
    token_means: list[float] = []
    cost_means: list[Any] = []
    latency_means: list[float] = []
    cost_decimals = [Decimal(value) for value in cost_diffs] if exact_cost else None
    for _ in range(int(resamples)):
        token_sum = 0
        latency_sum = 0.0
        cost_sum_int = 0
        cost_sum_dec = Decimal(0)
        for _ in range(n):
            idx = rng.randrange(n)
            token_sum += token_diffs[idx]
            latency_sum += latency_diffs[idx]
            if exact_cost:
                cost_sum_dec += cost_decimals[idx]  # type: ignore[index]
            else:
                cost_sum_int += int(cost_diffs[idx])
        token_means.append(token_sum / n)
        latency_means.append(latency_sum / n)
        cost_means.append(cost_sum_dec / Decimal(n) if exact_cost else Decimal(cost_sum_int) / Decimal(n))

    token_ordered = sorted(token_means)
    latency_ordered = sorted(latency_means)
    cost_ordered = sorted(cost_means)
    alpha = 0.025
    observed_token_mean = sum(token_diffs) / n
    observed_latency_mean = sum(latency_diffs) / n
    observed_cost_mean = _money_mean(cost_diffs)
    token_ci = [_percentile(token_ordered, alpha), _percentile(token_ordered, 1.0 - alpha)]
    latency_ci = [_percentile(latency_ordered, alpha), _percentile(latency_ordered, 1.0 - alpha)]
    cost_ci = [_percentile(cost_ordered, alpha), _percentile(cost_ordered, 1.0 - alpha)]

    quality_ci_low = 0.0
    quality_ci_high = 0.0
    if quality_diffs:
        quality_means = []
        qrng = random.Random(int(seed) + 1)
        for _ in range(int(resamples)):
            acc = 0.0
            for _ in range(len(quality_diffs)):
                acc += quality_diffs[qrng.randrange(len(quality_diffs))]
            quality_means.append(acc / len(quality_diffs))
        quality_ordered = sorted(quality_means)
        quality_ci_low = _percentile(quality_ordered, alpha)
        quality_ci_high = _percentile(quality_ordered, 1.0 - alpha)
    baseline_successes = sum(1 for value in baseline_passed if value)
    optimized_successes = sum(1 for value in optimized_passed if value)
    baseline_accuracy = baseline_successes / len(baseline_passed) if baseline_passed else 0.0
    optimized_accuracy = optimized_successes / len(optimized_passed) if optimized_passed else 0.0
    accuracy_delta = optimized_accuracy - baseline_accuracy
    margin_value = float(non_inferiority_margin)
    non_inferiority_pass = bool(quality_pairs) and quality_ci_low >= margin_value
    mcnemar = mcnemar_test(baseline_passed, optimized_passed)

    baseline_tokens_total = sum(pair["baseline"]["tokens"] for pair in normalized)
    optimized_tokens_total = sum(pair["optimized"]["tokens"] for pair in normalized)
    baseline_cost_total = _sum_money([pair["baseline"]["cost_micro_usd"] for pair in normalized])
    optimized_cost_total = _sum_money([pair["optimized"]["cost_micro_usd"] for pair in normalized])
    cost_delta_total = _sum_money(cost_diffs)
    baseline_latency_total = sum(pair["baseline"]["latency_ms"] for pair in normalized)
    optimized_latency_total = sum(pair["optimized"]["latency_ms"] for pair in normalized)

    extracted_judged: list[dict[str, Any]] = []
    if judged_results:
        extracted_judged.extend(judged_results)
    for pair in normalized:
        judged = pair.get("judged")
        if isinstance(judged, dict) and judged.get("mode") == "judge_proxy":
            extracted_judged.append(judged)

    versions = sorted(
        {
            str(pair.get("judged", {}).get("quality_eval_version", ""))
            for pair in normalized
            if isinstance(pair.get("judged"), dict) and pair.get("judged", {}).get("quality_eval_version")
        }
    )
    version = versions[-1] if versions else phase8.phase8_quality_eval_version()

    return {
        "tasks": n,
        "task_ids": task_ids,
        "generated_at": now_utc(),
        "declared_before_run": True,
        "non_inferiority_margin": margin_value,
        "quality_eval_version": version,
        "methodology": {
            "design": "paired same-task baseline vs optimized",
            "bootstrap": "paired task-level bootstrap of mean deltas",
            "resamples": int(resamples),
            "seed": int(seed),
            "correctness_test": "exact McNemar test on discordant pairs",
            "non_inferiority": "95% paired-bootstrap accuracy-delta lower bound >= predeclared margin",
            "money": "integer micro-USD; Decimal used for exact means",
        },
        "tokens": {
            "baseline_total": baseline_tokens_total,
            "optimized_total": optimized_tokens_total,
            "delta_total": optimized_tokens_total - baseline_tokens_total,
            "baseline_mean": round(baseline_tokens_total / n, 3),
            "optimized_mean": round(optimized_tokens_total / n, 3),
            "delta_mean": round(observed_token_mean, 3),
            "delta_mean_ci95_low": round(token_ci[0], 3),
            "delta_mean_ci95_high": round(token_ci[1], 3),
            "ci_excludes_zero": bool(token_ci[0] > 0 or token_ci[1] < 0),
        },
        "cost": {
            "unit": "micro_usd",
            "baseline_total_micro_usd": baseline_cost_total,
            "optimized_total_micro_usd": optimized_cost_total,
            "delta_total_micro_usd": cost_delta_total,
            "delta_mean_micro_usd": observed_cost_mean,
            "delta_mean_ci95_low_micro_usd": cost_ci[0],
            "delta_mean_ci95_high_micro_usd": cost_ci[1],
            "ci_excludes_zero": bool(cost_ci[0] > 0 or cost_ci[1] < 0),
            "reduction_significant": bool(cost_ci[1] < 0),
            "increase_significant": bool(cost_ci[0] > 0),
        },
        "latency": {
            "unit": "ms",
            "baseline_total_ms": round(baseline_latency_total, 3),
            "optimized_total_ms": round(optimized_latency_total, 3),
            "delta_total_ms": round(optimized_latency_total - baseline_latency_total, 3),
            "baseline_mean_ms": round(baseline_latency_total / n, 3),
            "optimized_mean_ms": round(optimized_latency_total / n, 3),
            "delta_mean_ms": round(observed_latency_mean, 3),
            "delta_mean_ci95_low_ms": round(latency_ci[0], 3),
            "delta_mean_ci95_high_ms": round(latency_ci[1], 3),
            "ci_excludes_zero": bool(latency_ci[0] > 0 or latency_ci[1] < 0),
            "increase_significant": bool(latency_ci[0] > 0),
            "reduction_significant": bool(latency_ci[1] < 0),
        },
        "quality": {
            "evaluated_tasks": len(quality_pairs),
            "excluded_tasks": n - len(quality_pairs),
            "baseline_successes": baseline_successes,
            "optimized_successes": optimized_successes,
            "baseline_accuracy": round(baseline_accuracy, 6),
            "optimized_accuracy": round(optimized_accuracy, 6),
            "accuracy_delta": round(accuracy_delta, 6),
            "baseline_wilson": phase8.wilson_interval(baseline_successes, len(baseline_passed)),
            "optimized_wilson": phase8.wilson_interval(optimized_successes, len(optimized_passed)),
            "accuracy_delta_ci95_low": round(quality_ci_low, 6),
            "accuracy_delta_ci95_high": round(quality_ci_high, 6),
            "predeclared_non_inferiority_margin": margin_value,
            "non_inferiority_pass": non_inferiority_pass,
            "mcnemar": mcnemar,
        },
        "judged_subset": _summarize_judged(extracted_judged),
    }


def paired_comparison(
    baseline: Any,
    optimized: Any | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    return compare_paired_tasks(baseline, optimized, **kwargs)


baseline_comparison = paired_comparison
compare_baseline = paired_comparison
bootstrap_ci = paired_bootstrap_ci
paired_bootstrap = paired_bootstrap_ci
mcnemar = mcnemar_test
NON_INFERIORITY_MARGIN = DEFAULT_NON_INFERIORITY_MARGIN
