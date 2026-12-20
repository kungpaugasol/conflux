"""Offline and online regression detection with audited Session D rollback."""

from __future__ import annotations

import hashlib
import random
import struct
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from evaluation.baseline_comparison import (
    BOOTSTRAP_RESAMPLES,
    BOOTSTRAP_SEED,
    DEFAULT_NON_INFERIORITY_MARGIN,
    compare_paired_tasks,
)
from evaluation.serde import now_utc


def is_holdout(workflow_id: str, fraction_bps: int) -> bool:
    workflow_id = str(workflow_id or "")
    if fraction_bps <= 0 or not workflow_id:
        return False
    if fraction_bps >= 10000:
        return True
    digest = hashlib.sha256(workflow_id.encode("utf-8")).digest()
    bucket = struct.unpack(">Q", digest[:8])[0] % 10000
    return bucket < int(fraction_bps)


def _find_holdout_id(prefix: str, want_holdout: bool, fraction_bps: int, start: int = 0) -> str:
    index = int(start)
    while index < 100000:
        candidate = f"{prefix}-{index}"
        if is_holdout(candidate, fraction_bps) == want_holdout:
            return candidate
        index += 1
    raise RuntimeError("could not find workflow id with requested holdout assignment")


def find_workflow_id(prefix: str, *, want_holdout: bool, fraction_bps: int, start: int = 0) -> str:
    return _find_holdout_id(prefix, want_holdout, fraction_bps, start)


def _extract_signal_details(
    comparison: dict[str, Any],
    *,
    quality_margin: float,
    cost_tolerance_micro_usd: int,
    latency_tolerance_ms: float,
    cost_regression_enabled: bool,
    latency_regression_enabled: bool,
) -> dict[str, Any]:
    quality = comparison.get("quality", {}) or {}
    cost = comparison.get("cost", {}) or {}
    latency = comparison.get("latency", {}) or {}
    observed_quality_delta = float(quality.get("accuracy_delta", 0.0))
    quality_ci_low = float(quality.get("accuracy_delta_ci95_low", 0.0))
    non_inferiority_pass = bool(quality.get("non_inferiority_pass", False))
    mcnemar = quality.get("mcnemar", {}) or {}
    mcnemar_p = mcnemar.get("exact_two_sided_p_value", mcnemar.get("p_value", 1.0))
    mcnemar_p = float(mcnemar_p) if mcnemar_p is not None else 1.0
    signals: list[str] = []
    details: list[dict[str, Any]] = []

    if (not non_inferiority_pass) or quality_ci_low < quality_margin:
        signals.append("quality_non_inferiority_failed")
        details.append(
            {
                "code": "quality_non_inferiority_failed",
                "severity": "high",
                "metric": "quality",
                "observed": observed_quality_delta,
                "ci95_low": quality_ci_low,
                "margin": quality_margin,
                "detail": "95% paired accuracy-delta lower bound is below the predeclared margin",
            }
        )
    if observed_quality_delta < quality_margin:
        signals.append("quality_accuracy_drop")
        details.append(
            {
                "code": "quality_accuracy_drop",
                "severity": "high",
                "metric": "quality",
                "observed": observed_quality_delta,
                "margin": quality_margin,
                "detail": "observed accuracy delta is below the predeclared non-inferiority margin",
            }
        )
    if observed_quality_delta < 0 and mcnemar_p < 0.05:
        signals.append("quality_significant_drop")
        details.append(
            {
                "code": "quality_significant_drop",
                "severity": "high",
                "metric": "quality",
                "observed": observed_quality_delta,
                "p_value": mcnemar_p,
                "detail": "McNemar test indicates a statistically significant correctness drop",
            }
        )

    if cost_regression_enabled:
        cost_ci_low_raw = cost.get("delta_mean_ci95_low_micro_usd", 0)
        cost_ci_low = Decimal(str(cost_ci_low_raw))
        cost_delta_total = cost.get("delta_total_micro_usd", 0)
        cost_increase = cost_ci_low > Decimal(int(cost_tolerance_micro_usd))
        if cost_increase:
            signals.append("cost_increase_significant")
            details.append(
                {
                    "code": "cost_increase_significant",
                    "severity": "medium",
                    "metric": "cost",
                    "ci95_low_micro_usd": str(cost_ci_low),
                    "delta_total_micro_usd": cost_delta_total,
                    "tolerance_micro_usd": int(cost_tolerance_micro_usd),
                    "detail": "paired-bootstrap cost delta lower bound is above tolerance",
                }
            )

    if latency_regression_enabled:
        latency_ci_low = float(latency.get("delta_mean_ci95_low_ms", 0.0))
        if latency_ci_low > float(latency_tolerance_ms):
            signals.append("latency_increase_significant")
            details.append(
                {
                    "code": "latency_increase_significant",
                    "severity": "medium",
                    "metric": "latency",
                    "ci95_low_ms": latency_ci_low,
                    "tolerance_ms": float(latency_tolerance_ms),
                    "detail": "paired-bootstrap latency delta lower bound is above tolerance",
                }
            )

    kind = "none"
    if any(detail["metric"] == "quality" for detail in details):
        kind = "quality"
    elif any(detail["metric"] == "cost" for detail in details):
        kind = "cost"
    elif any(detail["metric"] == "latency" for detail in details):
        kind = "latency"
    return {
        "regression": bool(signals),
        "signals": signals,
        "details": details,
        "kind": kind,
        "recommended_action": "rollback" if signals else "none",
        "quality_margin": float(quality_margin),
        "observed_quality_delta": observed_quality_delta,
        "observed_cost_delta_micro_usd": cost.get("delta_total_micro_usd", 0),
        "observed_latency_delta_ms": latency.get("delta_total_ms", 0.0),
        "mcnemar_p_value": mcnemar_p,
        "method": "paired bootstrap/non-inferiority regression detector",
        "generated_at": now_utc(),
    }


def detect_offline_regression(
    comparison: dict[str, Any],
    *,
    quality_margin: float | None = None,
    cost_tolerance_micro_usd: int = 0,
    latency_tolerance_ms: float = 0.0,
    cost_regression_enabled: bool = True,
    latency_regression_enabled: bool = True,
    workflow_id: str = "",
) -> dict[str, Any]:
    if not isinstance(comparison, dict) or "quality" not in comparison:
        raise ValueError("comparison must be a paired comparison result")
    if quality_margin is None:
        quality_margin = float(
            comparison.get("non_inferiority_margin", DEFAULT_NON_INFERIORITY_MARGIN)
        )
    result = _extract_signal_details(
        comparison,
        quality_margin=float(quality_margin),
        cost_tolerance_micro_usd=int(cost_tolerance_micro_usd),
        latency_tolerance_ms=float(latency_tolerance_ms),
        cost_regression_enabled=cost_regression_enabled,
        latency_regression_enabled=latency_regression_enabled,
    )
    result["mode"] = "offline_paired"
    if workflow_id:
        result["workflow_id"] = workflow_id
    result["evidence_links"] = [f"comparison:tasks={comparison.get('tasks', 0)}"]
    return result


def _normalize_online_record(row: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(row, dict):
        raise TypeError("online record must be an object")
    passed_raw = row.get("passed", row.get("correct", row.get("quality")))
    passed = None if passed_raw is None else bool(passed_raw)
    return {
        "task_id": str(row.get("task_id", row.get("workflow_id", ""))),
        "workflow_id": str(row.get("workflow_id", "")),
        "tokens": int(row.get("tokens", row.get("total_tokens", 0))),
        "cost_micro_usd": row.get("cost_micro_usd", row.get("cost_micros", 0)),
        "latency_ms": float(row.get("latency_ms", row.get("latency", 0.0))),
        "passed": passed,
        "holdout": bool(row.get("holdout", False)),
        "overlay_applied": row.get("overlay_applied", row.get("applied")),
    }


def _aggregate_group(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        key = row["task_id"] or row["workflow_id"]
        grouped.setdefault(key, []).append(row)
    out: dict[str, dict[str, Any]] = {}
    for task_id in sorted(grouped):
        items = grouped[task_id]
        count = len(items)
        costs = [Decimal(str(item["cost_micro_usd"])) for item in items]
        passed_items = [item["passed"] for item in items if item["passed"] is not None]
        if passed_items:
            rate = sum(1 for item in passed_items if item) / len(passed_items)
            passed_value: bool | None = rate >= 0.5
        else:
            passed_value = None
        out[task_id] = {
            "task_id": task_id,
            "tokens": round(sum(item["tokens"] for item in items) / count),
            "cost_micro_usd": sum(costs, Decimal(0)) / Decimal(count),
            "latency_ms": sum(item["latency_ms"] for item in items) / count,
            "passed": passed_value,
            "workflow_ids": sorted({item["workflow_id"] for item in items if item["workflow_id"]}),
            "pass_rate": (sum(1 for item in passed_items if item) / len(passed_items))
            if passed_items
            else None,
        }
    return out


def _online_paired_comparison(
    applied_rows: list[dict[str, Any]],
    holdout_rows: list[dict[str, Any]],
    *,
    resamples: int,
    seed: int,
    non_inferiority_margin: float,
) -> tuple[dict[str, Any], dict[str, Any]]:
    applied_group = _aggregate_group(applied_rows)
    holdout_group = _aggregate_group(holdout_rows)
    common = sorted(set(applied_group) & set(holdout_group))
    if common:
        pairs = [
            {
                "task_id": task_id,
                "baseline": holdout_group[task_id],
                "optimized": applied_group[task_id],
            }
            for task_id in common
        ]
        comparison = compare_paired_tasks(
            pairs,
            non_inferiority_margin=non_inferiority_margin,
            resamples=resamples,
            seed=seed,
        )
        return comparison, {"design": "paired by task across applied vs holdout workflows"}

    def summarize_group(group: dict[str, dict[str, Any]]) -> dict[str, Any]:
        items = list(group.values())
        costs = [Decimal(str(item["cost_micro_usd"])) for item in items] or [Decimal(0)]
        passed = [item["passed"] for item in items if item["passed"] is not None]
        return {
            "tokens": sum(item["tokens"] for item in items) / max(1, len(items)),
            "cost": sum(costs, Decimal(0)) / Decimal(len(costs)),
            "latency": sum(item["latency_ms"] for item in items) / max(1, len(items)),
            "passed": passed,
        }

    left = summarize_group(holdout_group)
    right = summarize_group(applied_group)
    rng = random.Random(int(seed))

    def boot_mean_diff(a_values: list[Any], b_values: list[Any], *, exact: bool) -> dict[str, Any]:
        if not a_values or not b_values:
            return {"mean": 0, "low": 0, "high": 0}
        means = []
        for _ in range(int(resamples)):
            if exact:
                left_sum = sum((Decimal(str(a_values[rng.randrange(len(a_values))])) for _ in a_values), Decimal(0))
                right_sum = sum((Decimal(str(b_values[rng.randrange(len(b_values))])) for _ in b_values), Decimal(0))
                means.append(right_sum / Decimal(len(b_values)) - left_sum / Decimal(len(a_values)))
            else:
                left_sum = sum(float(a_values[rng.randrange(len(a_values))]) for _ in a_values)
                right_sum = sum(float(b_values[rng.randrange(len(b_values))]) for _ in b_values)
                means.append(right_sum / len(b_values) - left_sum / len(a_values))
        ordered = sorted(means)
        if exact:
            observed = sum((Decimal(str(v)) for v in b_values), Decimal(0)) / Decimal(len(b_values)) - sum(
                (Decimal(str(v)) for v in a_values), Decimal(0)
            ) / Decimal(len(a_values))
            low = ordered[max(0, int(0.025 * (len(ordered) - 1)))]
            high = ordered[min(len(ordered) - 1, int(0.975 * (len(ordered) - 1)))]
            return {"mean": observed, "low": low, "high": high}
        observed = sum(float(v) for v in b_values) / len(b_values) - sum(float(v) for v in a_values) / len(a_values)
        low = ordered[max(0, int(0.025 * (len(ordered) - 1)))]
        high = ordered[min(len(ordered) - 1, int(0.975 * (len(ordered) - 1)))]
        return {"mean": observed, "low": low, "high": high}

    holdout_costs = [item["cost_micro_usd"] for item in holdout_group.values()] or [0]
    applied_costs = [item["cost_micro_usd"] for item in applied_group.values()] or [0]
    holdout_latency = [item["latency_ms"] for item in holdout_group.values()] or [0.0]
    applied_latency = [item["latency_ms"] for item in applied_group.values()] or [0.0]
    holdout_tokens = [item["tokens"] for item in holdout_group.values()] or [0]
    applied_tokens = [item["tokens"] for item in applied_group.values()] or [0]
    cost_boot = boot_mean_diff(holdout_costs, applied_costs, exact=True)
    latency_boot = boot_mean_diff(holdout_latency, applied_latency, exact=False)
    token_boot = boot_mean_diff(holdout_tokens, applied_tokens, exact=False)
    holdout_passed = [bool(value) for value in left["passed"]]
    applied_passed = [bool(value) for value in right["passed"]]
    base_rate = sum(1 for v in holdout_passed if v) / len(holdout_passed) if holdout_passed else 0.0
    opt_rate = sum(1 for v in applied_passed if v) / len(applied_passed) if applied_passed else 0.0
    quality_boot = boot_mean_diff(
        [float(v) for v in holdout_passed] or [0.0],
        [float(v) for v in applied_passed] or [0.0],
        exact=False,
    )
    comparison = {
        "tasks": max(len(holdout_group), len(applied_group)),
        "declared_before_run": True,
        "non_inferiority_margin": float(non_inferiority_margin),
        "methodology": {
            "design": "online applied-overlay vs holdout aggregate independent bootstrap",
            "bootstrap": "independent group resampling",
            "resamples": int(resamples),
            "seed": int(seed),
        },
        "tokens": {
            "delta_total": int(right["tokens"] - left["tokens"]),
            "delta_mean": round(float(token_boot["mean"]), 3),
            "delta_mean_ci95_low": round(float(token_boot["low"]), 3),
            "delta_mean_ci95_high": round(float(token_boot["high"]), 3),
            "ci_excludes_zero": bool(token_boot["low"] > 0 or token_boot["high"] < 0),
        },
        "cost": {
            "unit": "micro_usd",
            "delta_total_micro_usd": cost_boot["mean"],
            "delta_mean_micro_usd": cost_boot["mean"],
            "delta_mean_ci95_low_micro_usd": cost_boot["low"],
            "delta_mean_ci95_high_micro_usd": cost_boot["high"],
            "ci_excludes_zero": bool(cost_boot["low"] > 0 or cost_boot["high"] < 0),
            "reduction_significant": bool(cost_boot["high"] < 0),
            "increase_significant": bool(cost_boot["low"] > 0),
        },
        "latency": {
            "unit": "ms",
            "delta_total_ms": round(float(latency_boot["mean"]), 3),
            "delta_mean_ms": round(float(latency_boot["mean"]), 3),
            "delta_mean_ci95_low_ms": round(float(latency_boot["low"]), 3),
            "delta_mean_ci95_high_ms": round(float(latency_boot["high"]), 3),
            "ci_excludes_zero": bool(latency_boot["low"] > 0 or latency_boot["high"] < 0),
            "increase_significant": bool(latency_boot["low"] > 0),
            "reduction_significant": bool(latency_boot["high"] < 0),
        },
        "quality": {
            "evaluated_tasks": max(len(holdout_passed), len(applied_passed)),
            "excluded_tasks": 0,
            "baseline_accuracy": round(base_rate, 6),
            "optimized_accuracy": round(opt_rate, 6),
            "accuracy_delta": round(opt_rate - base_rate, 6),
            "accuracy_delta_ci95_low": round(float(quality_boot["low"]), 6),
            "accuracy_delta_ci95_high": round(float(quality_boot["high"]), 6),
            "predeclared_non_inferiority_margin": float(non_inferiority_margin),
            "non_inferiority_pass": bool(
                quality_boot["low"] >= float(non_inferiority_margin) and bool(holdout_passed or applied_passed)
            ),
            "mcnemar": {
                "optimized_correct_baseline_wrong": 0,
                "optimized_wrong_baseline_correct": 0,
                "discordant_pairs": 0,
                "exact_two_sided_p_value": 1.0,
                "p_value": 1.0,
                "method": "not applicable to unpaired online aggregate",
            },
        },
        "judged_subset": {"evaluated_tasks": 0, "proxy": True, "note": "checker-only online evaluation"},
    }
    return comparison, {"design": "unpaired aggregate across groups"}


def detect_online_regression(
    applied_or_records: Any,
    holdout: Any | None = None,
    *,
    non_inferiority_margin: float = DEFAULT_NON_INFERIORITY_MARGIN,
    holdout_fraction_bps: int | None = None,
    resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    cost_tolerance_micro_usd: int = 0,
    latency_tolerance_ms: float = 0.0,
) -> dict[str, Any]:
    if holdout is None:
        if not isinstance(applied_or_records, list):
            raise ValueError("online regression needs record list or applied/holdout lists")
        records = [_normalize_online_record(row) for row in applied_or_records]
        for row, raw in zip(records, applied_or_records):
            if "holdout" not in raw and holdout_fraction_bps is not None:
                row["holdout"] = is_holdout(row["workflow_id"], int(holdout_fraction_bps))
        applied_rows = [
            row
            for row in records
            if not row["holdout"] and row["overlay_applied"] is not False
        ]
        holdout_rows = [row for row in records if row["holdout"]]
    else:
        applied_rows = [_normalize_online_record(row) for row in applied_or_records]
        holdout_rows = [_normalize_online_record(row) for row in holdout]
        for row in applied_rows:
            row["holdout"] = False
            row["overlay_applied"] = True
        for row in holdout_rows:
            row["holdout"] = True
            row["overlay_applied"] = False
    if not applied_rows:
        raise ValueError("online regression needs applied overlay records")
    if not holdout_rows:
        raise ValueError("online regression needs holdout records")
    comparison, design = _online_paired_comparison(
        applied_rows,
        holdout_rows,
        resamples=resamples,
        seed=seed,
        non_inferiority_margin=non_inferiority_margin,
    )
    result = _extract_signal_details(
        comparison,
        quality_margin=float(non_inferiority_margin),
        cost_tolerance_micro_usd=int(cost_tolerance_micro_usd),
        latency_tolerance_ms=float(latency_tolerance_ms),
        cost_regression_enabled=True,
        latency_regression_enabled=True,
    )
    result["mode"] = "online_overlay_vs_holdout"
    result["online"] = {
        "design": design["design"],
        "applied_workflow_count": len({row["workflow_id"] for row in applied_rows if row["workflow_id"]}),
        "holdout_workflow_count": len({row["workflow_id"] for row in holdout_rows if row["workflow_id"]}),
        "applied_runs": len(applied_rows),
        "holdout_runs": len(holdout_rows),
        "holdout_fraction_bps": holdout_fraction_bps,
        "holdout_workflow_ids": sorted({row["workflow_id"] for row in holdout_rows if row["workflow_id"]}),
    }
    result["comparison"] = comparison
    result["evidence_links"] = [
        f"online:applied_runs={len(applied_rows)}",
        f"online:holdout_runs={len(holdout_rows)}",
    ]
    return result


class RollbackClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout: float = 10.0,
        tenant_id: str = "",
        transport: Any | None = None,
    ) -> None:
        self.base_url = str(base_url).rstrip("/")
        self.api_key = str(api_key)
        self.timeout = float(timeout)
        self.tenant_id = tenant_id
        self.transport = transport

    def __call__(
        self,
        workflow_id: str,
        *,
        reason: str = "regression detected",
        tenant_id: str = "",
    ) -> dict[str, Any]:
        import httpx

        url = f"{self.base_url}/api/v1/workflows/{workflow_id}/rollback"
        payload = {"reason": reason}
        headers = {"Authorization": f"Bearer {self.api_key}"}
        if self.transport is not None:
            response = self.transport("POST", url, json=payload, headers=headers)
        else:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.post(url, json=payload, headers=headers)
        status_code = int(getattr(response, "status_code", 0))
        try:
            body = response.json()
        except Exception:  # noqa: BLE001
            body = {"raw": getattr(response, "text", "")}
        if status_code < 200 or status_code >= 300:
            raise RuntimeError(f"rollback hook failed: status={status_code} body={body}")
        rolled_back = body.get("rolled_back", []) if isinstance(body, dict) else []
        return {
            "status_code": status_code,
            "rolled_back": rolled_back,
            "raw": body,
            "hook": "POST /api/v1/workflows/{id}/rollback",
            "tenant_id": tenant_id or self.tenant_id,
        }


def _extract_audit_decisions(rollback_result: Any) -> list[dict[str, Any]]:
    if not isinstance(rollback_result, dict):
        return []
    rolled_back = rollback_result.get("rolled_back")
    if not isinstance(rolled_back, list):
        rolled_back = rollback_result.get("raw", {}).get("rolled_back", []) if isinstance(rollback_result.get("raw"), dict) else []
    audit: list[dict[str, Any]] = []
    for record in rolled_back or []:
        if not isinstance(record, dict):
            continue
        decisions = record.get("decisions") or []
        for decision in decisions:
            if isinstance(decision, dict) and decision.get("decision") == "rolled_back":
                audit.append(
                    {
                        "recommendation_id": record.get("recommendation_id", ""),
                        "decision": "rolled_back",
                        "actor": decision.get("actor", ""),
                        "reason": decision.get("reason", ""),
                        "via": decision.get("via", ""),
                        "decision_id": decision.get("decision_id", ""),
                    }
                )
    return audit


def handle_regression(
    signal: dict[str, Any],
    rollback_hook: Callable[..., Any] | None = None,
    *,
    workflow_id: str,
    tenant_id: str = "",
    reason: str = "",
    raise_on_error: bool = False,
) -> dict[str, Any]:
    if not isinstance(signal, dict):
        raise TypeError("signal must be an object")
    signals = list(signal.get("signals", []))
    if not signal.get("regression"):
        return {
            "regression": False,
            "rollback_called": False,
            "rolled_back_count": 0,
            "audited": False,
            "regression_signals": signals,
            "audit": None,
        }
    if rollback_hook is None:
        return {
            "regression": True,
            "rollback_called": False,
            "success": False,
            "rolled_back_count": 0,
            "audited": False,
            "regression_signals": signals,
            "error": "rollback_hook_required",
            "audit": None,
        }
    rollback_reason = reason or ("regression detected: " + ",".join(signals) if signals else "regression detected")
    result: dict[str, Any] = {}
    error = ""
    try:
        try:
            result = rollback_hook(workflow_id=workflow_id, tenant_id=tenant_id, reason=rollback_reason)
        except TypeError:
            result = rollback_hook(workflow_id, rollback_reason)
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        if raise_on_error:
            raise
    audit_decisions = _extract_audit_decisions(result)
    rolled_back = result.get("rolled_back", []) if isinstance(result, dict) else []
    audit = {
        "event_type": "workflow.recommendation.rolled_back",
        "actor_expected": "regression:session-e",
        "audited": bool(audit_decisions)
        or (
            isinstance(result, dict)
            and result.get("status_code") == 200
            and isinstance(rolled_back, list)
            and len(rolled_back) > 0
        ),
        "decisions": audit_decisions,
        "rollback_reason": rollback_reason,
    }
    return {
        "regression": True,
        "rollback_called": True,
        "success": not error,
        "error": error,
        "workflow_id": workflow_id,
        "tenant_id": tenant_id,
        "regression_signals": signals,
        "rollback_result": result,
        "rolled_back_count": len(rolled_back) if isinstance(rolled_back, list) else 0,
        "rolled_back_recommendation_ids": [
            record.get("recommendation_id", "")
            for record in (rolled_back if isinstance(rolled_back, list) else [])
            if isinstance(record, dict)
        ],
        "audited": bool(audit["audited"]),
        "audit": audit,
        "generated_at": now_utc(),
    }


def evaluate_detector_cases(cases: list[dict[str, Any]]) -> dict[str, Any]:
    tp = tn = fp = fn = 0
    rows = []
    for case in cases:
        expected = bool(case.get("expected_regression"))
        if "signal" in case:
            actual = bool(case["signal"].get("regression"))
            signals = list(case["signal"].get("signals", []))
        else:
            signal = detect_offline_regression(case["comparison"])
            actual = bool(signal["regression"])
            signals = list(signal["signals"])
        if expected and actual:
            tp += 1
        elif not expected and not actual:
            tn += 1
        elif not expected and actual:
            fp += 1
        else:
            fn += 1
        rows.append(
            {
                "name": case.get("name", ""),
                "expected_regression": expected,
                "detected_regression": actual,
                "correct": expected == actual,
                "signals": signals,
            }
        )
    sensitivity = tp / (tp + fn) if (tp + fn) else 0.0
    specificity = tn / (tn + fp) if (tn + fp) else 0.0
    return {
        "cases": len(cases),
        "tp": tp,
        "tn": tn,
        "fp": fp,
        "fn": fn,
        "sensitivity": round(sensitivity, 6),
        "specificity": round(specificity, 6),
        "accuracy": round((tp + tn) / len(cases), 6) if cases else 0.0,
        "rows": rows,
    }


detect_regression = detect_offline_regression
offline_regression = detect_offline_regression
online_regression = detect_online_regression
detect_regression_offline = detect_offline_regression
detect_regression_online = detect_online_regression
trigger_rollback = handle_regression
