"""Prediction-error calibration for Session C recommendations."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from evaluation.serde import now_utc
from workflow.v1 import workflow_pb2

CALIBRATION_MIN_SAMPLES = 5
CALIBRATION_MAX_RELATIVE_MAE = Decimal("0.25")
CALIBRATION_MIN_SIGN_AGREEMENT = 0.8
CALIBRATION_MIN_INTERVAL_COVERAGE = 0.8


def _rec_field(rec: Any, name: str, default: Any = "") -> Any:
    if isinstance(rec, dict):
        return rec.get(name, default)
    return getattr(rec, name, default)


def rule_for_recommendation(rec: Any) -> str:
    explicit = str(_rec_field(rec, "rule_id", "") or _rec_field(rec, "rule", "") or "").strip()
    if explicit:
        return explicit
    text = " ".join(
        str(_rec_field(rec, key, "") or "")
        for key in ("original_strategy", "proposed_strategy", "type", "explanation")
    ).lower()
    if "duplicate" in text or "dedup" in text or "reuse_canonical" in text:
        return "duplicate_call"
    if "context" in text and ("redundant" in text or "repeated" in text or "deduplicate_repeated" in text):
        return "excess_context"
    if "handoff" in text:
        return "redundant_handoff"
    if "parallel" in text or "sequenc" in text:
        return "unnecessary_sequencing"
    if "bottleneck" in text or "long_pole" in text or "critical_path" in text:
        return "bottleneck"
    signal = str(_rec_field(rec, "signal", "") or "").strip()
    return signal or "generic"


def _to_decimal(
    value: Any, default: Decimal = Decimal(0), *, allow_float: bool = False
) -> Decimal:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        raise TypeError("money/measure must not be bool")
    if isinstance(value, float):
        if not allow_float:
            raise TypeError("money must be integer micro-USD or Decimal, not float")
        return Decimal(str(value))
    return Decimal(value) if not isinstance(value, Decimal) else value


def _sign(value: Decimal) -> int:
    if value > 0:
        return 1
    if value < 0:
        return -1
    return 0


def calibration_report(
    observations: list[dict[str, Any]],
    *,
    min_samples: int = CALIBRATION_MIN_SAMPLES,
    max_relative_mae: Decimal = CALIBRATION_MAX_RELATIVE_MAE,
    min_sign_agreement: float = CALIBRATION_MIN_SIGN_AGREEMENT,
    min_interval_coverage: float = CALIBRATION_MIN_INTERVAL_COVERAGE,
) -> dict[str, Any]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for observation in observations:
        if not isinstance(observation, dict):
            raise TypeError("calibration observation must be an object")
        rule = str(observation.get("rule") or observation.get("rule_id") or "").strip()
        if not rule:
            rule = rule_for_recommendation(observation)
        grouped.setdefault(rule, []).append(observation)

    rules_out: dict[str, Any] = {}
    for rule in sorted(grouped):
        rows = grouped[rule]
        cost_errors: list[Decimal] = []
        abs_cost_errors: list[Decimal] = []
        measured_abs_costs: list[Decimal] = []
        latency_errors: list[Decimal] = []
        abs_latency_errors: list[Decimal] = []
        sign_matches = 0
        coverage_hits = 0
        coverage_total = 0
        for row in rows:
            predicted_cost = _to_decimal(
                row.get("predicted_cost_delta_micro_usd", row.get("expected_cost_delta_micro_usd"))
            )
            measured_cost = _to_decimal(
                row.get("measured_cost_delta_micro_usd", row.get("measured_cost_micro_usd"))
            )
            error = measured_cost - predicted_cost
            cost_errors.append(error)
            abs_cost_errors.append(abs(error))
            measured_abs_costs.append(abs(measured_cost))
            predicted_latency = _to_decimal(
                row.get("predicted_latency_delta_ms", row.get("expected_latency_delta_ms")),
                allow_float=True,
            )
            measured_latency = _to_decimal(
                row.get("measured_latency_delta_ms", row.get("measured_latency_ms")),
                allow_float=True,
            )
            latency_error = measured_latency - predicted_latency
            latency_errors.append(latency_error)
            abs_latency_errors.append(abs(latency_error))
            cost_sign_ok = _sign(measured_cost) == _sign(predicted_cost)
            latency_present = predicted_latency != 0 or measured_latency != 0
            latency_sign_ok = not latency_present or _sign(measured_latency) == _sign(predicted_latency)
            if cost_sign_ok and latency_sign_ok:
                sign_matches += 1
            interval = row.get("predicted_interval") or row.get("expected_cost_delta_interval")
            if isinstance(interval, dict):
                low = _to_decimal(interval.get("low_micro_usd", interval.get("low")))
                high = _to_decimal(interval.get("high_micro_usd", interval.get("high")))
                coverage_total += 1
                if low <= measured_cost <= high:
                    coverage_hits += 1
        n = len(rows)
        cost_mae = sum(abs_cost_errors, Decimal(0)) / Decimal(n)
        cost_mean_error = sum(cost_errors, Decimal(0)) / Decimal(n)
        latency_mae = sum(abs_latency_errors, Decimal(0)) / Decimal(n)
        latency_mean_error = sum(latency_errors, Decimal(0)) / Decimal(n)
        mean_abs_measured = (
            sum(measured_abs_costs, Decimal(0)) / Decimal(n) if n else Decimal(1)
        )
        denominator = max(mean_abs_measured, Decimal(1))
        relative_mae = cost_mae / denominator
        sign_agreement = (sign_matches / n) if n else 0.0
        interval_coverage = (coverage_hits / coverage_total) if coverage_total else None
        checks = {
            "enough_samples": n >= int(min_samples),
            "relative_mae_within_limit": relative_mae <= max_relative_mae,
            "sign_agreement_within_limit": sign_agreement >= float(min_sign_agreement),
            "interval_coverage_within_limit": (
                interval_coverage is None or interval_coverage >= float(min_interval_coverage)
            ),
        }
        calibrated = all(checks.values())
        rules_out[rule] = {
            "rule": rule,
            "samples": n,
            "cost_prediction_error_mae_micro_usd": cost_mae,
            "cost_prediction_error_mean_micro_usd": cost_mean_error,
            "latency_prediction_error_mae_ms": latency_mae,
            "latency_prediction_error_mean_ms": latency_mean_error,
            "relative_cost_mae": relative_mae,
            "sign_agreement": round(sign_agreement, 6),
            "interval_coverage": round(interval_coverage, 6) if interval_coverage is not None else None,
            "reliability_analysis": {
                "criterion": {
                    "min_samples": int(min_samples),
                    "max_relative_mae": max_relative_mae,
                    "min_sign_agreement": float(min_sign_agreement),
                    "min_interval_coverage": float(min_interval_coverage),
                },
                "checks": checks,
                "supported": calibrated,
            },
            "calibrated": calibrated,
            "confidence_kind": "calibrated" if calibrated else "rule",
        }

    return {
        "method": "prediction error vs paired measured delta per Session C rule",
        "criterion": {
            "min_samples": int(min_samples),
            "max_relative_mae": max_relative_mae,
            "min_sign_agreement": float(min_sign_agreement),
            "min_interval_coverage": float(min_interval_coverage),
        },
        "rules": rules_out,
        "rules_checked": len(rules_out),
        "calibrated_rules": sorted(rule for rule, data in rules_out.items() if data["calibrated"]),
        "rule_confidence_rules": sorted(rule for rule, data in rules_out.items() if not data["calibrated"]),
        "note": "confidence_kind is relabeled calibrated only when the reliability analysis supports it",
        "generated_at": now_utc(),
    }


calibrate = calibration_report


def apply_calibration(
    recommendations: Any,
    report: dict[str, Any],
) -> list[dict[str, Any]]:
    updated: list[dict[str, Any]] = []
    rules = report.get("rules", {}) if isinstance(report, dict) else {}
    for rec in recommendations:
        rule = rule_for_recommendation(rec)
        calibrated = bool(rules.get(rule, {}).get("calibrated", False))
        target = "calibrated" if calibrated else "rule"
        if isinstance(rec, dict):
            rec["confidence_kind"] = target
        elif hasattr(rec, "confidence_kind"):
            rec.confidence_kind = (
                workflow_pb2.CONFIDENCE_KIND_CALIBRATED
                if calibrated
                else workflow_pb2.CONFIDENCE_KIND_RULE
            )
        updated.append(
            {
                "recommendation_id": str(_rec_field(rec, "recommendation_id", "")),
                "rule": rule,
                "calibrated": calibrated,
                "confidence_kind": target,
            }
        )
    return updated


relabel_confidence_kinds = apply_calibration
