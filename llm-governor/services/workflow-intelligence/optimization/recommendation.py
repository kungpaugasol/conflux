"""Shared recommendation construction with integer micro-USD intervals."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.types import sanitize_label
from analysis.versions import ANALYZER_VERSION, RULE_SET_VERSION
from workflow.v1 import workflow_pb2

_RISK_ENUM = {
    "low": workflow_pb2.QUALITY_RISK_LOW,
    "medium": workflow_pb2.QUALITY_RISK_MEDIUM,
    "high": workflow_pb2.QUALITY_RISK_HIGH,
}


def interval_for_delta(delta: int, interval_pct: int) -> tuple[int, int]:
    delta = int(delta)
    if delta == 0 or interval_pct <= 0:
        return delta, delta
    width = max(1, (abs(delta) * int(interval_pct) + 99) // 100)
    if delta < 0:
        low = delta - width
        high = min(0, delta + width)
    else:
        low = max(0, delta - width)
        high = delta + width
    return low, high


def _proto_interval(low: int, high: int) -> workflow_pb2.Int64Interval:
    return workflow_pb2.Int64Interval(low=int(low), high=int(high))


def recommendation_id_for(key: str) -> str:
    digest = hashlib.sha256(
        f"{ANALYZER_VERSION}:{RULE_SET_VERSION}:{key}".encode()
    ).hexdigest()
    return "rec-" + digest[:20]


def make_recommendation(
    *,
    key: str,
    original_strategy: str,
    proposed_strategy: str,
    cost_delta: int,
    latency_delta: int,
    quality_risk: str,
    quality_impact_note: str,
    confidence_bps: int,
    explanation: str,
    evidence: Iterable[str],
    input_graph_hash: str,
    config: RulesConfig | Any | None = None,
    cost_interval: tuple[int, int] | None = None,
    latency_interval: tuple[int, int] | None = None,
) -> workflow_pb2.Recommendation:
    cfg = coerce_config(config)
    cost = int(cost_delta)
    latency = int(latency_delta)
    if cost_interval is None:
        cost_low, cost_high = interval_for_delta(cost, cfg.interval_pct)
    else:
        cost_low, cost_high = sorted((int(cost_interval[0]), int(cost_interval[1])))
        cost_low = min(cost_low, cost)
        cost_high = max(cost_high, cost)
    if latency_interval is None:
        latency_low, latency_high = interval_for_delta(latency, cfg.interval_pct)
    else:
        latency_low, latency_high = sorted((int(latency_interval[0]), int(latency_interval[1])))
        latency_low = min(latency_low, latency)
        latency_high = max(latency_high, latency)
    bounded_confidence = max(0, min(10000, int(confidence_bps)))
    evidence_items: list[str] = []
    seen: set[str] = set()
    for item in evidence:
        safe = sanitize_label(item, 192)
        if safe and safe not in seen:
            seen.add(safe)
            evidence_items.append(safe)
        if len(evidence_items) >= cfg.max_evidence_items:
            break
    if not evidence_items:
        evidence_items = ["workflow:no-evidence-reference"]
    risk = _RISK_ENUM.get(str(quality_risk).lower(), workflow_pb2.QUALITY_RISK_MEDIUM)
    return workflow_pb2.Recommendation(
        recommendation_id=recommendation_id_for(key),
        original_strategy=sanitize_label(original_strategy, 120),
        proposed_strategy=sanitize_label(proposed_strategy, 120),
        expected_cost_delta_micro_usd=cost,
        expected_cost_delta_micro_usd_interval=_proto_interval(cost_low, cost_high),
        expected_latency_delta_ms=latency,
        expected_latency_delta_ms_interval=_proto_interval(latency_low, latency_high),
        quality_risk=risk,
        quality_impact_note=sanitize_label(quality_impact_note, 400),
        confidence=bounded_confidence / 10000.0,
        confidence_kind=workflow_pb2.CONFIDENCE_KIND_RULE,
        explanation=sanitize_label(explanation, 1200),
        evidence=evidence_items,
        approval_level=workflow_pb2.APPROVAL_LEVEL_ADVISORY_ONLY,
        execution_mode=workflow_pb2.EXECUTION_MODE_ADVISORY,
        analyzer_version=ANALYZER_VERSION,
        rule_set_version=RULE_SET_VERSION,
        input_graph_hash=input_graph_hash,
    )
