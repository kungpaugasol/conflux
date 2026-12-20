"""Deterministic bottleneck rules."""

from __future__ import annotations

from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import GraphView, ordered_pair_reachable
from analysis.pricing import PricingTable
from analysis.rules.dependencies import simulate_parallelized_critical_path
from analysis.types import RuleFinding, sanitize_label
from workflow.v1 import workflow_pb2

RULE_ID = "bottlenecks.critical_path_and_latency"
RULE_FAMILY = "bottlenecks"

_EXCLUDED_EDGE_TYPES = frozenset(
    {
        workflow_pb2.EDGE_TYPE_RETRY_OF,
        workflow_pb2.EDGE_TYPE_CONDITIONAL,
        workflow_pb2.EDGE_TYPE_UNSPECIFIED,
    }
)


def _coerce_graph(graph: Any) -> GraphView:
    return graph if isinstance(graph, GraphView) else GraphView(graph)


def _median(values: list[int]) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) // 2


def _critical_path_share(
    view: GraphView, cfg: RulesConfig
) -> list[RuleFinding]:
    simulation = simulate_parallelized_critical_path(view, cfg)
    if len(simulation.execution_ids) < 2 or simulation.latency_ms <= 0:
        return []
    findings: list[RuleFinding] = []
    for execution_id in simulation.execution_ids:
        execution = view.by_id.get(execution_id)
        if execution is None or execution.inactive:
            continue
        latency = max(0, execution.latency_ms)
        if latency <= 0:
            continue
        share_bps = (latency * 10000) // simulation.latency_ms
        if share_bps < cfg.critical_path_share_bps:
            continue
        message = (
            f"Execution {sanitize_label(execution_id, cfg.max_label_chars)} dominates the critical path "
            f"with {latency} ms of {simulation.latency_ms} ms "
            f"({share_bps} bps share, threshold {cfg.critical_path_share_bps} bps)."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="bottleneck_critical_path",
                severity="medium",
                subject_id=execution_id,
                message=message,
                evidence_cost_micro_usd=max(0, execution.cost_micro_usd),
                evidence_latency_ms=latency,
                execution_ids=(execution_id,),
                edge_ids=(),
                metrics=(
                    ("latency_ms", latency),
                    ("critical_path_latency_ms", simulation.latency_ms),
                    ("critical_path_share_bps", share_bps),
                    ("threshold_bps", cfg.critical_path_share_bps),
                ),
                data={
                    "kind": "critical_path_share",
                    "execution_id": execution_id,
                    "critical_path_ids": simulation.execution_ids,
                    "latency_ms": latency,
                    "critical_path_latency_ms": simulation.latency_ms,
                    "share_bps": share_bps,
                    "threshold_bps": cfg.critical_path_share_bps,
                },
            )
        )
    return findings


def _long_pole(view: GraphView, cfg: RulesConfig) -> list[RuleFinding]:
    executions = view.active_executions(include_retry=False)
    if len(executions) < 2:
        return []
    latencies = {item.execution_id: max(0, item.latency_ms) for item in executions}
    findings: list[RuleFinding] = []
    for execution in executions:
        latency = latencies[execution.execution_id]
        if latency < cfg.long_pole_min_latency_ms or latency <= 0:
            continue
        others = [
            latencies[other.execution_id]
            for other in executions
            if other.execution_id != execution.execution_id
        ]
        median = _median(others)
        if median <= 0:
            continue
        if latency <= median or latency < median * cfg.long_pole_factor:
            continue
        message = (
            f"Long-pole execution {sanitize_label(execution.execution_id, cfg.max_label_chars)} "
            f"took {latency} ms versus peer median {median} ms "
            f"(factor {cfg.long_pole_factor}x threshold)."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="bottleneck_long_pole",
                severity="medium",
                subject_id=execution.execution_id,
                message=message,
                evidence_cost_micro_usd=max(0, execution.cost_micro_usd),
                evidence_latency_ms=latency,
                execution_ids=(execution.execution_id,),
                edge_ids=(),
                metrics=(
                    ("latency_ms", latency),
                    ("peer_median_latency_ms", median),
                    ("long_pole_factor", cfg.long_pole_factor),
                ),
                data={
                    "kind": "long_pole",
                    "execution_id": execution.execution_id,
                    "latency_ms": latency,
                    "peer_median_latency_ms": median,
                    "factor": cfg.long_pole_factor,
                },
            )
        )
    return findings


def _serialized_fan_in(view: GraphView, cfg: RulesConfig) -> list[RuleFinding]:
    ordering = view.declared_ordering_adjacency()
    findings: list[RuleFinding] = []
    for join in view.active_executions(include_retry=False):
        incoming = [
            edge
            for edge in view.incoming(join.execution_id)
            if edge.type not in _EXCLUDED_EDGE_TYPES
            and edge.from_id in view.by_id
            and not view.by_id[edge.from_id].inactive
        ]
        predecessor_ids = sorted({edge.from_id for edge in incoming})
        if len(predecessor_ids) < cfg.serialized_fanin_min:
            continue
        independent = True
        for index, left in enumerate(predecessor_ids):
            for right in predecessor_ids[index + 1 :]:
                if ordered_pair_reachable(ordering, left, right):
                    independent = False
                    break
            if not independent:
                break
        if not independent:
            continue
        intervals: list[tuple[int, int, str]] = []
        missing_interval = False
        for predecessor_id in predecessor_ids:
            predecessor = view.by_id[predecessor_id]
            interval = predecessor.interval()
            if interval is None:
                missing_interval = True
                break
            intervals.append((interval[0], interval[1], predecessor_id))
        if missing_interval:
            continue
        intervals.sort()
        serialized = True
        for index in range(len(intervals) - 1):
            if intervals[index][1] > intervals[index + 1][0]:
                serialized = False
                break
        if not serialized:
            continue
        span = max(0, intervals[-1][1] - intervals[0][0])
        max_latency = max(max(0, view.by_id[item].latency_ms) for item in predecessor_ids)
        savings = max(0, span - max_latency)
        join_cost = max(0, join.cost_micro_usd)
        edge_ids = tuple(sorted(edge.key for edge in incoming))
        execution_ids = tuple(predecessor_ids + [join.execution_id])
        message = (
            f"Serialized fan-in at execution {sanitize_label(join.execution_id, cfg.max_label_chars)} "
            f"waits on {len(predecessor_ids)} independent predecessors running sequentially "
            f"({span} ms span vs {max_latency} ms max branch); "
            f"predecessors: {', '.join(sanitize_label(item, cfg.max_label_chars) for item in predecessor_ids[:8])}."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="bottleneck_serialized_fanin",
                severity="medium",
                subject_id=join.execution_id,
                message=message,
                evidence_cost_micro_usd=join_cost,
                evidence_latency_ms=span,
                execution_ids=execution_ids,
                edge_ids=edge_ids,
                metrics=(
                    ("fan_in", len(predecessor_ids)),
                    ("serialized_span_ms", span),
                    ("max_branch_latency_ms", max_latency),
                    ("potential_savings_ms", savings),
                ),
                data={
                    "kind": "serialized_fan_in",
                    "join_id": join.execution_id,
                    "predecessor_ids": tuple(predecessor_ids),
                    "edges": edge_ids,
                    "serialized_span_ms": span,
                    "max_branch_latency_ms": max_latency,
                    "potential_savings_ms": savings,
                },
            )
        )
    return findings


def _retry_storms(view: GraphView, cfg: RulesConfig) -> list[RuleFinding]:
    groups: dict[tuple[str, str], list[Any]] = {}
    for execution in view.executions:
        if not view.is_retry(execution):
            continue
        groups.setdefault((execution.agent_id, execution.task_id), []).append(execution)
    findings: list[RuleFinding] = []
    for (agent_id, task_id), items in sorted(groups.items()):
        if len(items) < cfg.retry_storm_min_retries:
            continue
        ordered = sorted(items, key=lambda item: (item.started_at_ms, item.execution_id))
        retry_ids = tuple(item.execution_id for item in ordered)
        retry_cost = sum(max(0, item.cost_micro_usd) for item in ordered)
        retry_latency = sum(max(0, item.latency_ms) for item in ordered)
        message = (
            f"Retry storm detected for agent {sanitize_label(agent_id, cfg.max_label_chars)} "
            f"task {sanitize_label(task_id, cfg.max_label_chars)}: {len(ordered)} retries "
            f"(threshold {cfg.retry_storm_min_retries}) consuming {retry_cost} micro-USD and "
            f"{retry_latency} ms across {', '.join(sanitize_label(item, cfg.max_label_chars) for item in retry_ids[:8])}."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="bottleneck_retry_storm",
                severity="high",
                subject_id=retry_ids[0],
                message=message,
                evidence_cost_micro_usd=retry_cost,
                evidence_latency_ms=retry_latency,
                execution_ids=retry_ids,
                edge_ids=(),
                metrics=(
                    ("retry_count", len(ordered)),
                    ("retry_threshold", cfg.retry_storm_min_retries),
                    ("retry_cost_micro_usd", retry_cost),
                    ("retry_latency_ms", retry_latency),
                ),
                data={
                    "kind": "retry_storm",
                    "agent_id": agent_id,
                    "task_id": task_id,
                    "retry_ids": retry_ids,
                    "retry_count": len(ordered),
                },
            )
        )
    return findings


def _high_queue_wait(view: GraphView, cfg: RulesConfig) -> list[RuleFinding]:
    findings: list[RuleFinding] = []
    for execution in view.active_executions(include_retry=True):
        queue_wait = max(0, execution.queue_wait_ms)
        if queue_wait <= 0:
            continue
        latency = max(0, execution.latency_ms)
        share_bps = (queue_wait * 10000) // latency if latency > 0 else 10000
        absolute_trigger = queue_wait >= cfg.high_queue_wait_ms
        share_trigger = (
            queue_wait >= cfg.high_queue_wait_min_ms
            and latency > 0
            and share_bps >= cfg.queue_wait_share_bps
        )
        if not absolute_trigger and not share_trigger:
            continue
        message = (
            f"High queue wait at execution {sanitize_label(execution.execution_id, cfg.max_label_chars)}: "
            f"{queue_wait} ms queued of {latency} ms latency ({share_bps} bps, "
            f"threshold {cfg.high_queue_wait_ms} ms)."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="bottleneck_high_queue_wait",
                severity="medium",
                subject_id=execution.execution_id,
                message=message,
                evidence_cost_micro_usd=max(0, execution.cost_micro_usd),
                evidence_latency_ms=latency,
                execution_ids=(execution.execution_id,),
                edge_ids=(),
                metrics=(
                    ("queue_wait_ms", queue_wait),
                    ("latency_ms", latency),
                    ("queue_wait_share_bps", share_bps),
                    ("threshold_ms", cfg.high_queue_wait_ms),
                ),
                data={
                    "kind": "high_queue_wait",
                    "execution_id": execution.execution_id,
                    "queue_wait_ms": queue_wait,
                    "latency_ms": latency,
                    "share_bps": share_bps,
                    "threshold_ms": cfg.high_queue_wait_ms,
                },
            )
        )
    return findings


def detect(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    del pricing
    cfg = coerce_config(config)
    view = _coerce_graph(graph)
    findings: list[RuleFinding] = []
    findings.extend(_critical_path_share(view, cfg))
    findings.extend(_long_pole(view, cfg))
    findings.extend(_serialized_fan_in(view, cfg))
    findings.extend(_retry_storms(view, cfg))
    findings.extend(_high_queue_wait(view, cfg))
    findings.sort(key=lambda item: item.finding_id)
    return findings


def detect_bottlenecks(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    return detect(graph, config, pricing)
