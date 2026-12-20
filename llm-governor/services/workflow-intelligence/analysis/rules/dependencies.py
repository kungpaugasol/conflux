"""Deterministic dependency and sequencing rules."""

from __future__ import annotations

import heapq
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import (
    ExecutionInfo,
    GraphView,
    ordered_pair_reachable,
)
from analysis.pricing import PricingTable
from analysis.types import RuleFinding, sanitize_label

RULE_ID = "dependencies.sequencing"
RULE_FAMILY = "dependencies"


@dataclass(frozen=True)
class CriticalPathSimulation:
    execution_ids: tuple[str, ...]
    latency_ms: int
    has_inferred: bool


def _coerce_graph(graph: Any) -> GraphView:
    return graph if isinstance(graph, GraphView) else GraphView(graph)


def _latency_weight(execution: ExecutionInfo) -> int:
    if execution.latency_ms > 0:
        return execution.latency_ms
    interval = execution.interval()
    if interval is not None and interval[1] > interval[0]:
        return interval[1] - interval[0]
    return 0


def _longest_path(
    node_ids: Iterable[str],
    adjacency: dict[str, set[str]],
    weights: dict[str, int],
) -> tuple[tuple[str, ...], int]:
    nodes = sorted(set(node_ids))
    node_set = set(nodes)
    filtered = {
        node: sorted(nxt for nxt in adjacency.get(node, set()) if nxt in node_set)
        for node in nodes
    }
    indegree = {node: 0 for node in nodes}
    for node in nodes:
        for nxt in filtered[node]:
            if nxt != node:
                indegree[nxt] += 1
    ready: list[str] = [node for node in nodes if indegree[node] == 0]
    heapq.heapify(ready)
    order: list[str] = []
    while ready:
        current = heapq.heappop(ready)
        order.append(current)
        for nxt in filtered[current]:
            if nxt == current:
                continue
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                heapq.heappush(ready, nxt)
    processed = set(order)
    remaining = [node for node in nodes if node not in processed]
    order.extend(remaining)
    position = {node: index for index, node in enumerate(order)}

    dist = {node: weights.get(node, 0) for node in nodes}
    prev: dict[str, str] = {}
    for current in order:
        for nxt in filtered[current]:
            if position.get(nxt, -1) <= position[current]:
                continue
            candidate = dist[current] + weights.get(nxt, 0)
            if candidate > dist.get(nxt, 0):
                dist[nxt] = candidate
                prev[nxt] = current
            elif candidate == dist.get(nxt, 0) and candidate > 0:
                existing = prev.get(nxt)
                if existing is None or current < existing:
                    prev[nxt] = current
    if not nodes:
        return (), 0
    best_id = ""
    best_value = -1
    for node in order:
        value = dist.get(node, 0)
        if value > best_value or (value == best_value and (not best_id or node < best_id)):
            best_value = value
            best_id = node
    if not best_id:
        return (), 0
    path = [best_id]
    seen = {best_id}
    current = best_id
    while current in prev:
        current = prev[current]
        if current in seen:
            break
        seen.add(current)
        path.append(current)
    path.reverse()
    return tuple(path), max(0, best_value)


def simulate_parallelized_critical_path(
    graph: Any,
    config: RulesConfig | Any | None = None,
) -> CriticalPathSimulation:
    del config
    view = _coerce_graph(graph)
    active = view.active_executions(include_retry=True)
    active_ids = [item.execution_id for item in active]
    weights = {item.execution_id: _latency_weight(item) for item in active}
    ordering = view.declared_ordering_adjacency()
    active_set = set(active_ids)
    filtered = {
        node: {nxt for nxt in ordering.get(node, set()) if nxt in active_set}
        for node in active_ids
    }
    path, latency = _longest_path(active_ids, filtered, weights)
    return CriticalPathSimulation(
        execution_ids=path,
        latency_ms=latency,
        has_inferred=any(edge.inferred for edge in view.edges),
    )


def _timed_pairs(view: GraphView, executions: list[ExecutionInfo]) -> list[tuple[str, str]]:
    intervals = {item.execution_id: item.interval() for item in executions}
    if all(interval is None for interval in intervals.values()):
        ordered = sorted(executions, key=lambda item: (item.order_index, item.execution_id))
        return [
            (ordered[index].execution_id, ordered[index + 1].execution_id)
            for index in range(len(ordered) - 1)
        ]
    ordered = sorted(
        executions,
        key=lambda item: (
            intervals[item.execution_id][0] if intervals[item.execution_id] else item.started_at_ms,
            item.execution_id,
        ),
    )
    pairs: list[tuple[str, str]] = []
    for left_index, left in enumerate(ordered):
        left_interval = intervals[left.execution_id]
        if left_interval is None:
            continue
        for right in ordered[left_index + 1 :]:
            right_interval = intervals[right.execution_id]
            if right_interval is None:
                continue
            if left_interval[1] <= right_interval[0]:
                pairs.append((left.execution_id, right.execution_id))
    return pairs


def detect(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    del pricing
    cfg = coerce_config(config)
    view = _coerce_graph(graph)
    executions = [
        item
        for item in view.active_executions(include_retry=False)
        if not item.inactive
    ]
    if len(executions) < 2:
        return []
    dep_adj = view.declared_dependency_adjacency()
    info_adj = view.info_transfer_adjacency()
    declared_order: dict[str, set[str]] = {
        node_id: set(dep_adj.get(node_id, set())) | set(info_adj.get(node_id, set()))
        for node_id in dep_adj
    }
    pair_violations = {
        (left, right)
        for left, right in _timed_pairs(view, executions)
        if not ordered_pair_reachable(declared_order, left, right)
    }
    if not pair_violations:
        return []

    parent: dict[str, str] = {}

    def find(x: str) -> str:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    for left, right in sorted(pair_violations):
        union(left, right)
    components: dict[str, list[str]] = {}
    for left, right in sorted(pair_violations):
        components.setdefault(find(left), [])
        components[find(left)].extend([left, right])
    for root in list(components):
        components[root] = sorted(set(components[root]))
    # Include isolated component members already covered by union roots.

    graph_sim = simulate_parallelized_critical_path(view, cfg)
    weights = {item.execution_id: _latency_weight(item) for item in executions}
    findings: list[RuleFinding] = []
    for root in sorted(components):
        component_ids = components[root]
        if len(component_ids) < 2:
            continue
        comp_set = set(component_ids)
        comp_pairs = sorted(
            pair for pair in pair_violations if pair[0] in comp_set and pair[1] in comp_set
        )
        comp_executions = [view.by_id[item] for item in component_ids if item in view.by_id]
        intervals = [item.interval() for item in comp_executions]
        if intervals and all(item is not None for item in intervals):
            starts = [item[0] for item in intervals if item is not None]
            ends = [item[1] for item in intervals if item is not None]
            serialized_latency = max(0, max(ends) - min(starts))
        else:
            serialized_latency = sum(weights.get(item, 0) for item in component_ids)
        internal_adj = {
            node: (
                dep_adj.get(node, set()) | info_adj.get(node, set())
            )
            & comp_set
            for node in component_ids
        }
        _, parallel_component = _longest_path(component_ids, internal_adj, weights)
        savings = max(0, serialized_latency - parallel_component)
        inferred_edges = view.inferred_edges_between(component_ids)
        edges_between = sorted(
            {
                edge.key
                for edge in view.edges
                if edge.from_id in comp_set and edge.to_id in comp_set
            }
        )
        ordered_ids = tuple(
            sorted(
                component_ids,
                key=lambda item: (
                    view.by_id[item].started_at_ms if item in view.by_id else 0,
                    item,
                ),
            )
        )
        subject = ordered_ids[0]
        message = (
            f"Unnecessary sequencing between {len(ordered_ids)} serial executions with no declared "
            f"dependency or INFO_TRANSFER edge: "
            f"{', '.join(sanitize_label(item, cfg.max_label_chars) for item in ordered_ids[:8])}; "
            f"serialized latency {serialized_latency} ms vs parallelized critical path "
            f"{parallel_component} ms."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="unnecessary_sequencing",
                severity="medium",
                subject_id=subject,
                message=message,
                evidence_cost_micro_usd=0,
                evidence_latency_ms=serialized_latency,
                execution_ids=ordered_ids,
                edge_ids=tuple(edges_between),
                metrics=(
                    ("serialized_latency_ms", serialized_latency),
                    ("parallelized_critical_path_ms", parallel_component),
                    ("latency_savings_ms", savings),
                    ("graph_parallelized_critical_path_ms", graph_sim.latency_ms),
                    ("serialized_pairs", len(comp_pairs)),
                    ("inferred_edges", len(inferred_edges)),
                ),
                data={
                    "serialized_latency_ms": serialized_latency,
                    "parallelized_critical_path_ms": parallel_component,
                    "latency_savings_ms": savings,
                    "pairs": tuple(comp_pairs),
                    "has_inferred": bool(inferred_edges),
                    "inferred_edge_ids": tuple(edge.key for edge in inferred_edges),
                    "graph_parallelized_critical_path_ms": graph_sim.latency_ms,
                },
            )
        )
    findings.sort(key=lambda item: item.finding_id)
    return findings


def detect_dependencies(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    return detect(graph, config, pricing)
