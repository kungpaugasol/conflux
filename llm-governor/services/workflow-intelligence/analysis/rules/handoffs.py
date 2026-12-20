"""Deterministic handoff and agent-work rules."""

from __future__ import annotations

from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import (
    PASSIVE_STATUSES,
    EdgeInfo,
    ExecutionInfo,
    GraphView,
)
from analysis.pricing import PricingTable
from analysis.types import RuleFinding, sanitize_label
from workflow.v1 import workflow_pb2

RULE_ID = "handoffs.pass_through_and_ping_pong"
RULE_FAMILY = "handoffs"

_EXCLUDED_CHAIN_EDGES = frozenset(
    {
        workflow_pb2.EDGE_TYPE_RETRY_OF,
        workflow_pb2.EDGE_TYPE_CONDITIONAL,
    }
)


def _coerce_graph(graph: Any) -> GraphView:
    return graph if isinstance(graph, GraphView) else GraphView(graph)


def _relevant_edges(view: GraphView) -> list[EdgeInfo]:
    return [
        edge
        for edge in view.edges
        if edge.type not in _EXCLUDED_CHAIN_EDGES
        and edge.from_id in view.by_id
        and edge.to_id in view.by_id
        and not view.by_id[edge.from_id].inactive
        and not view.by_id[edge.to_id].inactive
    ]


def _added_tokens(execution: ExecutionInfo) -> int:
    return max(0, int(execution.output_tokens))


def _is_pass_through(execution: ExecutionInfo, threshold: int) -> bool:
    hash_equal = bool(
        execution.input_hash
        and execution.output_hash
        and execution.input_hash == execution.output_hash
    )
    return hash_equal or _added_tokens(execution) < threshold


def detect(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    del pricing
    cfg = coerce_config(config)
    view = _coerce_graph(graph)
    edges = _relevant_edges(view)
    outgoing: dict[str, list[EdgeInfo]] = {}
    incoming: dict[str, list[EdgeInfo]] = {}
    for edge in edges:
        outgoing.setdefault(edge.from_id, []).append(edge)
        incoming.setdefault(edge.to_id, []).append(edge)

    pass_through_ids: list[str] = []
    for execution in view.active_executions(include_retry=False):
        if execution.status in PASSIVE_STATUSES:
            continue
        if not incoming.get(execution.execution_id) or not outgoing.get(execution.execution_id):
            continue
        if _is_pass_through(execution, cfg.handoff_min_added_tokens):
            pass_through_ids.append(execution.execution_id)

    pass_through_set = set(pass_through_ids)
    findings: list[RuleFinding] = []

    for middle_id in sorted(pass_through_set):
        middle = view.by_id[middle_id]
        in_edges = sorted(incoming.get(middle_id, []), key=lambda item: item.key)
        out_edges = sorted(outgoing.get(middle_id, []), key=lambda item: item.key)
        predecessor_ids = tuple(sorted({edge.from_id for edge in in_edges}))
        successor_ids = tuple(sorted({edge.to_id for edge in out_edges}))
        execution_ids = tuple(
            dict.fromkeys(predecessor_ids + (middle_id,) + successor_ids)
        )
        edge_ids = tuple(
            dict.fromkeys([edge.key for edge in in_edges] + [edge.key for edge in out_edges])
        )
        hash_equal = bool(
            middle.input_hash and middle.output_hash and middle.input_hash == middle.output_hash
        )
        added = _added_tokens(middle)
        message = (
            f"Redundant pass-through handoff at execution {sanitize_label(middle_id, cfg.max_label_chars)}: "
            f"input_hash == output_hash is {str(hash_equal).lower()} and added output tokens {added} "
            f"are below threshold {cfg.handoff_min_added_tokens}."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="redundant_handoff",
                severity="medium",
                subject_id=middle_id,
                message=message,
                evidence_cost_micro_usd=max(0, middle.cost_micro_usd),
                evidence_latency_ms=max(0, middle.latency_ms),
                execution_ids=execution_ids,
                edge_ids=edge_ids,
                metrics=(
                    ("added_tokens", added),
                    ("token_threshold", cfg.handoff_min_added_tokens),
                    ("hash_equal", 1 if hash_equal else 0),
                    ("cost_micro_usd", max(0, middle.cost_micro_usd)),
                    ("latency_ms", max(0, middle.latency_ms)),
                ),
                data={
                    "kind": "passthrough",
                    "middle_ids": (middle_id,),
                    "predecessor_ids": predecessor_ids,
                    "successor_ids": successor_ids,
                    "edges": edge_ids,
                    "hash_equal": hash_equal,
                    "added_tokens": added,
                },
            )
        )

    # Chains where multiple consecutive intermediates add no distinct work.
    adjacency: dict[str, set[str]] = {node_id: set() for node_id in pass_through_set}
    for edge in edges:
        if edge.from_id in pass_through_set and edge.to_id in pass_through_set:
            adjacency[edge.from_id].add(edge.to_id)
            adjacency[edge.to_id].add(edge.from_id)
    visited: set[str] = set()
    for node_id in sorted(pass_through_set):
        if node_id in visited:
            continue
        component: list[str] = []
        stack = [node_id]
        while stack:
            current = stack.pop()
            if current in visited:
                continue
            visited.add(current)
            component.append(current)
            stack.extend(sorted(adjacency.get(current, set()) - visited))
        if len(component) < 2:
            continue
        ordered_component = sorted(
            component,
            key=lambda item: (view.by_id[item].started_at_ms, item),
        )
        component_set = set(ordered_component)
        chain_edges = sorted(
            edge.key
            for edge in edges
            if edge.from_id in component_set and edge.to_id in component_set
        )
        surrounding: list[str] = []
        for item in ordered_component:
            for edge in incoming.get(item, []):
                if edge.from_id not in component_set:
                    surrounding.append(edge.from_id)
            for edge in outgoing.get(item, []):
                if edge.to_id not in component_set:
                    surrounding.append(edge.to_id)
        execution_ids = tuple(
            dict.fromkeys(tuple(ordered_component) + tuple(sorted(set(surrounding))))
        )
        middle_cost = sum(max(0, view.by_id[item].cost_micro_usd) for item in ordered_component)
        middle_latency = sum(max(0, view.by_id[item].latency_ms) for item in ordered_component)
        added_total = sum(_added_tokens(view.by_id[item]) for item in ordered_component)
        message = (
            f"Chain of {len(ordered_component)} handoff intermediates adds no distinct work: "
            f"execution_ids={','.join(sanitize_label(item, cfg.max_label_chars) for item in ordered_component[:8])} "
            f"with total added tokens {added_total}."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="handoff_no_distinct_work",
                severity="medium",
                subject_id=ordered_component[0],
                message=message,
                evidence_cost_micro_usd=middle_cost,
                evidence_latency_ms=middle_latency,
                execution_ids=execution_ids,
                edge_ids=tuple(chain_edges),
                metrics=(
                    ("chain_length", len(ordered_component)),
                    ("added_tokens", added_total),
                    ("token_threshold", cfg.handoff_min_added_tokens),
                    ("cost_micro_usd", middle_cost),
                    ("latency_ms", middle_latency),
                ),
                data={
                    "kind": "chain",
                    "middle_ids": tuple(ordered_component),
                    "edges": tuple(chain_edges),
                    "added_tokens": added_total,
                },
            )
        )

    findings.extend(_ping_pong(view, edges, cfg))
    findings.sort(key=lambda item: item.finding_id)
    return findings


def _ping_pong(view: GraphView, edges: list[EdgeInfo], cfg: RulesConfig) -> list[RuleFinding]:
    outgoing: dict[str, set[str]] = {}
    edge_lookup: dict[tuple[str, str], list[EdgeInfo]] = {}
    for edge in edges:
        if edge.from_id == edge.to_id:
            continue
        outgoing.setdefault(edge.from_id, set()).add(edge.to_id)
        edge_lookup.setdefault((edge.from_id, edge.to_id), []).append(edge)
        edge_lookup.setdefault((edge.to_id, edge.from_id), []).append(edge)

    findings: list[RuleFinding] = []
    seen_triples: set[tuple[str, str, str]] = set()
    for first in sorted(outgoing):
        first_exec = view.by_id.get(first)
        if first_exec is None or first_exec.inactive or view.is_retry(first_exec):
            continue
        for second in sorted(outgoing.get(first, set())):
            second_exec = view.by_id.get(second)
            if (
                second_exec is None
                or second_exec.inactive
                or view.is_retry(second_exec)
                or not second_exec.agent_id
                or second_exec.agent_id == first_exec.agent_id
            ):
                continue
            for third in sorted(outgoing.get(second, set())):
                if third == first:
                    continue
                third_exec = view.by_id.get(third)
                if (
                    third_exec is None
                    or third_exec.inactive
                    or view.is_retry(third_exec)
                    or third_exec.agent_id != first_exec.agent_id
                ):
                    continue
                triple = (first, second, third)
                if triple in seen_triples:
                    continue
                seen_triples.add(triple)
                edge_ids = tuple(
                    dict.fromkeys(
                        [edge.key for edge in edge_lookup.get((first, second), [])]
                        + [edge.key for edge in edge_lookup.get((second, third), [])]
                    )
                )
                middle_cost = max(0, second_exec.cost_micro_usd)
                return_cost = max(0, third_exec.cost_micro_usd)
                middle_latency = max(0, second_exec.latency_ms)
                return_latency = max(0, third_exec.latency_ms)
                message = (
                    f"Ping-pong handoff detected between agents "
                    f"{sanitize_label(first_exec.agent_id, cfg.max_label_chars)} -> "
                    f"{sanitize_label(second_exec.agent_id, cfg.max_label_chars)} -> "
                    f"{sanitize_label(third_exec.agent_id, cfg.max_label_chars)} across executions "
                    f"{sanitize_label(first, cfg.max_label_chars)}, "
                    f"{sanitize_label(second, cfg.max_label_chars)}, "
                    f"{sanitize_label(third, cfg.max_label_chars)}."
                )
                findings.append(
                    RuleFinding(
                        rule_id=RULE_ID,
                        rule_family=RULE_FAMILY,
                        code="handoff_ping_pong",
                        severity="medium",
                        subject_id=second,
                        message=message,
                        evidence_cost_micro_usd=middle_cost + return_cost,
                        evidence_latency_ms=middle_latency + return_latency,
                        execution_ids=(first, second, third),
                        edge_ids=edge_ids,
                        metrics=(
                            ("round_trips", 1),
                            ("cost_micro_usd", middle_cost + return_cost),
                            ("latency_ms", middle_latency + return_latency),
                        ),
                        data={
                            "kind": "ping_pong",
                            "middle_ids": (second, third),
                            "return_ids": (second, third),
                            "execution_ids": (first, second, third),
                            "edges": edge_ids,
                        },
                    )
                )
    return findings


def detect_handoffs(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    return detect(graph, config, pricing)
