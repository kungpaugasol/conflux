"""Deterministic duplication rules."""

from __future__ import annotations

from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import GraphView
from analysis.pricing import DEFAULT_PRICING, PricingTable, estimate_input_tokens_cost
from analysis.types import RuleFinding, sanitize_label

RULE_ID = "duplication.identical_and_redundant"
RULE_FAMILY = "duplication"


def _coerce_graph(graph: Any) -> GraphView:
    return graph if isinstance(graph, GraphView) else GraphView(graph)


def _duplicate_calls(
    view: GraphView, config: RulesConfig, pricing: PricingTable
) -> list[RuleFinding]:
    groups: dict[tuple[str, str, str], list[Any]] = {}
    for execution in view.active_executions(include_retry=False):
        if not execution.input_hash:
            continue
        key = (execution.agent_id, execution.model, execution.input_hash)
        groups.setdefault(key, []).append(execution)
    findings: list[RuleFinding] = []
    for (agent_id, model, input_hash), items in sorted(groups.items()):
        if len(items) < 2:
            continue
        ordered = sorted(items, key=lambda item: (item.started_at_ms, item.execution_id))
        canonical = ordered[0]
        duplicates = [
            item
            for item in ordered[1:]
            if not view.retry_related(canonical.execution_id, item.execution_id)
            and not view.retry_related(item.execution_id, canonical.execution_id)
        ]
        if not duplicates:
            continue
        duplicate_ids = tuple(item.execution_id for item in duplicates)
        all_ids = (canonical.execution_id,) + duplicate_ids
        duplicate_cost = sum(max(0, item.cost_micro_usd) for item in duplicates)
        duplicate_latency = sum(max(0, item.latency_ms) for item in duplicates)
        subject = duplicate_ids[0]
        message = (
            f"Duplicate call detected for agent {sanitize_label(agent_id, config.max_label_chars)} "
            f"on model {sanitize_label(model, config.max_label_chars)}: identical input_hash "
            f"{sanitize_label(input_hash, 16)} ran {len(all_ids)} times without a retry_of relation; "
            f"canonical execution {sanitize_label(canonical.execution_id, config.max_label_chars)} "
            f"duplicated by {', '.join(sanitize_label(x, config.max_label_chars) for x in duplicate_ids[:8])}."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="duplicate_call",
                severity="medium",
                subject_id=subject,
                message=message,
                evidence_cost_micro_usd=duplicate_cost,
                evidence_latency_ms=duplicate_latency,
                execution_ids=all_ids,
                edge_ids=(),
                metrics=(
                    ("occurrences", len(all_ids)),
                    ("duplicate_count", len(duplicates)),
                    ("duplicate_cost_micro_usd", duplicate_cost),
                    ("duplicate_latency_ms", duplicate_latency),
                    ("priced_cost_micro_usd", sum(
                        int(pricing.cost_tokens(item.model, item.input_tokens, item.output_tokens) or 0)
                        for item in duplicates
                    )),
                ),
                data={
                    "agent_id": agent_id,
                    "model": model,
                    "input_hash": input_hash,
                    "canonical_id": canonical.execution_id,
                    "duplicate_ids": duplicate_ids,
                },
            )
        )
    return findings


def _redundant_context(
    view: GraphView, config: RulesConfig, pricing: PricingTable
) -> list[RuleFinding]:
    occurrences_by_hash: dict[str, dict[str, int]] = {}
    for execution in view.active_executions(include_retry=False):
        for message_hash, tokens in execution.message_hashes:
            if not message_hash:
                continue
            per_exec = occurrences_by_hash.setdefault(message_hash, {})
            # Repeated identical hashes within one execution are aggregated as data.
            per_exec[execution.execution_id] = per_exec.get(execution.execution_id, 0) + max(
                0, int(tokens)
            )
    findings: list[RuleFinding] = []
    threshold = config.redundant_context_token_threshold
    for message_hash, per_exec in sorted(occurrences_by_hash.items()):
        if len(per_exec) < 2:
            continue
        ordered = sorted(
            per_exec.items(),
            key=lambda item: (
                view.by_id[item[0]].started_at_ms if item[0] in view.by_id else 0,
                item[0],
            ),
        )
        total_tokens = sum(tokens for _, tokens in ordered)
        first_tokens = ordered[0][1]
        repeated_tokens = total_tokens - first_tokens
        if repeated_tokens < threshold:
            continue
        excess = ordered[1:]
        execution_ids = tuple(execution_id for execution_id, _ in ordered)
        excess_ids = tuple(execution_id for execution_id, _ in excess)
        excess_cost = 0
        for execution_id, tokens in excess:
            execution = view.by_id.get(execution_id)
            if execution is not None:
                excess_cost += estimate_input_tokens_cost(execution, tokens, pricing)
        subject = excess_ids[0]
        message = (
            f"Excess repeated context hash {sanitize_label(message_hash, 16)} appears in "
            f"{len(ordered)} executions with {repeated_tokens} repeated tokens (threshold {threshold}); "
            f"redundant executions: {', '.join(sanitize_label(x, config.max_label_chars) for x in excess_ids[:8])}."
        )
        findings.append(
            RuleFinding(
                rule_id=RULE_ID,
                rule_family=RULE_FAMILY,
                code="excess_context",
                severity="medium",
                subject_id=subject,
                message=message,
                evidence_cost_micro_usd=excess_cost,
                evidence_latency_ms=0,
                execution_ids=execution_ids,
                edge_ids=(),
                metrics=(
                    ("repeated_tokens", repeated_tokens),
                    ("token_threshold", threshold),
                    ("occurrences", len(ordered)),
                    ("excess_cost_micro_usd", excess_cost),
                ),
                data={
                    "message_hash": message_hash,
                    "occurrences": tuple(ordered),
                    "excess_execution_ids": excess_ids,
                    "repeated_tokens": repeated_tokens,
                    "threshold": threshold,
                },
            )
        )
    return findings


def detect(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    view = _coerce_graph(graph)
    findings = _duplicate_calls(view, cfg, table)
    findings.extend(_redundant_context(view, cfg, table))
    return sorted(findings, key=lambda item: item.finding_id)


def detect_duplication(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[RuleFinding]:
    return detect(graph, config, pricing)
