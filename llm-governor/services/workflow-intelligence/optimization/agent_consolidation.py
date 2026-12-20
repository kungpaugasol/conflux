"""Agent consolidation and single-vs-multi-agent experiment recommendations."""

from __future__ import annotations

from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import GraphView
from analysis.pricing import (
    DEFAULT_PRICING,
    PricingTable,
    estimate_execution_cost,
    estimate_input_tokens_cost,
)
from analysis.types import RuleFinding, format_execution_evidence, sanitize_label
from optimization.recommendation import make_recommendation
from workflow.v1 import workflow_pb2


def _coerce_graph(graph: Any) -> GraphView:
    return graph if isinstance(graph, GraphView) else GraphView(graph)


def _execution_ids_for(view: GraphView, finding: RuleFinding, key: str) -> tuple[str, ...]:
    value = finding.data.get(key)
    if isinstance(value, (tuple, list)):
        return tuple(str(item) for item in value)
    return ()


def _removal_metrics(
    view: GraphView, ids: tuple[str, ...], pricing: PricingTable
) -> tuple[int, int]:
    savings = 0
    latency = 0
    for execution_id in ids:
        execution = view.by_id.get(execution_id)
        if execution is None:
            continue
        savings += estimate_execution_cost(execution, pricing)
        latency += max(0, execution.latency_ms)
    return savings, latency


def consolidate_duplicate_call(
    view: GraphView,
    finding: RuleFinding,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> workflow_pb2.Recommendation:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    duplicate_ids = _execution_ids_for(view, finding, "duplicate_ids")
    canonical_id = str(finding.data.get("canonical_id", ""))
    if not duplicate_ids:
        duplicate_ids = finding.execution_ids[1:] or finding.execution_ids
    savings, latency = _removal_metrics(view, duplicate_ids, table)
    evidence_ids = [canonical_id, *duplicate_ids] if canonical_id else list(duplicate_ids)
    explanation = (
        f"Executions {', '.join(sanitize_label(item, 128) for item in duplicate_ids[:8])} repeat the "
        f"same input_hash for agent {sanitize_label(finding.data.get('agent_id', ''), cfg.max_label_chars)} "
        f"and model {sanitize_label(finding.data.get('model', ''), cfg.max_label_chars)} as execution "
        f"{sanitize_label(canonical_id, 128)} without a retry_of relation. Reusing the canonical result "
        f"removes {sum(max(0, view.by_id[i].latency_ms) for i in duplicate_ids if i in view.by_id)} ms "
        f"of execution time and an estimated {savings} micro-USD from recorded tokens using "
        f"pricing {table.version}."
    )
    evidence = [
        *format_execution_evidence(evidence_ids),
        f"metric:duplicate_count={len(duplicate_ids)}",
        f"metric:expected_cost_savings_micro_usd={savings}",
        f"metric:latency_savings_ms={latency}",
        f"metric:pricing_version={table.version}",
    ]
    return make_recommendation(
        key=f"duplicate:{finding.finding_id}",
        original_strategy="execute_duplicate_identical_calls",
        proposed_strategy="deduplicate_and_reuse_canonical_result",
        cost_delta=-savings,
        latency_delta=-latency,
        quality_risk="low",
        quality_impact_note=(
            "Low risk when identical agent/model/input hashes imply deterministic repeatable output; "
            "verify if the agent has non-deterministic side effects."
        ),
        confidence_bps=8600,
        explanation=explanation,
        evidence=evidence,
        input_graph_hash=view.input_graph_hash,
        config=cfg,
    )


def trim_redundant_context(
    view: GraphView,
    finding: RuleFinding,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> workflow_pb2.Recommendation:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    occurrences = finding.data.get("occurrences", ())
    if not isinstance(occurrences, (tuple, list)):
        occurrences = ()
    excess = list(occurrences[1:]) if len(occurrences) > 1 else list(occurrences)
    excess_ids: list[str] = []
    cost_savings = 0
    latency_savings = 0
    for entry in excess:
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            continue
        execution_id = str(entry[0])
        tokens = max(0, int(entry[1]))
        execution = view.by_id.get(execution_id)
        if execution is None:
            continue
        excess_ids.append(execution_id)
        cost_savings += estimate_input_tokens_cost(execution, tokens, table)
        if execution.input_tokens > 0 and execution.latency_ms > 0:
            latency_savings += (execution.latency_ms * min(tokens, execution.input_tokens)) // execution.input_tokens
    if not excess_ids:
        excess_ids = [item for item in finding.execution_ids if item != finding.subject_id]
        if not excess_ids:
            excess_ids = list(finding.execution_ids)
    repeated_tokens = int(finding.data.get("repeated_tokens", 0))
    explanation = (
        f"Repeated message hash {sanitize_label(finding.data.get('message_hash', ''), 16)} is carried "
        f"across executions {', '.join(sanitize_label(item, 128) for item in finding.execution_ids[:8])}; "
        f"{repeated_tokens} repeated context tokens above threshold "
        f"{int(finding.data.get('threshold', cfg.redundant_context_token_threshold))} are sent again in "
        f"executions {', '.join(sanitize_label(item, 128) for item in excess_ids[:8])}. Trimming repeated "
        f"context saves an estimated {cost_savings} micro-USD using pricing {table.version}."
    )
    evidence = [
        *format_execution_evidence(finding.execution_ids),
        f"metric:repeated_tokens={repeated_tokens}",
        f"metric:expected_cost_savings_micro_usd={cost_savings}",
        f"metric:estimated_latency_savings_ms={latency_savings}",
        f"metric:pricing_version={table.version}",
    ]
    return make_recommendation(
        key=f"context:{finding.finding_id}",
        original_strategy="resend_repeated_identical_context_messages",
        proposed_strategy="deduplicate_repeated_context_messages",
        cost_delta=-cost_savings,
        latency_delta=-latency_savings,
        quality_risk="low",
        quality_impact_note=(
            "Repeated identical message hashes are redundant; confirm the receiver did not rely on "
            "re-fetching the same content within its own window."
        ),
        confidence_bps=7900,
        explanation=explanation,
        evidence=evidence,
        input_graph_hash=view.input_graph_hash,
        config=cfg,
    )


def collapse_redundant_handoff(
    view: GraphView,
    finding: RuleFinding,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> workflow_pb2.Recommendation:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    kind = str(finding.data.get("kind", ""))
    if kind == "ping_pong":
        removal_ids = _execution_ids_for(view, finding, "return_ids") or finding.execution_ids[1:]
        original = "ping_pong_agent_handoff_round_trip"
        proposed = "eliminate_ping_pong_handoff_round_trip"
        risk = "medium"
        note = "Removing a ping-pong round trip assumes the returning agent adds no required review or state."
        confidence = 7600
    elif kind == "chain":
        removal_ids = _execution_ids_for(view, finding, "middle_ids") or finding.execution_ids
        original = "chain_of_pass_through_handoff_intermediates"
        proposed = "collapse_handoff_chain_and_bypass_intermediates"
        risk = "medium"
        note = "Collapsing intermediates assumes their outputs add no distinct information required downstream."
        confidence = 7700
    else:
        removal_ids = _execution_ids_for(view, finding, "middle_ids") or finding.execution_ids
        original = "pass_through_handoff_intermediate"
        proposed = "bypass_pass_through_intermediate"
        risk = "medium"
        note = "Bypassing an intermediate assumes it adds no distinct work or side effect required downstream."
        confidence = 8000
    savings, latency = _removal_metrics(view, removal_ids, table)
    edges = [f"edge:{item}" for item in finding.edge_ids]
    explanation = (
        f"Handoff rule {finding.code} cites execution_ids "
        f"{', '.join(sanitize_label(item, 128) for item in finding.execution_ids[:8])}; "
        f"removing or bypassing {', '.join(sanitize_label(item, 128) for item in removal_ids[:8])} "
        f"avoids an estimated {savings} micro-USD and {latency} ms based on recorded tokens and "
        f"pricing {table.version}."
    )
    evidence = [
        *format_execution_evidence(finding.execution_ids),
        *edges[:16],
        f"metric:expected_cost_savings_micro_usd={savings}",
        f"metric:latency_savings_ms={latency}",
        f"metric:pricing_version={table.version}",
    ]
    return make_recommendation(
        key=f"handoff:{finding.finding_id}",
        original_strategy=original,
        proposed_strategy=proposed,
        cost_delta=-savings,
        latency_delta=-latency,
        quality_risk=risk,
        quality_impact_note=note,
        confidence_bps=confidence,
        explanation=explanation,
        evidence=evidence,
        input_graph_hash=view.input_graph_hash,
        config=cfg,
    )


def experiment_single_vs_multi_agent(
    view: GraphView,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> workflow_pb2.Recommendation | None:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    executions = view.active_executions(include_retry=False)
    if len(executions) < 2:
        return None
    agent_ids = sorted({item.agent_id for item in executions if item.agent_id})
    multi_agent = len(agent_ids) >= 2
    counts: dict[str, int] = {}
    for execution in executions:
        key = execution.agent_id or "unassigned"
        counts[key] = counts.get(key, 0) + 1
    primary_agent = min(counts.items(), key=lambda item: (-item[1], item[0]))[0]
    non_primary = [
        item for item in executions if (item.agent_id or "unassigned") != primary_agent
    ]
    candidate_cost = sum(estimate_execution_cost(item, table) for item in non_primary)
    candidate_latency = sum(max(0, item.latency_ms) for item in non_primary)
    if not multi_agent:
        agent_ids = [primary_agent]
        candidate_cost = sum(estimate_execution_cost(item, table) for item in executions[1:])
        candidate_latency = sum(max(0, item.latency_ms) for item in executions[1:])
    execution_ids = [item.execution_id for item in executions]
    original = "multi_agent_workflow" if multi_agent else "single_agent_workflow"
    proposed = "EXPERIMENT:single_agent_vs_multi_agent_ab"
    explanation = (
        f"EXPERIMENT proposal (no evaluation data): run an A/B experiment comparing "
        f"{'single-agent consolidation against the current multi-agent workflow' if multi_agent else 'multi-agent decomposition against the current single-agent workflow'} "
        f"using executions {', '.join(sanitize_label(item, 128) for item in execution_ids[:8])} and agents "
        f"{', '.join(sanitize_label(item, cfg.max_label_chars) for item in agent_ids[:8])}. "
        f"Candidate non-primary cost is {candidate_cost} micro-USD from recorded tokens and pricing "
        f"{table.version}; do not conclude which is better without measured quality/cost outcomes."
    )
    evidence = [
        *format_execution_evidence(execution_ids),
        f"metric:candidate_cost_micro_usd={candidate_cost}",
        f"metric:candidate_latency_ms={candidate_latency}",
        f"metric:distinct_agents={len(agent_ids)}",
        f"metric:pricing_version={table.version}",
    ]
    return make_recommendation(
        key=f"experiment:single_vs_multi:{view.workflow_id}",
        original_strategy=original,
        proposed_strategy=proposed,
        cost_delta=0,
        latency_delta=0,
        quality_risk="medium",
        quality_impact_note=(
            "Quality impact is unknown without evaluation data; the experiment must measure task "
            "quality alongside cost and latency before adopting a topology."
        ),
        confidence_bps=5000,
        explanation=explanation,
        evidence=evidence,
        input_graph_hash=view.input_graph_hash,
        config=cfg,
        cost_interval=(-candidate_cost, candidate_cost),
        latency_interval=(-candidate_latency, candidate_latency),
    )
