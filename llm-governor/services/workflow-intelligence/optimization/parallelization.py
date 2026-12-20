"""Parallelization recommendations."""

from __future__ import annotations

from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import GraphView
from analysis.pricing import DEFAULT_PRICING, PricingTable
from analysis.types import RuleFinding, format_execution_evidence, sanitize_label
from optimization.recommendation import make_recommendation
from workflow.v1 import workflow_pb2


def _coerce_graph(graph: Any) -> GraphView:
    return graph if isinstance(graph, GraphView) else GraphView(graph)


def _inferred_for_execution_ids(view: GraphView, execution_ids: tuple[str, ...]) -> bool:
    return bool(view.inferred_edges_between(execution_ids))


def parallelize_unnecessary_sequencing(
    view: GraphView,
    finding: RuleFinding,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> workflow_pb2.Recommendation:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    view = _coerce_graph(view)
    serialized = int(finding.data.get("serialized_latency_ms", finding.evidence_latency_ms))
    parallel = int(finding.data.get("parallelized_critical_path_ms", 0))
    savings = int(finding.data.get("latency_savings_ms", max(0, serialized - parallel)))
    has_inferred = bool(finding.data.get("has_inferred", False))
    confidence_bps = 7900 - (2600 if has_inferred else 0)
    risk = "medium" if has_inferred else "low"
    inferred_note = (
        " Inferred/undeclared ordering edges were present, so confidence is downgraded."
        if has_inferred
        else ""
    )
    explanation = (
        f"Executions {', '.join(sanitize_label(item, 128) for item in finding.execution_ids[:8])} "
        f"run serially with no declared dependency or INFO_TRANSFER edge; serialized latency is "
        f"{serialized} ms versus a simulated parallelized critical path of {parallel} ms, yielding "
        f"{savings} ms potential latency savings with unchanged token cost under pricing {table.version}."
        f"{inferred_note}"
    )
    evidence = [
        *format_execution_evidence(finding.execution_ids),
        f"metric:serialized_latency_ms={serialized}",
        f"metric:parallelized_critical_path_ms={parallel}",
        f"metric:latency_savings_ms={savings}",
        f"metric:has_inferred_dependency={1 if has_inferred else 0}",
        f"metric:pricing_version={table.version}",
    ]
    return make_recommendation(
        key=f"parallel:{finding.finding_id}",
        original_strategy="serialized_independent_steps",
        proposed_strategy="parallelize_independent_steps_with_no_declared_dependency",
        cost_delta=0,
        latency_delta=-savings,
        quality_risk=risk,
        quality_impact_note=(
            "Parallelization assumes the steps remain independent under target semantics; "
            + (
                "an inferred edge suggests hidden coupling, so validate before changing orchestration."
                if has_inferred
                else "no declared dependency or INFO_TRANSFER edge was observed."
            )
        ),
        confidence_bps=confidence_bps,
        explanation=explanation,
        evidence=evidence,
        input_graph_hash=view.input_graph_hash,
        config=cfg,
    )


def parallelize_serialized_fanin(
    view: GraphView,
    finding: RuleFinding,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> workflow_pb2.Recommendation:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    view = _coerce_graph(view)
    span = int(finding.data.get("serialized_span_ms", finding.evidence_latency_ms))
    max_branch = int(finding.data.get("max_branch_latency_ms", 0))
    savings = int(
        finding.data.get(
            "potential_savings_ms",
            max(0, span - max_branch),
        )
    )
    predecessor_ids = tuple(
        str(item) for item in finding.data.get("predecessor_ids", ()) or ()
    )
    has_inferred = _inferred_for_execution_ids(
        view, tuple(dict.fromkeys(predecessor_ids + finding.execution_ids))
    )
    confidence_bps = 7600 - (2200 if has_inferred else 0)
    join_id = str(finding.data.get("join_id", finding.subject_id))
    explanation = (
        f"Join execution {sanitize_label(join_id, 128)} waits on independent predecessors "
        f"{', '.join(sanitize_label(item, 128) for item in predecessor_ids[:8])} that run serially "
        f"over {span} ms instead of overlapping at {max_branch} ms; parallelizing them could save "
        f"{savings} ms with unchanged token cost under pricing {table.version}."
    )
    evidence = [
        *format_execution_evidence(finding.execution_ids),
        *(f"edge:{edge}" for edge in finding.edge_ids[:16]),
        f"metric:serialized_span_ms={span}",
        f"metric:max_branch_latency_ms={max_branch}",
        f"metric:potential_savings_ms={savings}",
        f"metric:pricing_version={table.version}",
    ]
    return make_recommendation(
        key=f"fanin:{finding.finding_id}",
        original_strategy="serialized_independent_fan_in_predecessors",
        proposed_strategy="parallelize_independent_fan_in_predecessors",
        cost_delta=0,
        latency_delta=-savings,
        quality_risk="medium" if has_inferred else "low",
        quality_impact_note=(
            "Parallelizing fan-in predecessors assumes no hidden ordering dependency; verify join "
            "input semantics before applying."
        ),
        confidence_bps=confidence_bps,
        explanation=explanation,
        evidence=evidence,
        input_graph_hash=view.input_graph_hash,
        config=cfg,
    )
