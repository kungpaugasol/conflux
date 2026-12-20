"""Map deterministic findings to complete advisory recommendations."""

from __future__ import annotations

from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import GraphView
from analysis.pricing import (
    DEFAULT_PRICING,
    PricingTable,
    estimate_execution_cost,
)
from analysis.runner import run_rules
from analysis.types import RuleFinding, format_execution_evidence, sanitize_label
from optimization import agent_consolidation, parallelization
from optimization.recommendation import make_recommendation
from workflow.v1 import workflow_pb2


def _bottleneck_recommendation(
    view: GraphView,
    finding: RuleFinding,
    cfg: RulesConfig,
    table: PricingTable,
) -> workflow_pb2.Recommendation:
    code = finding.code
    evidence_ids = list(finding.execution_ids)
    evidence = [
        *format_execution_evidence(evidence_ids),
        *(f"edge:{edge}" for edge in finding.edge_ids[:16]),
        *[f"metric:{key}={value}" for key, value in finding.metrics],
        f"metric:pricing_version={table.version}",
    ]
    if code == "bottleneck_retry_storm":
        retry_ids = tuple(finding.data.get("retry_ids", finding.execution_ids) or ())
        cost_savings = 0
        latency_savings = 0
        for execution_id in retry_ids:
            execution = view.by_id.get(str(execution_id))
            if execution is None:
                continue
            cost_savings += estimate_execution_cost(execution, table)
            latency_savings += max(0, execution.latency_ms)
        explanation = (
            f"Retry storm across executions {', '.join(sanitize_label(item, 128) for item in retry_ids[:8])}: "
            f"{int(finding.data.get('retry_count', len(retry_ids)))} retries repeat the same agent/task. "
            f"Capping retries and adding preflight validation removes an estimated {cost_savings} micro-USD "
            f"and {latency_savings} ms using recorded tokens and pricing {table.version}."
        )
        return make_recommendation(
            key=f"bottleneck:{finding.finding_id}",
            original_strategy="unbounded_retry_storm",
            proposed_strategy="add_preflight_validation_and_bound_retries",
            cost_delta=-cost_savings,
            latency_delta=-latency_savings,
            quality_risk="medium",
            quality_impact_note=(
                "Bounding retries may surface failures instead of retrying through them; pair with "
                "clear failure handling."
            ),
            confidence_bps=7600,
            explanation=explanation,
            evidence=evidence,
            input_graph_hash=view.input_graph_hash,
            config=cfg,
        )
    if code == "bottleneck_high_queue_wait":
        queue_wait = int(finding.data.get("queue_wait_ms", 0))
        latency = int(finding.data.get("latency_ms", finding.evidence_latency_ms))
        savings = min(queue_wait, latency) if latency > 0 else queue_wait
        explanation = (
            f"Execution {', '.join(sanitize_label(item, 128) for item in evidence_ids[:8])} spent "
            f"{queue_wait} ms waiting in queue out of {latency} ms latency. Increasing capacity or "
            f"rebalancing scheduling could recover up to {savings} ms; token cost is unchanged under "
            f"pricing {table.version}."
        )
        return make_recommendation(
            key=f"bottleneck:{finding.finding_id}",
            original_strategy="high_queue_wait_scheduling",
            proposed_strategy="increase_capacity_or_rebalance_queue",
            cost_delta=0,
            latency_delta=-savings,
            quality_risk="low",
            quality_impact_note="Reducing queue wait does not change model work or output content.",
            confidence_bps=6900,
            explanation=explanation,
            evidence=evidence,
            input_graph_hash=view.input_graph_hash,
            config=cfg,
        )
    if code == "bottleneck_long_pole":
        latency = int(finding.data.get("latency_ms", finding.evidence_latency_ms))
        median = int(finding.data.get("peer_median_latency_ms", 0))
        savings = max(0, latency - median)
        explanation = (
            f"Execution {', '.join(sanitize_label(item, 128) for item in evidence_ids[:8])} is a long "
            f"pole at {latency} ms versus peer median {median} ms. Splitting or offloading it could "
            f"recover up to {savings} ms with unchanged token pricing {table.version}."
        )
        return make_recommendation(
            key=f"bottleneck:{finding.finding_id}",
            original_strategy="long_pole_execution",
            proposed_strategy="split_or_offload_long_pole_execution",
            cost_delta=0,
            latency_delta=-savings,
            quality_risk="medium",
            quality_impact_note=(
                "Splitting work may affect output quality; validate task semantics before changing execution."
            ),
            confidence_bps=6400,
            explanation=explanation,
            evidence=evidence,
            input_graph_hash=view.input_graph_hash,
            config=cfg,
        )
    if code == "bottleneck_critical_path":
        latency = int(finding.data.get("latency_ms", finding.evidence_latency_ms))
        share_bps = int(finding.data.get("share_bps", 0))
        threshold_bps = int(finding.data.get("threshold_bps", cfg.critical_path_share_bps))
        excess_bps = max(0, share_bps - threshold_bps)
        savings = (latency * excess_bps) // share_bps if share_bps > 0 else 0
        if savings <= 0:
            savings = max(1, latency // 10) if latency > 0 else 0
        explanation = (
            f"Execution {', '.join(sanitize_label(item, 128) for item in evidence_ids[:8])} holds "
            f"{share_bps} bps of the critical path ({latency} ms). Splitting or offloading it targets "
            f"up to {savings} ms of latency reduction with unchanged token pricing {table.version}."
        )
        return make_recommendation(
            key=f"bottleneck:{finding.finding_id}",
            original_strategy="critical_path_dominant_execution",
            proposed_strategy="split_or_offload_critical_path_execution",
            cost_delta=0,
            latency_delta=-savings,
            quality_risk="medium",
            quality_impact_note=(
                "Critical-path restructuring can affect output quality; evaluate on representative tasks."
            ),
            confidence_bps=6200,
            explanation=explanation,
            evidence=evidence,
            input_graph_hash=view.input_graph_hash,
            config=cfg,
        )
    explanation = (
        f"Bottleneck rule {code} cites executions "
        f"{', '.join(sanitize_label(item, 128) for item in evidence_ids[:8])}; review scheduling and "
        f"capacity using telemetry only under pricing {table.version}."
    )
    return make_recommendation(
        key=f"bottleneck:{finding.finding_id}",
        original_strategy="observed_bottleneck",
        proposed_strategy="review_bottleneck_scheduling",
        cost_delta=0,
        latency_delta=0,
        quality_risk="medium",
        quality_impact_note="No automated topology change is asserted without telemetry-backed savings.",
        confidence_bps=5000,
        explanation=explanation,
        evidence=evidence,
        input_graph_hash=view.input_graph_hash,
        config=cfg,
    )


def build_recommendations(
    view: GraphView,
    findings: list[RuleFinding],
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> list[workflow_pb2.Recommendation]:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    if not isinstance(view, GraphView):
        view = GraphView(view)
    recommendations: list[workflow_pb2.Recommendation] = []
    for finding in sorted(findings, key=lambda item: item.finding_id):
        if finding.code == "duplicate_call":
            rec = agent_consolidation.consolidate_duplicate_call(view, finding, cfg, table)
        elif finding.code == "excess_context":
            rec = agent_consolidation.trim_redundant_context(view, finding, cfg, table)
        elif finding.code in (
            "redundant_handoff",
            "handoff_no_distinct_work",
            "handoff_ping_pong",
        ):
            rec = agent_consolidation.collapse_redundant_handoff(view, finding, cfg, table)
        elif finding.code == "unnecessary_sequencing":
            rec = parallelization.parallelize_unnecessary_sequencing(view, finding, cfg, table)
        elif finding.code == "bottleneck_serialized_fanin":
            rec = parallelization.parallelize_serialized_fanin(view, finding, cfg, table)
        elif finding.rule_family == "bottlenecks":
            rec = _bottleneck_recommendation(view, finding, cfg, table)
        else:
            explanation = (
                f"Rule {finding.rule_id} cites executions "
                f"{', '.join(sanitize_label(item, 128) for item in finding.execution_ids[:8])}; "
                f"review the observed telemetry under pricing {table.version}."
            )
            rec = make_recommendation(
                key=f"generic:{finding.finding_id}",
                original_strategy="observed_workflow_strategy",
                proposed_strategy="review_observed_workflow_strategy",
                cost_delta=0,
                latency_delta=0,
                quality_risk="medium",
                quality_impact_note="No automatic change is asserted without rule-specific telemetry.",
                confidence_bps=4500,
                explanation=explanation,
                evidence=[
                    *format_execution_evidence(list(finding.execution_ids)),
                    *[f"metric:{key}={value}" for key, value in finding.metrics],
                ],
                input_graph_hash=view.input_graph_hash,
                config=cfg,
            )
        recommendations.append(rec)
    experiment = agent_consolidation.experiment_single_vs_multi_agent(view, cfg, table)
    if experiment is not None:
        recommendations.append(experiment)
    deduped: dict[str, workflow_pb2.Recommendation] = {}
    for rec in sorted(recommendations, key=lambda item: item.recommendation_id):
        deduped.setdefault(rec.recommendation_id, rec)
    return [deduped[key] for key in sorted(deduped)]


class StrategyAnalyzer:
    def __init__(
        self,
        config: RulesConfig | Any | None = None,
        pricing: PricingTable | None = None,
    ) -> None:
        self.config = coerce_config(config)
        self.pricing = pricing or DEFAULT_PRICING

    def analyze(
        self,
        graph: Any,
        findings: list[RuleFinding] | None = None,
    ) -> list[workflow_pb2.Recommendation]:
        if findings is None:
            view, findings = run_rules(graph, self.config, self.pricing)
        else:
            view = graph if isinstance(graph, GraphView) else GraphView(graph)
        return build_recommendations(view, findings, self.config, self.pricing)
