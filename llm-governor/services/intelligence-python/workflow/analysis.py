"""Advisory workflow telemetry analysis.

Recommendations are derived exclusively from telemetry fields on the workflow
graph (statuses, token counts, integer micro-USD costs, latency, and graph
edges). No prompt or response content is accepted by this module, and metadata
strings are treated as opaque data for comparison/evidence only.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Any

from workflow.v1 import workflow_pb2

ANALYZER_VERSION = "workflow-analyzer-v1"
RULE_SET_VERSION = "rules-v1"

_LOW = workflow_pb2.QUALITY_RISK_LOW
_MEDIUM = workflow_pb2.QUALITY_RISK_MEDIUM
_HIGH = workflow_pb2.QUALITY_RISK_HIGH
_RULE = workflow_pb2.CONFIDENCE_KIND_RULE
_ADVISORY = workflow_pb2.APPROVAL_LEVEL_ADVISORY_ONLY
_MODE_ADVISORY = workflow_pb2.EXECUTION_MODE_ADVISORY


def _interval(low: int, high: int) -> workflow_pb2.Int64Interval:
    if low > high:
        low, high = high, low
    return workflow_pb2.Int64Interval(low=int(low), high=int(high))


def _recommendation(
    *,
    key: str,
    original: str,
    proposed: str,
    cost_delta: int,
    latency_delta: int,
    risk: int,
    risk_note: str,
    confidence: float,
    explanation: str,
    evidence: Iterable[str],
    graph_hash: str,
) -> workflow_pb2.Recommendation:
    cost = int(cost_delta)
    latency = int(latency_delta)
    return workflow_pb2.Recommendation(
        recommendation_id="rec-" + key,
        original_strategy=original,
        proposed_strategy=proposed,
        expected_cost_delta_micro_usd=cost,
        expected_cost_delta_micro_usd_interval=_interval(cost, 0),
        expected_latency_delta_ms=latency,
        expected_latency_delta_ms_interval=_interval(latency, 0),
        quality_risk=risk,
        quality_impact_note=risk_note,
        confidence=max(0.0, min(1.0, float(confidence))),
        confidence_kind=_RULE,
        explanation=explanation,
        evidence=list(evidence),
        approval_level=_ADVISORY,
        execution_mode=_MODE_ADVISORY,
        analyzer_version=ANALYZER_VERSION,
        rule_set_version=RULE_SET_VERSION,
        input_graph_hash=graph_hash,
    )


def _evaluation_id(graph_hash: str, suffix: str = "") -> str:
    digest = hashlib.sha256(f"{ANALYZER_VERSION}:{RULE_SET_VERSION}:{graph_hash}:{suffix}".encode()).hexdigest()
    return "eval-" + digest[:24]


def _totals(graph: Any) -> tuple[int, int]:
    total_cost = sum(max(0, int(execution.cost_micro_usd)) for execution in graph.executions)
    total_latency = sum(max(0, int(execution.latency_ms)) for execution in graph.executions)
    return total_cost, total_latency


def analyze_graph(graph: Any) -> workflow_pb2.EvaluationResult:
    graph_hash = graph.input_graph_hash or ""
    tenant_id = graph.workflow.tenant_id if graph.HasField("workflow") else ""
    workflow_id = graph.workflow.workflow_id if graph.HasField("workflow") else ""
    total_cost, total_latency = _totals(graph)
    recommendations: list[workflow_pb2.Recommendation] = []
    executions = list(graph.executions)

    for execution in executions:
        execution_id = execution.execution_id
        cost = max(0, int(execution.cost_micro_usd))
        latency = max(0, int(execution.latency_ms))
        if execution.retry_of or execution.status == workflow_pb2.EXECUTION_STATUS_RETRIED:
            recommendations.append(
                _recommendation(
                    key=f"retry:{execution_id}",
                    original="retry",
                    proposed="preflight_validation",
                    cost_delta=-cost,
                    latency_delta=-latency,
                    risk=_MEDIUM,
                    risk_note="Preflight checks may not cover all runtime failures.",
                    confidence=0.72,
                    explanation=(
                        f"Execution {execution_id} retried {execution.retry_of or 'a prior attempt'} "
                        f"with observed cost {cost} micro-USD and latency {latency} ms."
                    ),
                    evidence=[f"execution:{execution_id}", f"cost_micro_usd:{cost}", f"latency_ms:{latency}"],
                    graph_hash=graph_hash,
                )
            )
        if execution.status == workflow_pb2.EXECUTION_STATUS_FAILED:
            recommendations.append(
                _recommendation(
                    key=f"failed:{execution_id}",
                    original="unchecked_execution",
                    proposed="failure_guardrails",
                    cost_delta=-cost,
                    latency_delta=-latency,
                    risk=_HIGH,
                    risk_note="Tightening failure handling may trade latency for reliability.",
                    confidence=0.61,
                    explanation=(
                        f"Execution {execution_id} failed after {cost} micro-USD and {latency} ms; "
                        "guardrails can avoid paid failed attempts."
                    ),
                    evidence=[f"execution:{execution_id}", "status:failed", f"input_tokens:{execution.input_tokens}"],
                    graph_hash=graph_hash,
                )
            )

    grouped: dict[tuple[str, str], list[Any]] = {}
    for execution in executions:
        if execution.task_id:
            grouped.setdefault((execution.agent_id, execution.task_id), []).append(execution)
    for (agent_id, task_id), items in sorted(grouped.items()):
        if len(items) < 2:
            continue
        ordered = sorted(items, key=lambda item: (item.started_at_unix_ms, item.execution_id))
        duplicates = ordered[1:]
        dup_cost = sum(max(0, int(item.cost_micro_usd)) for item in duplicates)
        dup_latency = sum(max(0, int(item.latency_ms)) for item in duplicates)
        recommendations.append(
            _recommendation(
                key=f"duplicate:{agent_id}:{task_id}",
                original="duplicate_task_execution",
                proposed="deduplicate_task_execution",
                cost_delta=-dup_cost,
                latency_delta=-dup_latency,
                risk=_MEDIUM,
                risk_note="Deduplication assumes repeated task executions are not intentional fan-out.",
                confidence=0.66,
                explanation=(
                    f"Task {task_id} on agent {agent_id} ran {len(ordered)} times; keeping one "
                    f"execution avoids {dup_cost} micro-USD and {dup_latency} ms."
                ),
                evidence=[f"execution:{item.execution_id}" for item in ordered],
                graph_hash=graph_hash,
            )
        )

    for edge in graph.edges:
        if edge.type != workflow_pb2.EDGE_TYPE_HANDOFF:
            continue
        if edge.transferred_tokens <= 0:
            continue
        tokens = int(edge.transferred_tokens)
        edge_from = getattr(edge, "from")
        edge_to = edge.to
        recommendations.append(
            _recommendation(
                key=f"handoff:{edge_from}:{edge_to}",
                original="full_context_handoff",
                proposed="bounded_summary_handoff",
                cost_delta=0,
                latency_delta=0,
                risk=_MEDIUM,
                risk_note="Summarizing handoff context can drop details needed by the receiver.",
                confidence=0.58,
                explanation=(
                    f"Handoff {edge_from} -> {edge_to} transferred {tokens} tokens; "
                    "bounding transferred context reduces downstream token exposure."
                ),
                evidence=[f"edge:{edge_from}->{edge_to}", f"transferred_tokens:{tokens}"],
                graph_hash=graph_hash,
            )
        )

    recommendations.sort(key=lambda rec: rec.recommendation_id)
    return workflow_pb2.EvaluationResult(
        tenant_id=tenant_id,
        workflow_id=workflow_id,
        evaluation_id=_evaluation_id(graph_hash),
        recommendations=recommendations,
        findings=list(graph.findings),
        input_graph_hash=graph_hash,
        analyzer_version=ANALYZER_VERSION,
        rule_set_version=RULE_SET_VERSION,
        created_at_unix_ms=0,
        total_cost_micro_usd=total_cost,
        total_latency_ms=total_latency,
    )


def compare_graphs(baseline: Any, candidate: Any) -> workflow_pb2.EvaluationResult:
    base_cost, base_latency = _totals(baseline)
    cand_cost, cand_latency = _totals(candidate)
    cost_delta = cand_cost - base_cost
    latency_delta = cand_latency - base_latency
    graph_hash = candidate.input_graph_hash or baseline.input_graph_hash or ""
    baseline_hash = baseline.input_graph_hash or ""
    tenant_id = candidate.workflow.tenant_id if candidate.HasField("workflow") else ""
    workflow_id = candidate.workflow.workflow_id if candidate.HasField("workflow") else ""
    recommendation = _recommendation(
        key="compare",
        original="baseline_run",
        proposed="candidate_run",
        cost_delta=cost_delta,
        latency_delta=latency_delta,
        risk=_LOW,
        risk_note="Comparison is observational and does not assert quality equivalence.",
        confidence=0.6,
        explanation=(
            f"Candidate differs from baseline by {cost_delta} micro-USD and {latency_delta} ms "
            f"across {len(candidate.executions)} executions."
        ),
        evidence=[f"baseline_graph:{baseline_hash}", f"candidate_graph:{graph_hash}"],
        graph_hash=graph_hash,
    )
    return workflow_pb2.EvaluationResult(
        tenant_id=tenant_id,
        workflow_id=workflow_id,
        evaluation_id=_evaluation_id(graph_hash, baseline_hash),
        recommendations=[recommendation],
        findings=list(candidate.findings),
        input_graph_hash=graph_hash,
        analyzer_version=ANALYZER_VERSION,
        rule_set_version=RULE_SET_VERSION,
        created_at_unix_ms=0,
        total_cost_micro_usd=cand_cost,
        total_latency_ms=cand_latency,
    )
