"""Top-level deterministic workflow graph analysis."""

from __future__ import annotations

import hashlib
from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import GraphView
from analysis.pricing import DEFAULT_PRICING, PricingTable
from analysis.runner import run_rules
from analysis.types import RuleFinding
from analysis.versions import ANALYZER_VERSION, RULE_SET_VERSION
from optimization.strategy_analyzer import build_recommendations
from workflow.v1 import workflow_pb2


def _evaluation_id(view: GraphView) -> str:
    raw = (
        f"{ANALYZER_VERSION}|{RULE_SET_VERSION}|{view.tenant_id}|"
        f"{view.workflow_id}|{view.input_graph_hash}"
    )
    return "eval-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _finding_to_proto(finding: RuleFinding, config: RulesConfig) -> workflow_pb2.Finding:
    return workflow_pb2.Finding(
        finding_id=finding.finding_id,
        code=finding.code,
        severity=finding.severity,
        subject_id=finding.subject_id[:256],
        message=finding.render_message(config.max_label_chars, config.max_evidence_items),
        evidence_cost_micro_usd=int(finding.evidence_cost_micro_usd),
        evidence_latency_ms=int(finding.evidence_latency_ms),
    )


def _copy_input_finding(raw: Any) -> workflow_pb2.Finding:
    return workflow_pb2.Finding(
        finding_id=str(getattr(raw, "finding_id", "") or ""),
        code=str(getattr(raw, "code", "") or ""),
        severity=str(getattr(raw, "severity", "") or ""),
        subject_id=str(getattr(raw, "subject_id", "") or ""),
        message=str(getattr(raw, "message", "") or ""),
        evidence_cost_micro_usd=max(0, int(getattr(raw, "evidence_cost_micro_usd", 0))),
        evidence_latency_ms=max(0, int(getattr(raw, "evidence_latency_ms", 0))),
    )


def analyze_graph(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> workflow_pb2.EvaluationResult:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    view, findings = run_rules(graph, cfg, table)
    recommendations = build_recommendations(view, findings, cfg, table)
    proto_findings = [_copy_input_finding(item) for item in view.input_findings]
    proto_findings.extend(_finding_to_proto(item, cfg) for item in findings)
    proto_findings.sort(key=lambda item: (item.finding_id, item.code))
    total_cost = sum(max(0, item.cost_micro_usd) for item in view.executions)
    total_latency = sum(max(0, item.latency_ms) for item in view.executions)
    return workflow_pb2.EvaluationResult(
        tenant_id=view.tenant_id,
        workflow_id=view.workflow_id,
        evaluation_id=_evaluation_id(view),
        recommendations=recommendations,
        findings=proto_findings,
        input_graph_hash=view.input_graph_hash,
        analyzer_version=ANALYZER_VERSION,
        rule_set_version=RULE_SET_VERSION,
        created_at_unix_ms=0,
        total_cost_micro_usd=total_cost,
        total_latency_ms=total_latency,
    )
