"""Run all deterministic rule families over one workflow graph."""

from __future__ import annotations

from typing import Any

from analysis.config import RulesConfig, coerce_config
from analysis.graph import GraphView
from analysis.pricing import DEFAULT_PRICING, PricingTable
from analysis.rules import bottlenecks, dependencies, duplication, handoffs
from analysis.types import RuleFinding


def run_rules(
    graph: Any,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> tuple[GraphView, list[RuleFinding]]:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    view = graph if isinstance(graph, GraphView) else GraphView(graph)
    findings: list[RuleFinding] = []
    for detector in (
        duplication.detect,
        handoffs.detect,
        dependencies.detect,
        bottlenecks.detect,
    ):
        findings.extend(detector(view, cfg, table))
    findings.sort(key=lambda item: (item.rule_family, item.code, item.finding_id))
    return view, findings
