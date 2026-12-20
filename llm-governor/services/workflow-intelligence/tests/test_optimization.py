"""Optimization recommendation arithmetic, completeness, and determinism tests."""

from __future__ import annotations

from generator import ALL_LABELS
from generator.evaluation import graph_record_to_proto
from generator.generator import generate_workflow

from analysis.engine import analyze_graph
from analysis.pricing import DEFAULT_PRICING, PricingTable
from analysis.rules.duplication import detect as detect_duplication
from analysis.versions import ANALYZER_VERSION, RULE_SET_VERSION
from optimization.recommendation import interval_for_delta
from tests.helpers import edge, execution, timed_pair, workflow_graph
from workflow.v1 import workflow_pb2


def _assert_complete(rec, graph) -> None:
    assert rec.recommendation_id
    assert rec.original_strategy
    assert rec.proposed_strategy
    assert rec.quality_impact_note
    assert rec.explanation
    assert rec.evidence
    assert rec.analyzer_version == ANALYZER_VERSION
    assert rec.rule_set_version == RULE_SET_VERSION
    assert rec.input_graph_hash == graph.input_graph_hash
    assert rec.quality_risk != workflow_pb2.QUALITY_RISK_UNSPECIFIED
    assert rec.confidence_kind == workflow_pb2.CONFIDENCE_KIND_RULE
    assert rec.approval_level != workflow_pb2.APPROVAL_LEVEL_UNSPECIFIED
    assert rec.execution_mode != workflow_pb2.EXECUTION_MODE_UNSPECIFIED
    assert 0 <= rec.confidence <= 1
    assert isinstance(rec.expected_cost_delta_micro_usd, int)
    assert isinstance(rec.expected_latency_delta_ms, int)
    cost_interval = rec.expected_cost_delta_micro_usd_interval
    latency_interval = rec.expected_latency_delta_ms_interval
    assert cost_interval.low <= rec.expected_cost_delta_micro_usd <= cost_interval.high
    assert latency_interval.low <= rec.expected_latency_delta_ms <= latency_interval.high
    execution_ids = {item.execution_id for item in graph.executions}
    assert any(execution_id in rec.explanation for execution_id in execution_ids)
    assert any(
        any(execution_id in item for execution_id in execution_ids)
        for item in rec.evidence
    )


def test_pricing_arithmetic_is_exact_integer_micro_usd() -> None:
    table = DEFAULT_PRICING
    assert table.cost_tokens("fast", 1_000_000, 0) == 1_000_000
    assert table.cost_tokens("fast", 1, 0) == 1
    assert table.cost_tokens("cheap", 3, 0) == 1
    assert table.cost_tokens("big", 500_000, 500_000) == 3_000_000
    custom = PricingTable.from_dict(
        {
            "version": "custom-v1",
            "models": {
                "m": {
                    "provider": "p",
                    "input_microdollars_per_million_tokens": 2_500_000,
                    "output_microdollars_per_million_tokens": 10_000_000,
                }
            },
        }
    )
    assert custom.cost_tokens("m", 10, 10) == 25 + 100


def test_interval_arithmetic_is_exact() -> None:
    assert interval_for_delta(-100, 20) == (-120, -80)
    assert interval_for_delta(100, 20) == (80, 120)
    assert interval_for_delta(-1, 20) == (-2, 0)
    assert interval_for_delta(0, 20) == (0, 0)


def test_duplicate_recommendation_estimate_exact() -> None:
    graph = workflow_graph(
        [
            execution(
                "e1",
                model="fast",
                input_tokens=1_000_000,
                output_tokens=0,
                cost_micro_usd=1,
                latency_ms=400,
                started_at_unix_ms=1000,
                ended_at_unix_ms=1400,
                input_hash="dup-hash",
            ),
            execution(
                "e2",
                model="fast",
                input_tokens=1_000_000,
                output_tokens=0,
                cost_micro_usd=1,
                latency_ms=400,
                started_at_unix_ms=1000,
                ended_at_unix_ms=1400,
                input_hash="dup-hash",
            ),
        ]
    )
    result = analyze_graph(graph)
    rec = next(
        item
        for item in result.recommendations
        if "deduplicate" in item.proposed_strategy
    )
    assert rec.expected_cost_delta_micro_usd == -1_000_000
    assert rec.expected_cost_delta_micro_usd_interval.low == -1_200_000
    assert rec.expected_cost_delta_micro_usd_interval.high == -800_000
    assert rec.expected_latency_delta_ms == -400
    assert rec.expected_latency_delta_ms_interval.low == -480
    assert rec.expected_latency_delta_ms_interval.high == -320
    assert rec.quality_risk == workflow_pb2.QUALITY_RISK_LOW
    assert rec.confidence_kind == workflow_pb2.CONFIDENCE_KIND_RULE


def test_recommendation_completeness_for_all_rule_families() -> None:
    for label in (*ALL_LABELS,):
        record = generate_workflow(1337, workflow_index=0, label=label, noise=True)
        graph = graph_record_to_proto(record["graph"])
        result = analyze_graph(graph)
        assert result.analyzer_version == ANALYZER_VERSION
        assert result.rule_set_version == RULE_SET_VERSION
        assert result.input_graph_hash == graph.input_graph_hash
        assert result.created_at_unix_ms == 0
        for rec in result.recommendations:
            _assert_complete(rec, graph)


def test_experiment_recommendation_for_single_vs_multi_agent() -> None:
    graph = workflow_graph(
        timed_pair(200, 200),
        [edge("e1", "e2")],
        workflow_id="wf-experiment",
    )
    graph.executions[0].agent_id = "agent-a"
    graph.executions[1].agent_id = "agent-b"
    result = analyze_graph(graph)
    experiment = next(
        rec for rec in result.recommendations if "experiment" in rec.proposed_strategy.lower()
    )
    assert "experiment" in experiment.proposed_strategy.lower()
    assert "experiment" in experiment.explanation.lower()
    assert experiment.expected_cost_delta_micro_usd == 0
    assert experiment.expected_latency_delta_ms == 0
    _assert_complete(experiment, graph)


def test_inferred_edge_downgrades_parallelization_confidence() -> None:
    plain = workflow_graph(timed_pair(100, 150), workflow_id="wf-plain")
    inferred = workflow_graph(
        timed_pair(100, 150),
        [
            edge(
                "e1",
                "e2",
                workflow_pb2.EDGE_TYPE_DEPENDENCY,
                origin=workflow_pb2.EDGE_ORIGIN_INFERRED,
            )
        ],
        workflow_id="wf-inferred",
    )
    plain_rec = next(
        rec
        for rec in analyze_graph(plain).recommendations
        if "parallelize" in rec.proposed_strategy
    )
    inferred_rec = next(
        rec
        for rec in analyze_graph(inferred).recommendations
        if "parallelize" in rec.proposed_strategy
    )
    assert inferred_rec.confidence < plain_rec.confidence
    assert inferred_rec.confidence_kind == workflow_pb2.CONFIDENCE_KIND_RULE


def test_declared_dependency_blocks_parallelization_proposal() -> None:
    graph = workflow_graph(
        timed_pair(100, 150),
        [edge("e1", "e2", workflow_pb2.EDGE_TYPE_DEPENDENCY)],
        workflow_id="wf-declared",
    )
    result = analyze_graph(graph)
    assert not any(
        "parallelize" in rec.proposed_strategy for rec in result.recommendations
    )


def test_determinism_same_graph_same_output() -> None:
    record = generate_workflow(
        4242, workflow_index=3, label="excess_context", noise=True
    )
    graph_a = graph_record_to_proto(record["graph"])
    graph_b = graph_record_to_proto(record["graph"])
    result_a = analyze_graph(graph_a)
    result_b = analyze_graph(graph_b)
    assert result_a.SerializeToString(deterministic=True) == result_b.SerializeToString(
        deterministic=True
    )
    assert detect_duplication(graph_a) == detect_duplication(graph_b)


def test_metadata_strings_are_bounded_data_not_commands(tmp_path) -> None:
    sentinel = tmp_path / "should-not-exist"
    long_task = "$(touch " + str(sentinel) + ")" + ("x" * 500) + "\nnext"
    graph = workflow_graph(
        [
            execution(
                "e1",
                agent_id="agent;rm -rf /tmp/nope",
                task_id=long_task,
                input_hash="dup",
            ),
            execution(
                "e2",
                agent_id="agent;rm -rf /tmp/nope",
                task_id=long_task,
                input_hash="dup",
            ),
        ]
    )
    result = analyze_graph(graph)
    assert not sentinel.exists()
    for rec in result.recommendations:
        assert "\n" not in rec.explanation
        assert len(rec.explanation) <= 1200
        assert len(rec.quality_impact_note) <= 400
    for finding in result.findings:
        assert len(finding.message) < 1000
