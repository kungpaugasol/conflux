"""Dependency and sequencing rule positive/negative tests."""

from __future__ import annotations

from analysis.rules.dependencies import detect, simulate_parallelized_critical_path
from tests.helpers import edge, execution, timed_pair, workflow_graph
from workflow.v1 import workflow_pb2


def test_unnecessary_sequencing_positive_with_exact_latency() -> None:
    graph = workflow_graph(timed_pair(100, 150), workflow_id="wf-seq")
    findings = detect(graph)
    assert len(findings) == 1
    finding = findings[0]
    assert finding.rule_family == "dependencies"
    assert finding.code == "unnecessary_sequencing"
    assert finding.execution_ids == ("e1", "e2")
    metrics = dict(finding.metrics)
    assert metrics["serialized_latency_ms"] == 250
    assert metrics["parallelized_critical_path_ms"] == 150
    assert metrics["latency_savings_ms"] == 100
    assert metrics["serialized_pairs"] == 1
    assert "e1" in finding.render_message() and "e2" in finding.render_message()


def test_unnecessary_sequencing_negative_with_declared_dependency_edge() -> None:
    graph = workflow_graph(
        timed_pair(100, 150),
        [edge("e1", "e2", workflow_pb2.EDGE_TYPE_DEPENDENCY)],
    )
    assert detect(graph) == []


def test_unnecessary_sequencing_negative_with_depends_on() -> None:
    pair = timed_pair(100, 150)
    pair[1].depends_on.append("e1")
    assert detect(workflow_graph(pair)) == []


def test_unnecessary_sequencing_negative_with_info_transfer() -> None:
    graph = workflow_graph(
        timed_pair(100, 150),
        [edge("e1", "e2", workflow_pb2.EDGE_TYPE_INFO_TRANSFER)],
    )
    assert detect(graph) == []


def test_unnecessary_sequencing_negative_when_parallel() -> None:
    graph = workflow_graph(
        [
            execution("e1", started_at_unix_ms=1000, ended_at_unix_ms=1200, latency_ms=200),
            execution("e2", started_at_unix_ms=1000, ended_at_unix_ms=1300, latency_ms=300),
        ]
    )
    assert detect(graph) == []


def test_inferred_dependency_is_detected_and_flagged() -> None:
    graph = workflow_graph(
        timed_pair(100, 150),
        [
            edge(
                "e1",
                "e2",
                workflow_pb2.EDGE_TYPE_DEPENDENCY,
                origin=workflow_pb2.EDGE_ORIGIN_INFERRED,
            )
        ],
    )
    findings = detect(graph)
    assert [finding.code for finding in findings] == ["unnecessary_sequencing"]
    assert findings[0].data["has_inferred"] is True
    assert dict(findings[0].metrics)["inferred_edges"] == 1


def test_parallelized_critical_path_simulation_exact() -> None:
    graph = workflow_graph(
        [
            execution(
                "root",
                latency_ms=100,
                started_at_unix_ms=1000,
                ended_at_unix_ms=1100,
            ),
            execution(
                "w1",
                latency_ms=200,
                started_at_unix_ms=1100,
                ended_at_unix_ms=1300,
            ),
            execution(
                "w2",
                latency_ms=300,
                started_at_unix_ms=1100,
                ended_at_unix_ms=1400,
            ),
            execution(
                "join",
                latency_ms=150,
                started_at_unix_ms=1400,
                ended_at_unix_ms=1550,
            ),
        ],
        [
            edge("root", "w1", workflow_pb2.EDGE_TYPE_DEPENDENCY),
            edge("root", "w2", workflow_pb2.EDGE_TYPE_DEPENDENCY),
            edge("w1", "join", workflow_pb2.EDGE_TYPE_DEPENDENCY),
            edge("w2", "join", workflow_pb2.EDGE_TYPE_DEPENDENCY),
        ],
    )
    sim = simulate_parallelized_critical_path(graph)
    assert sim.latency_ms == 550
    assert sim.execution_ids == ("root", "w2", "join")
    assert sim.has_inferred is False


def test_parallelized_critical_path_without_edges_runs_nodes_in_parallel() -> None:
    graph = workflow_graph(
        [
            execution("a", latency_ms=120, started_at_unix_ms=1000, ended_at_unix_ms=1120),
            execution("b", latency_ms=250, started_at_unix_ms=1120, ended_at_unix_ms=1370),
            execution("c", latency_ms=90, started_at_unix_ms=1370, ended_at_unix_ms=1460),
        ]
    )
    sim = simulate_parallelized_critical_path(graph)
    assert sim.latency_ms == 250
    assert sim.execution_ids == ("b",)
