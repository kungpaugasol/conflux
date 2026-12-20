"""Duplication rule positive/negative tests."""

from __future__ import annotations

from analysis.config import RulesConfig
from analysis.rules.duplication import detect
from tests.helpers import execution, workflow_graph
from workflow.v1 import workflow_pb2


def test_duplicate_call_positive_emits_evidence() -> None:
    graph = workflow_graph(
        [
            execution(
                "e1",
                input_hash="same-input",
                latency_ms=100,
                started_at_unix_ms=1000,
                ended_at_unix_ms=1100,
            ),
            execution(
                "e2",
                input_hash="same-input",
                latency_ms=200,
                started_at_unix_ms=1000,
                ended_at_unix_ms=1200,
            ),
        ]
    )
    findings = detect(graph)
    assert len(findings) == 1
    finding = findings[0]
    assert finding.rule_family == "duplication"
    assert finding.code == "duplicate_call"
    assert finding.rule_id
    assert finding.execution_ids == ("e1", "e2")
    assert finding.data["canonical_id"] == "e1"
    assert finding.data["duplicate_ids"] == ("e2",)
    metrics = dict(finding.metrics)
    assert metrics["duplicate_count"] == 1
    assert metrics["occurrences"] == 2
    assert "e1" in finding.render_message() and "e2" in finding.render_message()


def test_duplicate_call_negative_when_retry_relation_exists() -> None:
    graph = workflow_graph(
        [
            execution("e1", input_hash="same-input"),
            execution(
                "e2",
                input_hash="same-input",
                retry_of="e1",
                status=workflow_pb2.EXECUTION_STATUS_RETRIED,
            ),
        ]
    )
    assert detect(graph) == []

    edge_retry = workflow_graph(
        [
            execution("e1", input_hash="same-input"),
            execution("e2", input_hash="same-input"),
        ],
        [
            workflow_pb2.Edge(
                to="e2",
                type=workflow_pb2.EDGE_TYPE_RETRY_OF,
                origin=workflow_pb2.EDGE_ORIGIN_DECLARED,
            )
        ],
    )
    setattr(edge_retry.edges[0], "from", "e1")
    assert detect(edge_retry) == []


def test_duplicate_call_negative_different_agent_model_or_input() -> None:
    for graph in (
        workflow_graph(
            [
                execution("e1", input_hash="same"),
                execution("e2", input_hash="same", agent_id="agent-2"),
            ]
        ),
        workflow_graph(
            [
                execution("e1", input_hash="same"),
                execution("e2", input_hash="same", model="cheap"),
            ]
        ),
        workflow_graph(
            [
                execution("e1", input_hash="h1"),
                execution("e2", input_hash="h2"),
            ]
        ),
    ):
        assert detect(graph) == []


def test_excess_context_positive_across_executions() -> None:
    shared = "a" * 64
    graph = workflow_graph(
        [
            execution("e1", agent_id="a1", message_hashes=[(shared, 300)]),
            execution("e2", agent_id="a2", message_hashes=[(shared, 300)]),
        ]
    )
    findings = detect(graph)
    assert len(findings) == 1
    finding = findings[0]
    assert finding.code == "excess_context"
    assert finding.execution_ids == ("e1", "e2")
    metrics = dict(finding.metrics)
    assert metrics["repeated_tokens"] == 300
    assert metrics["token_threshold"] == RulesConfig().redundant_context_token_threshold
    assert metrics["excess_cost_micro_usd"] > 0


def test_excess_context_negative_below_threshold_and_retry_excluded() -> None:
    shared = "b" * 64
    below = workflow_graph(
        [
            execution("e1", message_hashes=[(shared, 100)]),
            execution("e2", message_hashes=[(shared, 100)]),
        ]
    )
    assert detect(below) == []
    retry = workflow_graph(
        [
            execution("e1", message_hashes=[(shared, 900)]),
            execution(
                "e2",
                message_hashes=[(shared, 900)],
                retry_of="e1",
                status=workflow_pb2.EXECUTION_STATUS_RETRIED,
            ),
        ]
    )
    assert detect(retry) == []


def test_duplication_threshold_override_changes_result() -> None:
    shared = "c" * 64
    graph = workflow_graph(
        [
            execution("e1", message_hashes=[(shared, 200)]),
            execution("e2", message_hashes=[(shared, 200)]),
        ]
    )
    assert detect(graph) == []
    findings = detect(graph, RulesConfig(redundant_context_token_threshold=150))
    assert [finding.code for finding in findings] == ["excess_context"]
