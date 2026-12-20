"""Bottleneck rule positive/negative tests."""

from __future__ import annotations

from analysis.rules.bottlenecks import detect
from tests.helpers import edge, execution, timed_pair, workflow_graph
from workflow.v1 import workflow_pb2


def test_critical_path_share_positive_and_negative() -> None:
    positive = workflow_graph(
        [
            execution("e1", latency_ms=900, started_at_unix_ms=1000, ended_at_unix_ms=1900),
            execution("e2", latency_ms=100, started_at_unix_ms=1900, ended_at_unix_ms=2000),
        ],
        [edge("e1", "e2")],
        workflow_id="wf-crit",
    )
    findings = detect(positive)
    codes = {finding.code for finding in findings}
    assert "bottleneck_critical_path" in codes
    crit = next(finding for finding in findings if finding.code == "bottleneck_critical_path")
    assert crit.execution_ids == ("e1",)
    assert dict(crit.metrics)["critical_path_share_bps"] == 9000
    negative = workflow_graph(
        timed_pair(200, 200),
        [edge("e1", "e2")],
        workflow_id="wf-balanced",
    )
    assert detect(negative) == []


def test_long_pole_positive_and_negative() -> None:
    positive = workflow_graph(
        [
            execution("e1", latency_ms=100, started_at_unix_ms=1000, ended_at_unix_ms=1100),
            execution("e2", latency_ms=500, started_at_unix_ms=1100, ended_at_unix_ms=1600),
            execution("e3", latency_ms=100, started_at_unix_ms=1600, ended_at_unix_ms=1700),
        ],
        [edge("e1", "e2"), edge("e2", "e3")],
        workflow_id="wf-long",
    )
    codes = {finding.code for finding in detect(positive)}
    assert "bottleneck_long_pole" in codes
    negative = workflow_graph(
        [
            execution("e1", latency_ms=100, started_at_unix_ms=1000, ended_at_unix_ms=1100),
            execution("e2", latency_ms=120, started_at_unix_ms=1100, ended_at_unix_ms=1220),
            execution("e3", latency_ms=110, started_at_unix_ms=1220, ended_at_unix_ms=1330),
        ],
        [edge("e1", "e2"), edge("e2", "e3")],
        workflow_id="wf-no-long",
    )
    assert detect(negative) == []


def test_serialized_fan_in_positive_and_negative() -> None:
    positive = workflow_graph(
        [
            execution("p1", latency_ms=100, started_at_unix_ms=1000, ended_at_unix_ms=1100),
            execution("p2", latency_ms=100, started_at_unix_ms=1100, ended_at_unix_ms=1200),
            execution("join", latency_ms=100, started_at_unix_ms=1200, ended_at_unix_ms=1300),
        ],
        [edge("p1", "join"), edge("p2", "join")],
        workflow_id="wf-fanin",
    )
    findings = detect(positive)
    assert [finding.code for finding in findings] == ["bottleneck_serialized_fanin"]
    fanin = findings[0]
    assert fanin.data["join_id"] == "join"
    assert fanin.data["predecessor_ids"] == ("p1", "p2")
    metrics = dict(fanin.metrics)
    assert metrics["fan_in"] == 2
    assert metrics["serialized_span_ms"] == 200
    assert metrics["max_branch_latency_ms"] == 100
    assert metrics["potential_savings_ms"] == 100
    negative = workflow_graph(
        [
            execution("p1", latency_ms=100, started_at_unix_ms=1000, ended_at_unix_ms=1100),
            execution("p2", latency_ms=100, started_at_unix_ms=1000, ended_at_unix_ms=1100),
            execution("join", latency_ms=100, started_at_unix_ms=1100, ended_at_unix_ms=1200),
        ],
        [edge("p1", "join"), edge("p2", "join")],
        workflow_id="wf-parallel-fanin",
    )
    assert detect(negative) == []


def test_retry_storm_positive_and_negative() -> None:
    positive = workflow_graph(
        [
            execution("e0", latency_ms=100, started_at_unix_ms=1000, ended_at_unix_ms=1100),
            execution(
                "r1",
                retry_of="e0",
                status=workflow_pb2.EXECUTION_STATUS_RETRIED,
                started_at_unix_ms=1100,
                ended_at_unix_ms=1200,
            ),
            execution(
                "r2",
                retry_of="r1",
                status=workflow_pb2.EXECUTION_STATUS_RETRIED,
                started_at_unix_ms=1200,
                ended_at_unix_ms=1300,
            ),
            execution(
                "r3",
                retry_of="r2",
                status=workflow_pb2.EXECUTION_STATUS_RETRIED,
                started_at_unix_ms=1300,
                ended_at_unix_ms=1400,
            ),
        ],
        workflow_id="wf-storm",
    )
    findings = detect(positive)
    codes = {finding.code for finding in findings}
    assert "bottleneck_retry_storm" in codes
    storm = next(finding for finding in findings if finding.code == "bottleneck_retry_storm")
    assert storm.execution_ids == ("r1", "r2", "r3")
    assert dict(storm.metrics)["retry_count"] == 3
    negative = workflow_graph(
        [
            execution("e0"),
            execution("r1", retry_of="e0", status=workflow_pb2.EXECUTION_STATUS_RETRIED),
        ],
        workflow_id="wf-small-retry",
    )
    assert all(finding.code != "bottleneck_retry_storm" for finding in detect(negative))


def test_high_queue_wait_positive_and_negative() -> None:
    positive = workflow_graph(
        [
            execution(
                "e1",
                latency_ms=1600,
                queue_wait_ms=1500,
                started_at_unix_ms=1000,
                ended_at_unix_ms=2600,
            ),
            execution(
                "e2",
                latency_ms=200,
                queue_wait_ms=10,
                started_at_unix_ms=2600,
                ended_at_unix_ms=2800,
            ),
        ],
        [edge("e1", "e2")],
        workflow_id="wf-queue",
    )
    findings = detect(positive)
    codes = {finding.code for finding in findings}
    assert "bottleneck_high_queue_wait" in codes
    queued = next(
        finding for finding in findings if finding.code == "bottleneck_high_queue_wait"
    )
    assert queued.execution_ids == ("e1",)
    assert dict(queued.metrics)["queue_wait_ms"] == 1500
    negative = workflow_graph(
        timed_pair(200, 200),
        [edge("e1", "e2")],
        workflow_id="wf-no-queue",
    )
    assert all(
        finding.code != "bottleneck_high_queue_wait" for finding in detect(negative)
    )
