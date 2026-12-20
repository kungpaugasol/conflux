"""Handoff rule positive/negative tests."""

from __future__ import annotations

from analysis.rules.handoffs import detect
from tests.helpers import edge, execution, workflow_graph
from workflow.v1 import workflow_pb2


def _pass_through_graph(*, middle_output_tokens: int = 8, middle_hashes_equal: bool = True):
    middle_hash = "same-hash" if middle_hashes_equal else "diff-input"
    middle_output_hash = "same-hash" if middle_hashes_equal else "diff-output"
    return workflow_graph(
        [
            execution("e1", agent_id="agent-a", output_tokens=120),
            execution(
                "e2",
                agent_id="agent-passthrough",
                input_tokens=400,
                output_tokens=middle_output_tokens,
                input_hash=middle_hash,
                output_hash=middle_output_hash,
            ),
            execution("e3", agent_id="agent-c", output_tokens=120),
        ],
        [
            edge("e1", "e2", workflow_pb2.EDGE_TYPE_HANDOFF, transferred_tokens=400),
            edge("e2", "e3", workflow_pb2.EDGE_TYPE_HANDOFF, transferred_tokens=8),
        ],
        workflow_id="wf-handoff",
    )


def test_pass_through_by_hash_equality_positive() -> None:
    findings = detect(_pass_through_graph())
    assert len(findings) == 1
    finding = findings[0]
    assert finding.rule_family == "handoffs"
    assert finding.code == "redundant_handoff"
    assert finding.execution_ids == ("e1", "e2", "e3")
    assert finding.data["middle_ids"] == ("e2",)
    assert any("e1->e2" in item for item in finding.edge_ids)
    assert any("e2->e3" in item for item in finding.edge_ids)
    assert dict(finding.metrics)["hash_equal"] == 1
    message = finding.render_message()
    assert "e1" in message and "e2" in message and "e3" in message


def test_pass_through_by_low_added_tokens_positive() -> None:
    findings = detect(
        _pass_through_graph(middle_output_tokens=5, middle_hashes_equal=False)
    )
    assert [finding.code for finding in findings] == ["redundant_handoff"]
    assert dict(findings[0].metrics)["added_tokens"] == 5


def test_pass_through_negative_when_intermediate_adds_work() -> None:
    assert detect(_pass_through_graph(middle_output_tokens=100, middle_hashes_equal=False)) == []


def test_chain_with_no_distinct_work_positive() -> None:
    graph = workflow_graph(
        [
            execution("e1", agent_id="agent-a"),
            execution(
                "e2",
                agent_id="agent-p1",
                input_hash="h2",
                output_hash="h2",
                output_tokens=4,
            ),
            execution(
                "e3",
                agent_id="agent-p2",
                input_hash="h3",
                output_hash="h3",
                output_tokens=4,
            ),
            execution("e4", agent_id="agent-d"),
        ],
        [
            edge("e1", "e2", workflow_pb2.EDGE_TYPE_HANDOFF),
            edge("e2", "e3", workflow_pb2.EDGE_TYPE_HANDOFF),
            edge("e3", "e4", workflow_pb2.EDGE_TYPE_HANDOFF),
        ],
        workflow_id="wf-chain",
    )
    findings = detect(graph)
    codes = {finding.code for finding in findings}
    assert "redundant_handoff" in codes
    assert "handoff_no_distinct_work" in codes
    chain = next(finding for finding in findings if finding.code == "handoff_no_distinct_work")
    assert chain.data["middle_ids"] == ("e2", "e3")
    assert dict(chain.metrics)["chain_length"] == 2


def test_ping_pong_positive_and_negative() -> None:
    positive = workflow_graph(
        [
            execution("e1", agent_id="agent-a", started_at_unix_ms=1000, ended_at_unix_ms=1100),
            execution("e2", agent_id="agent-b", started_at_unix_ms=1100, ended_at_unix_ms=1200),
            execution("e3", agent_id="agent-a", started_at_unix_ms=1200, ended_at_unix_ms=1300),
        ],
        [
            edge("e1", "e2", workflow_pb2.EDGE_TYPE_HANDOFF),
            edge("e2", "e3", workflow_pb2.EDGE_TYPE_HANDOFF),
        ],
        workflow_id="wf-pingpong",
    )
    findings = detect(positive)
    assert [finding.code for finding in findings] == ["handoff_ping_pong"]
    assert findings[0].execution_ids == ("e1", "e2", "e3")
    assert len(findings[0].edge_ids) == 2
    negative = workflow_graph(
        [
            execution("e1", agent_id="agent-a"),
            execution("e2", agent_id="agent-b"),
            execution("e3", agent_id="agent-c"),
        ],
        [
            edge("e1", "e2", workflow_pb2.EDGE_TYPE_HANDOFF),
            edge("e2", "e3", workflow_pb2.EDGE_TYPE_HANDOFF),
        ],
    )
    assert detect(negative) == []
