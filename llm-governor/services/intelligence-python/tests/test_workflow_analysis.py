"""Advisory workflow analysis tests using telemetry-only graphs."""

from __future__ import annotations

import grpc
import pytest

from app.config import Settings
from app.grpc_server import start_server
from workflow.analysis import ANALYZER_VERSION, analyze_graph, compare_graphs
from workflow.v1 import workflow_pb2, workflow_pb2_grpc


def _execution(
    execution_id: str,
    *,
    task_id: str = "task-1",
    agent_id: str = "agent-1",
    status: int = workflow_pb2.EXECUTION_STATUS_COMPLETED,
    retry_of: str = "",
    cost: int = 100,
    latency: int = 50,
) -> workflow_pb2.AgentExecution:
    return workflow_pb2.AgentExecution(
        execution_id=execution_id,
        workflow_id="wf-1",
        agent_id=agent_id,
        task_id=task_id,
        retry_of=retry_of,
        model="fast",
        provider="p1",
        input_tokens=10,
        output_tokens=5,
        cost_micro_usd=cost,
        latency_ms=latency,
        status=status,
        started_at_unix_ms=1000,
        ended_at_unix_ms=2000,
        input_hash="a" * 64,
        output_hash="b" * 64,
    )


def _graph(executions, edges=None, graph_hash="hash-1"):
    graph = workflow_pb2.WorkflowGraph(
        workflow=workflow_pb2.Workflow(
            tenant_id="tenant-a",
            workflow_id="wf-1",
            status=workflow_pb2.WORKFLOW_STATUS_COMPLETED,
        ),
        executions=executions,
        input_graph_hash=graph_hash,
    )
    for edge_from, edge_to, edge_type, tokens in edges or []:
        edge = workflow_pb2.Edge(type=edge_type, origin=workflow_pb2.EDGE_ORIGIN_DECLARED, transferred_tokens=tokens)
        setattr(edge, "from", edge_from)
        edge.to = edge_to
        graph.edges.append(edge)
    return graph


def test_analyze_graph_derives_retry_recommendation_from_telemetry():
    graph = _graph([
        _execution("exec-1", status=workflow_pb2.EXECUTION_STATUS_COMPLETED),
        _execution("exec-2", retry_of="exec-1", status=workflow_pb2.EXECUTION_STATUS_RETRIED, cost=250, latency=80),
    ])
    result = analyze_graph(graph)
    assert result.analyzer_version == ANALYZER_VERSION
    assert result.input_graph_hash == "hash-1"
    assert result.total_cost_micro_usd == 350
    assert result.total_latency_ms == 130
    assert any(rec.recommendation_id == "rec-retry:exec-2" for rec in result.recommendations)
    retry = next(rec for rec in result.recommendations if rec.recommendation_id == "rec-retry:exec-2")
    assert retry.expected_cost_delta_micro_usd == -250
    assert isinstance(retry.expected_cost_delta_micro_usd, int)
    assert retry.expected_cost_delta_micro_usd_interval.low == -250
    assert retry.expected_cost_delta_micro_usd_interval.high == 0
    assert retry.quality_risk == workflow_pb2.QUALITY_RISK_MEDIUM
    assert retry.approval_level == workflow_pb2.APPROVAL_LEVEL_ADVISORY_ONLY
    assert retry.execution_mode == workflow_pb2.EXECUTION_MODE_ADVISORY


def test_analyze_graph_detects_duplicate_tasks_and_handoff_tokens():
    graph = _graph(
        [
            _execution("exec-1", task_id="t1", cost=100, latency=10),
            _execution("exec-2", task_id="t1", cost=150, latency=20),
        ],
        edges=[("exec-1", "exec-2", workflow_pb2.EDGE_TYPE_HANDOFF, 500)],
    )
    result = analyze_graph(graph)
    ids = {rec.recommendation_id for rec in result.recommendations}
    assert "rec-duplicate:agent-1:t1" in ids
    assert "rec-handoff:exec-1:exec-2" in ids
    dup = next(rec for rec in result.recommendations if rec.recommendation_id.startswith("rec-duplicate"))
    assert dup.expected_cost_delta_micro_usd == -150
    assert dup.expected_latency_delta_ms == -20


def test_analyze_graph_ignores_metadata_strings_as_data():
    graph = _graph([
        _execution(
            "exec-1",
            task_id="$(touch /tmp/never)",
            agent_id="agent;rm -rf /",
            status=workflow_pb2.EXECUTION_STATUS_FAILED,
        )
    ])
    result = analyze_graph(graph)
    assert len(result.recommendations) == 1
    rec = result.recommendations[0]
    assert rec.expected_cost_delta_micro_usd == -100
    assert "exec-1" in rec.explanation or any("exec-1" in item for item in rec.evidence)


def test_compare_graphs_reports_integer_deltas():
    baseline = _graph([_execution("b1", cost=100, latency=10)], graph_hash="hash-b")
    candidate = _graph([_execution("c1", cost=80, latency=20)], graph_hash="hash-c")
    result = compare_graphs(baseline, candidate)
    rec = result.recommendations[0]
    assert rec.expected_cost_delta_micro_usd == -20
    assert rec.expected_latency_delta_ms == 10
    assert rec.input_graph_hash == "hash-c"
    assert result.evaluation_id.startswith("eval-")


@pytest.mark.asyncio
async def test_workflow_grpc_service_roundtrip(tmp_path):
    settings = Settings(grpc_addr=f"unix://{tmp_path / 'wf.sock'}", embed_backend="fake", embed_dim=384)
    server, target = await start_server(settings)
    channel = grpc.aio.insecure_channel(target)
    stub = workflow_pb2_grpc.WorkflowServiceStub(channel)
    try:
        health = await stub.Health(workflow_pb2.WorkflowHealthRequest())
        assert health.healthy is True
        assert health.analyzer_version == ANALYZER_VERSION
        graph = _graph([_execution("e1", retry_of="e0", status=workflow_pb2.EXECUTION_STATUS_RETRIED)])
        resp = await stub.AnalyzeWorkflow(workflow_pb2.AnalyzeWorkflowRequest(graph=graph))
        assert resp.result.workflow_id == "wf-1"
        assert len(resp.result.recommendations) >= 1
        cmp = await stub.CompareRuns(
            workflow_pb2.CompareRunsRequest(baseline=graph, candidate=_graph([_execution("e2")], graph_hash="hash-2"))
        )
        assert cmp.result.recommendations[0].recommendation_id == "rec-compare"
        with pytest.raises(grpc.aio.AioRpcError) as exc:
            await stub.AnalyzeWorkflow(workflow_pb2.AnalyzeWorkflowRequest())
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    finally:
        await channel.close()
        await server.stop(0.2)
        await server.wait_for_termination()
