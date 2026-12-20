"""Async gRPC server tests over UDS and TCP."""

from __future__ import annotations

import socket
from pathlib import Path

import grpc
import pytest
from generator.evaluation import graph_record_to_proto
from generator.generator import generate_workflow

from analysis.versions import ANALYZER_VERSION, RULE_SET_VERSION
from api.grpc_server import parse_grpc_addr, start_server
from app.config import Settings
from common.v1 import common_pb2
from tests.helpers import execution, workflow_graph
from workflow.v1 import workflow_pb2, workflow_pb2_grpc


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_parse_grpc_addr_variants() -> None:
    assert parse_grpc_addr("unix:///tmp/x.sock")[0] == "unix"
    assert parse_grpc_addr("tcp://127.0.0.1:50051")[0] == "tcp"
    assert parse_grpc_addr("127.0.0.1:50051")[0] == "tcp"
    with pytest.raises(ValueError):
        parse_grpc_addr("unix://")


async def _roundtrip(addr: str) -> None:
    settings = Settings(grpc_addr=addr)
    server, target = await start_server(settings)
    channel = grpc.aio.insecure_channel(target)
    stub = workflow_pb2_grpc.WorkflowServiceStub(channel)
    record = generate_workflow(99, workflow_index=0, label="duplicate_call", noise=False)
    graph = graph_record_to_proto(record["graph"])
    try:
        health = await stub.Health(workflow_pb2.WorkflowHealthRequest())
        assert health.healthy is True
        assert health.status == "ok"
        assert health.analyzer_version == ANALYZER_VERSION

        response = await stub.AnalyzeWorkflow(
            workflow_pb2.AnalyzeWorkflowRequest(
                ctx=common_pb2.CorrelationContext(
                    request_id="req-1", tenant_id=record["tenant_id"]
                ),
                graph=graph,
            )
        )
        result = response.result
        assert result.tenant_id == record["tenant_id"]
        assert result.workflow_id == record["workflow_id"]
        assert result.analyzer_version == ANALYZER_VERSION
        assert result.rule_set_version == RULE_SET_VERSION
        assert result.input_graph_hash == graph.input_graph_hash
        assert result.evaluation_id.startswith("eval-")
        assert result.total_cost_micro_usd == sum(
            item.cost_micro_usd for item in graph.executions
        )
        assert result.total_latency_ms == sum(item.latency_ms for item in graph.executions)
        assert len(result.findings) >= 1
        assert len(result.recommendations) >= 1
        for rec in result.recommendations:
            assert rec.analyzer_version == ANALYZER_VERSION
            assert rec.rule_set_version == RULE_SET_VERSION
            assert rec.input_graph_hash == graph.input_graph_hash
            assert rec.confidence_kind == workflow_pb2.CONFIDENCE_KIND_RULE

        with pytest.raises(grpc.aio.AioRpcError) as exc:
            await stub.AnalyzeWorkflow(workflow_pb2.AnalyzeWorkflowRequest())
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT

        with pytest.raises(grpc.aio.AioRpcError) as exc:
            await stub.CompareRuns(workflow_pb2.CompareRunsRequest())
        assert exc.value.code() == grpc.StatusCode.UNIMPLEMENTED
    finally:
        await channel.close()
        await server.stop(0.2)
        await server.wait_for_termination()


async def test_uds_roundtrip(tmp_path: Path) -> None:
    await _roundtrip(f"unix://{tmp_path / 'workflow.sock'}")


async def test_tcp_roundtrip() -> None:
    await _roundtrip(f"tcp://127.0.0.1:{_free_port()}")


async def test_tenant_mismatch_is_denied(tmp_path: Path) -> None:
    settings = Settings(grpc_addr=f"unix://{tmp_path / 'tenant.sock'}")
    server, target = await start_server(settings)
    channel = grpc.aio.insecure_channel(target)
    stub = workflow_pb2_grpc.WorkflowServiceStub(channel)
    graph = workflow_graph(
        [execution("e1")],
        tenant_id="tenant-b",
    )
    try:
        with pytest.raises(grpc.aio.AioRpcError) as exc:
            await stub.AnalyzeWorkflow(
                workflow_pb2.AnalyzeWorkflowRequest(
                    ctx=common_pb2.CorrelationContext(tenant_id="tenant-a"),
                    graph=graph,
                )
            )
        assert exc.value.code() == grpc.StatusCode.PERMISSION_DENIED
    finally:
        await channel.close()
        await server.stop(0.2)
        await server.wait_for_termination()
