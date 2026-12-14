"""End-to-end async gRPC tests over UDS and TCP loopback."""

from __future__ import annotations

import math
import socket
from pathlib import Path

import grpc
import pytest

from app.config import Settings
from app.grpc_server import start_server
from common.v1 import common_pb2
from intelligence.v1 import intelligence_pb2, intelligence_pb2_grpc


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _route_request(schema_version: int = 1, policy_version: str = "policy-v1"):
    return intelligence_pb2.RouteRequest(
        ctx=common_pb2.CorrelationContext(request_id="req-1", tenant_id="tenant-a"),
        features=intelligence_pb2.Features(
            feature_schema_version=schema_version,
            prompt_tokens_lower_bound=40,
            prompt_tokens_upper_bound=168,
            completion_tokens_lower_bound=30,
            completion_tokens_upper_bound=158,
            message_count=1,
            has_code=True,
            length_bucket=intelligence_pb2.LENGTH_BUCKET_SHORT,
        ),
        candidates=[
            intelligence_pb2.Candidate(
                provider="p1", model="fast", est_cost_micro_usd=100, context_limit=8192
            ),
            intelligence_pb2.Candidate(
                provider="p2", model="cheap", est_cost_micro_usd=50, context_limit=4096
            ),
        ],
        policy_version=policy_version,
    )


async def _serve(addr: str, max_batch: int = 4):
    settings = Settings(
        grpc_addr=addr,
        embed_backend="fake",
        embed_dim=384,
        max_batch=max_batch,
    )
    return await start_server(settings)


@pytest.mark.parametrize("transport", ["uds", "tcp"])
async def test_uds_and_tcp_serve_all_rpcs(transport: str, tmp_path: Path) -> None:
    if transport == "uds":
        addr = f"unix://{tmp_path / 'intel.sock'}"
    else:
        addr = f"tcp://127.0.0.1:{_free_port()}"
    server, target = await _serve(addr)
    channel = grpc.aio.insecure_channel(target)
    stub = intelligence_pb2_grpc.IntelligenceServiceStub(channel)
    try:
        health = await stub.Health(intelligence_pb2.HealthRequest())
        assert health.healthy is True
        assert health.status == "ok"

        embed = await stub.Embed(
            intelligence_pb2.EmbedRequest(
                ctx=common_pb2.CorrelationContext(request_id="emb-1", tenant_id="t1"),
                texts=["alpha", "beta"],
                normalize=True,
            )
        )
        assert embed.dim == 384
        assert len(embed.vectors) == 2
        assert all(len(vec.values) == 384 for vec in embed.vectors)
        for vec in embed.vectors:
            norm = math.sqrt(sum(v * v for v in vec.values))
            assert abs(norm - 1.0) < 1e-4
        assert embed.model_version.name == "fake-hash"
        assert embed.model_version.version == "fake-v1"

        route = await stub.RecommendRoute(_route_request())
        assert route.model_version.name == "heuristic"
        assert route.model_version.version == "heuristic-v0"
        assert route.feature_schema_version == 1
        assert route.policy_version == "policy-v1"
        assert len(route.recommendations) == 2

        with pytest.raises(grpc.aio.AioRpcError) as exc:
            await stub.RecommendRoute(_route_request(schema_version=2))
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT

        malformed = intelligence_pb2.RouteRequest(
            ctx=common_pb2.CorrelationContext(request_id="bad"),
            candidates=[
                intelligence_pb2.Candidate(provider="p1", model="fast", est_cost_micro_usd=1)
            ],
        )
        with pytest.raises(grpc.aio.AioRpcError) as exc:
            await stub.RecommendRoute(malformed)
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT

        with pytest.raises(grpc.aio.AioRpcError) as exc:
            await stub.Embed(
                intelligence_pb2.EmbedRequest(texts=["a", "b", "c", "d", "e"], normalize=True)
            )
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    finally:
        await channel.close()
        await server.stop(0.2)
        await server.wait_for_termination()
