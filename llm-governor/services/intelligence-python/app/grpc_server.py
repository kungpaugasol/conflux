"""gRPC server for the intelligence contract.

The Route RPC mirrors ``contracts/protobuf/intelligence/v1/intelligence.proto``.
Generated stubs are produced by ``make proto`` and imported at runtime so the
service can still boot (HTTP-only) before code generation has run.
"""

from __future__ import annotations

import asyncio
from concurrent import futures

import grpc

from app.config import settings


class IntelligenceServicer:
    """Placeholder implementation wired to the routing/optimization packages."""

    def Route(self, request, context):  # noqa: N802 - gRPC naming
        context.set_code(grpc.StatusCode.UNIMPLEMENTED)
        context.set_details("routing inference not yet wired")
        raise NotImplementedError("routing inference not yet wired")


async def serve() -> None:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=settings.grpc_workers))
    server.add_insecure_port(f"[::]:{settings.grpc_port}")
    server.start()
    await server.wait_for_termination()


def main() -> None:
    asyncio.run(serve())


if __name__ == "__main__":
    main()
