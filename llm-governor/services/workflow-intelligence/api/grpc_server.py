"""Async gRPC server for the WorkflowService contract."""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from pathlib import Path

import grpc

from analysis.engine import analyze_graph
from analysis.pricing import PricingTable, load_pricing_table
from analysis.versions import ANALYZER_VERSION
from app.config import Settings
from app.config import settings as default_settings
from app.logging_config import configure_logging, log_event
from workflow.v1 import workflow_pb2, workflow_pb2_grpc

logger = logging.getLogger("workflow_intelligence.grpc")


def parse_grpc_addr(addr: str) -> tuple[str, str, str]:
    """Parse unix:///path or tcp://host:port into (kind, location, bind_target)."""
    value = (addr or "").strip()
    if value.startswith("unix://"):
        path = value[len("unix://") :]
        if not path:
            raise ValueError("GRPC_ADDR unix path must not be empty")
        return "unix", path, f"unix://{path}"
    if value.startswith("tcp://"):
        target = value[len("tcp://") :]
        if not target:
            raise ValueError("GRPC_ADDR tcp target must not be empty")
        return "tcp", target, target
    if ":" in value:
        return "tcp", value, value
    raise ValueError(f"unsupported GRPC_ADDR: {addr}")


class WorkflowIntelligenceServicer(workflow_pb2_grpc.WorkflowServiceServicer):
    def __init__(
        self,
        settings: Settings | None = None,
        pricing: PricingTable | None = None,
    ) -> None:
        self.settings = settings or default_settings
        self.rules_config = self.settings.to_rules_config()
        self.pricing = pricing or load_pricing_table(self.settings.pricing_path)

    async def AnalyzeWorkflow(self, request, context):
        started = time.perf_counter()
        ctx = request.ctx if request.HasField("ctx") else None
        ctx_tenant = ctx.tenant_id if ctx is not None else ""
        graph_tenant = (
            request.graph.workflow.tenant_id
            if request.HasField("graph") and request.graph.HasField("workflow")
            else ""
        )
        fields = {
            "method": "AnalyzeWorkflow",
            "request_id": ctx.request_id if ctx is not None else "",
            "tenant_id": ctx_tenant or graph_tenant,
        }
        if not request.HasField("graph"):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "graph must be set")
        if ctx_tenant and ctx_tenant != graph_tenant:
            log_event(
                logger,
                logging.WARNING,
                "analyze_workflow rejected",
                **fields,
                status="PERMISSION_DENIED",
                reason="tenant_mismatch",
            )
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                "graph tenant does not match request tenant",
            )
        try:
            result = analyze_graph(
                request.graph,
                config=self.rules_config,
                pricing=self.pricing,
            )
            log_event(
                logger,
                logging.INFO,
                "analyze_workflow completed",
                **fields,
                status="OK",
                finding_count=len(result.findings),
                recommendation_count=len(result.recommendations),
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
            return workflow_pb2.AnalyzeWorkflowResponse(result=result)
        except ValueError as exc:
            log_event(
                logger,
                logging.WARNING,
                "analyze_workflow rejected",
                **fields,
                status="INVALID_ARGUMENT",
                error=str(exc),
            )
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except Exception as exc:  # noqa: BLE001
            log_event(
                logger,
                logging.ERROR,
                "analyze_workflow failed",
                **fields,
                status="INTERNAL",
                error=type(exc).__name__,
            )
            await context.abort(grpc.StatusCode.INTERNAL, "workflow analysis failed")

    async def CompareRuns(self, request, context):
        del request
        await context.abort(
            grpc.StatusCode.UNIMPLEMENTED,
            "CompareRuns is reserved for Session E",
        )

    async def Health(self, request, context):
        del request, context
        return workflow_pb2.WorkflowHealthResponse(
            healthy=True,
            status="ok",
            analyzer_version=ANALYZER_VERSION,
        )


async def start_server(
    settings: Settings | None = None,
    *,
    pricing: PricingTable | None = None,
) -> tuple[grpc.aio.Server, str]:
    cfg = settings or default_settings
    kind, location, bind_target = parse_grpc_addr(cfg.grpc_addr)
    if kind == "unix":
        path = Path(location)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
    server = grpc.aio.server()
    servicer = WorkflowIntelligenceServicer(cfg, pricing=pricing)
    workflow_pb2_grpc.add_WorkflowServiceServicer_to_server(servicer, server)
    bound = server.add_insecure_port(bind_target)
    if bound == 0:
        raise RuntimeError(f"failed to bind gRPC address {cfg.grpc_addr}")
    actual_target = bind_target
    if kind == "tcp":
        host, sep, port = bind_target.rpartition(":")
        if sep and port == "0":
            actual_target = f"{host}:{bound}"
    elif kind == "unix":
        actual_target = f"unix://{location}"
    await server.start()
    log_event(
        logger,
        logging.INFO,
        "grpc server started",
        grpc_addr=cfg.grpc_addr,
        bind_target=actual_target,
        analyzer_version=ANALYZER_VERSION,
    )
    return server, actual_target


async def serve(
    settings: Settings | None = None,
    *,
    stop_event: asyncio.Event | None = None,
) -> None:
    cfg = settings or default_settings
    configure_logging(cfg.log_level)
    server, target = await start_server(cfg)
    event = stop_event or asyncio.Event()
    if stop_event is None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, event.set)
            except (NotImplementedError, RuntimeError):
                pass
    await event.wait()
    log_event(logger, logging.INFO, "grpc server stopping", bind_target=target)
    await server.stop(cfg.grpc_shutdown_grace)
    await server.wait_for_termination()
    log_event(logger, logging.INFO, "grpc server stopped", bind_target=target)


def main() -> None:
    asyncio.run(serve())


if __name__ == "__main__":
    main()
