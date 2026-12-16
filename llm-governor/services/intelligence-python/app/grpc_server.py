"""Async gRPC server for the IntelligenceService contract."""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from pathlib import Path
from typing import Any

import grpc

from app.config import Settings
from app.config import settings as default_settings
from app.logging_config import configure_logging, log_event
from common.v1 import common_pb2
from embeddings.generators import EmbeddingError, EmbeddingGenerator, create_generator
from intelligence.v1 import intelligence_pb2, intelligence_pb2_grpc
from routing.inference import (
    InvalidRouteRequest,
    ModelVersion,
    Predictor,
    RouteDecision,
    SklearnArtifactLoader,
    UnsupportedFeatureSchemaVersion,
)
from workflow.analysis import ANALYZER_VERSION, analyze_graph, compare_graphs
from workflow.v1 import workflow_pb2, workflow_pb2_grpc

logger = logging.getLogger("intelligence.grpc")


def parse_grpc_addr(addr: str) -> tuple[str, str, str]:
    """Parse unix:///path or tcp://host:port into (kind, path_or_target, bind_target)."""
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


def _feature_to_dict(features: Any) -> dict[str, Any]:
    return {
        "feature_schema_version": features.feature_schema_version,
        "prompt_tokens_lower_bound": features.prompt_tokens_lower_bound,
        "prompt_tokens_upper_bound": features.prompt_tokens_upper_bound,
        "completion_tokens_lower_bound": features.completion_tokens_lower_bound,
        "completion_tokens_upper_bound": features.completion_tokens_upper_bound,
        "message_count": features.message_count,
        "has_code": features.has_code,
        "has_tools": features.has_tools,
        "language_hint": features.language_hint,
        "length_bucket": features.length_bucket,
        "tenant_tags": list(features.tenant_tags),
    }


def _model_version_proto(version: ModelVersion) -> common_pb2.ModelVersion:
    return common_pb2.ModelVersion(name=version.name, version=version.version)


class IntelligenceServicer(intelligence_pb2_grpc.IntelligenceServiceServicer):
    def __init__(
        self,
        generator: EmbeddingGenerator,
        predictor: Predictor,
        settings: Settings,
    ) -> None:
        self.generator = generator
        self.predictor = predictor
        self.settings = settings

    async def Embed(self, request, context):
        started = time.perf_counter()
        ctx = request.ctx
        fields = {
            "method": "Embed",
            "request_id": ctx.request_id if ctx else "",
            "tenant_id": ctx.tenant_id if ctx else "",
            "text_count": len(request.texts),
        }
        try:
            if not request.texts:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "texts must not be empty")
            if len(request.texts) > self.settings.max_batch:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"batch size {len(request.texts)} exceeds MAX_BATCH {self.settings.max_batch}",
                )
            vectors = await asyncio.to_thread(
                self.generator.embed, list(request.texts), normalize=bool(request.normalize)
            )
            info = self.generator.model_info
            response = intelligence_pb2.EmbedResponse(
                vectors=[intelligence_pb2.Vector(values=values) for values in vectors],
                dim=len(vectors[0]) if vectors else self.settings.embed_dim,
                model_version=common_pb2.ModelVersion(name=info.name, version=info.version),
            )
            log_event(
                logger,
                logging.INFO,
                "embed completed",
                **fields,
                status="OK",
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
            return response
        except EmbeddingError as exc:
            log_event(
                logger,
                logging.ERROR,
                "embed failed",
                **fields,
                status="INTERNAL",
                error=type(exc).__name__,
            )
            await context.abort(grpc.StatusCode.INTERNAL, "embedding failed")
        except Exception as exc:
            if isinstance(exc, grpc.aio.AioRpcError) or getattr(exc, "code", None):
                raise
            log_event(
                logger,
                logging.ERROR,
                "embed failed",
                **fields,
                status="INTERNAL",
                error=type(exc).__name__,
            )
            await context.abort(grpc.StatusCode.INTERNAL, "embedding failed")

    async def RecommendRoute(self, request, context):
        started = time.perf_counter()
        ctx = request.ctx
        fields = {
            "method": "RecommendRoute",
            "request_id": ctx.request_id if ctx else "",
            "tenant_id": ctx.tenant_id if ctx else "",
            "candidate_count": len(request.candidates),
        }
        try:
            if not request.HasField("features"):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "features must be set")
            features = _feature_to_dict(request.features)
            candidates = [
                {
                    "provider": candidate.provider,
                    "model": candidate.model,
                    "est_cost_micro_usd": candidate.est_cost_micro_usd,
                    "context_limit": candidate.context_limit,
                }
                for candidate in request.candidates
            ]
            decision: RouteDecision = self.predictor.recommend(
                features,
                candidates,
                policy_version=request.policy_version,
            )
            response = intelligence_pb2.RouteResponse(
                recommendations=[
                    intelligence_pb2.Recommendation(
                        candidate_index=rec.candidate_index,
                        score=rec.score,
                        confidence=rec.confidence,
                        est_cost_micro_usd=rec.est_cost_micro_usd,
                        est_quality=rec.est_quality,
                    )
                    for rec in decision.recommendations
                ],
                model_version=_model_version_proto(decision.model_version),
                feature_schema_version=decision.feature_schema_version,
                policy_version=decision.policy_version,
            )
            log_event(
                logger,
                logging.INFO,
                "recommend_route completed",
                **fields,
                status="OK",
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
            return response
        except (UnsupportedFeatureSchemaVersion, InvalidRouteRequest) as exc:
            log_event(
                logger,
                logging.WARNING,
                "recommend_route rejected",
                **fields,
                status="INVALID_ARGUMENT",
                error=str(exc),
            )
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            if isinstance(exc, grpc.aio.AioRpcError) or getattr(exc, "code", None):
                raise
            log_event(
                logger,
                logging.ERROR,
                "recommend_route failed",
                **fields,
                status="INTERNAL",
                error=type(exc).__name__,
            )
            await context.abort(grpc.StatusCode.INTERNAL, "routing failed")

    async def Health(self, request, context):
        model = self.predictor.model_version
        return intelligence_pb2.HealthResponse(
            healthy=self.generator.dim == self.settings.embed_dim,
            status="ok",
            model_version=_model_version_proto(model),
        )


class WorkflowServicer(workflow_pb2_grpc.WorkflowServiceServicer):
    async def AnalyzeWorkflow(self, request, context):
        started = time.perf_counter()
        ctx = request.ctx
        fields = {
            "method": "AnalyzeWorkflow",
            "request_id": ctx.request_id if ctx else "",
            "tenant_id": ctx.tenant_id if ctx else "",
        }
        try:
            if not request.HasField("graph"):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "graph must be set")
            result = analyze_graph(request.graph)
            log_event(
                logger,
                logging.INFO,
                "analyze_workflow completed",
                **fields,
                status="OK",
                recommendation_count=len(result.recommendations),
                duration_ms=round((time.perf_counter() - started) * 1000, 3),
            )
            return workflow_pb2.AnalyzeWorkflowResponse(result=result)
        except Exception as exc:
            if isinstance(exc, grpc.aio.AioRpcError) or getattr(exc, "code", None):
                raise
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
        try:
            if not request.HasField("baseline") or not request.HasField("candidate"):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "baseline and candidate graphs are required")
            result = compare_graphs(request.baseline, request.candidate)
            return workflow_pb2.CompareRunsResponse(result=result)
        except Exception as exc:
            if isinstance(exc, grpc.aio.AioRpcError) or getattr(exc, "code", None):
                raise
            await context.abort(grpc.StatusCode.INTERNAL, "workflow comparison failed")

    async def Health(self, request, context):
        return workflow_pb2.WorkflowHealthResponse(
            healthy=True,
            status="ok",
            analyzer_version=ANALYZER_VERSION,
        )


async def start_server(
    settings: Settings | None = None,
    *,
    generator: EmbeddingGenerator | None = None,
    predictor: Predictor | None = None,
) -> tuple[grpc.aio.Server, str]:
    cfg = settings or default_settings
    embedder = generator or create_generator(cfg)
    if predictor is not None:
        router_predictor = predictor
    elif cfg.routing_artifact_path:
        router_predictor = Predictor(
            quality_tiers=cfg.quality_tiers,
            artifact_loader=SklearnArtifactLoader(),
            artifact_path=cfg.routing_artifact_path,
        )
    else:
        router_predictor = Predictor(quality_tiers=cfg.quality_tiers)
    kind, location, bind_target = parse_grpc_addr(cfg.grpc_addr)
    if kind == "unix":
        path = Path(location)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
    server = grpc.aio.server()
    intelligence_pb2_grpc.add_IntelligenceServiceServicer_to_server(
        IntelligenceServicer(embedder, router_predictor, cfg), server
    )
    workflow_pb2_grpc.add_WorkflowServiceServicer_to_server(WorkflowServicer(), server)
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
        embed_backend=cfg.embed_backend,
        embed_model=embedder.model_info.name,
        embed_dim=embedder.dim,
        max_batch=cfg.max_batch,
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
