"""Combined HTTP health and gRPC process entrypoint."""

from __future__ import annotations

import asyncio
import logging
import signal

import uvicorn

from api.grpc_server import serve as serve_grpc
from app.config import settings
from app.logging_config import configure_logging
from app.main import app as fastapi_app

logger = logging.getLogger("workflow_intelligence.entrypoint")


async def run() -> None:
    configure_logging(settings.log_level)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError):
            pass
    config = uvicorn.Config(
        fastapi_app,
        host=settings.host,
        port=settings.http_port,
        log_config=None,
    )
    http_server = uvicorn.Server(config)
    http_server.install_signal_handlers = lambda: None
    grpc_task = asyncio.create_task(serve_grpc(settings, stop_event=stop_event))
    http_task = asyncio.create_task(http_server.serve())
    await stop_event.wait()
    http_server.should_exit = True
    await asyncio.gather(grpc_task, http_task, return_exceptions=True)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
