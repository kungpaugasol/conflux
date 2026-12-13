"""Conflux LLM Gateway entrypoint.

Silent interceptor between clients and upstream model providers.
"""

from __future__ import annotations

import os

from fastapi import FastAPI

app = FastAPI(title="Conflux LLM Governor", version="0.1.0")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> dict[str, str]:
    return {"status": "ready"}


def main() -> None:
    import uvicorn

    uvicorn.run(
        "apps.gateway.main:app",
        host=os.getenv("HOST", "0.0.0.0"),
        port=int(os.getenv("PORT", "8080")),
    )


if __name__ == "__main__":
    main()
