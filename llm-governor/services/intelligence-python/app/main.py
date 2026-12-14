"""Intelligence service HTTP entrypoint."""

from __future__ import annotations

from fastapi import FastAPI

from app.config import settings

app = FastAPI(title="Conflux Intelligence Service", version="0.1.0")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> dict[str, str]:
    return {"status": "ready", "env": settings.environment}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=settings.host, port=settings.http_port)
