"""Workflow intelligence service HTTP health entrypoint."""

from __future__ import annotations

from fastapi import FastAPI

app = FastAPI(title="Conflux Workflow Intelligence Service", version="0.1.0")


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn

    from app.config import settings

    uvicorn.run(app, host=settings.host, port=settings.http_port)
