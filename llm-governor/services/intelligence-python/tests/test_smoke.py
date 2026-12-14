"""Smoke tests for the intelligence service HTTP surface."""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_healthz() -> None:
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_readyz_not_exposed() -> None:
    resp = client.get("/readyz")
    assert resp.status_code == 404
