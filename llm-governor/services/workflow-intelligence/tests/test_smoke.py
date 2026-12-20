"""Service HTTP health and configuration smoke tests."""

from __future__ import annotations

from fastapi.testclient import TestClient

from analysis.config import RulesConfig, coerce_config
from app.config import Settings
from app.main import app


def test_healthz() -> None:
    response = TestClient(app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_default_grpc_addr_is_uds() -> None:
    settings = Settings()
    assert settings.grpc_addr.startswith("unix://")
    assert settings.grpc_addr.endswith(".sock")


def test_thresholds_come_from_config() -> None:
    settings = Settings(
        redundant_context_token_threshold=999,
        handoff_min_added_tokens=7,
        critical_path_share_bps=7500,
        long_pole_factor=4,
        retry_storm_min_retries=5,
        high_queue_wait_ms=1234,
    )
    cfg = settings.to_rules_config()
    assert cfg.redundant_context_token_threshold == 999
    assert cfg.handoff_min_added_tokens == 7
    assert cfg.critical_path_share_bps == 7500
    assert cfg.long_pole_factor == 4
    assert cfg.retry_storm_min_retries == 5
    assert cfg.high_queue_wait_ms == 1234
    assert coerce_config(config={"interval_pct": 10}) == RulesConfig(interval_pct=10)
