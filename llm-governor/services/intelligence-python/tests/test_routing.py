"""Routing predictor heuristic baseline tests."""

from __future__ import annotations

import pytest

from routing.inference import (
    CONFIDENCE_CAP,
    InvalidRouteRequest,
    Predictor,
    UnsupportedFeatureSchemaVersion,
)

CANDIDATES = [
    {"provider": "p1", "model": "fast", "est_cost_micro_usd": 100, "context_limit": 8192},
    {"provider": "p2", "model": "cheap", "est_cost_micro_usd": 50, "context_limit": 4096},
    {"provider": "p1", "model": "big", "est_cost_micro_usd": 300, "context_limit": 128000},
]


def _features(**overrides):
    base = {
        "feature_schema_version": 1,
        "prompt_tokens_lower_bound": 40,
        "prompt_tokens_upper_bound": 168,
        "completion_tokens_lower_bound": 30,
        "completion_tokens_upper_bound": 158,
        "message_count": 1,
        "has_code": False,
        "has_tools": False,
        "language_hint": "LANGUAGE_HINT_EN",
        "length_bucket": "LENGTH_BUCKET_SHORT",
        "tenant_tags": ["tier:standard"],
    }
    base.update(overrides)
    return base


def test_ranking_is_deterministic_and_sorted() -> None:
    predictor = Predictor()
    features = _features()
    first = predictor.recommend(features, CANDIDATES, policy_version="policy-v1")
    second = predictor.recommend(features, CANDIDATES, policy_version="policy-v1")
    assert first.recommendations == second.recommendations
    scores = [rec.score for rec in first.recommendations]
    assert scores == sorted(scores, reverse=True)
    assert len(first.recommendations) == len(CANDIDATES)
    assert {rec.candidate_index for rec in first.recommendations} == {0, 1, 2}
    assert all(rec.confidence <= CONFIDENCE_CAP for rec in first.recommendations)


def test_short_simple_request_prefers_cheap() -> None:
    decision = Predictor().recommend(_features(), CANDIDATES)
    top = decision.recommendations[0]
    assert CANDIDATES[top.candidate_index]["model"] == "cheap"


def test_complex_request_prefers_quality() -> None:
    features = _features(
        has_code=True,
        has_tools=True,
        length_bucket="LENGTH_BUCKET_EXTENDED",
        prompt_tokens_upper_bound=4096,
    )
    decision = Predictor().recommend(features, CANDIDATES)
    top = decision.recommendations[0]
    assert CANDIDATES[top.candidate_index]["model"] == "big"


def test_echoes_schema_policy_and_model_version() -> None:
    predictor = Predictor()
    decision = predictor.recommend(_features(), CANDIDATES, policy_version="policy-x")
    assert decision.feature_schema_version == 1
    assert decision.policy_version == "policy-x"
    assert decision.model_version.name == "heuristic"
    assert decision.model_version.version == "heuristic-v0"


@pytest.mark.parametrize("version", [0, 2, 99])
def test_unsupported_feature_schema_version(version: int) -> None:
    with pytest.raises(UnsupportedFeatureSchemaVersion):
        Predictor().recommend(_features(feature_schema_version=version), CANDIDATES)


def test_malformed_requests() -> None:
    predictor = Predictor()
    with pytest.raises(InvalidRouteRequest):
        predictor.recommend(None, CANDIDATES)
    with pytest.raises(InvalidRouteRequest):
        predictor.recommend(_features(), [])
    with pytest.raises(InvalidRouteRequest):
        predictor.recommend(_features(), [{"provider": "p1", "model": ""}])
    with pytest.raises(InvalidRouteRequest):
        predictor.recommend(_features(), [{"provider": "p1", "model": "fast", "est_cost_micro_usd": -1}])
