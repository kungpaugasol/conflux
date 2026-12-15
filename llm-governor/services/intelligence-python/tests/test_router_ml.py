from __future__ import annotations

from pathlib import Path

import pytest

from routing.features import (
    FEATURE_SCHEMA_VERSION,
    InvalidFeatures,
    RoutingFeatures,
    extract_features,
)
from routing.inference import Predictor, SklearnArtifactLoader
from routing.models.artifact import ROLES, RouterArtifact
from training.pipelines.calibration import brier_score, log_loss, reliability_curve
from training.pipelines.view import (
    SplitAccessTracker,
    TrainingViewError,
    load_view,
)

SERVICE_ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_PATH = SERVICE_ROOT / "routing" / "models" / "artifacts" / "ml-router-v1.json"
VIEW_PATH = (
    SERVICE_ROOT.parent.parent
    / "benchmarks"
    / "routing"
    / "results"
    / "2026-12-15-training"
    / "routing_training_view.jsonl"
)
CANDIDATES = [
    {
        "provider": "ollama_small",
        "model": "deepseek-coder:latest",
        "est_cost_micro_usd": 29,
        "context_limit": 16384,
    },
    {
        "provider": "ollama_medium",
        "model": "qwen2.5-coder:7b",
        "est_cost_micro_usd": 40,
        "context_limit": 32768,
    },
    {
        "provider": "ollama_large",
        "model": "llama3.1:8b",
        "est_cost_micro_usd": 88,
        "context_limit": 32768,
    },
]


def _features() -> dict:
    return extract_features(
        "Compute 17 * 12. Answer only the integer.", completion_tokens=32
    ).to_dict()


def test_typed_features_schema_pinned_and_deterministic():
    typed = RoutingFeatures.from_mapping(_features())
    assert typed.feature_schema_version == FEATURE_SCHEMA_VERSION == 1
    assert typed.vector() == typed.vector()
    assert len(typed.vector()) == 15
    with pytest.raises(InvalidFeatures):
        RoutingFeatures.from_mapping({"feature_schema_version": 2})
    with pytest.raises(InvalidFeatures):
        RoutingFeatures(prompt_tokens_lower_bound=-1)


def test_calibration_metrics_basic():
    curve = reliability_curve([0.0, 1.0, 1.0, 0.0], [0.05, 0.95, 0.9, 0.1])
    assert 0.0 <= curve["ece"] < 0.1
    assert brier_score([1.0], [0.8]) == pytest.approx(0.04)
    assert log_loss([1.0], [0.5]) == pytest.approx(0.693147, abs=1e-5)


def test_training_view_guards_test_split(tmp_path):
    assert VIEW_PATH.exists()
    train_tracker = SplitAccessTracker()
    train_view = load_view(
        VIEW_PATH, split="train", purpose="training", tracker=train_tracker
    )
    assert train_view.rows
    assert train_tracker.train_only()
    assert train_tracker.test_access_count() == 0
    with pytest.raises(TrainingViewError):
        load_view(VIEW_PATH, split="test", purpose="training", tracker=train_tracker)
    test_tracker = SplitAccessTracker(log_path=tmp_path / "access.log")
    test_view = load_view(
        VIEW_PATH, split="test", purpose="final_evaluation", tracker=test_tracker
    )
    assert test_view.rows
    assert test_tracker.test_access_count() == 1
    with pytest.raises(TrainingViewError):
        load_view(
            VIEW_PATH, split="test", purpose="final_evaluation", tracker=test_tracker
        )


def test_artifact_loader_and_calibrated_confidence_plug_into_predictor():
    assert ARTIFACT_PATH.exists()
    artifact = RouterArtifact.load(ARTIFACT_PATH)
    assert artifact.feature_schema_version == 1
    assert set(artifact.models) == set(ROLES)
    predictor = Predictor(
        artifact_loader=SklearnArtifactLoader(), artifact_path=str(ARTIFACT_PATH)
    )
    first = predictor.recommend(_features(), CANDIDATES, policy_version="p1")
    second = predictor.recommend(_features(), CANDIDATES, policy_version="p1")
    assert first.recommendations == second.recommendations
    assert first.model_version == second.model_version
    assert first.model_version.name == "ml"
    assert first.feature_schema_version == 1
    top = first.recommendations[0]
    top_candidate = CANDIDATES[top.candidate_index]
    role = artifact.role_for_candidate(
        top_candidate["provider"], top_candidate["model"]
    )
    assert role is not None
    expected = round(artifact.probability(role, RoutingFeatures.from_mapping(_features())), 6)
    assert top.confidence == expected
    assert top.est_quality == expected
    assert 0.0 <= top.confidence <= 1.0
