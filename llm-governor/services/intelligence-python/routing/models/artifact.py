"""Versioned routing-artifact format and calibrated probability inference."""

from __future__ import annotations

import base64
import hashlib
import json
import pickle
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

from routing.features import FEATURE_SCHEMA_VERSIONS, RoutingFeatures

ROLES = ("small", "medium", "large")
ARTIFACT_SCHEMA_VERSION = 1
DEFAULT_TAU = 0.5


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def serialize_estimator(estimator: Any) -> str:
    payload = pickle.dumps(estimator, protocol=4)
    return base64.b64encode(payload).decode("ascii")


def deserialize_estimator(encoded: str) -> Any:
    return pickle.loads(base64.b64decode(encoded.encode("ascii")))


@dataclass(frozen=True)
class RoleModel:
    role: str
    family: str
    feature_names: tuple[str, ...]
    estimator: Any
    calibrator: Any
    metrics: dict[str, Any]

    def raw_probability(self, features: RoutingFeatures) -> float:
        vector = np.asarray([features.vector()], dtype=float)
        if hasattr(self.estimator, "predict_proba"):
            proba = self.estimator.predict_proba(vector)[0][1]
        else:
            score = float(self.estimator.decision_function(vector)[0])
            proba = 1.0 / (1.0 + float(np.exp(-score)))
        return float(min(1.0, max(0.0, proba)))

    def probability(self, features: RoutingFeatures) -> float:
        raw = self.raw_probability(features)
        calibrated = self.calibrator.predict([raw])[0]
        return float(min(1.0, max(0.0, calibrated)))

    def to_dict(self) -> dict[str, Any]:
        return {
            "role": self.role,
            "family": self.family,
            "feature_names": list(self.feature_names),
            "estimator_b64": serialize_estimator(self.estimator),
            "calibrator": self.calibrator.to_dict(),
            "metrics": self.metrics,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any], calibrator_loader: Any) -> RoleModel:
        calibrator = (
            calibrator_loader(data["calibrator"])
            if callable(calibrator_loader)
            else calibrator_loader.from_dict(data["calibrator"])
        )
        return cls(
            role=str(data["role"]),
            family=str(data["family"]),
            feature_names=tuple(data["feature_names"]),
            estimator=deserialize_estimator(str(data["estimator_b64"])),
            calibrator=calibrator,
            metrics=dict(data.get("metrics", {})),
        )


@dataclass
class RouterArtifact:
    model_version: str
    feature_schema_version: int
    seed: int
    training_data_sha256: str
    view_sha256: str
    tau: float
    models: dict[str, RoleModel]
    model_labels: dict[str, str]
    model_providers: dict[str, str]
    policy: dict[str, Any]
    metadata: dict[str, Any]

    @property
    def model_name(self) -> str:
        return "ml"

    @property
    def model_id(self) -> str:
        return f"{self.model_name}/{self.model_version}"

    def probability(self, role: str, features: RoutingFeatures) -> float:
        if role not in self.models:
            raise KeyError(f"artifact has no model for role {role!r}")
        return self.models[role].probability(features)

    def probabilities(self, features: RoutingFeatures) -> dict[str, float]:
        return {role: self.models[role].probability(features) for role in self.models}

    def role_for_candidate(self, provider: str, model: str) -> str | None:
        for role in self.models:
            label = self.model_labels.get(role, "")
            stored_provider = self.model_providers.get(role, "")
            if model and model == label:
                return role
            if model and model == role:
                return role
            if provider and provider == stored_provider and (not label or model == label):
                return role
        return None

    def select_role(
        self,
        probabilities: dict[str, float],
        costs: dict[str, int],
        *,
        tau: float | None = None,
    ) -> dict[str, Any]:
        threshold = self.tau if tau is None else float(tau)
        roles = [role for role in ROLES if role in probabilities and role in costs]
        if not roles:
            raise ValueError("no candidate roles available for selection")
        eligible = [role for role in roles if probabilities[role] >= threshold]
        pool = eligible if eligible else roles
        if eligible:
            chosen = min(pool, key=lambda role: (costs[role], ROLES.index(role)))
            reason = "threshold_cost_min"
        else:
            chosen = min(
                pool,
                key=lambda role: (-probabilities[role], costs[role], ROLES.index(role)),
            )
            reason = "no_role_above_tau_max_probability"
        return {
            "role": chosen,
            "probability": round(probabilities[chosen], 6),
            "tau": threshold,
            "eligible_roles": sorted(eligible, key=ROLES.index),
            "reason": reason,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "artifact_schema_version": ARTIFACT_SCHEMA_VERSION,
            "model_version": self.model_version,
            "feature_schema_version": self.feature_schema_version,
            "seed": self.seed,
            "training_data_sha256": self.training_data_sha256,
            "view_sha256": self.view_sha256,
            "tau": self.tau,
            "models": {role: model.to_dict() for role, model in self.models.items()},
            "model_labels": dict(self.model_labels),
            "model_providers": dict(self.model_providers),
            "policy": self.policy,
            "metadata": self.metadata,
            "artifact_sha256_note": (
                "hash of the committed artifact file is recorded in training_report.json"
            ),
        }

    def save(self, path: Path) -> str:
        path.parent.mkdir(parents=True, exist_ok=True)
        body = json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"
        path.write_text(body, encoding="utf-8")
        return _sha256_bytes(body.encode("utf-8"))

    @classmethod
    def load(cls, path: Path) -> RouterArtifact:
        from routing.models.calibration import calibrator_from_dict

        data = json.loads(path.read_text(encoding="utf-8"))
        if int(data.get("artifact_schema_version", 0)) != ARTIFACT_SCHEMA_VERSION:
            raise ValueError("unsupported routing artifact schema version")
        schema = int(data.get("feature_schema_version", 0))
        if schema not in FEATURE_SCHEMA_VERSIONS:
            raise ValueError(f"unsupported feature_schema_version: {schema}")
        models = {
            str(role): RoleModel.from_dict(model_data, calibrator_from_dict)
            for role, model_data in data["models"].items()
        }
        return cls(
            model_version=str(data["model_version"]),
            feature_schema_version=schema,
            seed=int(data.get("seed", 0)),
            training_data_sha256=str(data["training_data_sha256"]),
            view_sha256=str(data.get("view_sha256", "")),
            tau=float(data.get("tau", DEFAULT_TAU)),
            models=models,
            model_labels={k: str(v) for k, v in data.get("model_labels", {}).items()},
            model_providers={
                k: str(v) for k, v in data.get("model_providers", {}).items()
            },
            policy=dict(data.get("policy", {})),
            metadata=dict(data.get("metadata", {})),
        )


def compute_training_data_sha256(rows_vectors: list[list[float]], labels: list[int]) -> str:
    payload = json.dumps(
        {"features": rows_vectors, "labels": labels}, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return _sha256_bytes(payload)
