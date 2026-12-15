"""Heuristic routing baseline (explicitly not ML)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.config import DEFAULT_QUALITY_TIERS
from routing.features import InvalidFeatures, RoutingFeatures
from routing.inference.artifact import ArtifactLoader

SUPPORTED_FEATURE_SCHEMA_VERSIONS = frozenset({1})
HEURISTIC_MODEL_VERSION = ("heuristic", "heuristic-v0")
CONFIDENCE_CAP = 0.85
QUALITY_PROXY_DISCLAIMER = (
    "static per-model quality tier table is a proxy for evaluation, not ground truth"
)


class InvalidRouteRequest(ValueError):
    """Raised when a RouteRequest is structurally malformed."""


class UnsupportedFeatureSchemaVersion(InvalidRouteRequest):
    """Raised when feature_schema_version is absent or unsupported."""


@dataclass(frozen=True)
class ModelVersion:
    name: str
    version: str


@dataclass(frozen=True)
class RouteRecommendation:
    candidate_index: int
    score: float
    confidence: float
    est_cost_micro_usd: int
    est_quality: float


@dataclass(frozen=True)
class RouteDecision:
    recommendations: list[RouteRecommendation]
    model_version: ModelVersion
    feature_schema_version: int
    policy_version: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)


def _get(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


class Predictor:
    """Deterministic heuristic baseline; this is NOT an ML model."""

    def __init__(
        self,
        *,
        quality_tiers: Mapping[str, float] | None = None,
        artifact_loader: ArtifactLoader | None = None,
        artifact_path: str | None = None,
        artifact: Any | None = None,
        tau: float | None = None,
    ) -> None:
        self.quality_tiers = dict(quality_tiers or DEFAULT_QUALITY_TIERS)
        self.artifact_loader = artifact_loader
        self.artifact_path = artifact_path
        self.tau = tau
        loaded = artifact
        if loaded is None and artifact_loader is not None and artifact_path:
            loaded = artifact_loader.load(artifact_path)
        self._artifact = loaded
        if loaded is not None:
            self.model_version = ModelVersion("ml", str(loaded.model_version))
        else:
            self.model_version = ModelVersion(*HEURISTIC_MODEL_VERSION)

    def recommend(
        self,
        features: Any,
        candidates: Sequence[Any],
        *,
        policy_version: str = "",
    ) -> RouteDecision:
        if features is None:
            raise InvalidRouteRequest("features must be set")
        schema_version = _get(features, "feature_schema_version", 0)
        try:
            schema_version_int = int(schema_version or 0)
        except (TypeError, ValueError) as exc:
            raise UnsupportedFeatureSchemaVersion("feature_schema_version is invalid") from exc
        if schema_version_int not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
            raise UnsupportedFeatureSchemaVersion(
                f"unsupported feature_schema_version: {schema_version_int}"
            )
        if candidates is None or len(candidates) == 0:
            raise InvalidRouteRequest("candidates must not be empty")

        if self._artifact is not None:
            return self._recommend_ml(
                features,
                candidates,
                schema_version_int=schema_version_int,
                policy_version=policy_version,
            )

        prompt_lower = int(_get(features, "prompt_tokens_lower_bound", 0) or 0)
        prompt_upper = int(_get(features, "prompt_tokens_upper_bound", 0) or 0)
        completion_lower = int(_get(features, "completion_tokens_lower_bound", 0) or 0)
        completion_upper = int(_get(features, "completion_tokens_upper_bound", 0) or 0)
        message_count = int(_get(features, "message_count", 0) or 0)
        has_code = bool(_get(features, "has_code", False))
        has_tools = bool(_get(features, "has_tools", False))
        length_bucket = _get(features, "length_bucket", 0)
        required_context = max(
            prompt_lower + completion_lower,
            0,
        )

        quality_weight, cost_weight = self._weights(
            has_code=has_code,
            has_tools=has_tools,
            length_bucket=length_bucket,
            prompt_upper=prompt_upper,
            completion_upper=completion_upper,
            message_count=message_count,
        )

        parsed: list[tuple[int, str, str, int, int, float]] = []
        for index, candidate in enumerate(candidates):
            if candidate is None:
                raise InvalidRouteRequest("candidate must not be null")
            provider = str(_get(candidate, "provider", "") or "").strip()
            model = str(_get(candidate, "model", "") or "").strip()
            if not provider or not model:
                raise InvalidRouteRequest("candidate provider and model are required")
            est_cost = int(_get(candidate, "est_cost_micro_usd", 0) or 0)
            if est_cost < 0:
                raise InvalidRouteRequest("candidate est_cost_micro_usd must be non-negative")
            context_limit = int(_get(candidate, "context_limit", 0) or 0)
            quality = self._quality(provider, model)
            parsed.append((index, provider, model, est_cost, context_limit, quality))

        max_cost = max((item[3] for item in parsed), default=0)
        scored: list[RouteRecommendation] = []
        for index, _provider, _model, est_cost, context_limit, quality in parsed:
            if max_cost > 0:
                cost_component = 1.0 - (est_cost / max_cost)
            else:
                cost_component = 1.0
            score = quality_weight * quality + cost_weight * cost_component
            if context_limit > 0 and required_context > context_limit:
                score *= 0.25
            confidence = min(CONFIDENCE_CAP, max(0.05, 0.35 + 0.5 * score))
            scored.append(
                RouteRecommendation(
                    candidate_index=index,
                    score=round(score, 6),
                    confidence=round(confidence, 6),
                    est_cost_micro_usd=est_cost,
                    est_quality=round(quality, 6),
                )
            )

        scored.sort(key=lambda rec: (-rec.score, rec.candidate_index))
        if len(scored) > 1:
            margin = scored[0].score - scored[1].score
            top = scored[0]
            scored[0] = RouteRecommendation(
                candidate_index=top.candidate_index,
                score=top.score,
                confidence=round(min(CONFIDENCE_CAP, top.confidence + 0.15 * max(0.0, margin)), 6),
                est_cost_micro_usd=top.est_cost_micro_usd,
                est_quality=top.est_quality,
            )

        return RouteDecision(
            recommendations=scored,
            model_version=self.model_version,
            feature_schema_version=schema_version_int,
            policy_version=policy_version,
        )

    def _recommend_ml(
        self,
        features: Any,
        candidates: Sequence[Any],
        *,
        schema_version_int: int,
        policy_version: str,
    ) -> RouteDecision:
        try:
            typed = RoutingFeatures.from_any(features)
        except InvalidFeatures as exc:
            raise UnsupportedFeatureSchemaVersion(str(exc)) from exc
        artifact = self._artifact
        parsed: list[tuple[int, str, str, int, int, str | None]] = []
        for index, candidate in enumerate(candidates):
            if candidate is None:
                raise InvalidRouteRequest("candidate must not be null")
            provider = str(_get(candidate, "provider", "") or "").strip()
            model = str(_get(candidate, "model", "") or "").strip()
            if not provider or not model:
                raise InvalidRouteRequest("candidate provider and model are required")
            est_cost = int(_get(candidate, "est_cost_micro_usd", 0) or 0)
            if est_cost < 0:
                raise InvalidRouteRequest("candidate est_cost_micro_usd must be non-negative")
            context_limit = int(_get(candidate, "context_limit", 0) or 0)
            role = artifact.role_for_candidate(provider, model)
            parsed.append((index, provider, model, est_cost, context_limit, role))

        probabilities = artifact.probabilities(typed)
        role_candidate: dict[str, tuple[int, int]] = {}
        for index, _provider, _model, est_cost, _limit, role in parsed:
            if role is None or role not in probabilities:
                continue
            existing = role_candidate.get(role)
            if existing is None or est_cost < existing[1]:
                role_candidate[role] = (index, est_cost)
        if not role_candidate:
            # No candidate matches the artifact's model registry; preserve the
            # deterministic heuristic behavior instead of failing routing.
            self._artifact = None
            self.model_version = ModelVersion(*HEURISTIC_MODEL_VERSION)
            try:
                return self.recommend(
                    features, candidates, policy_version=policy_version
                )
            finally:
                self._artifact = artifact
                self.model_version = ModelVersion("ml", str(artifact.model_version))
        role_probs = {role: probabilities[role] for role in role_candidate}
        role_costs = {role: role_candidate[role][1] for role in role_candidate}
        selected = artifact.select_role(role_probs, role_costs, tau=self.tau)
        chosen_role = selected["role"]
        chosen_index = role_candidate[chosen_role][0]
        chosen_prob = round(float(selected["probability"]), 6)
        scored: list[RouteRecommendation] = []
        for index, _provider, _model, est_cost, _limit, role in parsed:
            prob = (
                round(float(probabilities[role]), 6)
                if role is not None and role in probabilities
                else 0.0
            )
            scored.append(
                RouteRecommendation(
                    candidate_index=index,
                    score=prob,
                    confidence=prob,
                    est_cost_micro_usd=est_cost,
                    est_quality=prob,
                )
            )
        ordered = sorted(
            scored,
            key=lambda rec: (
                0 if rec.candidate_index == chosen_index else 1,
                -rec.score,
                rec.est_cost_micro_usd,
                rec.candidate_index,
            ),
        )
        top = ordered[0]
        ordered[0] = RouteRecommendation(
            candidate_index=chosen_index,
            score=round(float(selected["probability"]), 6),
            confidence=chosen_prob,
            est_cost_micro_usd=top.est_cost_micro_usd,
            est_quality=round(float(selected["probability"]), 6),
        )
        return RouteDecision(
            recommendations=ordered,
            model_version=self.model_version,
            feature_schema_version=schema_version_int,
            policy_version=policy_version,
            metadata={
                "tau": selected["tau"],
                "eligible_roles": selected["eligible_roles"],
                "selection_reason": selected["reason"],
                "calibrated_probabilities": {
                    role: round(prob, 6) for role, prob in probabilities.items()
                },
                "artifact_training_data_sha256": artifact.training_data_sha256,
            },
        )

    def _quality(self, provider: str, model: str) -> float:
        tier = self.quality_tiers.get(f"{provider}/{model}")
        if tier is None:
            tier = self.quality_tiers.get(model, 0.5)
        return max(0.0, min(1.0, float(tier)))

    @staticmethod
    def _weights(
        *,
        has_code: bool,
        has_tools: bool,
        length_bucket: Any,
        prompt_upper: int,
        completion_upper: int,
        message_count: int,
    ) -> tuple[float, float]:
        complexity = 0.0
        if has_code:
            complexity += 1.0
        if has_tools:
            complexity += 0.5
        if isinstance(length_bucket, str):
            bucket = length_bucket.upper()
            if "EXTENDED" in bucket or "LONG" in bucket:
                complexity += 1.0
        elif isinstance(length_bucket, int) and length_bucket >= 3:
            complexity += 1.0
        if prompt_upper + completion_upper >= 2048:
            complexity += 0.5
        if message_count >= 6:
            complexity += 0.25
        if complexity >= 1.5:
            quality_weight = 0.78
        elif complexity >= 0.75:
            quality_weight = 0.55
        else:
            quality_weight = 0.35
        return quality_weight, 1.0 - quality_weight


HeuristicPredictor = Predictor
