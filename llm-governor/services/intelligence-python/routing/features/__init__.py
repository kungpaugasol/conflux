"""Typed routing features with a pinned schema version.

The model input is derived exclusively from the typed feature fields defined by
the routing contract (feature_schema_version=1). Raw prompt text, task ids, and
labels are never part of the feature vector.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

FEATURE_SCHEMA_VERSION = 1
FEATURE_SCHEMA_VERSIONS = frozenset({FEATURE_SCHEMA_VERSION})
LENGTH_BUCKETS = ("SHORT", "MEDIUM", "LONG", "EXTENDED")
LANGUAGE_HINTS = ("CODE", "EN", "OTHER")

FEATURE_NAMES = (
    "prompt_tokens_lower_bound",
    "prompt_tokens_upper_bound",
    "completion_tokens_lower_bound",
    "completion_tokens_upper_bound",
    "message_count",
    "has_code",
    "has_tools",
    "length_bucket_short",
    "length_bucket_medium",
    "length_bucket_long",
    "length_bucket_extended",
    "language_hint_code",
    "language_hint_en",
    "language_hint_other",
    "tenant_tag_count",
)


class InvalidFeatures(ValueError):
    """Raised when typed features are missing or violate the pinned schema."""


def _as_non_negative_int(value: Any, name: str) -> int:
    try:
        parsed = int(value or 0)
    except (TypeError, ValueError) as exc:
        raise InvalidFeatures(f"{name} must be an integer") from exc
    if parsed < 0:
        raise InvalidFeatures(f"{name} must be non-negative")
    return parsed


def _normalize_length_bucket(value: Any) -> str:
    text = str(value or "").upper().strip()
    for prefix in ("LENGTH_BUCKET_", "LENGTH_"):
        text = text.removeprefix(prefix)
    if text not in LENGTH_BUCKETS:
        return "SHORT"
    return text


def _normalize_language_hint(value: Any) -> str:
    text = str(value or "").upper().strip()
    for prefix in ("LANGUAGE_HINT_", "LANGUAGE_"):
        text = text.removeprefix(prefix)
    if "CODE" in text or text in {"PYTHON", "GO", "JAVASCRIPT", "SQL"}:
        return "CODE"
    if text in {"EN", "ENGLISH"}:
        return "EN"
    return "OTHER"


@dataclass(frozen=True)
class RoutingFeatures:
    feature_schema_version: int = FEATURE_SCHEMA_VERSION
    prompt_tokens_lower_bound: int = 0
    prompt_tokens_upper_bound: int = 0
    completion_tokens_lower_bound: int = 0
    completion_tokens_upper_bound: int = 0
    message_count: int = 0
    has_code: bool = False
    has_tools: bool = False
    language_hint: str = "LANGUAGE_HINT_EN"
    length_bucket: str = "LENGTH_BUCKET_SHORT"
    tenant_tags: tuple[str, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if int(self.feature_schema_version) not in FEATURE_SCHEMA_VERSIONS:
            raise InvalidFeatures(
                f"unsupported feature_schema_version: {self.feature_schema_version}"
            )
        object.__setattr__(
            self, "feature_schema_version", int(self.feature_schema_version)
        )
        object.__setattr__(
            self,
            "prompt_tokens_lower_bound",
            _as_non_negative_int(self.prompt_tokens_lower_bound, "prompt_tokens_lower_bound"),
        )
        object.__setattr__(
            self,
            "prompt_tokens_upper_bound",
            _as_non_negative_int(self.prompt_tokens_upper_bound, "prompt_tokens_upper_bound"),
        )
        object.__setattr__(
            self,
            "completion_tokens_lower_bound",
            _as_non_negative_int(
                self.completion_tokens_lower_bound, "completion_tokens_lower_bound"
            ),
        )
        object.__setattr__(
            self,
            "completion_tokens_upper_bound",
            _as_non_negative_int(
                self.completion_tokens_upper_bound, "completion_tokens_upper_bound"
            ),
        )
        object.__setattr__(
            self, "message_count", _as_non_negative_int(self.message_count, "message_count")
        )
        object.__setattr__(self, "has_code", bool(self.has_code))
        object.__setattr__(self, "has_tools", bool(self.has_tools))
        object.__setattr__(
            self, "length_bucket", _normalize_length_bucket(self.length_bucket)
        )
        object.__setattr__(
            self, "language_hint", _normalize_language_hint(self.language_hint)
        )
        tags = self.tenant_tags
        if isinstance(tags, str):
            tags = (tags,)
        object.__setattr__(self, "tenant_tags", tuple(str(tag) for tag in tags or ()))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> RoutingFeatures:
        if not isinstance(raw, Mapping):
            raise InvalidFeatures("features must be a mapping")
        version = raw.get("feature_schema_version", 0)
        try:
            version_int = int(version or 0)
        except (TypeError, ValueError) as exc:
            raise InvalidFeatures("feature_schema_version is invalid") from exc
        if version_int not in FEATURE_SCHEMA_VERSIONS:
            raise InvalidFeatures(f"unsupported feature_schema_version: {version_int}")
        return cls(
            feature_schema_version=version_int,
            prompt_tokens_lower_bound=raw.get("prompt_tokens_lower_bound", 0),
            prompt_tokens_upper_bound=raw.get("prompt_tokens_upper_bound", 0),
            completion_tokens_lower_bound=raw.get("completion_tokens_lower_bound", 0),
            completion_tokens_upper_bound=raw.get("completion_tokens_upper_bound", 0),
            message_count=raw.get("message_count", 0),
            has_code=raw.get("has_code", False),
            has_tools=raw.get("has_tools", False),
            language_hint=raw.get("language_hint", "LANGUAGE_HINT_UNSPECIFIED"),
            length_bucket=raw.get("length_bucket", "LENGTH_BUCKET_SHORT"),
            tenant_tags=tuple(raw.get("tenant_tags", ()) or ()),
        )

    @classmethod
    def from_any(cls, value: Any) -> RoutingFeatures:
        if isinstance(value, cls):
            return value
        if isinstance(value, Mapping):
            return cls.from_mapping(value)
        return cls.from_mapping(
            {
                "feature_schema_version": getattr(value, "feature_schema_version", 0),
                "prompt_tokens_lower_bound": getattr(
                    value, "prompt_tokens_lower_bound", 0
                ),
                "prompt_tokens_upper_bound": getattr(
                    value, "prompt_tokens_upper_bound", 0
                ),
                "completion_tokens_lower_bound": getattr(
                    value, "completion_tokens_lower_bound", 0
                ),
                "completion_tokens_upper_bound": getattr(
                    value, "completion_tokens_upper_bound", 0
                ),
                "message_count": getattr(value, "message_count", 0),
                "has_code": getattr(value, "has_code", False),
                "has_tools": getattr(value, "has_tools", False),
                "language_hint": getattr(value, "language_hint", ""),
                "length_bucket": getattr(value, "length_bucket", ""),
                "tenant_tags": getattr(value, "tenant_tags", ()) or (),
            }
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_schema_version": self.feature_schema_version,
            "prompt_tokens_lower_bound": self.prompt_tokens_lower_bound,
            "prompt_tokens_upper_bound": self.prompt_tokens_upper_bound,
            "completion_tokens_lower_bound": self.completion_tokens_lower_bound,
            "completion_tokens_upper_bound": self.completion_tokens_upper_bound,
            "message_count": self.message_count,
            "has_code": self.has_code,
            "has_tools": self.has_tools,
            "language_hint": self.language_hint,
            "length_bucket": f"LENGTH_BUCKET_{self.length_bucket}",
            "tenant_tags": list(self.tenant_tags),
        }

    def vector(self) -> list[float]:
        bucket = self.length_bucket
        language = self.language_hint
        return [
            float(self.prompt_tokens_lower_bound),
            float(self.prompt_tokens_upper_bound),
            float(self.completion_tokens_lower_bound),
            float(self.completion_tokens_upper_bound),
            float(self.message_count),
            1.0 if self.has_code else 0.0,
            1.0 if self.has_tools else 0.0,
            1.0 if bucket == "SHORT" else 0.0,
            1.0 if bucket == "MEDIUM" else 0.0,
            1.0 if bucket == "LONG" else 0.0,
            1.0 if bucket == "EXTENDED" else 0.0,
            1.0 if language == "CODE" else 0.0,
            1.0 if language == "EN" else 0.0,
            1.0 if language == "OTHER" else 0.0,
            float(len(self.tenant_tags)),
        ]


def _bucket_for_tokens(total: int) -> str:
    if total >= 32768:
        return "LENGTH_BUCKET_EXTENDED"
    if total >= 8192:
        return "LENGTH_BUCKET_LONG"
    if total >= 1024:
        return "LENGTH_BUCKET_MEDIUM"
    return "LENGTH_BUCKET_SHORT"


def estimate_prompt_tokens(prompt: str) -> int:
    """Deterministic routing-time prompt token estimate (feature extractor v1)."""
    text = prompt or ""
    if not text.strip():
        return 0
    return max(1, math.ceil(len(text) / 4.0))


def extract_features(
    prompt: str,
    *,
    completion_tokens: int,
    message_count: int = 1,
    language_hint: str = "LANGUAGE_HINT_UNSPECIFIED",
    tenant_tags: tuple[str, ...] = (),
) -> RoutingFeatures:
    """Extract typed features deterministically from request-visible inputs.

    Only fields that the gateway already populates from request metadata are
    used; unavailable boolean flags stay false to avoid train/serve skew.
    """
    prompt_tokens = estimate_prompt_tokens(prompt)
    completion = max(0, int(completion_tokens))
    return RoutingFeatures(
        feature_schema_version=FEATURE_SCHEMA_VERSION,
        prompt_tokens_lower_bound=prompt_tokens,
        prompt_tokens_upper_bound=prompt_tokens,
        completion_tokens_lower_bound=completion,
        completion_tokens_upper_bound=completion,
        message_count=max(0, int(message_count)),
        has_code=False,
        has_tools=False,
        language_hint=language_hint,
        length_bucket=_bucket_for_tokens(prompt_tokens + completion),
        tenant_tags=tenant_tags,
    )
