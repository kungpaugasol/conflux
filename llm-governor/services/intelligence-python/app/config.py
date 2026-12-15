"""Runtime configuration for the intelligence service."""

from __future__ import annotations

from typing import Literal

from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_QUALITY_TIERS: dict[str, float] = {
    "cheap": 0.55,
    "fast": 0.72,
    "standard": 0.80,
    "big": 0.95,
}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="INTEL_", env_file=".env", extra="ignore", populate_by_name=True
    )

    environment: str = "development"
    host: str = "0.0.0.0"
    http_port: int = 8081
    grpc_port: int = 50051
    grpc_workers: int = 8
    gateway_url: str = "http://gateway-go:8080"

    grpc_addr: str = Field(
        default="unix:///run/intel/intel.sock",
        validation_alias=AliasChoices("INTEL_GRPC_ADDR", "GRPC_ADDR"),
    )
    embed_backend: Literal["fake", "real", "onnx"] = Field(
        default="fake",
        validation_alias=AliasChoices("INTEL_EMBED_BACKEND", "EMBED_BACKEND"),
    )
    embed_model: str = Field(
        default="sentence-transformers/all-MiniLM-L6-v2",
        validation_alias=AliasChoices("INTEL_EMBED_MODEL", "EMBED_MODEL"),
    )
    embed_dim: int = Field(
        default=384,
        ge=1,
        validation_alias=AliasChoices("INTEL_EMBED_DIM", "EMBED_DIM"),
    )
    max_batch: int = Field(
        default=32,
        ge=1,
        validation_alias=AliasChoices("INTEL_MAX_BATCH", "MAX_BATCH"),
    )
    grpc_shutdown_grace: float = Field(
        default=5.0,
        ge=0.0,
        validation_alias=AliasChoices("INTEL_GRPC_SHUTDOWN_GRACE", "GRPC_SHUTDOWN_GRACE"),
    )
    log_level: str = Field(
        default="INFO",
        validation_alias=AliasChoices("INTEL_LOG_LEVEL", "LOG_LEVEL"),
    )
    onnx_model_path: str = Field(
        default="",
        validation_alias=AliasChoices("INTEL_ONNX_MODEL_PATH", "ONNX_MODEL_PATH"),
    )
    quality_tiers: dict[str, float] = Field(
        default_factory=lambda: dict(DEFAULT_QUALITY_TIERS),
        validation_alias=AliasChoices("INTEL_QUALITY_TIERS", "QUALITY_TIERS"),
    )
    routing_artifact_path: str = Field(
        default="",
        validation_alias=AliasChoices("INTEL_ROUTING_ARTIFACT", "ROUTING_ARTIFACT"),
    )

    def quality_tier(self, provider: str, model: str) -> float:
        """Static per-model quality tier lookup (proxy only, not ground truth)."""
        tier = self.quality_tiers.get(f"{provider}/{model}")
        if tier is None:
            tier = self.quality_tiers.get(model, 0.5)
        return max(0.0, min(1.0, float(tier)))


settings = Settings()
