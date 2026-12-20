"""Runtime configuration for the advisory workflow intelligence service."""

from __future__ import annotations

from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from analysis.config import RulesConfig


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="WORKFLOW_INTEL_",
        env_file=".env",
        extra="ignore",
        populate_by_name=True,
    )

    environment: str = "development"
    host: str = "0.0.0.0"
    http_port: int = 8081
    grpc_addr: str = Field(
        default="unix:///run/intel/intel.sock",
        validation_alias=AliasChoices(
            "WORKFLOW_INTEL_GRPC_ADDR",
            "WFI_GRPC_ADDR",
            "GRPC_ADDR",
            "grpc_addr",
        ),
    )
    grpc_shutdown_grace: float = Field(
        default=5.0,
        ge=0.0,
        validation_alias=AliasChoices(
            "WORKFLOW_INTEL_GRPC_SHUTDOWN_GRACE",
            "WFI_GRPC_SHUTDOWN_GRACE",
            "GRPC_SHUTDOWN_GRACE",
            "grpc_shutdown_grace",
        ),
    )
    log_level: str = Field(
        default="INFO",
        validation_alias=AliasChoices(
            "WORKFLOW_INTEL_LOG_LEVEL",
            "WFI_LOG_LEVEL",
            "LOG_LEVEL",
            "log_level",
        ),
    )
    pricing_path: str = Field(
        default="",
        validation_alias=AliasChoices(
            "WORKFLOW_INTEL_PRICING_PATH",
            "WFI_PRICING_PATH",
            "CONFIG_PRICING_PATH",
            "pricing_path",
        ),
    )
    redundant_context_token_threshold: int = Field(default=256, ge=1)
    handoff_min_added_tokens: int = Field(default=32, ge=0)
    critical_path_share_bps: int = Field(default=6000, ge=1, le=10000)
    long_pole_factor: int = Field(default=3, ge=1)
    long_pole_min_latency_ms: int = Field(default=1, ge=0)
    serialized_fanin_min: int = Field(default=2, ge=2)
    retry_storm_min_retries: int = Field(default=3, ge=1)
    high_queue_wait_ms: int = Field(default=1000, ge=1)
    queue_wait_share_bps: int = Field(default=5000, ge=1, le=10000)
    high_queue_wait_min_ms: int = Field(default=50, ge=0)
    interval_pct: int = Field(default=20, ge=0, le=100)
    max_label_chars: int = Field(default=64, ge=8)
    max_evidence_items: int = Field(default=64, ge=1)

    def to_rules_config(self) -> RulesConfig:
        return RulesConfig(
            redundant_context_token_threshold=int(self.redundant_context_token_threshold),
            handoff_min_added_tokens=int(self.handoff_min_added_tokens),
            critical_path_share_bps=int(self.critical_path_share_bps),
            long_pole_factor=int(self.long_pole_factor),
            long_pole_min_latency_ms=int(self.long_pole_min_latency_ms),
            serialized_fanin_min=int(self.serialized_fanin_min),
            retry_storm_min_retries=int(self.retry_storm_min_retries),
            high_queue_wait_ms=int(self.high_queue_wait_ms),
            queue_wait_share_bps=int(self.queue_wait_share_bps),
            high_queue_wait_min_ms=int(self.high_queue_wait_min_ms),
            interval_pct=int(self.interval_pct),
            max_label_chars=int(self.max_label_chars),
            max_evidence_items=int(self.max_evidence_items),
        ).validate()


settings = Settings()
