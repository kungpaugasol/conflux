"""Rule thresholds and deterministic configuration."""

from __future__ import annotations

from dataclasses import dataclass, fields
from typing import Any


@dataclass(frozen=True)
class RulesConfig:
    redundant_context_token_threshold: int = 256
    handoff_min_added_tokens: int = 32
    critical_path_share_bps: int = 6000
    long_pole_factor: int = 3
    long_pole_min_latency_ms: int = 1
    serialized_fanin_min: int = 2
    retry_storm_min_retries: int = 3
    high_queue_wait_ms: int = 1000
    queue_wait_share_bps: int = 5000
    high_queue_wait_min_ms: int = 50
    interval_pct: int = 20
    max_label_chars: int = 64
    max_evidence_items: int = 64

    def validate(self) -> RulesConfig:
        if self.redundant_context_token_threshold < 1:
            raise ValueError("redundant_context_token_threshold must be >= 1")
        if self.handoff_min_added_tokens < 0:
            raise ValueError("handoff_min_added_tokens must be >= 0")
        if not 0 < self.critical_path_share_bps <= 10000:
            raise ValueError("critical_path_share_bps must be in (0, 10000]")
        if self.long_pole_factor < 1:
            raise ValueError("long_pole_factor must be >= 1")
        if self.serialized_fanin_min < 2:
            raise ValueError("serialized_fanin_min must be >= 2")
        if self.retry_storm_min_retries < 1:
            raise ValueError("retry_storm_min_retries must be >= 1")
        if self.high_queue_wait_ms < 1:
            raise ValueError("high_queue_wait_ms must be >= 1")
        if not 0 < self.queue_wait_share_bps <= 10000:
            raise ValueError("queue_wait_share_bps must be in (0, 10000]")
        if self.high_queue_wait_min_ms < 0:
            raise ValueError("high_queue_wait_min_ms must be >= 0")
        if not 0 <= self.interval_pct <= 100:
            raise ValueError("interval_pct must be in [0, 100]")
        if self.max_label_chars < 8:
            raise ValueError("max_label_chars must be >= 8")
        if self.max_evidence_items < 1:
            raise ValueError("max_evidence_items must be >= 1")
        return self


DEFAULT_RULES_CONFIG = RulesConfig()


def coerce_config(config: Any | None) -> RulesConfig:
    if config is None:
        return DEFAULT_RULES_CONFIG
    if isinstance(config, RulesConfig):
        return config
    if hasattr(config, "to_rules_config"):
        converted = config.to_rules_config()
        if isinstance(converted, RulesConfig):
            return converted
    values: dict[str, int] = {}
    if isinstance(config, dict):
        for item in fields(RulesConfig):
            if item.name in config and config[item.name] is not None:
                values[item.name] = int(config[item.name])
    else:
        for item in fields(RulesConfig):
            if hasattr(config, item.name):
                value = getattr(config, item.name)
                if value is not None:
                    values[item.name] = int(value)
    return RulesConfig(**values).validate()
