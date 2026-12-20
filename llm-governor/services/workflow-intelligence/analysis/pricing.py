"""Integer micro-USD pricing arithmetic. No floating point money math."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

MICROS_PER_MILLION = 1_000_000

DEFAULT_PRICING_DICT: dict[str, Any] = {
    "version": "pricing-v1",
    "models": {
        "fast": {
            "provider": "p1",
            "input_microdollars_per_million_tokens": 1_000_000,
            "output_microdollars_per_million_tokens": 2_000_000,
        },
        "cheap": {
            "provider": "p2",
            "input_microdollars_per_million_tokens": 100_000,
            "output_microdollars_per_million_tokens": 200_000,
        },
        "big": {
            "provider": "p1",
            "input_microdollars_per_million_tokens": 2_000_000,
            "output_microdollars_per_million_tokens": 4_000_000,
        },
    },
}


def ceil_div(numerator: int, denominator: int) -> int:
    if numerator <= 0:
        return 0
    return (numerator + denominator - 1) // denominator


@dataclass(frozen=True)
class ModelPrice:
    provider: str
    input_micros_per_million: int
    output_micros_per_million: int


class PricingTable:
    def __init__(self, version: str, models: Mapping[str, ModelPrice]) -> None:
        self.version = version
        self._models = dict(models)

    def has_model(self, model: str) -> bool:
        return model in self._models

    def price(self, model: str) -> ModelPrice | None:
        return self._models.get(model)

    def cost_tokens(self, model: str, input_tokens: int, output_tokens: int) -> int | None:
        price = self._models.get(model)
        if price is None:
            return None
        input_tokens = max(0, int(input_tokens))
        output_tokens = max(0, int(output_tokens))
        input_cost = ceil_div(input_tokens * price.input_micros_per_million, MICROS_PER_MILLION)
        output_cost = ceil_div(output_tokens * price.output_micros_per_million, MICROS_PER_MILLION)
        return input_cost + output_cost

    def message_cost(self, model: str, tokens: int) -> int | None:
        return self.cost_tokens(model, tokens, 0)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> PricingTable:
        version = str(payload.get("version", "")).strip()
        models_raw = payload.get("models")
        if not version or not isinstance(models_raw, Mapping) or not models_raw:
            raise ValueError("invalid pricing table")
        models: dict[str, ModelPrice] = {}
        for model, raw in models_raw.items():
            if not isinstance(raw, Mapping):
                raise TypeError(f"invalid price entry for {model!r}")
            provider = str(raw.get("provider", "")).strip()
            input_rate = raw.get("input_microdollars_per_million_tokens")
            output_rate = raw.get("output_microdollars_per_million_tokens")
            if (
                not provider
                or not isinstance(input_rate, int)
                or isinstance(input_rate, bool)
                or not isinstance(output_rate, int)
                or isinstance(output_rate, bool)
                or input_rate < 0
                or output_rate < 0
            ):
                raise ValueError(f"invalid price entry for {model!r}")
            models[str(model)] = ModelPrice(
                provider=provider,
                input_micros_per_million=input_rate,
                output_micros_per_million=output_rate,
            )
        return cls(version, models)

    @classmethod
    def default(cls) -> PricingTable:
        return cls.from_dict(DEFAULT_PRICING_DICT)


def load_pricing_table(path: str = "") -> PricingTable:
    if not path:
        return PricingTable.default()
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, Mapping):
        raise TypeError("pricing table must be a JSON object")
    return PricingTable.from_dict(raw)


def estimate_execution_cost(execution: Any, pricing: PricingTable | None) -> int:
    """Estimate cost from recorded tokens and the pricing table (integer math)."""
    table = pricing or DEFAULT_PRICING
    model = str(getattr(execution, "model", "") or "")
    input_tokens = max(0, int(getattr(execution, "input_tokens", 0)))
    output_tokens = max(0, int(getattr(execution, "output_tokens", 0)))
    computed = table.cost_tokens(model, input_tokens, output_tokens)
    if computed is not None:
        return computed
    if input_tokens == 0 and output_tokens == 0:
        return max(0, int(getattr(execution, "cost_micro_usd", 0)))
    return max(0, int(getattr(execution, "cost_micro_usd", 0)))


def estimate_input_tokens_cost(
    execution: Any, tokens: int, pricing: PricingTable | None
) -> int:
    """Estimate the cost of prompt/context tokens for an execution."""
    table = pricing or DEFAULT_PRICING
    tokens = max(0, int(tokens))
    if tokens == 0:
        return 0
    model = str(getattr(execution, "model", "") or "")
    computed = table.message_cost(model, tokens)
    if computed is not None:
        return computed
    input_tokens = max(0, int(getattr(execution, "input_tokens", 0)))
    recorded_cost = max(0, int(getattr(execution, "cost_micro_usd", 0)))
    if input_tokens > 0 and recorded_cost > 0:
        return (recorded_cost * tokens + input_tokens - 1) // input_tokens
    return 0


DEFAULT_PRICING = PricingTable.default()
