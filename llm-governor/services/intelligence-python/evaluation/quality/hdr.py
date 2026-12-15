from __future__ import annotations

import math
from typing import Any


class HdrHistogram:
    """Base-2 logarithmic high-dynamic-range histogram with 3 significant digits.

    Values are recorded in integer microseconds. Bucket 0 is exact for [0, 2048);
    each subsequent bucket covers one octave at twice the previous resolution.
    """

    LOWEST = 1
    SUB_BUCKET_COUNT = 2048
    BASE_MAGNITUDE = 11

    def __init__(self) -> None:
        self.counts: dict[tuple[int, int], int] = {}
        self.total = 0
        self.minimum: int | None = None
        self.maximum: int | None = None

    def _bucket(self, value_us: int) -> tuple[int, int, int]:
        value = max(0, round(float(value_us)))
        if value < self.SUB_BUCKET_COUNT:
            return 0, value, 1
        exponent = value.bit_length() - self.BASE_MAGNITUDE
        resolution = 1 << exponent
        base = self.SUB_BUCKET_COUNT << (exponent - 1)
        index = (value - base) // resolution
        if index >= self.SUB_BUCKET_COUNT:
            exponent += 1
            resolution = 1 << exponent
            base = self.SUB_BUCKET_COUNT << (exponent - 1)
            index = (value - base) // resolution
        return exponent, index, resolution

    def _representative(self, bucket: int, index: int) -> float:
        if bucket == 0:
            return float(index)
        resolution = 1 << bucket
        base = self.SUB_BUCKET_COUNT << (bucket - 1)
        return base + (index + 0.5) * resolution

    def record(self, value_us: float) -> None:
        value = max(0, round(float(value_us)))
        bucket, index, _ = self._bucket(value)
        key = (bucket, index)
        self.counts[key] = self.counts.get(key, 0) + 1
        self.total += 1
        self.minimum = value if self.minimum is None else min(self.minimum, value)
        self.maximum = value if self.maximum is None else max(self.maximum, value)

    def record_ms(self, value_ms: float) -> None:
        self.record(value_ms * 1000.0)

    def value_at_quantile(self, quantile: float) -> float:
        if self.total == 0:
            return 0.0
        q = min(1.0, max(0.0, quantile))
        rank = max(1, math.ceil(q * self.total))
        cumulative = 0
        for key in sorted(self.counts, key=lambda k: self._representative(*k)):
            cumulative += self.counts[key]
            if cumulative >= rank:
                return float(round(self._representative(*key), 3))
        return float(self.maximum or 0)

    def mean(self) -> float:
        if self.total == 0:
            return 0.0
        total = 0.0
        for key, count in self.counts.items():
            total += self._representative(*key) * count
        return total / self.total

    def percentiles_ms(self) -> dict[str, float]:
        return {
            "p50_ms": round(self.value_at_quantile(0.50) / 1000.0, 4),
            "p90_ms": round(self.value_at_quantile(0.90) / 1000.0, 4),
            "p99_ms": round(self.value_at_quantile(0.99) / 1000.0, 4),
            "p99.9_ms": round(self.value_at_quantile(0.999) / 1000.0, 4),
            "max_ms": round((self.maximum or 0) / 1000.0, 4),
            "mean_ms": round(self.mean() / 1000.0, 4),
        }

    def to_dict(self) -> dict[str, Any]:
        buckets = [
            {"bucket": bucket, "index": index, "count": count}
            for (bucket, index), count in sorted(self.counts.items())
        ]
        return {
            "kind": "hdr",
            "lowest_discernible_us": self.LOWEST,
            "significant_figures": 3,
            "sub_bucket_count": self.SUB_BUCKET_COUNT,
            "total_count": self.total,
            "min_us": self.minimum,
            "max_us": self.maximum,
            "percentiles_ms": self.percentiles_ms(),
            "buckets": buckets,
        }
