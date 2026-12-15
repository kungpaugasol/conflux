"""Calibration metrics and reliability curves fitted on the validation split."""

from __future__ import annotations

import math
from typing import Any

from routing.models.calibration import PlattCalibrator

__all__ = [
    "PlattCalibrator",
    "brier_score",
    "log_loss",
    "reliability_curve",
]


def brier_score(y_true: list[float], y_prob: list[float]) -> float:
    if not y_true:
        return 0.0
    return sum((p - y) ** 2 for y, p in zip(y_true, y_prob)) / len(y_true)


def log_loss(y_true: list[float], y_prob: list[float]) -> float:
    if not y_true:
        return 0.0
    eps = 1e-12
    total = 0.0
    for y, p in zip(y_true, y_prob):
        clipped = min(1.0 - eps, max(eps, p))
        total -= y * math.log(clipped) + (1.0 - y) * math.log(1.0 - clipped)
    return total / len(y_true)


def reliability_curve(
    y_true: list[float], y_prob: list[float], bins: int = 10
) -> dict[str, Any]:
    counts = [0] * bins
    prob_sums = [0.0] * bins
    true_sums = [0.0] * bins
    for y, p in zip(y_true, y_prob):
        idx = min(bins - 1, max(0, int(p * bins)))
        counts[idx] += 1
        prob_sums[idx] += p
        true_sums[idx] += y
    entries = []
    ece = 0.0
    total = len(y_true)
    for idx in range(bins):
        if counts[idx] == 0:
            entries.append(
                {
                    "bin": idx,
                    "lower": idx / bins,
                    "upper": (idx + 1) / bins,
                    "count": 0,
                    "mean_confidence": None,
                    "empirical_accuracy": None,
                }
            )
            continue
        mean_conf = prob_sums[idx] / counts[idx]
        empirical = true_sums[idx] / counts[idx]
        if total:
            ece += (counts[idx] / total) * abs(mean_conf - empirical)
        entries.append(
            {
                "bin": idx,
                "lower": idx / bins,
                "upper": (idx + 1) / bins,
                "count": counts[idx],
                "mean_confidence": round(mean_conf, 6),
                "empirical_accuracy": round(empirical, 6),
            }
        )
    return {"bins": entries, "ece": round(ece, 6), "samples": total}
