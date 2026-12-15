"""Serializable probability calibration primitives for routing inference."""

from __future__ import annotations

import math
from typing import Any


def _sigmoid(value: float) -> float:
    if value >= 0:
        z = math.exp(-value)
        return 1.0 / (1.0 + z)
    z = math.exp(value)
    return z / (1.0 + z)


class PlattCalibrator:
    """One-dimensional sigmoid (Platt) calibration serialized to plain JSON."""

    def __init__(
        self, *, coef: float, intercept: float, constant: float | None = None
    ) -> None:
        self.coef = float(coef)
        self.intercept = float(intercept)
        self.constant = constant

    @classmethod
    def fit(cls, scores: list[float], labels: list[int]) -> PlattCalibrator:
        if not labels:
            return cls(coef=0.0, intercept=0.0, constant=0.0)
        positives = sum(int(y) for y in labels)
        if positives == 0 or positives == len(labels):
            return cls(coef=0.0, intercept=0.0, constant=positives / len(labels))
        from sklearn.linear_model import LogisticRegression

        model = LogisticRegression(solver="lbfgs", random_state=0)
        model.fit([[float(score)] for score in scores], labels)
        return cls(
            coef=float(model.coef_[0][0]),
            intercept=float(model.intercept_[0]),
            constant=None,
        )

    def predict(self, scores: list[float]) -> list[float]:
        if self.constant is not None:
            return [float(self.constant) for _ in scores]
        return [
            min(1.0, max(0.0, _sigmoid(self.coef * float(score) + self.intercept)))
            for score in scores
        ]

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": "platt",
            "coef": self.coef,
            "intercept": self.intercept,
            "constant": self.constant,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PlattCalibrator:
        if data.get("kind") != "platt":
            raise ValueError("unsupported calibrator kind")
        return cls(
            coef=float(data["coef"]),
            intercept=float(data["intercept"]),
            constant=None
            if data.get("constant") is None
            else float(data["constant"]),
        )


class IsotonicCalibrator:
    """Piecewise-linear isotonic calibration serialized to plain JSON."""

    def __init__(self, *, x_thresholds: list[float], y_thresholds: list[float]) -> None:
        if not x_thresholds or len(x_thresholds) != len(y_thresholds):
            raise ValueError("isotonic thresholds must be non-empty and aligned")
        self.x_thresholds = [float(v) for v in x_thresholds]
        self.y_thresholds = [float(v) for v in y_thresholds]

    @classmethod
    def fit(cls, scores: list[float], labels: list[int]) -> IsotonicCalibrator:
        if not labels:
            return cls(x_thresholds=[0.0], y_thresholds=[0.0])
        positives = sum(int(y) for y in labels)
        if positives == 0 or positives == len(labels):
            return cls(
                x_thresholds=[0.0],
                y_thresholds=[positives / len(labels)],
            )
        from sklearn.isotonic import IsotonicRegression

        model = IsotonicRegression(y_min=0.0, y_max=1.0, out_of_bounds="clip")
        model.fit([float(score) for score in scores], labels)
        return cls(
            x_thresholds=[float(v) for v in model.X_thresholds_],
            y_thresholds=[float(v) for v in model.y_thresholds_],
        )

    def predict(self, scores: list[float]) -> list[float]:
        xs = self.x_thresholds
        ys = self.y_thresholds
        if len(xs) == 1:
            return [min(1.0, max(0.0, ys[0])) for _ in scores]
        out: list[float] = []
        for score in scores:
            value = float(score)
            if value <= xs[0]:
                out.append(min(1.0, max(0.0, ys[0])))
                continue
            if value >= xs[-1]:
                out.append(min(1.0, max(0.0, ys[-1])))
                continue
            for idx in range(len(xs) - 1):
                if xs[idx] <= value <= xs[idx + 1]:
                    span = xs[idx + 1] - xs[idx]
                    if span <= 0:
                        out.append(min(1.0, max(0.0, ys[idx + 1])))
                    else:
                        frac = (value - xs[idx]) / span
                        pred = ys[idx] + frac * (ys[idx + 1] - ys[idx])
                        out.append(min(1.0, max(0.0, pred)))
                    break
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": "isotonic",
            "x_thresholds": self.x_thresholds,
            "y_thresholds": self.y_thresholds,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> IsotonicCalibrator:
        if data.get("kind") != "isotonic":
            raise ValueError("unsupported calibrator kind")
        return cls(
            x_thresholds=[float(v) for v in data["x_thresholds"]],
            y_thresholds=[float(v) for v in data["y_thresholds"]],
        )


def calibrator_from_dict(data: dict[str, Any]) -> Any:
    kind = data.get("kind")
    if kind == "platt":
        return PlattCalibrator.from_dict(data)
    if kind == "isotonic":
        return IsotonicCalibrator.from_dict(data)
    raise ValueError(f"unsupported calibrator kind: {kind!r}")
