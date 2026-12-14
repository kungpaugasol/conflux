"""Shared embedding generator contract."""

from __future__ import annotations

import math
from abc import ABC, abstractmethod
from dataclasses import dataclass


class EmbeddingError(RuntimeError):
    """Base error for embedding failures."""


class EmbeddingDimensionError(EmbeddingError):
    """Raised when a generator produces vectors of an unexpected dimension."""


@dataclass(frozen=True)
class ModelInfo:
    name: str
    version: str


class EmbeddingGenerator(ABC):
    def __init__(self, *, dim: int, max_batch: int, model_info: ModelInfo) -> None:
        if dim <= 0:
            raise ValueError("dim must be positive")
        if max_batch <= 0:
            raise ValueError("max_batch must be positive")
        self.dim = dim
        self.max_batch = max_batch
        self.model_info = model_info

    def embed(self, texts: list[str], *, normalize: bool = True) -> list[list[float]]:
        if not isinstance(texts, (list, tuple)):
            raise TypeError("texts must be a sequence")
        vectors: list[list[float]] = []
        for start in range(0, len(texts), self.max_batch):
            chunk = list(texts[start : start + self.max_batch])
            batch_vectors = self._embed_batch(chunk)
            if len(batch_vectors) != len(chunk):
                raise EmbeddingError(
                    f"generator returned {len(batch_vectors)} vectors for {len(chunk)} texts"
                )
            for vector in batch_vectors:
                values = [float(v) for v in vector]
                self._check_dimension(values)
                if normalize:
                    values = l2_normalize(values)
                vectors.append(values)
        return vectors

    def assert_dimension(self, expected_dim: int) -> None:
        probe = self.embed([""], normalize=False)
        if not probe or len(probe[0]) != expected_dim:
            got = len(probe[0]) if probe else 0
            raise EmbeddingDimensionError(
                f"embedding dimension mismatch: expected {expected_dim}, got {got}; refusing to start"
            )
        if self.dim != expected_dim:
            raise EmbeddingDimensionError(
                f"embedding dimension mismatch: configured {expected_dim}, model {self.dim}; "
                "refusing to start"
            )

    def _check_dimension(self, vector: list[float]) -> None:
        if len(vector) != self.dim:
            raise EmbeddingDimensionError(
                f"embedding dimension mismatch: expected {self.dim}, got {len(vector)}"
            )

    @abstractmethod
    def _embed_batch(self, texts: list[str]) -> list[list[float]]:
        raise NotImplementedError


def l2_normalize(values: list[float]) -> list[float]:
    norm = math.sqrt(sum(v * v for v in values))
    if norm <= 0.0:
        return values
    return [v / norm for v in values]
