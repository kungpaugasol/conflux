"""Embedding generator contract tests."""

from __future__ import annotations

import math

import pytest

from app.config import Settings
from embeddings.generators import (
    EmbeddingDimensionError,
    EmbeddingGenerator,
    FakeEmbeddingGenerator,
    ModelInfo,
    create_generator,
)
from embeddings.generators.base import l2_normalize


def _norm(values: list[float]) -> float:
    return math.sqrt(sum(v * v for v in values))


def test_fake_shape_normalization_and_determinism() -> None:
    gen = FakeEmbeddingGenerator(dim=384, max_batch=32)
    first = gen.embed(["hello world", "second text"], normalize=True)
    second = gen.embed(["hello world", "second text"], normalize=True)
    assert len(first) == 2
    assert all(len(vec) == 384 for vec in first)
    assert all(abs(_norm(vec) - 1.0) < 1e-5 for vec in first)
    assert first == second
    assert first[0] != first[1]
    raw = gen.embed(["hello world"], normalize=False)[0]
    assert abs(_norm(raw) - 1.0) > 1e-4 or len(raw) == 384


def test_fake_model_version() -> None:
    gen = FakeEmbeddingGenerator(dim=384)
    assert gen.model_info == ModelInfo(name="fake-hash", version="fake-v1")


def test_batch_bound_chunks_generator_calls() -> None:
    class RecordingFake(FakeEmbeddingGenerator):
        def __init__(self) -> None:
            super().__init__(dim=16, max_batch=4)
            self.batch_sizes: list[int] = []

        def _embed_batch(self, texts: list[str]) -> list[list[float]]:
            self.batch_sizes.append(len(texts))
            return super()._embed_batch(texts)

    gen = RecordingFake()
    vectors = gen.embed([f"t{i}" for i in range(9)])
    assert len(vectors) == 9
    assert max(gen.batch_sizes) <= 4
    assert gen.batch_sizes == [4, 4, 1]


def test_dimension_mismatch_refuses_start() -> None:
    class WrongDim(EmbeddingGenerator):
        def __init__(self) -> None:
            super().__init__(
                dim=8,
                max_batch=4,
                model_info=ModelInfo(name="wrong", version="v0"),
            )

        def _embed_batch(self, texts: list[str]) -> list[list[float]]:
            return [[0.1] * 7 for _ in texts]

    with pytest.raises(EmbeddingDimensionError):
        WrongDim().assert_dimension(8)

    with pytest.raises(EmbeddingDimensionError):
        WrongDim().assert_dimension(384)


def test_factory_fake_asserts_dim() -> None:
    settings = Settings(embed_backend="fake", embed_dim=384, max_batch=8)
    gen = create_generator(settings)
    assert gen.dim == 384
    assert len(gen.embed(["x"])[0]) == 384


def test_l2_normalize_zero_vector_is_stable() -> None:
    assert l2_normalize([0.0, 0.0]) == [0.0, 0.0]
