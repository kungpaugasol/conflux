"""Embedding generator factory."""

from __future__ import annotations

from typing import TYPE_CHECKING

from embeddings.generators.base import (
    EmbeddingDimensionError,
    EmbeddingError,
    EmbeddingGenerator,
    ModelInfo,
)
from embeddings.generators.fake import FakeEmbeddingGenerator
from embeddings.generators.onnx_backend import OnnxMiniLMGenerator
from embeddings.generators.real import SentenceTransformerGenerator

if TYPE_CHECKING:
    from app.config import Settings


def create_generator(settings: Settings) -> EmbeddingGenerator:
    backend = settings.embed_backend.lower()
    if backend == "fake":
        generator: EmbeddingGenerator = FakeEmbeddingGenerator(
            dim=settings.embed_dim, max_batch=settings.max_batch
        )
    elif backend == "real":
        generator = SentenceTransformerGenerator(
            model_name=settings.embed_model,
            dim=settings.embed_dim,
            max_batch=settings.max_batch,
        )
    elif backend == "onnx":
        generator = OnnxMiniLMGenerator(
            model_name=settings.embed_model,
            model_path=settings.onnx_model_path,
            dim=settings.embed_dim,
            max_batch=settings.max_batch,
        )
    else:
        raise ValueError(f"unsupported EMBED_BACKEND: {settings.embed_backend}")
    generator.assert_dimension(settings.embed_dim)
    return generator


__all__ = [
    "EmbeddingDimensionError",
    "EmbeddingError",
    "EmbeddingGenerator",
    "FakeEmbeddingGenerator",
    "ModelInfo",
    "OnnxMiniLMGenerator",
    "SentenceTransformerGenerator",
    "create_generator",
]
