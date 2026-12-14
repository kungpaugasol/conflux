"""Deterministic fake embedding generator used by tests."""

from __future__ import annotations

import hashlib
import struct

from embeddings.generators.base import EmbeddingGenerator, ModelInfo


class FakeEmbeddingGenerator(EmbeddingGenerator):
    """Deterministic hash-based vectors with the requested dimension."""

    def __init__(self, *, dim: int = 384, max_batch: int = 32) -> None:
        super().__init__(
            dim=dim,
            max_batch=max_batch,
            model_info=ModelInfo(name="fake-hash", version="fake-v1"),
        )

    def _embed_batch(self, texts: list[str]) -> list[list[float]]:
        return [self._vector_for_text(text) for text in texts]

    def _vector_for_text(self, text: str) -> list[float]:
        values: list[float] = []
        block = 0
        encoded = text.encode("utf-8")
        while len(values) < self.dim:
            digest = hashlib.sha256(encoded + b"\x00" + block.to_bytes(4, "big")).digest()
            for (raw,) in struct.iter_unpack(">H", digest[:16]):
                values.append((raw / 32767.5) - 1.0)
                if len(values) == self.dim:
                    break
            block += 1
        return values
