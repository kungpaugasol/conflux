"""Sentence-transformers embedding generator (CPU)."""

from __future__ import annotations

from embeddings.generators.base import EmbeddingGenerator, ModelInfo


class SentenceTransformerGenerator(EmbeddingGenerator):
    """Loads all-MiniLM-L6-v2 once on CPU and returns L2-normalized vectors."""

    def __init__(
        self,
        *,
        model_name: str = "sentence-transformers/all-MiniLM-L6-v2",
        dim: int = 384,
        max_batch: int = 32,
    ) -> None:
        try:
            from sentence_transformers import SentenceTransformer
        except ImportError as exc:
            raise RuntimeError(
                "real embedding backend requires sentence-transformers and CPU torch"
            ) from exc
        super().__init__(
            dim=dim,
            max_batch=max_batch,
            model_info=ModelInfo(name="all-MiniLM-L6-v2", version="all-MiniLM-L6-v2"),
        )
        self.model_name = model_name
        self._model = SentenceTransformer(model_name, device="cpu")

    def _embed_batch(self, texts: list[str]) -> list[list[float]]:
        embeddings = self._model.encode(
            texts,
            batch_size=self.max_batch,
            convert_to_numpy=True,
            normalize_embeddings=True,
            show_progress_bar=False,
        )
        return [row.tolist() for row in embeddings]
