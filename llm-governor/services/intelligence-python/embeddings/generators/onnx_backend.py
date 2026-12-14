"""Quantized MiniLM embedding generator via onnxruntime (measurement only)."""

from __future__ import annotations

from pathlib import Path

from embeddings.generators.base import EmbeddingGenerator, ModelInfo


class OnnxMiniLMGenerator(EmbeddingGenerator):
    """Runs a quantized MiniLM ONNX artifact through onnxruntime on CPU."""

    def __init__(
        self,
        *,
        model_name: str = "sentence-transformers/all-MiniLM-L6-v2",
        model_path: str = "",
        dim: int = 384,
        max_batch: int = 32,
    ) -> None:
        try:
            import numpy as np
            import onnxruntime as ort
            from transformers import AutoTokenizer
        except ImportError as exc:
            raise RuntimeError(
                "onnx embedding backend requires onnxruntime and transformers"
            ) from exc
        super().__init__(
            dim=dim,
            max_batch=max_batch,
            model_info=ModelInfo(name="all-MiniLM-L6-v2-onnx", version="onnx-quantized"),
        )
        self._np = np
        self._tokenizer = AutoTokenizer.from_pretrained(model_name)
        session_path = self._resolve_model_path(model_path)
        self._session = ort.InferenceSession(
            str(session_path), providers=["CPUExecutionProvider"]
        )

    @staticmethod
    def _resolve_model_path(model_path: str) -> Path:
        if model_path:
            candidates = [Path(model_path) / "model_quantized.onnx", Path(model_path)]
            for candidate in candidates:
                if candidate.is_file():
                    return candidate
            for candidate in candidates:
                if candidate.is_dir():
                    onnx_files = sorted(candidate.glob("*.onnx"))
                    if onnx_files:
                        return onnx_files[0]
            raise RuntimeError(f"onnx model file not found at {model_path}")
        try:
            from huggingface_hub import hf_hub_download
        except ImportError as exc:
            raise RuntimeError(
                "onnx backend needs ONNX_MODEL_PATH or huggingface_hub for quantized ONNX"
            ) from exc
        downloaded = hf_hub_download(
            repo_id="Xenova/all-MiniLM-L6-v2",
            filename="onnx/model_quantized.onnx",
        )
        return Path(downloaded)

    def _embed_batch(self, texts: list[str]) -> list[list[float]]:
        encoded = self._tokenizer(
            list(texts),
            padding=True,
            truncation=True,
            max_length=256,
            return_tensors="np",
        )
        feeds = {
            key: value
            for key, value in encoded.items()
            if key in {"input_ids", "attention_mask", "token_type_ids"}
        }
        outputs = self._session.run(None, feeds)
        token_embeddings = outputs[0]
        return self._mean_pool(token_embeddings, encoded["attention_mask"])

    def _mean_pool(self, token_embeddings, attention_mask) -> list[list[float]]:
        np = self._np
        mask = attention_mask.astype(np.float32)[..., None]
        summed = (token_embeddings * mask).sum(axis=1)
        counts = np.clip(mask.sum(axis=1), 1e-9, None)
        pooled = summed / counts
        norms = np.linalg.norm(pooled, axis=1, keepdims=True)
        norms = np.clip(norms, 1e-12, None)
        return (pooled / norms).tolist()
