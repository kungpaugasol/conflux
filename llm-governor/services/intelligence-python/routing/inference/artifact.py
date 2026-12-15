"""Routing artifact loader slot used by the Predictor."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol

from routing.models.artifact import RouterArtifact


class ArtifactLoader(Protocol):
    """Slot for loading a routing artifact."""

    def load(self, path: str) -> Any: ...


class SklearnArtifactLoader:
    """Loads the committed versioned sklearn routing artifact JSON."""

    def load(self, path: str) -> RouterArtifact:
        return RouterArtifact.load(Path(path))
