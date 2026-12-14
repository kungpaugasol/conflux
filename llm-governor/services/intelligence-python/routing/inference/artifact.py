"""Future sklearn artifact loader interface (no implementation in Phase 5)."""

from __future__ import annotations

from typing import Any, Protocol


class ArtifactLoader(Protocol):
    """Slot for loading a future sklearn routing artifact."""

    def load(self, path: str) -> Any: ...
