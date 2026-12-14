"""Pytest configuration: force the deterministic fake embedding backend."""

from __future__ import annotations

import os

os.environ["EMBED_BACKEND"] = "fake"
os.environ["INTEL_EMBED_BACKEND"] = "fake"
os.environ["EMBED_DIM"] = "384"
os.environ["INTEL_EMBED_DIM"] = "384"
os.environ.setdefault("EMBED_MODEL", "sentence-transformers/all-MiniLM-L6-v2")
os.environ.setdefault("MAX_BATCH", "32")
os.environ.setdefault("INTEL_MAX_BATCH", "32")
