"""Pytest configuration and import paths for service and benchmark tests."""

from __future__ import annotations

import sys
from pathlib import Path

SERVICE_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
GENERATOR_ROOT = REPO_ROOT / "benchmarks" / "workflow"

for candidate in (SERVICE_ROOT, GENERATOR_ROOT):
    value = str(candidate)
    if value not in sys.path:
        sys.path.insert(0, value)
