#!/usr/bin/env python3
"""Evaluate workflow detector precision/recall/FP on the synthetic suite."""

from __future__ import annotations

import sys
from pathlib import Path

WORKFLOW_DIR = Path(__file__).resolve().parent
if str(WORKFLOW_DIR) not in sys.path:
    sys.path.insert(0, str(WORKFLOW_DIR))

from generator.evaluation import main

if __name__ == "__main__":
    main()
