"""File-path bridge to reuse Phase 8 quality tasks, checkers, and stats utilities."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[3]
QUALITY_DIR = ROOT / "services" / "intelligence-python" / "evaluation" / "quality"


def _load(module_name: str, path: Path) -> ModuleType:
    existing = sys.modules.get(module_name)
    if existing is not None:
        return existing
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load Phase 8 module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


_checkers = _load("_phase8_quality_checkers", QUALITY_DIR / "checkers.py")
_dataset = _load("_phase8_quality_dataset", QUALITY_DIR / "dataset.py")
_env = _load("_phase8_quality_env", QUALITY_DIR / "env.py")

DATASET_PATH: Path = _dataset.DATASET_PATH
EVAL_VERSION: str = _dataset.EVAL_VERSION

check_response = _checkers.check_response
score_response = _checkers.score_response
validate_json_schema = _checkers.validate_json_schema
load_tasks = _dataset.load_tasks
validate_tasks = _dataset.validate_tasks
dataset_sha256 = _dataset.dataset_sha256
split_for = _dataset.split_for
phase8_quality_eval_version = _dataset.quality_eval_version
wilson_interval = _env.wilson_interval
median_min_max = _env.median_min_max
environment_fingerprint = _env.environment_fingerprint
synthetic_cost_fields = _env.synthetic_cost_fields
git_state = _env.git_state
