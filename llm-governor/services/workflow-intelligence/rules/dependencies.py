"""Compatibility exports for dependency rules."""

from analysis.rules.dependencies import (
    RULE_FAMILY,
    RULE_ID,
    CriticalPathSimulation,
    detect,
    detect_dependencies,
    simulate_parallelized_critical_path,
)

__all__ = [
    "RULE_FAMILY",
    "RULE_ID",
    "CriticalPathSimulation",
    "detect",
    "detect_dependencies",
    "simulate_parallelized_critical_path",
]
