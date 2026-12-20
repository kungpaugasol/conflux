"""Compatibility exports for duplication rules."""

from analysis.rules.duplication import (
    RULE_FAMILY,
    RULE_ID,
    detect,
    detect_duplication,
)

__all__ = ["RULE_FAMILY", "RULE_ID", "detect", "detect_duplication"]
