"""Synthetic workflow generator and detector evaluation suite."""

from __future__ import annotations

from .generator import (
    ALL_LABELS,
    BOTTLENECK_VARIANTS,
    CLEAN_LABEL,
    GENERATOR_VERSION,
    INJECTION_TYPES,
    TenantHasher,
    WorkflowGenerator,
    generate_suite,
    generate_workflow,
)

__all__ = [
    "ALL_LABELS",
    "BOTTLENECK_VARIANTS",
    "CLEAN_LABEL",
    "GENERATOR_VERSION",
    "INJECTION_TYPES",
    "TenantHasher",
    "WorkflowGenerator",
    "generate_suite",
    "generate_workflow",
]
