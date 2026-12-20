"""Workflow evaluation runner package."""

from __future__ import annotations

from .local_provider import ScriptedModelServer, solve_task_prompt
from .runner import (
    WorkflowRunner,
    run_paired_workflows,
    run_strategy_workflows,
)
from .templates import (
    DEFAULT_TEMPLATE,
    STRATEGIES,
    STRATEGY_VARIANTS,
    TEMPLATES,
    StepSpec,
    build_messages,
    build_prompt,
    build_steps,
)

__all__ = [
    "DEFAULT_TEMPLATE",
    "STRATEGIES",
    "STRATEGY_VARIANTS",
    "TEMPLATES",
    "ScriptedModelServer",
    "StepSpec",
    "WorkflowRunner",
    "build_messages",
    "build_prompt",
    "build_steps",
    "run_paired_workflows",
    "run_strategy_workflows",
    "solve_task_prompt",
]
