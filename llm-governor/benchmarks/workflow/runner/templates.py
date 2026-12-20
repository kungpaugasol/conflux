"""Scripted multi-agent workflow templates and strategy variants."""

from __future__ import annotations

from dataclasses import dataclass

STRATEGY_VARIANTS = (
    "baseline",
    "consolidated",
    "parallelized",
    "shared-context",
    "single-agent",
    "degraded",
)

STRATEGIES = STRATEGY_VARIANTS


@dataclass(frozen=True)
class StepSpec:
    name: str
    agent_id: str
    model: str
    depends_on: tuple[str, ...] = ()
    role: str = "worker"
    context_mode: str = "full"


@dataclass(frozen=True)
class PromptBundle:
    system: str
    user: str


@dataclass(frozen=True)
class TemplateSpec:
    name: str
    description: str
    agent_ids: dict[str, str]
    strategies: tuple[str, ...] = STRATEGY_VARIANTS


TEMPLATES: dict[str, TemplateSpec] = {
    "research_summarize_critique_finalize": TemplateSpec(
        name="research_summarize_critique_finalize",
        description="research -> summarize -> critique -> finalize multi-agent workflow",
        agent_ids={
            "research": "agent-research",
            "summarize": "agent-summarize",
            "critique": "agent-critique",
            "finalize": "agent-finalize",
            "consolidate": "agent-consolidated",
            "context": "agent-context",
            "single": "agent-single",
        },
    ),
    "extract_validate_answer": TemplateSpec(
        name="extract_validate_answer",
        description="extract -> validate -> finalize verification workflow",
        agent_ids={
            "research": "agent-extract",
            "summarize": "agent-validate",
            "critique": "agent-review",
            "finalize": "agent-finalize",
            "consolidate": "agent-consolidated",
            "context": "agent-context",
            "single": "agent-single",
        },
    ),
}

DEFAULT_TEMPLATE = "research_summarize_critique_finalize"
_LONG_CONTEXT = (
    "Shared operating context: follow the task exactly, keep the final answer concise, "
    "verify arithmetic and extraction against the original prompt, and return only the "
    "requested output format. "
)


def _context_block(mode: str, repetition: int) -> str:
    if mode == "compact":
        return "Shared context: answer the original task exactly and concisely. "
    if mode == "none":
        return ""
    return _LONG_CONTEXT * max(1, repetition)


def build_steps(template_name: str, strategy: str) -> list[StepSpec]:
    if template_name not in TEMPLATES:
        raise ValueError(f"unknown workflow template: {template_name}")
    if strategy not in STRATEGY_VARIANTS:
        raise ValueError(f"unknown workflow strategy: {strategy}")
    spec = TEMPLATES[template_name]
    agents = spec.agent_ids
    if strategy == "baseline":
        if template_name == "extract_validate_answer":
            return [
                StepSpec("research", agents["research"], "fast", (), "research", "full"),
                StepSpec("summarize", agents["summarize"], "fast", ("research",), "summarize", "full"),
                StepSpec("critique", agents["critique"], "fast", ("summarize",), "critique", "full"),
                StepSpec("finalize", agents["finalize"], "fast", ("critique",), "finalize", "full"),
            ]
        return [
            StepSpec("research", agents["research"], "fast", (), "research", "full"),
            StepSpec("summarize", agents["summarize"], "fast", ("research",), "summarize", "full"),
            StepSpec("critique", agents["critique"], "fast", ("summarize",), "critique", "full"),
            StepSpec("finalize", agents["finalize"], "fast", ("critique",), "finalize", "full"),
        ]
    if strategy == "consolidated":
        return [
            StepSpec("research", agents["consolidate"], "fast", (), "consolidate", "compact"),
            StepSpec("finalize", agents["finalize"], "fast", ("research",), "finalize", "compact"),
        ]
    if strategy == "parallelized":
        return [
            StepSpec("research", agents["research"], "fast", (), "research", "compact"),
            StepSpec("critique", agents["critique"], "fast", (), "critique", "compact"),
            StepSpec("finalize", agents["finalize"], "fast", ("research", "critique"), "finalize", "compact"),
        ]
    if strategy == "shared-context":
        return [
            StepSpec("context", agents["context"], "fast", (), "context", "compact"),
            StepSpec("finalize", agents["finalize"], "fast", ("context",), "finalize", "compact"),
        ]
    if strategy == "single-agent":
        return [
            StepSpec("finalize", agents["single"], "fast", (), "single", "none"),
        ]
    if strategy == "degraded":
        return [
            StepSpec("finalize", agents["single"], "cheap", (), "single", "none"),
        ]
    raise ValueError(f"unknown workflow strategy: {strategy}")


def build_prompt(
    template_name: str,
    strategy: str,
    step: StepSpec,
    task_prompt: str,
    task_id: str,
    prior_outputs: dict[str, str],
    seed: int,
) -> PromptBundle:
    del seed
    spec = TEMPLATES[template_name]
    context = _context_block(step.context_mode, 3 if step.context_mode == "full" else 1)
    prior_text = "\n".join(
        f"{dep}: {prior_outputs.get(dep, '')[:2048]}" for dep in step.depends_on
    )
    system = (
        f"You are {step.agent_id} in template {spec.name} using {strategy} "
        f"at step {step.name}. {context}"
    ).strip()
    parts = [f"Task ({task_id}): {task_prompt}"]
    if prior_text:
        parts.append(f"Prior outputs:\n{prior_text}")
    parts.append(f"Step instruction ({step.role}): return the final answer in the task's required format.")
    return PromptBundle(system=system, user="\n\n".join(parts))


def build_messages(
    template_name: str,
    strategy: str,
    step: StepSpec,
    task_prompt: str,
    task_id: str,
    prior_outputs: dict[str, str],
    seed: int,
) -> list[dict[str, str]]:
    prompt = build_prompt(
        template_name, strategy, step, task_prompt, task_id, prior_outputs, seed
    )
    messages: list[dict[str, str]] = []
    if prompt.system:
        messages.append({"role": "system", "content": prompt.system})
    messages.append({"role": "user", "content": prompt.user})
    return messages
