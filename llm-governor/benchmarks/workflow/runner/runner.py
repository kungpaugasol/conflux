"""Workflow runner executing scripted templates through the gateway with workflow headers."""

from __future__ import annotations

import re
import sys
import time
import types
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Self

ROOT = Path(__file__).resolve().parents[3]
WFI_ROOT = ROOT / "services" / "workflow-intelligence"
if str(WFI_ROOT) not in sys.path:
    sys.path.insert(0, str(WFI_ROOT))

import httpx

from analysis.pricing import DEFAULT_PRICING, PricingTable, load_pricing_table
from evaluation.baseline_comparison import (
    DEFAULT_BOOTSTRAP_RESAMPLES,
    DEFAULT_BOOTSTRAP_SEED,
    DEFAULT_NON_INFERIORITY_MARGIN,
    compare_paired_tasks,
)
from evaluation.quality_evaluator import (
    JudgeConfig,
    evaluate_paired_task,
    evaluate_task,
    quality_eval_version,
)
from evaluation.serde import now_utc

from .templates import (
    DEFAULT_TEMPLATE,
    STRATEGIES,
    STRATEGY_VARIANTS,
    TEMPLATES,
    StepSpec,
    build_messages,
    build_steps,
)

_IDENT_RE = re.compile(r"[^A-Za-z0-9._:-]+")


def _identifier(value: str, max_len: int = 128) -> str:
    cleaned = _IDENT_RE.sub("-", str(value).strip()).strip("-")
    if not cleaned:
        cleaned = "id"
    return cleaned[:max_len]


def _default_workflow_id(
    task_id: str, strategy: str, index: int, template: str, seed: int
) -> str:
    short_template = template.replace("_", "-")[:32]
    return _identifier(
        f"wf-{short_template}-{strategy}-{task_id}-{seed}-{index}",
        120,
    )


class WorkflowRunner:
    def __init__(
        self,
        gateway_url: str,
        api_key: str,
        *,
        pricing: PricingTable | str | None = None,
        timeout: float = 20.0,
        client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.gateway_url = str(gateway_url).rstrip("/")
        self.api_key = str(api_key)
        self.timeout = float(timeout)
        if isinstance(pricing, PricingTable):
            self.pricing = pricing
        elif isinstance(pricing, str) and pricing:
            self.pricing = load_pricing_table(pricing)
        else:
            self.pricing = DEFAULT_PRICING
        if client is not None:
            self._client = client
            self._owns_client = False
        else:
            self._client = httpx.Client(timeout=self.timeout, transport=transport)
            self._owns_client = True

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: types.TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        self.close()

    def _cost(self, model: str, prompt_tokens: int, completion_tokens: int) -> int:
        computed = self.pricing.cost_tokens(model, prompt_tokens, completion_tokens)
        if computed is not None:
            return int(computed)
        fallback = self.pricing.cost_tokens("fast", prompt_tokens, completion_tokens)
        if fallback is not None:
            return int(fallback)
        return 0

    def _chat(
        self,
        *,
        model: str,
        messages: list[dict[str, str]],
        workflow_id: str,
        task_id: str,
        agent_id: str,
        execution_id: str,
        parent_execution_id: str,
        max_tokens: int = 64,
    ) -> dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "X-Workflow-ID": workflow_id,
            "X-Task-ID": _identifier(task_id, 120),
            "X-Agent-ID": _identifier(agent_id, 120),
            "X-Execution-ID": _identifier(execution_id, 120),
            "X-Request-ID": _identifier(f"req-{execution_id}", 120),
        }
        if parent_execution_id:
            headers["X-Parent-Execution-ID"] = _identifier(parent_execution_id, 120)
        payload = {
            "model": model,
            "messages": messages,
            "max_tokens": int(max_tokens),
            "temperature": 0.0,
            "stream": False,
        }
        response = self._client.post(
            f"{self.gateway_url}/v1/chat/completions",
            json=payload,
            headers=headers,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"gateway chat failed status={response.status_code} body={response.text[:400]}"
            )
        return response.json()

    def _execute_step(
        self,
        *,
        template_name: str,
        strategy: str,
        task: dict[str, Any],
        step: StepSpec,
        prior_outputs: dict[str, str],
        workflow_id: str,
        seed: int,
        model_overrides: dict[str, str],
        max_tokens: int,
    ) -> dict[str, Any]:
        task_id = str(task.get("task_id", ""))
        model = model_overrides.get(step.name, model_overrides.get(step.agent_id, step.model))
        messages = build_messages(
            template_name,
            strategy,
            step,
            str(task.get("prompt", "")),
            task_id,
            prior_outputs,
            seed,
        )
        execution_id = _identifier(f"exec-{task_id}-{step.name}", 120)
        parent_execution_id = ""
        if step.depends_on:
            parent_execution_id = _identifier(f"exec-{task_id}-{step.depends_on[0]}", 120)
        response = self._chat(
            model=model,
            messages=messages,
            workflow_id=workflow_id,
            task_id=task_id,
            agent_id=step.agent_id,
            execution_id=execution_id,
            parent_execution_id=parent_execution_id,
            max_tokens=max_tokens,
        )
        choices = response.get("choices") or []
        content = ""
        if choices and isinstance(choices[0], dict):
            message = choices[0].get("message") or {}
            content = str(message.get("content", ""))
        usage = response.get("usage") or {}
        prompt_tokens = max(0, int(usage.get("prompt_tokens", 0) or 0))
        completion_tokens = max(0, int(usage.get("completion_tokens", 0) or 0))
        total_tokens = max(0, int(usage.get("total_tokens", prompt_tokens + completion_tokens) or 0))
        if total_tokens == 0:
            total_tokens = prompt_tokens + completion_tokens
        cost = self._cost(model, prompt_tokens, completion_tokens)
        return {
            "step": step.name,
            "agent_id": step.agent_id,
            "model": model,
            "execution_id": execution_id,
            "content": content,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "cost_micro_usd": cost,
        }

    def run_task(
        self,
        task: dict[str, Any],
        *,
        template_name: str = DEFAULT_TEMPLATE,
        strategy: str = "baseline",
        workflow_id: str,
        seed: int = DEFAULT_BOOTSTRAP_SEED,
        model_overrides: dict[str, str] | None = None,
        max_tokens: int = 64,
        judge: JudgeConfig | None = None,
        evaluate_quality: bool = False,
        include_response: bool = False,
    ) -> dict[str, Any]:
        steps = build_steps(template_name, strategy)
        overrides = dict(model_overrides or {})
        task_id = str(task.get("task_id", ""))
        outputs: dict[str, str] = {}
        traces: list[dict[str, Any]] = []
        pending = list(steps)
        total_prompt = total_completion = total_tokens = total_cost = 0
        started = time.perf_counter()
        while pending:
            ready = [
                step
                for step in pending
                if all(dep in outputs for dep in step.depends_on)
            ]
            if not ready:
                raise RuntimeError(f"workflow plan for {template_name}/{strategy} has unresolved dependencies")
            for step in ready:
                pending.remove(step)
            if len(ready) == 1:
                step_results = [
                    self._execute_step(
                        template_name=template_name,
                        strategy=strategy,
                        task=task,
                        step=ready[0],
                        prior_outputs={dep: outputs.get(dep, "") for dep in ready[0].depends_on},
                        workflow_id=workflow_id,
                        seed=seed,
                        model_overrides=overrides,
                        max_tokens=max_tokens,
                    )
                ]
            else:
                with ThreadPoolExecutor(max_workers=len(ready)) as pool:
                    futures = [
                        pool.submit(
                            self._execute_step,
                            template_name=template_name,
                            strategy=strategy,
                            task=task,
                            step=step,
                            prior_outputs={dep: outputs.get(dep, "") for dep in step.depends_on},
                            workflow_id=workflow_id,
                            seed=seed,
                            model_overrides=overrides,
                            max_tokens=max_tokens,
                        )
                        for step in ready
                    ]
                    step_results = [future.result() for future in futures]
            for result in step_results:
                outputs[result["step"]] = result["content"]
                total_prompt += result["prompt_tokens"]
                total_completion += result["completion_tokens"]
                total_tokens += result["total_tokens"]
                total_cost += result["cost_micro_usd"]
                traces.append(
                    {
                        "step": result["step"],
                        "agent_id": result["agent_id"],
                        "model": result["model"],
                        "execution_id": result["execution_id"],
                        "prompt_tokens": result["prompt_tokens"],
                        "completion_tokens": result["completion_tokens"],
                        "total_tokens": result["total_tokens"],
                        "cost_micro_usd": result["cost_micro_usd"],
                    }
                )
        latency_ms = max(0.0, (time.perf_counter() - started) * 1000.0)
        final_content = outputs.get("finalize", outputs[list(outputs)[-1]] if outputs else "")
        result: dict[str, Any] = {
            "task_id": task_id,
            "workflow_id": workflow_id,
            "template": template_name,
            "strategy": strategy,
            "seed": int(seed),
            "tokens": total_tokens,
            "prompt_tokens": total_prompt,
            "completion_tokens": total_completion,
            "cost_micro_usd": total_cost,
            "latency_ms": round(latency_ms, 3),
            "calls": len(traces),
            "steps": traces,
        }
        if evaluate_quality:
            evaluation = evaluate_task(task, final_content, judge=judge)
            result["passed"] = evaluation["passed"]
            result["quality_mode"] = evaluation["mode"]
            result["proxy"] = evaluation["proxy"]
            result["quality_eval_version"] = evaluation["quality_eval_version"]
        if include_response:
            result["response_text"] = final_content
        return result

    def run_paired(
        self,
        tasks: list[dict[str, Any]],
        *,
        template_name: str = DEFAULT_TEMPLATE,
        optimized_strategy: str = "consolidated",
        baseline_strategy: str = "baseline",
        seed: int = DEFAULT_BOOTSTRAP_SEED,
        non_inferiority_margin: float = DEFAULT_NON_INFERIORITY_MARGIN,
        resamples: int = DEFAULT_BOOTSTRAP_RESAMPLES,
        workflow_id_factory: Callable[[str, str, int], str] | None = None,
        judge: JudgeConfig | None = None,
        model_overrides: dict[str, str] | None = None,
        baseline_model_overrides: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        ordered_tasks = sorted(tasks, key=lambda item: str(item.get("task_id", "")))
        rows: list[dict[str, Any]] = []
        for index, task in enumerate(ordered_tasks):
            task_id = str(task.get("task_id", ""))
            if workflow_id_factory is None:
                base_wf = _default_workflow_id(
                    task_id, baseline_strategy, index, template_name, seed
                )
                opt_wf = _default_workflow_id(
                    task_id, optimized_strategy, index, template_name, seed
                )
            else:
                base_wf = workflow_id_factory(task_id, baseline_strategy, index)
                opt_wf = workflow_id_factory(task_id, optimized_strategy, index)
            baseline_run = self.run_task(
                task,
                template_name=template_name,
                strategy=baseline_strategy,
                workflow_id=base_wf,
                seed=seed,
                model_overrides=baseline_model_overrides,
                include_response=True,
            )
            optimized_run = self.run_task(
                task,
                template_name=template_name,
                strategy=optimized_strategy,
                workflow_id=opt_wf,
                seed=seed,
                model_overrides=model_overrides,
                include_response=True,
            )
            quality = evaluate_paired_task(
                task,
                str(baseline_run.pop("response_text", "")),
                str(optimized_run.pop("response_text", "")),
                judge=judge,
            )
            baseline_metrics = {
                "tokens": baseline_run["tokens"],
                "cost_micro_usd": baseline_run["cost_micro_usd"],
                "latency_ms": baseline_run["latency_ms"],
                "passed": quality.get("baseline_passed"),
                "calls": baseline_run["calls"],
                "workflow_id": base_wf,
            }
            optimized_metrics = {
                "tokens": optimized_run["tokens"],
                "cost_micro_usd": optimized_run["cost_micro_usd"],
                "latency_ms": optimized_run["latency_ms"],
                "passed": quality.get("optimized_passed"),
                "calls": optimized_run["calls"],
                "workflow_id": opt_wf,
            }
            row: dict[str, Any] = {
                "task_id": task_id,
                "baseline": baseline_metrics,
                "optimized": optimized_metrics,
            }
            if quality.get("mode") == "judge_proxy":
                row["judged"] = quality
            rows.append(row)
        comparison = compare_paired_tasks(
            rows,
            non_inferiority_margin=non_inferiority_margin,
            resamples=resamples,
            seed=seed,
        )
        return {
            "template": template_name,
            "baseline_strategy": baseline_strategy,
            "optimized_strategy": optimized_strategy,
            "tasks": len(rows),
            "seed": int(seed),
            "rows": rows,
            "comparison": comparison,
            "quality_eval_version": quality_eval_version(judge),
            "pricing_version": self.pricing.version,
            "generated_at": now_utc(),
        }

    def run_strategy_records(
        self,
        tasks: list[dict[str, Any]],
        *,
        template_name: str = DEFAULT_TEMPLATE,
        strategy: str = "baseline",
        seed: int = DEFAULT_BOOTSTRAP_SEED,
        workflow_id_factory: Callable[[str, str, int], str] | None = None,
        judge: JudgeConfig | None = None,
        holdout: bool | None = None,
    ) -> list[dict[str, Any]]:
        ordered_tasks = sorted(tasks, key=lambda item: str(item.get("task_id", "")))
        records = []
        for index, task in enumerate(ordered_tasks):
            task_id = str(task.get("task_id", ""))
            workflow_id = (
                workflow_id_factory(task_id, strategy, index)
                if workflow_id_factory is not None
                else _default_workflow_id(task_id, strategy, index, template_name, seed)
            )
            result = self.run_task(
                task,
                template_name=template_name,
                strategy=strategy,
                workflow_id=workflow_id,
                seed=seed,
                judge=judge,
                evaluate_quality=True,
            )
            record: dict[str, Any] = {
                "task_id": task_id,
                "workflow_id": workflow_id,
                "tokens": result["tokens"],
                "cost_micro_usd": result["cost_micro_usd"],
                "latency_ms": result["latency_ms"],
                "passed": result.get("passed"),
                "passed_proxy": result.get("proxy", False),
            }
            if holdout is not None:
                record["holdout"] = bool(holdout)
                record["overlay_applied"] = not bool(holdout)
            records.append(record)
        return records


def run_paired_workflows(
    gateway_url: str,
    api_key: str,
    tasks: list[dict[str, Any]],
    *,
    template_name: str = DEFAULT_TEMPLATE,
    optimized_strategy: str = "consolidated",
    baseline_strategy: str = "baseline",
    pricing: PricingTable | str | None = None,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
    non_inferiority_margin: float = DEFAULT_NON_INFERIORITY_MARGIN,
    resamples: int = DEFAULT_BOOTSTRAP_RESAMPLES,
    workflow_id_factory: Callable[[str, str, int], str] | None = None,
    judge: JudgeConfig | None = None,
) -> dict[str, Any]:
    with WorkflowRunner(gateway_url, api_key, pricing=pricing) as runner:
        return runner.run_paired(
            tasks,
            template_name=template_name,
            optimized_strategy=optimized_strategy,
            baseline_strategy=baseline_strategy,
            seed=seed,
            non_inferiority_margin=non_inferiority_margin,
            resamples=resamples,
            workflow_id_factory=workflow_id_factory,
            judge=judge,
        )


def run_strategy_workflows(
    gateway_url: str,
    api_key: str,
    tasks: list[dict[str, Any]],
    *,
    template_name: str = DEFAULT_TEMPLATE,
    strategy: str = "baseline",
    pricing: PricingTable | str | None = None,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
    workflow_id_factory: Callable[[str, str, int], str] | None = None,
    judge: JudgeConfig | None = None,
    holdout: bool | None = None,
) -> list[dict[str, Any]]:
    with WorkflowRunner(gateway_url, api_key, pricing=pricing) as runner:
        return runner.run_strategy_records(
            tasks,
            template_name=template_name,
            strategy=strategy,
            seed=seed,
            workflow_id_factory=workflow_id_factory,
            judge=judge,
            holdout=holdout,
        )


__all__ = [
    "DEFAULT_TEMPLATE",
    "STRATEGIES",
    "STRATEGY_VARIANTS",
    "TEMPLATES",
    "WorkflowRunner",
    "run_paired_workflows",
    "run_strategy_workflows",
]
