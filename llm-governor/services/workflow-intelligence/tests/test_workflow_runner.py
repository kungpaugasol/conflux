from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[3]
BENCH_WF = ROOT / "benchmarks" / "workflow"
if str(BENCH_WF) not in sys.path:
    sys.path.insert(0, str(BENCH_WF))

from runner import WorkflowRunner, build_steps, solve_task_prompt
from runner.templates import DEFAULT_TEMPLATE, STRATEGY_VARIANTS

from evaluation.serde import dumps


def test_runner_headers_and_strategy_plans() -> None:
    for strategy in STRATEGY_VARIANTS:
        steps = build_steps(DEFAULT_TEMPLATE, strategy)
        assert steps
        names = {step.name for step in steps}
        assert all(dep in names for step in steps for dep in step.depends_on)
    assert len(build_steps(DEFAULT_TEMPLATE, "baseline")) == 4
    assert len(build_steps(DEFAULT_TEMPLATE, "consolidated")) == 2
    assert len(build_steps(DEFAULT_TEMPLATE, "parallelized")) == 3
    assert len(build_steps(DEFAULT_TEMPLATE, "single-agent")) == 1
    assert build_steps(DEFAULT_TEMPLATE, "degraded")[0].model == "cheap"
    assert solve_task_prompt("Compute 17 * 12. Answer only the integer.") == "204"
    assert solve_task_prompt("Route KX-107 is confirmed.") == "KX-107"


def test_runner_sends_workflow_headers_and_uses_strategy_call_counts() -> None:
    calls: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        headers = {key.lower(): value for key, value in request.headers.items()}
        joined = "\n".join(str(message.get("content", "")) for message in payload["messages"])
        task_line = next(
            (
                line.split("):", 1)[1].strip()
                for line in joined.splitlines()
                if line.startswith("Task (") and "):" in line
            ),
            joined,
        )
        content = "WRONG" if payload["model"] == "cheap" else solve_task_prompt(task_line)
        prompt_tokens = max(1, len(joined) // 4)
        completion_tokens = max(1, len(content) // 4)
        calls.append({"headers": headers, "model": payload["model"], "content": content})
        return httpx.Response(
            200,
            json={
                "id": "chatcmpl-test",
                "object": "chat.completion",
                "created": 1700000000,
                "model": payload["model"],
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": content},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            },
        )

    task = {
        "task_id": "t1-004",
        "prompt": "Compute 31 - 22. Answer only the integer.",
        "tier": 1,
        "split": "test",
        "judged": False,
        "checker": {"type": "exact", "expected": "9", "normalize": "strip"},
    }
    client = httpx.Client(transport=httpx.MockTransport(handler))
    runner = WorkflowRunner("http://gateway.invalid", "test-key", client=client)
    try:
        baseline = runner.run_task(
            task,
            strategy="baseline",
            workflow_id="wf-runner-baseline",
            seed=1,
            evaluate_quality=True,
        )
        assert baseline["calls"] == 4
        assert baseline["passed"] is True
        assert baseline["cost_micro_usd"] > 0
        assert len(calls) == 4
        for call in calls:
            headers = call["headers"]
            assert headers["x-workflow-id"] == "wf-runner-baseline"
            assert headers["x-task-id"] == "t1-004"
            assert headers["x-agent-id"].startswith("agent-")
            assert headers["x-execution-id"].startswith("exec-t1-004-")
            assert headers["authorization"] == "Bearer test-key"
            assert "x-workflow-id" in headers
        calls.clear()
        consolidated = runner.run_task(
            task,
            strategy="consolidated",
            workflow_id="wf-runner-consolidated",
            seed=1,
            evaluate_quality=True,
        )
        assert consolidated["calls"] == 2
        assert consolidated["passed"] is True
        assert consolidated["cost_micro_usd"] < baseline["cost_micro_usd"]
        calls.clear()
        degraded = runner.run_task(
            task,
            strategy="degraded",
            workflow_id="wf-runner-degraded",
            seed=1,
            evaluate_quality=True,
        )
        assert degraded["passed"] is False
        assert degraded["proxy"] is False
        assert calls[0]["model"] == "cheap"

        pairs = runner.run_paired(
            [task],
            optimized_strategy="consolidated",
            seed=1,
            resamples=50,
            workflow_id_factory=lambda task_id, strategy, index: f"wf-{strategy}-{task_id}-{index}",
        )
        assert pairs["tasks"] == 1
        assert pairs["comparison"]["cost"]["delta_total_micro_usd"] < 0
        serialized = dumps(pairs)
        assert "Compute 31 - 22" not in serialized
        assert "response_text" not in serialized
    finally:
        client.close()
        runner.close()
