"""Small protobuf graph builders shared by tests."""

from __future__ import annotations

from collections.abc import Iterable

from workflow.v1 import workflow_pb2


def execution(
    execution_id: str,
    *,
    tenant_id: str = "tenant-a",
    workflow_id: str = "wf-1",
    agent_id: str = "agent-1",
    task_id: str = "task-1",
    model: str = "fast",
    provider: str = "p1",
    input_tokens: int = 1000,
    output_tokens: int = 100,
    cost_micro_usd: int = 1200,
    latency_ms: int = 200,
    queue_wait_ms: int = 0,
    status: int = workflow_pb2.EXECUTION_STATUS_COMPLETED,
    retry_of: str = "",
    depends_on: Iterable[str] = (),
    parent_execution_id: str = "",
    message_hashes: Iterable[tuple[str, int]] = (),
    input_hash: str = "",
    output_hash: str = "",
    started_at_unix_ms: int = 1000,
    ended_at_unix_ms: int = 1200,
) -> workflow_pb2.AgentExecution:
    item = workflow_pb2.AgentExecution(
        execution_id=execution_id,
        workflow_id=workflow_id,
        agent_id=agent_id,
        task_id=task_id,
        parent_execution_id=parent_execution_id,
        depends_on=list(depends_on),
        retry_of=retry_of,
        model=model,
        provider=provider,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cost_micro_usd=cost_micro_usd,
        latency_ms=latency_ms,
        queue_wait_ms=queue_wait_ms,
        status=status,
        input_hash=input_hash or f"in-{execution_id}",
        output_hash=output_hash or f"out-{execution_id}",
        started_at_unix_ms=started_at_unix_ms,
        ended_at_unix_ms=ended_at_unix_ms,
    )
    for message_hash, tokens in message_hashes:
        item.message_hashes.append(workflow_pb2.MessageHash(hash=message_hash, tokens=tokens))
    return item


def edge(
    from_id: str,
    to_id: str,
    edge_type: int = workflow_pb2.EDGE_TYPE_DEPENDENCY,
    *,
    origin: int = workflow_pb2.EDGE_ORIGIN_DECLARED,
    transferred_tokens: int = 0,
) -> workflow_pb2.Edge:
    item = workflow_pb2.Edge(
        type=edge_type,
        origin=origin,
        transferred_tokens=transferred_tokens,
    )
    setattr(item, "from", from_id)
    item.to = to_id
    return item


def workflow_graph(
    executions: Iterable[workflow_pb2.AgentExecution],
    edges: Iterable[workflow_pb2.Edge] = (),
    *,
    tenant_id: str = "tenant-a",
    workflow_id: str = "wf-1",
    input_graph_hash: str = "graph-hash-1",
    findings: Iterable[workflow_pb2.Finding] = (),
) -> workflow_pb2.WorkflowGraph:
    graph = workflow_pb2.WorkflowGraph(
        workflow=workflow_pb2.Workflow(
            tenant_id=tenant_id,
            workflow_id=workflow_id,
            status=workflow_pb2.WORKFLOW_STATUS_COMPLETED,
        ),
        executions=list(executions),
        edges=list(edges),
        findings=list(findings),
        input_graph_hash=input_graph_hash,
    )
    return graph


def timed_pair(
    first_latency: int,
    second_latency: int,
    *,
    start: int = 1_000,
) -> list[workflow_pb2.AgentExecution]:
    return [
        execution(
            "e1",
            latency_ms=first_latency,
            started_at_unix_ms=start,
            ended_at_unix_ms=start + first_latency,
        ),
        execution(
            "e2",
            latency_ms=second_latency,
            started_at_unix_ms=start + first_latency,
            ended_at_unix_ms=start + first_latency + second_latency,
        ),
    ]
