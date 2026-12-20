"""Normalized, deterministic view over workflow protobuf graphs."""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from workflow.v1 import workflow_pb2

_STATUS_SKIPPED = workflow_pb2.EXECUTION_STATUS_SKIPPED
_STATUS_CONDITIONAL = workflow_pb2.EXECUTION_STATUS_CONDITIONAL
_STATUS_CANCELLED = workflow_pb2.EXECUTION_STATUS_CANCELLED
_STATUS_RETRIED = workflow_pb2.EXECUTION_STATUS_RETRIED
_STATUS_FAILED = workflow_pb2.EXECUTION_STATUS_FAILED
_STATUS_TIMED_OUT = workflow_pb2.EXECUTION_STATUS_TIMED_OUT

_EDGE_UNSPECIFIED = workflow_pb2.EDGE_TYPE_UNSPECIFIED
_EDGE_DELEGATION = workflow_pb2.EDGE_TYPE_DELEGATION
_EDGE_DEPENDENCY = workflow_pb2.EDGE_TYPE_DEPENDENCY
_EDGE_HANDOFF = workflow_pb2.EDGE_TYPE_HANDOFF
_EDGE_INFO_TRANSFER = workflow_pb2.EDGE_TYPE_INFO_TRANSFER
_EDGE_RETRY_OF = workflow_pb2.EDGE_TYPE_RETRY_OF
_EDGE_CONDITIONAL = workflow_pb2.EDGE_TYPE_CONDITIONAL

_ORIGIN_INFERRED = workflow_pb2.EDGE_ORIGIN_INFERRED

INACTIVE_STATUSES = frozenset({_STATUS_SKIPPED, _STATUS_CONDITIONAL, _STATUS_CANCELLED})
PASSIVE_STATUSES = frozenset(
    {_STATUS_SKIPPED, _STATUS_CONDITIONAL, _STATUS_CANCELLED, _STATUS_FAILED, _STATUS_TIMED_OUT}
)

EDGE_TYPE_NAMES = {
    _EDGE_UNSPECIFIED: "unspecified",
    _EDGE_DELEGATION: "delegation",
    _EDGE_DEPENDENCY: "dependency",
    _EDGE_HANDOFF: "handoff",
    _EDGE_INFO_TRANSFER: "info_transfer",
    _EDGE_RETRY_OF: "retry_of",
    _EDGE_CONDITIONAL: "conditional",
}


@dataclass(frozen=True)
class ExecutionInfo:
    execution_id: str
    workflow_id: str
    agent_id: str
    task_id: str
    parent_execution_id: str
    depends_on: tuple[str, ...]
    retry_of: str
    model: str
    provider: str
    input_tokens: int
    output_tokens: int
    cost_micro_usd: int
    latency_ms: int
    queue_wait_ms: int
    status: int
    message_hashes: tuple[tuple[str, int], ...]
    input_hash: str
    output_hash: str
    started_at_ms: int
    ended_at_ms: int
    order_index: int

    @property
    def total_tokens(self) -> int:
        return max(0, self.input_tokens) + max(0, self.output_tokens)

    @property
    def inactive(self) -> bool:
        return self.status in INACTIVE_STATUSES

    @property
    def passive(self) -> bool:
        return self.status in PASSIVE_STATUSES

    def interval(self) -> tuple[int, int] | None:
        start = self.started_at_ms
        end = self.ended_at_ms
        if start > 0 and end > 0:
            end = max(end, start)
            return start, end
        if start > 0 and self.latency_ms > 0:
            return start, start + self.latency_ms
        if start > 0:
            return start, start
        if end > 0 and self.latency_ms > 0:
            return max(0, end - self.latency_ms), end
        if end > 0:
            return end, end
        return None


@dataclass(frozen=True)
class EdgeInfo:
    from_id: str
    to_id: str
    type: int
    origin: int
    transferred_tokens: int

    @property
    def inferred(self) -> bool:
        return self.origin == _ORIGIN_INFERRED

    @property
    def key(self) -> str:
        return f"{self.from_id}->{self.to_id}:{EDGE_TYPE_NAMES.get(self.type, self.type)}"


class GraphView:
    """Deterministic access layer over a WorkflowGraph protobuf."""

    def __init__(self, graph: Any) -> None:
        self.graph = graph
        workflow = graph.workflow if graph.HasField("workflow") else None
        self.tenant_id = workflow.tenant_id if workflow is not None else ""
        self.workflow_id = workflow.workflow_id if workflow is not None else ""
        self.workflow_status = workflow.status if workflow is not None else 0
        self.truncated = bool(workflow.truncated) if workflow is not None else False
        self.input_graph_hash = str(getattr(graph, "input_graph_hash", "") or "")
        self.input_findings = list(getattr(graph, "findings", ()) or ())

        raw_executions = list(getattr(graph, "executions", ()) or ())
        seen: set[str] = set()
        executions: list[ExecutionInfo] = []
        for index, raw in enumerate(raw_executions):
            execution_id = str(getattr(raw, "execution_id", "") or "")
            if execution_id and execution_id in seen:
                continue
            if execution_id:
                seen.add(execution_id)
            message_hashes = tuple(
                (str(item.hash), max(0, int(item.tokens)))
                for item in getattr(raw, "message_hashes", ()) or ()
                if str(item.hash)
            )
            executions.append(
                ExecutionInfo(
                    execution_id=execution_id,
                    workflow_id=str(getattr(raw, "workflow_id", "") or ""),
                    agent_id=str(getattr(raw, "agent_id", "") or ""),
                    task_id=str(getattr(raw, "task_id", "") or ""),
                    parent_execution_id=str(getattr(raw, "parent_execution_id", "") or ""),
                    depends_on=tuple(
                        sorted(
                            {
                                str(dep)
                                for dep in getattr(raw, "depends_on", ()) or ()
                                if str(dep)
                            }
                        )
                    ),
                    retry_of=str(getattr(raw, "retry_of", "") or ""),
                    model=str(getattr(raw, "model", "") or ""),
                    provider=str(getattr(raw, "provider", "") or ""),
                    input_tokens=max(0, int(getattr(raw, "input_tokens", 0))),
                    output_tokens=max(0, int(getattr(raw, "output_tokens", 0))),
                    cost_micro_usd=max(0, int(getattr(raw, "cost_micro_usd", 0))),
                    latency_ms=max(0, int(getattr(raw, "latency_ms", 0))),
                    queue_wait_ms=max(0, int(getattr(raw, "queue_wait_ms", 0))),
                    status=int(getattr(raw, "status", 0)),
                    message_hashes=message_hashes,
                    input_hash=str(getattr(raw, "input_hash", "") or ""),
                    output_hash=str(getattr(raw, "output_hash", "") or ""),
                    started_at_ms=max(0, int(getattr(raw, "started_at_unix_ms", 0))),
                    ended_at_ms=max(0, int(getattr(raw, "ended_at_unix_ms", 0))),
                    order_index=index,
                )
            )
        executions.sort(key=lambda item: (item.started_at_ms, item.execution_id, item.order_index))
        self.executions = tuple(executions)
        self.by_id = {item.execution_id: item for item in self.executions}

        edges: list[EdgeInfo] = []
        for raw in getattr(graph, "edges", ()) or ():
            edge = EdgeInfo(
                from_id=str(getattr(raw, "from", "") or ""),
                to_id=str(getattr(raw, "to", "") or ""),
                type=int(getattr(raw, "type", 0)),
                origin=int(getattr(raw, "origin", 0)),
                transferred_tokens=max(0, int(getattr(raw, "transferred_tokens", 0))),
            )
            if edge.from_id and edge.to_id:
                edges.append(edge)
        edges.sort(key=lambda e: (e.from_id, e.to_id, e.type, e.origin, e.transferred_tokens))
        self.edges = tuple(edges)

        self._outgoing: dict[str, list[EdgeInfo]] = {}
        self._incoming: dict[str, list[EdgeInfo]] = {}
        for edge in self.edges:
            self._outgoing.setdefault(edge.from_id, []).append(edge)
            self._incoming.setdefault(edge.to_id, []).append(edge)

        retry_ids: set[str] = set()
        for execution in self.executions:
            if execution.retry_of or execution.status == _STATUS_RETRIED:
                retry_ids.add(execution.execution_id)
        for edge in self.edges:
            if edge.type == _EDGE_RETRY_OF and edge.to_id in self.by_id:
                retry_ids.add(edge.to_id)
        self._retry_ids = frozenset(retry_ids)
        self._retry_components = self._build_retry_components()

    def _build_retry_components(self) -> dict[str, str]:
        parent: dict[str, str] = {}

        def find(x: str) -> str:
            parent.setdefault(x, x)
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        def union(a: str, b: str) -> None:
            ra, rb = find(a), find(b)
            if ra != rb:
                if ra < rb:
                    parent[rb] = ra
                else:
                    parent[ra] = rb

        for execution in self.executions:
            if execution.retry_of and execution.retry_of in self.by_id:
                union(execution.execution_id, execution.retry_of)
        for edge in self.edges:
            if edge.type == _EDGE_RETRY_OF:
                union(edge.from_id, edge.to_id)
        roots: dict[str, str] = {}
        for execution in self.executions:
            roots[execution.execution_id] = find(execution.execution_id)
        return roots

    def outgoing(self, execution_id: str) -> list[EdgeInfo]:
        return list(self._outgoing.get(execution_id, ()))

    def incoming(self, execution_id: str) -> list[EdgeInfo]:
        return list(self._incoming.get(execution_id, ()))

    def is_retry(self, execution: ExecutionInfo) -> bool:
        return execution.execution_id in self._retry_ids

    def retry_related(self, left_id: str, right_id: str) -> bool:
        if left_id == right_id:
            return True
        try:
            return self._retry_components[left_id] == self._retry_components[right_id]
        except KeyError:
            return False

    def active_executions(self, *, include_retry: bool = True, include_passive: bool = False) -> list[ExecutionInfo]:
        out: list[ExecutionInfo] = []
        for execution in self.executions:
            if not include_passive and execution.inactive:
                continue
            if not include_retry and self.is_retry(execution):
                continue
            out.append(execution)
        return out

    def execution_ids(self) -> list[str]:
        return [item.execution_id for item in self.executions]

    def edge_between(self, left_id: str, right_id: str, *, edge_types: Iterable[int] | None = None) -> list[EdgeInfo]:
        allowed = set(edge_types) if edge_types is not None else None
        return [
            edge
            for edge in self.edges
            if edge.from_id == left_id
            and edge.to_id == right_id
            and (allowed is None or edge.type in allowed)
        ]

    def any_edge_between(self, left_id: str, right_id: str) -> list[EdgeInfo]:
        return [
            edge
            for edge in self.edges
            if (edge.from_id == left_id and edge.to_id == right_id)
            or (edge.from_id == right_id and edge.to_id == left_id)
        ]

    def declared_dependency_adjacency(self) -> dict[str, set[str]]:
        adj: dict[str, set[str]] = {item.execution_id: set() for item in self.executions}
        for execution in self.executions:
            for dep in execution.depends_on:
                if dep in adj:
                    adj[dep].add(execution.execution_id)
            if execution.retry_of and execution.retry_of in adj:
                adj[execution.retry_of].add(execution.execution_id)
        for edge in self.edges:
            if edge.inferred:
                continue
            if (
                edge.type in (_EDGE_DEPENDENCY, _EDGE_RETRY_OF)
                and edge.from_id in adj
                and edge.to_id in adj
            ):
                adj[edge.from_id].add(edge.to_id)
        return adj

    def info_transfer_adjacency(self) -> dict[str, set[str]]:
        adj: dict[str, set[str]] = {item.execution_id: set() for item in self.executions}
        for edge in self.edges:
            if (
                edge.type == _EDGE_INFO_TRANSFER
                and edge.from_id in adj
                and edge.to_id in adj
            ):
                adj[edge.from_id].add(edge.to_id)
        return adj

    def declared_ordering_adjacency(self) -> dict[str, set[str]]:
        adj: dict[str, set[str]] = {item.execution_id: set() for item in self.executions}
        for execution in self.executions:
            for dep in execution.depends_on:
                if dep in adj:
                    adj[dep].add(execution.execution_id)
            if execution.retry_of and execution.retry_of in adj:
                adj[execution.retry_of].add(execution.execution_id)
        for edge in self.edges:
            if edge.inferred:
                continue
            if (
                edge.type
                in (
                    _EDGE_DELEGATION,
                    _EDGE_DEPENDENCY,
                    _EDGE_HANDOFF,
                    _EDGE_INFO_TRANSFER,
                    _EDGE_RETRY_OF,
                )
                and edge.from_id in adj
                and edge.to_id in adj
            ):
                adj[edge.from_id].add(edge.to_id)
        return adj

    def inferred_edges_between(self, ids: Iterable[str]) -> list[EdgeInfo]:
        allowed = set(ids)
        return [
            edge
            for edge in self.edges
            if edge.inferred and edge.from_id in allowed and edge.to_id in allowed
        ]


def reachable(adjacency: dict[str, set[str]], start: str) -> set[str]:
    seen: set[str] = set()
    queue: deque[str] = deque(sorted(adjacency.get(start, set())))
    while queue:
        current = queue.popleft()
        if current in seen:
            continue
        seen.add(current)
        for nxt in sorted(adjacency.get(current, set())):
            if nxt not in seen:
                queue.append(nxt)
    return seen


def ordered_pair_reachable(adjacency: dict[str, set[str]], left: str, right: str) -> bool:
    if left == right:
        return True
    return right in reachable(adjacency, left) or left in reachable(adjacency, right)
