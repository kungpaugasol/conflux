"""Seeded synthetic workflow event-set generator with ground-truth labels."""

from __future__ import annotations

import hashlib
import hmac
import json
import random
from datetime import UTC, datetime
from typing import Any

INJECTION_TYPES = (
    "duplicate_call",
    "redundant_handoff",
    "excess_context",
    "unnecessary_sequencing",
    "bottleneck",
)
CLEAN_LABEL = "clean"
ALL_LABELS = (*INJECTION_TYPES, CLEAN_LABEL)
BOTTLENECK_VARIANTS = ("long_pole", "high_queue_wait", "retry_storm")

GENERATOR_VERSION = "workflow-generator-v1"
_ROOT_HMAC_SECRET = b"conflux-phase10-workflow-generator-root-v1"

_MODEL_RATES = {
    "fast": (1_000_000, 2_000_000, "p1"),
    "cheap": (100_000, 200_000, "p2"),
    "big": (2_000_000, 4_000_000, "p1"),
}


def _ceil_div(numerator: int, denominator: int) -> int:
    if numerator <= 0:
        return 0
    return (numerator + denominator - 1) // denominator


def _cost(model: str, input_tokens: int, output_tokens: int) -> int:
    input_rate, output_rate, _ = _MODEL_RATES.get(model, _MODEL_RATES["fast"])
    return _ceil_div(input_tokens * input_rate, 1_000_000) + _ceil_div(
        output_tokens * output_rate, 1_000_000
    )


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=UTC).isoformat().replace("+00:00", "Z")


class TenantHasher:
    """Per-tenant HMAC-SHA256 hashing; bare hashes of content are never emitted."""

    def __init__(self, tenant_id: str) -> None:
        tenant_key = hmac.new(
            _ROOT_HMAC_SECRET, tenant_id.encode("utf-8"), hashlib.sha256
        ).digest()
        self._key = tenant_key

    def digest(self, label: str) -> str:
        return hmac.new(self._key, label.encode("utf-8"), hashlib.sha256).hexdigest()


class _Builder:
    def __init__(self, *, seed: int, workflow_index: int, tenant_id: str, label: str) -> None:
        self.seed = seed
        self.workflow_index = workflow_index
        self.tenant_id = tenant_id
        self.workflow_id = f"wf-{seed}-{workflow_index:04d}"
        self.label = label
        self.rng = random.Random(seed * 1_000_003 + workflow_index * 97 + 17)
        self.hasher = TenantHasher(tenant_id)
        self.base_time = 1_700_000_000_000 + (seed % 100_000) * 1_000 + workflow_index * 10_000
        self.nodes: list[dict[str, Any]] = []
        self.edges: list[dict[str, Any]] = []
        self._next_node = 0

    def add_node(
        self,
        *,
        agent_id: str,
        task_id: str,
        start_ms: int,
        latency_ms: int,
        model: str | None = None,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        queue_wait_ms: int = 0,
        status: str = "completed",
        retry_of: str = "",
        depends_on: list[str] | None = None,
        parent_execution_id: str = "",
        input_label: str | None = None,
        output_label: str | None = None,
        message_hashes: list[dict[str, Any]] | None = None,
        execution_id: str | None = None,
        input_hash: str | None = None,
        output_hash: str | None = None,
        cost_override: int | None = None,
    ) -> dict[str, Any]:
        self._next_node += 1
        execution_id = execution_id or f"exec-{self.workflow_index}-{self._next_node:03d}"
        model = model or self.rng.choice(["fast", "fast", "cheap", "big"])
        _, _, provider = _MODEL_RATES.get(model, _MODEL_RATES["fast"])
        input_tokens = (
            self.rng.randint(260, 520) if input_tokens is None else max(0, int(input_tokens))
        )
        output_tokens = (
            self.rng.randint(90, 180) if output_tokens is None else max(0, int(output_tokens))
        )
        latency_ms = max(0, int(latency_ms))
        if message_hashes is None:
            message_hashes = [
                {
                    "hash": self.hasher.digest(f"{self.workflow_id}:{execution_id}:system"),
                    "tokens": self.rng.randint(8, 18),
                }
            ]
        node = {
            "execution_id": execution_id,
            "workflow_id": self.workflow_id,
            "agent_id": agent_id,
            "task_id": task_id,
            "parent_execution_id": parent_execution_id,
            "depends_on": sorted(set(depends_on or [])),
            "retry_of": retry_of,
            "model": model,
            "provider": provider,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cost_micro_usd": (
                _cost(model, input_tokens, output_tokens)
                if cost_override is None
                else max(0, int(cost_override))
            ),
            "latency_ms": latency_ms,
            "queue_wait_ms": max(0, int(queue_wait_ms)),
            "status": status,
            "message_hashes": list(message_hashes),
            "input_hash": input_hash
            or self.hasher.digest(f"{self.workflow_id}:{input_label or execution_id}:input"),
            "output_hash": output_hash
            or self.hasher.digest(f"{self.workflow_id}:{output_label or execution_id}:output"),
            "started_at_unix_ms": max(0, int(start_ms)),
            "ended_at_unix_ms": max(0, int(start_ms) + latency_ms),
        }
        self.nodes.append(node)
        return node

    def add_edge(
        self,
        from_id: str,
        to_id: str,
        edge_type: str = "dependency",
        *,
        origin: str = "declared",
        transferred_tokens: int = 0,
    ) -> None:
        self.edges.append(
            {
                "from": from_id,
                "to": to_id,
                "type": edge_type,
                "origin": origin,
                "transferred_tokens": max(0, int(transferred_tokens)),
            }
        )

    def node_by_id(self, execution_id: str) -> dict[str, Any]:
        for node in self.nodes:
            if node["execution_id"] == execution_id:
                return node
        raise KeyError(execution_id)

    def descendants(self, start_id: str) -> set[str]:
        adjacency: dict[str, set[str]] = {}
        for edge in self.edges:
            if edge["type"] in ("retry_of", "conditional"):
                continue
            adjacency.setdefault(edge["from"], set()).add(edge["to"])
        seen: set[str] = set()
        stack = list(adjacency.get(start_id, set()))
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            stack.extend(adjacency.get(current, set()) - seen)
        return seen


def _build_clean_base(builder: _Builder) -> tuple[str, list[str]]:
    rng = builder.rng
    if builder.label in ("redundant_handoff", "bottleneck"):
        shape = "chain"
    else:
        shape = rng.choice(["chain", "fanout", "conditional"])
    if shape == "chain":
        count = rng.randint(4, 6)
        cursor = builder.base_time
        ids: list[str] = []
        for index in range(count):
            latency = rng.randint(180, 300)
            node = builder.add_node(
                agent_id=f"agent-{index}",
                task_id=f"task-{index}",
                start_ms=cursor,
                latency_ms=latency,
                queue_wait_ms=rng.randint(0, 12),
            )
            ids.append(node["execution_id"])
            if index > 0:
                edge_type = "dependency" if index % 2 == 1 else "info_transfer"
                builder.add_edge(
                    ids[index - 1],
                    node["execution_id"],
                    edge_type,
                    transferred_tokens=rng.randint(40, 120),
                )
            cursor += latency + rng.randint(0, 12)
        return shape, ids
    if shape == "fanout":
        root_latency = rng.randint(180, 260)
        root = builder.add_node(
            agent_id="agent-root",
            task_id="task-root",
            start_ms=builder.base_time,
            latency_ms=root_latency,
            queue_wait_ms=rng.randint(0, 12),
        )
        worker_start = builder.base_time + root_latency
        workers = []
        for index in range(rng.randint(2, 4)):
            latency = rng.randint(180, 280)
            worker = builder.add_node(
                agent_id=f"agent-worker-{index}",
                task_id=f"task-worker-{index}",
                start_ms=worker_start,
                latency_ms=latency,
                depends_on=[root["execution_id"]],
                queue_wait_ms=rng.randint(0, 12),
            )
            builder.add_edge(root["execution_id"], worker["execution_id"], "dependency")
            workers.append(worker)
        join_start = max(worker["ended_at_unix_ms"] for worker in workers)
        join = builder.add_node(
            agent_id="agent-join",
            task_id="task-join",
            start_ms=join_start,
            latency_ms=rng.randint(180, 240),
            depends_on=[worker["execution_id"] for worker in workers],
            queue_wait_ms=rng.randint(0, 12),
        )
        for worker in workers:
            builder.add_edge(worker["execution_id"], join["execution_id"], "dependency")
        return shape, [
            root["execution_id"],
            *[worker["execution_id"] for worker in workers],
            join["execution_id"],
        ]
    root_latency = rng.randint(180, 240)
    root = builder.add_node(
        agent_id="agent-root",
        task_id="task-root",
        start_ms=builder.base_time,
        latency_ms=root_latency,
        queue_wait_ms=rng.randint(0, 12),
    )
    branch_start = builder.base_time + root_latency
    completed_latency = rng.randint(180, 260)
    completed = builder.add_node(
        agent_id="agent-completed",
        task_id="task-completed",
        start_ms=branch_start,
        latency_ms=completed_latency,
        depends_on=[root["execution_id"]],
        queue_wait_ms=rng.randint(0, 12),
    )
    conditional = builder.add_node(
        agent_id="agent-conditional",
        task_id="task-conditional",
        start_ms=branch_start,
        latency_ms=0,
        input_tokens=0,
        output_tokens=0,
        status=rng.choice(["conditional", "skipped"]),
        depends_on=[root["execution_id"]],
    )
    join = builder.add_node(
        agent_id="agent-join",
        task_id="task-join",
        start_ms=branch_start + completed_latency,
        latency_ms=rng.randint(180, 240),
        depends_on=[completed["execution_id"]],
        queue_wait_ms=rng.randint(0, 12),
    )
    builder.add_edge(root["execution_id"], completed["execution_id"], "dependency")
    builder.add_edge(root["execution_id"], conditional["execution_id"], "conditional")
    builder.add_edge(completed["execution_id"], join["execution_id"], "dependency")
    builder.add_edge(conditional["execution_id"], join["execution_id"], "conditional")
    return shape, [
        root["execution_id"],
        completed["execution_id"],
        conditional["execution_id"],
        join["execution_id"],
    ]


def _inject_duplicate_call(builder: _Builder, _base_ids: list[str]) -> list[str]:
    outgoing = {edge["from"] for edge in builder.edges}
    leaves = [node for node in builder.nodes if node["execution_id"] not in outgoing]
    base = builder.rng.choice(leaves or builder.nodes)
    incoming = [edge for edge in builder.edges if edge["to"] == base["execution_id"]]
    depends_on = sorted({*base["depends_on"], *(edge["from"] for edge in incoming)})
    duplicate = builder.add_node(
        agent_id=base["agent_id"],
        task_id=f"{base['task_id']}-duplicate",
        start_ms=base["started_at_unix_ms"],
        latency_ms=base["latency_ms"],
        model=base["model"],
        input_tokens=base["input_tokens"],
        output_tokens=base["output_tokens"],
        queue_wait_ms=base["queue_wait_ms"],
        status="completed",
        depends_on=depends_on,
        input_hash=base["input_hash"],
        output_label=f"{base['execution_id']}:duplicate-output",
        message_hashes=base["message_hashes"],
    )
    for edge in incoming:
        builder.add_edge(
            edge["from"],
            duplicate["execution_id"],
            edge["type"],
            transferred_tokens=edge["transferred_tokens"],
        )
    return [base["execution_id"], duplicate["execution_id"]]


def _inject_redundant_handoff(builder: _Builder, _base_ids: list[str]) -> list[str]:
    candidates = [
        edge
        for edge in builder.edges
        if edge["type"] in ("dependency", "info_transfer", "handoff")
        and builder.node_by_id(edge["from"])["status"] not in ("conditional", "skipped")
        and builder.node_by_id(edge["to"])["status"] not in ("conditional", "skipped")
    ]
    if not candidates:
        raise RuntimeError("no handoff edge available")
    edge = builder.rng.choice(candidates)
    from_id, to_id = edge["from"], edge["to"]
    source = builder.node_by_id(from_id)
    target = builder.node_by_id(to_id)
    removed = [
        item
        for item in builder.edges
        if item["from"] == from_id and item["to"] == to_id
    ]
    builder.edges = [
        item for item in builder.edges if not (item["from"] == from_id and item["to"] == to_id)
    ]
    start_ms = source["ended_at_unix_ms"]
    latency = builder.rng.randint(40, 80)
    pass_hash = builder.hasher.digest(
        f"{builder.workflow_id}:{from_id}:{to_id}:pass-through"
    )
    middle = builder.add_node(
        agent_id=f"agent-passthrough-{builder._next_node + 1}",
        task_id="task-passthrough",
        start_ms=start_ms,
        latency_ms=latency,
        model=source["model"],
        input_tokens=target["input_tokens"],
        output_tokens=8,
        depends_on=[from_id],
        input_hash=pass_hash,
        output_hash=pass_hash,
        status="completed",
    )
    middle_id = middle["execution_id"]
    delta = middle["ended_at_unix_ms"] - target["started_at_unix_ms"]
    if delta > 0:
        for node_id in {to_id} | builder.descendants(to_id):
            node = builder.node_by_id(node_id)
            node["started_at_unix_ms"] += delta
            node["ended_at_unix_ms"] += delta
    target["depends_on"] = sorted({*target["depends_on"], middle_id})
    if from_id in target["depends_on"]:
        target["depends_on"] = [item for item in target["depends_on"] if item != from_id]
    new_types = {edge["type"] for edge in removed if edge["type"] in ("dependency", "info_transfer")}
    new_types.add("info_transfer")
    for edge_type in ("handoff", *sorted(new_types)):
        builder.add_edge(from_id, middle_id, edge_type, transferred_tokens=target["input_tokens"])
        builder.add_edge(middle_id, to_id, edge_type, transferred_tokens=8)
    return [from_id, middle_id, to_id]


def _inject_excess_context(builder: _Builder, _base_ids: list[str]) -> list[str]:
    active = [
        node
        for node in builder.nodes
        if node["status"] not in ("conditional", "skipped", "cancelled")
    ]
    if len(active) < 2:
        raise RuntimeError("need at least two executions for excess context")
    chosen = builder.rng.sample(active, min(len(active), builder.rng.choice([2, 3])))
    tokens = builder.rng.randint(320, 520)
    shared_hash = builder.hasher.digest(f"{builder.workflow_id}:shared-context")
    for node in chosen:
        node["message_hashes"].append({"hash": shared_hash, "tokens": tokens})
    return [node["execution_id"] for node in chosen]


def _inject_unnecessary_sequencing(builder: _Builder, _base_ids: list[str]) -> list[str]:
    builder.nodes.clear()
    builder.edges.clear()
    cursor = builder.base_time
    ids: list[str] = []
    for index in range(builder.rng.randint(2, 3)):
        latency = builder.rng.randint(180, 260)
        node = builder.add_node(
            agent_id=f"agent-seq-{index}",
            task_id=f"task-seq-{index}",
            start_ms=cursor,
            latency_ms=latency,
            queue_wait_ms=builder.rng.randint(0, 10),
        )
        ids.append(node["execution_id"])
        cursor += latency + builder.rng.randint(5, 15)
    return ids


def _shift_subtree(builder: _Builder, start_id: str, delta: int) -> None:
    if delta <= 0:
        return
    for node_id in {start_id} | builder.descendants(start_id):
        node = builder.node_by_id(node_id)
        node["started_at_unix_ms"] += delta
        node["ended_at_unix_ms"] += delta


def _inject_bottleneck(builder: _Builder, _base_ids: list[str]) -> list[str]:
    variant = builder.rng.choice(BOTTLENECK_VARIANTS)
    builder.bottleneck_variant = variant
    if variant == "retry_storm":
        target = builder.rng.choice(
            [node for node in builder.nodes if node["status"] == "completed"] or builder.nodes
        )
        previous = target
        retry_ids: list[str] = []
        cursor = max(node["ended_at_unix_ms"] for node in builder.nodes)
        for index in range(3):
            latency = builder.rng.randint(180, 260)
            retry = builder.add_node(
                agent_id=target["agent_id"],
                task_id=target["task_id"],
                start_ms=cursor,
                latency_ms=latency,
                model=target["model"],
                input_tokens=target["input_tokens"],
                output_tokens=target["output_tokens"],
                status="retried",
                retry_of=previous["execution_id"],
                input_hash=target["input_hash"],
                output_label=f"{target['execution_id']}:retry-output-{index}",
                message_hashes=target["message_hashes"],
            )
            builder.add_edge(previous["execution_id"], retry["execution_id"], "retry_of")
            retry_ids.append(retry["execution_id"])
            previous = retry
            cursor += latency + 5
        return [target["execution_id"], *retry_ids]
    candidates = [
        node
        for node in builder.nodes
        if node["status"] not in ("conditional", "skipped") and node["latency_ms"] > 0
    ]
    target = builder.rng.choice(candidates[1:-1] if len(candidates) > 2 else candidates)
    old_latency = target["latency_ms"]
    if variant == "long_pole":
        new_latency = max(1600, old_latency * 8)
        target["latency_ms"] = new_latency
        target["queue_wait_ms"] = builder.rng.randint(0, 10)
    else:
        target["queue_wait_ms"] = 2000
        new_latency = old_latency + 2000
        target["latency_ms"] = new_latency
        target["queue_wait_ms"] = 2000
    target["ended_at_unix_ms"] = target["started_at_unix_ms"] + new_latency
    _shift_subtree(builder, target["execution_id"], new_latency - old_latency)
    return [target["execution_id"]]


def _add_noise(
    builder: _Builder,
    noise_probability: float,
    protected_ids: set[str],
    noise_enabled: bool,
) -> list[str]:
    if not noise_enabled:
        return []
    rng = builder.rng
    chosen: list[str] = []
    candidates = [
        node
        for node in builder.nodes
        if node["execution_id"] not in protected_ids
        and node["status"] not in ("conditional", "skipped", "cancelled")
        and not node["retry_of"]
    ]
    if rng.random() < noise_probability and candidates:
        target = rng.choice(candidates)
        latency = max(20, min(280, target["latency_ms"] or 120))
        cursor = max(node["ended_at_unix_ms"] for node in builder.nodes)
        retry = builder.add_node(
            agent_id=target["agent_id"],
            task_id=target["task_id"],
            start_ms=cursor,
            latency_ms=latency,
            model=target["model"],
            input_tokens=target["input_tokens"],
            output_tokens=target["output_tokens"],
            status="retried",
            retry_of=target["execution_id"],
            input_hash=target["input_hash"],
            output_label=f"{target['execution_id']}:noise-retry-output",
            message_hashes=target["message_hashes"],
        )
        builder.add_edge(target["execution_id"], retry["execution_id"], "retry_of")
        chosen.append("retry")
    failure_candidates = [
        node
        for node in builder.nodes
        if node["execution_id"] not in protected_ids
        and node["status"] == "completed"
        and not node["retry_of"]
    ]
    if rng.random() < noise_probability and failure_candidates:
        rng.choice(failure_candidates)["status"] = "failed"
        chosen.append("failure")
    if rng.random() < noise_probability and builder.nodes:
        source_candidates = [
            node
            for node in builder.nodes
            if node["execution_id"] not in protected_ids
            and node["status"] not in ("conditional", "skipped", "cancelled")
        ]
        if source_candidates:
            source = rng.choice(source_candidates)
            conditional = builder.add_node(
                agent_id=f"agent-noise-conditional-{builder._next_node + 1}",
                task_id="task-noise-conditional",
                start_ms=source["ended_at_unix_ms"],
                latency_ms=0,
                input_tokens=0,
                output_tokens=0,
                status=rng.choice(["conditional", "skipped"]),
                depends_on=[source["execution_id"]],
            )
            builder.add_edge(source["execution_id"], conditional["execution_id"], "conditional")
            chosen.append("conditional_branch")
    return chosen


def _graph_hash(graph: dict[str, Any]) -> str:
    payload = {
        "workflow": graph["workflow"],
        "executions": graph["executions"],
        "edges": graph["edges"],
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _serialize_graph(builder: _Builder) -> dict[str, Any]:
    executions = sorted(
        builder.nodes,
        key=lambda item: (item["started_at_unix_ms"], item["execution_id"]),
    )
    edges = sorted(
        builder.edges,
        key=lambda item: (
            item["from"],
            item["to"],
            item["type"],
            item["origin"],
            item["transferred_tokens"],
        ),
    )
    created = min((item["started_at_unix_ms"] for item in executions), default=builder.base_time)
    updated = max((item["ended_at_unix_ms"] for item in executions), default=created)
    graph = {
        "workflow": {
            "tenant_id": builder.tenant_id,
            "workflow_id": builder.workflow_id,
            "status": "completed",
            "created_at_unix_ms": created,
            "updated_at_unix_ms": updated,
            "truncated": False,
        },
        "executions": [
            {
                "execution_id": item["execution_id"],
                "workflow_id": item["workflow_id"],
                "agent_id": item["agent_id"],
                "task_id": item["task_id"],
                "parent_execution_id": item["parent_execution_id"],
                "depends_on": item["depends_on"],
                "retry_of": item["retry_of"],
                "model": item["model"],
                "provider": item["provider"],
                "input_tokens": item["input_tokens"],
                "output_tokens": item["output_tokens"],
                "cost_micro_usd": item["cost_micro_usd"],
                "latency_ms": item["latency_ms"],
                "queue_wait_ms": item["queue_wait_ms"],
                "status": item["status"],
                "message_hashes": item["message_hashes"],
                "input_hash": item["input_hash"],
                "output_hash": item["output_hash"],
                "started_at_unix_ms": item["started_at_unix_ms"],
                "ended_at_unix_ms": item["ended_at_unix_ms"],
            }
            for item in executions
        ],
        "edges": edges,
        "input_graph_hash": "",
    }
    graph["input_graph_hash"] = _graph_hash(graph)
    return graph


def _serialize_events(builder: _Builder, graph: dict[str, Any]) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    counter = 0

    def next_id(prefix: str) -> str:
        nonlocal counter
        counter += 1
        return f"{prefix}-{builder.workflow_index}-{counter:04d}"

    for item in graph["executions"]:
        events.append(
            {
                "event_id": next_id("evt-start"),
                "event_type": "execution.start",
                "workflow_id": builder.workflow_id,
                "execution_id": item["execution_id"],
                "task_id": item["task_id"],
                "agent_id": item["agent_id"],
                "status": "running",
                "timestamp": _iso(item["started_at_unix_ms"]),
                "started_at": _iso(item["started_at_unix_ms"]),
            }
        )
    for item in graph["executions"]:
        events.append(
            {
                "event_id": next_id("evt-end"),
                "event_type": "execution.end",
                "workflow_id": builder.workflow_id,
                "execution_id": item["execution_id"],
                "task_id": item["task_id"],
                "agent_id": item["agent_id"],
                "parent_execution_id": item["parent_execution_id"],
                "retry_of": item["retry_of"],
                "depends_on": item["depends_on"],
                "model": item["model"],
                "provider": item["provider"],
                "input_tokens": item["input_tokens"],
                "output_tokens": item["output_tokens"],
                "cost_micro_usd": item["cost_micro_usd"],
                "latency_ms": item["latency_ms"],
                "queue_wait_ms": item["queue_wait_ms"],
                "status": item["status"],
                "message_hashes": item["message_hashes"],
                "input_hash": item["input_hash"],
                "output_hash": item["output_hash"],
                "timestamp": _iso(item["ended_at_unix_ms"]),
                "started_at": _iso(item["started_at_unix_ms"]),
                "ended_at": _iso(item["ended_at_unix_ms"]),
            }
        )
    for edge in graph["edges"]:
        events.append(
            {
                "event_id": next_id("evt-edge"),
                "event_type": "edge",
                "workflow_id": builder.workflow_id,
                "timestamp": _iso(graph["workflow"]["updated_at_unix_ms"]),
                "edge": {
                    "from": edge["from"],
                    "to": edge["to"],
                    "type": edge["type"],
                    "origin": edge["origin"],
                    "transferred_tokens": edge["transferred_tokens"],
                },
            }
        )
    events.append(
        {
            "event_id": next_id("evt-complete"),
            "event_type": "workflow.complete",
            "workflow_id": builder.workflow_id,
            "status": "completed",
            "timestamp": _iso(graph["workflow"]["updated_at_unix_ms"]),
        }
    )
    return events


def generate_workflow(
    seed: int,
    *,
    workflow_index: int = 0,
    label: str = CLEAN_LABEL,
    tenant_id: str = "tenant-a",
    noise: bool = True,
    noise_probability: float = 0.55,
) -> dict[str, Any]:
    if label not in ALL_LABELS:
        raise ValueError(f"unknown label: {label!r}")
    builder = _Builder(
        seed=int(seed),
        workflow_index=int(workflow_index),
        tenant_id=tenant_id,
        label=label,
    )
    builder.bottleneck_variant = None
    shape, base_ids = _build_clean_base(builder)
    target_ids: list[str] = []
    protected: set[str] = set()
    if label == "duplicate_call":
        target_ids = _inject_duplicate_call(builder, base_ids)
    elif label == "redundant_handoff":
        target_ids = _inject_redundant_handoff(builder, base_ids)
        protected |= {target_ids[1]} if len(target_ids) > 1 else set()
    elif label == "excess_context":
        target_ids = _inject_excess_context(builder, base_ids)
    elif label == "unnecessary_sequencing":
        target_ids = _inject_unnecessary_sequencing(builder, base_ids)
        shape = "independent_serial"
    elif label == "bottleneck":
        target_ids = _inject_bottleneck(builder, base_ids)
    noise_events = _add_noise(
        builder,
        max(0.0, min(1.0, float(noise_probability))),
        protected,
        noise,
    )
    graph = _serialize_graph(builder)
    events = _serialize_events(builder, graph)
    is_clean = label == CLEAN_LABEL
    record: dict[str, Any] = {
        "workflow_id": builder.workflow_id,
        "tenant_id": tenant_id,
        "seed": int(seed),
        "workflow_index": int(workflow_index),
        "label": label,
        "ground_truth": {
            "clean": is_clean,
            "injected": [] if is_clean else [label],
            "noise": noise_events,
            "target_execution_ids": sorted(set(target_ids)),
            "bottleneck_variant": builder.bottleneck_variant,
            "shape": shape,
        },
        "graph": graph,
        "events": events,
        "generator_version": GENERATOR_VERSION,
    }
    return record


def generate_suite(
    seed: int = 20261220,
    count: int = 600,
    *,
    noise: bool = True,
    noise_probability: float = 0.55,
    tenant_cycle: bool = True,
) -> list[dict[str, Any]]:
    if count < 1:
        return []
    base = count // len(ALL_LABELS)
    remainder = count % len(ALL_LABELS)
    label_counts = {
        label: base + (1 if index < remainder else 0)
        for index, label in enumerate(ALL_LABELS)
    }
    labels: list[str] = []
    for label in ALL_LABELS:
        labels.extend([label] * label_counts[label])
    shuffler = random.Random(int(seed) * 7919 + count)
    shuffler.shuffle(labels)
    tenants = ["tenant-a", "tenant-b", "tenant-c"] if tenant_cycle else ["tenant-a"]
    workflows: list[dict[str, Any]] = []
    for index, label in enumerate(labels):
        workflows.append(
            generate_workflow(
                seed,
                workflow_index=index,
                label=label,
                tenant_id=tenants[index % len(tenants)],
                noise=noise,
                noise_probability=noise_probability,
            )
        )
    return workflows


class WorkflowGenerator:
    def __init__(self, seed: int = 20261220) -> None:
        self.seed = int(seed)

    def generate(
        self,
        *,
        workflow_index: int = 0,
        label: str = CLEAN_LABEL,
        tenant_id: str = "tenant-a",
        noise: bool = True,
        noise_probability: float = 0.55,
    ) -> dict[str, Any]:
        return generate_workflow(
            self.seed,
            workflow_index=workflow_index,
            label=label,
            tenant_id=tenant_id,
            noise=noise,
            noise_probability=noise_probability,
        )

    def generate_suite(
        self,
        count: int = 600,
        **kwargs: Any,
    ) -> list[dict[str, Any]]:
        return generate_suite(self.seed, count, **kwargs)
