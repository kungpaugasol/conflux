"""Shared deterministic evidence and finding records."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


def sanitize_label(value: object, max_chars: int = 64) -> str:
    """Bound and sanitize an opaque metadata string without interpreting it."""
    text = "" if value is None else str(value)
    cleaned = "".join(
        ch if (ch.isprintable() and ch not in "\r\n\t") else " " for ch in text
    ).strip()
    if max_chars > 0 and len(cleaned) > max_chars:
        cleaned = cleaned[:max_chars]
    return cleaned


@dataclass(frozen=True)
class RuleFinding:
    rule_id: str
    rule_family: str
    code: str
    severity: str
    subject_id: str
    message: str
    evidence_cost_micro_usd: int = 0
    evidence_latency_ms: int = 0
    execution_ids: tuple[str, ...] = ()
    edge_ids: tuple[str, ...] = ()
    metrics: tuple[tuple[str, int], ...] = ()
    data: Mapping[str, Any] = field(default_factory=dict, compare=False, repr=False)

    @property
    def finding_id(self) -> str:
        raw = json.dumps(
            {
                "rule_id": self.rule_id,
                "code": self.code,
                "subject_id": self.subject_id,
                "execution_ids": list(self.execution_ids),
                "edge_ids": list(self.edge_ids),
                "metrics": list(self.metrics),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
        return f"{self.rule_family}-{self.code}-{digest}"

    def evidence_text(self, max_label_chars: int = 64, max_items: int = 64) -> str:
        execs = [sanitize_label(item, max_label_chars) for item in self.execution_ids[:max_items]]
        edges = [sanitize_label(item, max_label_chars * 2) for item in self.edge_ids[:max_items]]
        metrics = [f"{key}={int(value)}" for key, value in self.metrics]
        parts = [
            f"execution_ids={','.join(execs)}",
            f"edges={','.join(edges)}",
            f"metrics={','.join(metrics)}",
        ]
        return "evidence[" + "; ".join(parts) + "]"

    def render_message(self, max_label_chars: int = 64, max_items: int = 64) -> str:
        base = sanitize_label(self.message, 400)
        return f"{base} {self.evidence_text(max_label_chars, max_items)}"


def format_execution_evidence(
    execution_ids: list[str] | tuple[str, ...], max_chars: int = 128, max_items: int = 64
) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for execution_id in execution_ids:
        if len(out) >= max_items:
            break
        safe = sanitize_label(execution_id, max_chars)
        item = f"execution:{safe}"
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out
