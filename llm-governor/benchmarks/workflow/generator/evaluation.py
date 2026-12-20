"""Detector precision/recall/false-positive evaluation over synthetic workflows."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

SERVICE_ROOT = Path(__file__).resolve().parents[3] / "services" / "workflow-intelligence"
if str(SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVICE_ROOT))

from analysis.config import RulesConfig, coerce_config
from analysis.pricing import DEFAULT_PRICING, PricingTable
from analysis.runner import run_rules
from workflow.v1 import workflow_pb2

from .generator import (
    CLEAN_LABEL,
    INJECTION_TYPES,
    generate_suite,
)

RECALL_TARGET = 0.95
CLEAN_FP_TARGET = 0.05
DEFAULT_EVAL_SEED = 20261220
DEFAULT_EVAL_COUNT = 600

_STATUS_PB = {
    "pending": workflow_pb2.EXECUTION_STATUS_PENDING,
    "running": workflow_pb2.EXECUTION_STATUS_RUNNING,
    "completed": workflow_pb2.EXECUTION_STATUS_COMPLETED,
    "failed": workflow_pb2.EXECUTION_STATUS_FAILED,
    "skipped": workflow_pb2.EXECUTION_STATUS_SKIPPED,
    "conditional": workflow_pb2.EXECUTION_STATUS_CONDITIONAL,
    "retried": workflow_pb2.EXECUTION_STATUS_RETRIED,
    "cancelled": workflow_pb2.EXECUTION_STATUS_CANCELLED,
    "timed_out": workflow_pb2.EXECUTION_STATUS_TIMED_OUT,
}
_WORKFLOW_STATUS_PB = {
    "created": workflow_pb2.WORKFLOW_STATUS_CREATED,
    "running": workflow_pb2.WORKFLOW_STATUS_RUNNING,
    "completed": workflow_pb2.WORKFLOW_STATUS_COMPLETED,
    "failed": workflow_pb2.WORKFLOW_STATUS_FAILED,
    "cancelled": workflow_pb2.WORKFLOW_STATUS_CANCELLED,
    "timed_out": workflow_pb2.WORKFLOW_STATUS_TIMED_OUT,
}
_EDGE_PB = {
    "unspecified": workflow_pb2.EDGE_TYPE_UNSPECIFIED,
    "delegation": workflow_pb2.EDGE_TYPE_DELEGATION,
    "dependency": workflow_pb2.EDGE_TYPE_DEPENDENCY,
    "handoff": workflow_pb2.EDGE_TYPE_HANDOFF,
    "info_transfer": workflow_pb2.EDGE_TYPE_INFO_TRANSFER,
    "retry_of": workflow_pb2.EDGE_TYPE_RETRY_OF,
    "conditional": workflow_pb2.EDGE_TYPE_CONDITIONAL,
}
_ORIGIN_PB = {
    "unspecified": workflow_pb2.EDGE_ORIGIN_UNSPECIFIED,
    "declared": workflow_pb2.EDGE_ORIGIN_DECLARED,
    "inferred": workflow_pb2.EDGE_ORIGIN_INFERRED,
}

FAMILY_BY_LABEL = {
    "duplicate_call": "duplication",
    "excess_context": "duplication",
    "redundant_handoff": "handoffs",
    "unnecessary_sequencing": "dependencies",
    "bottleneck": "bottlenecks",
}


def graph_record_to_proto(graph: dict[str, Any]) -> workflow_pb2.WorkflowGraph:
    workflow_raw = graph.get("workflow", {})
    workflow = workflow_pb2.Workflow(
        tenant_id=str(workflow_raw.get("tenant_id", "")),
        workflow_id=str(workflow_raw.get("workflow_id", "")),
        status=_WORKFLOW_STATUS_PB.get(str(workflow_raw.get("status", "")), 0),
        created_at_unix_ms=int(workflow_raw.get("created_at_unix_ms", 0)),
        updated_at_unix_ms=int(workflow_raw.get("updated_at_unix_ms", 0)),
        truncated=bool(workflow_raw.get("truncated", False)),
    )
    executions = []
    for raw in graph.get("executions", []):
        item = workflow_pb2.AgentExecution(
            execution_id=str(raw.get("execution_id", "")),
            workflow_id=str(raw.get("workflow_id", "")),
            agent_id=str(raw.get("agent_id", "")),
            task_id=str(raw.get("task_id", "")),
            parent_execution_id=str(raw.get("parent_execution_id", "")),
            depends_on=[str(dep) for dep in raw.get("depends_on", [])],
            retry_of=str(raw.get("retry_of", "")),
            model=str(raw.get("model", "")),
            provider=str(raw.get("provider", "")),
            input_tokens=int(raw.get("input_tokens", 0)),
            output_tokens=int(raw.get("output_tokens", 0)),
            cost_micro_usd=int(raw.get("cost_micro_usd", 0)),
            latency_ms=int(raw.get("latency_ms", 0)),
            queue_wait_ms=int(raw.get("queue_wait_ms", 0)),
            status=_STATUS_PB.get(str(raw.get("status", "")), 0),
            input_hash=str(raw.get("input_hash", "")),
            output_hash=str(raw.get("output_hash", "")),
            started_at_unix_ms=int(raw.get("started_at_unix_ms", 0)),
            ended_at_unix_ms=int(raw.get("ended_at_unix_ms", 0)),
        )
        for msg in raw.get("message_hashes", []):
            item.message_hashes.append(
                workflow_pb2.MessageHash(
                    hash=str(msg.get("hash", "")),
                    tokens=int(msg.get("tokens", 0)),
                )
            )
        executions.append(item)
    edges = []
    for raw in graph.get("edges", []):
        edge = workflow_pb2.Edge(
            to=str(raw.get("to", "")),
            type=_EDGE_PB.get(str(raw.get("type", "")), 0),
            origin=_ORIGIN_PB.get(str(raw.get("origin", "")), 0),
            transferred_tokens=int(raw.get("transferred_tokens", 0)),
        )
        setattr(edge, "from", str(raw.get("from", "")))
        edges.append(edge)
    return workflow_pb2.WorkflowGraph(
        workflow=workflow,
        executions=executions,
        edges=edges,
        input_graph_hash=str(graph.get("input_graph_hash", "")),
    )


def _matches_label(label: str, family: str, code: str) -> bool:
    if label == "duplicate_call":
        return code == "duplicate_call"
    if label == "excess_context":
        return code == "excess_context"
    if label == "redundant_handoff":
        return family == "handoffs"
    if label == "unnecessary_sequencing":
        return code == "unnecessary_sequencing"
    if label == "bottleneck":
        return family == "bottlenecks"
    return False


def _safe_ratio(numerator: int, denominator: int) -> float:
    if denominator == 0:
        return 0.0
    return round(numerator / denominator, 4)


def evaluate_workflows(
    workflows: list[dict[str, Any]],
    *,
    config: RulesConfig | Any | None = None,
    pricing: PricingTable | None = None,
) -> dict[str, Any]:
    cfg = coerce_config(config)
    table = pricing or DEFAULT_PRICING
    families = ["duplication", "handoffs", "dependencies", "bottlenecks"]
    family_stats = {
        family: {"positives": 0, "predicted": 0, "tp": 0, "fp": 0, "fn": 0, "clean_fp": 0}
        for family in families
    }
    type_stats = {
        label: {
            "positives": 0,
            "predicted": 0,
            "tp": 0,
            "fp": 0,
            "fn": 0,
            "clean_fp": 0,
        }
        for label in INJECTION_TYPES
    }
    clean_total = 0
    clean_any_fp = 0
    total_findings = 0
    for record in workflows:
        graph = graph_record_to_proto(record["graph"])
        view, findings = run_rules(graph, cfg, table)
        del view
        total_findings += len(findings)
        predicted_families = {finding.rule_family for finding in findings}
        predicted_codes = {(finding.rule_family, finding.code) for finding in findings}
        truth = record.get("ground_truth", {})
        is_clean = bool(truth.get("clean", record.get("label") == CLEAN_LABEL))
        injected = list(truth.get("injected", []))
        if is_clean:
            clean_total += 1
            if findings:
                clean_any_fp += 1
        positive_families = {FAMILY_BY_LABEL[label] for label in injected if label in FAMILY_BY_LABEL}
        for family in families:
            stats = family_stats[family]
            positive = family in positive_families
            predicted = family in predicted_families
            if positive:
                stats["positives"] += 1
            if predicted:
                stats["predicted"] += 1
            if positive and predicted:
                stats["tp"] += 1
            elif not positive and predicted:
                stats["fp"] += 1
            elif positive and not predicted:
                stats["fn"] += 1
            if is_clean and predicted:
                stats["clean_fp"] += 1
        for label in INJECTION_TYPES:
            stats = type_stats[label]
            positive = label in injected
            predicted = any(
                _matches_label(label, family, code) for family, code in predicted_codes
            )
            if positive:
                stats["positives"] += 1
            if predicted:
                stats["predicted"] += 1
            if positive and predicted:
                stats["tp"] += 1
            elif not positive and predicted:
                stats["fp"] += 1
            elif positive and not predicted:
                stats["fn"] += 1
            if is_clean and predicted:
                stats["clean_fp"] += 1

    rule_report: dict[str, Any] = {}
    for family, stats in family_stats.items():
        rule_report[family] = {
            **stats,
            "precision": _safe_ratio(stats["tp"], stats["predicted"]),
            "recall": _safe_ratio(stats["tp"], stats["positives"]),
            "clean_fp_rate": _safe_ratio(stats["clean_fp"], clean_total),
        }
    type_report: dict[str, Any] = {}
    for label, stats in type_stats.items():
        type_report[label] = {
            **stats,
            "precision": _safe_ratio(stats["tp"], stats["predicted"]),
            "recall": _safe_ratio(stats["tp"], stats["positives"]),
            "clean_fp_rate": _safe_ratio(stats["clean_fp"], clean_total),
        }
    clean_fp_rate = _safe_ratio(clean_any_fp, clean_total)
    targets = {
        "recall_per_injected_type": RECALL_TARGET,
        "clean_workflow_fp_rate": CLEAN_FP_TARGET,
    }
    target_check = {
        "recall_all_types_pass": all(
            stats["recall"] >= RECALL_TARGET for stats in type_report.values()
        ),
        "clean_fp_rate_pass": clean_fp_rate <= CLEAN_FP_TARGET,
    }
    return {
        "suite": {
            "workflow_count": len(workflows),
            "clean_count": clean_total,
            "generator_version": workflows[0].get("generator_version") if workflows else None,
        },
        "targets": targets,
        "target_check": target_check,
        "rules": rule_report,
        "injected_types": type_report,
        "clean_workflows": {
            "count": clean_total,
            "workflows_with_any_finding": clean_any_fp,
            "false_positive_rate": clean_fp_rate,
        },
        "total_findings": total_findings,
    }


def render_markdown(report: dict[str, Any], *, seed: int, count: int) -> str:
    lines = [
        "# Phase 10 Workflow Detector Evaluation",
        "",
        "Targets stated before running the fixed evaluation seeds:",
        f"- Recall >= {report['targets']['recall_per_injected_type']:.2f} per injected inefficiency type",
        f"- Clean-workflow false-positive rate <= {report['targets']['clean_workflow_fp_rate']:.2f}",
        "",
        f"- Seed: `{seed}`",
        f"- Workflow count: `{count}` (clean workflows: `{report['suite']['clean_count']}`)",
        f"- Generator version: `{report['suite']['generator_version']}`",
        "- Tuning uses separate tuning seeds; thresholds are not tuned on this evaluation seed.",
        "",
        "## Per-rule table",
        "",
        "| Rule family | Positives | Predicted | Precision | Recall | Clean FP rate |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for family, stats in report["rules"].items():
        lines.append(
            f"| {family} | {stats['positives']} | {stats['predicted']} | "
            f"{stats['precision']:.4f} | {stats['recall']:.4f} | {stats['clean_fp_rate']:.4f} |"
        )
    lines.extend(
        [
            "",
            "## Per-injected-type table",
            "",
            "| Injected type | Positives | Detected | Precision | Recall | Clean FP rate |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for label, stats in report["injected_types"].items():
        lines.append(
            f"| {label} | {stats['positives']} | {stats['tp']} | "
            f"{stats['precision']:.4f} | {stats['recall']:.4f} | {stats['clean_fp_rate']:.4f} |"
        )
    lines.extend(
        [
            "",
            "## Clean workflow false positives",
            "",
            f"- Clean workflows: {report['clean_workflows']['count']}",
            f"- Clean workflows with any finding: {report['clean_workflows']['workflows_with_any_finding']}",
            f"- Clean-workflow FP rate: {report['clean_workflows']['false_positive_rate']:.4f}",
            f"- Recall target pass: {report['target_check']['recall_all_types_pass']}",
            f"- Clean FP target pass: {report['target_check']['clean_fp_rate_pass']}",
            "",
        ]
    )
    return "\n".join(lines)


def run_evaluation(
    *,
    seed: int = DEFAULT_EVAL_SEED,
    count: int = DEFAULT_EVAL_COUNT,
    noise: bool = True,
    output_dir: str | Path = "benchmarks/workflow/results",
) -> dict[str, Any]:
    workflows = generate_suite(seed=seed, count=count, noise=noise)
    report = evaluate_workflows(workflows)
    report["suite"]["seed"] = seed
    report["suite"]["synthetic_noise"] = noise
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "detector-eval.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (destination / "detector-eval.md").write_text(
        render_markdown(report, seed=seed, count=count), encoding="utf-8"
    )
    return report


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Evaluate workflow detectors on synthetic suite")
    parser.add_argument("--seed", type=int, default=DEFAULT_EVAL_SEED)
    parser.add_argument("--count", type=int, default=DEFAULT_EVAL_COUNT)
    parser.add_argument("--out-dir", default="benchmarks/workflow/results")
    parser.add_argument("--no-noise", action="store_true")
    args = parser.parse_args()
    report = run_evaluation(
        seed=args.seed,
        count=args.count,
        noise=not args.no_noise,
        output_dir=args.out_dir,
    )
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
