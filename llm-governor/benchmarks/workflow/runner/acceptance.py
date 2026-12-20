#!/usr/bin/env python3
"""End-to-end workflow intelligence acceptance script."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parents[2]
WFI_ROOT = ROOT / "services" / "workflow-intelligence"
BENCH_WF = ROOT / "benchmarks" / "workflow"
RESULTS_DIR = BENCH_WF / "results"
sys.path = [str(item) for item in sys.path if Path(item or ".").resolve() != SCRIPT_DIR]
for path in (str(WFI_ROOT), str(BENCH_WF)):
    if path not in sys.path:
        sys.path.insert(0, path)

import httpx
from generator.generator import generate_workflow

from evaluation.baseline_comparison import (
    DEFAULT_BOOTSTRAP_RESAMPLES,
    DEFAULT_BOOTSTRAP_SEED,
    DEFAULT_NON_INFERIORITY_MARGIN,
)
from evaluation.calibration import (
    apply_calibration,
    calibration_report,
    rule_for_recommendation,
)
from evaluation.phase8 import environment_fingerprint
from evaluation.quality_evaluator import load_evaluation_tasks, quality_eval_version
from evaluation.regression_detection import (
    RollbackClient,
    detect_offline_regression,
    detect_online_regression,
    find_workflow_id,
    handle_regression,
)
from evaluation.serde import now_utc, to_jsonable, write_json
from runner import ScriptedModelServer, WorkflowRunner
from runner import claims_check as workflow_claims_check
from runner.report import generate_report
from runner.templates import DEFAULT_TEMPLATE

TENANT_ID = "tenant-workflow-accept"
INGEST_KEY = "wf-accept-ingest-key"
APPROVE_KEY = "wf-accept-approve-key"
SEED = DEFAULT_BOOTSTRAP_SEED
NON_INFERIORITY_MARGIN = DEFAULT_NON_INFERIORITY_MARGIN
RESAMPLES = DEFAULT_BOOTSTRAP_RESAMPLES
HOLDOUT_FRACTION_BPS = 5000
TASK_COUNT = 24
INJECTED_LABELS = (
    "duplicate_call",
    "excess_context",
    "redundant_handoff",
    "unnecessary_sequencing",
    "bottleneck",
)
RECOMMENDATION_REQUIRED = (
    "recommendation_id",
    "original_strategy",
    "proposed_strategy",
    "quality_risk",
    "quality_impact_note",
    "confidence_kind",
    "explanation",
    "approval_level",
    "execution_mode",
    "analyzer_version",
    "rule_set_version",
    "input_graph_hash",
    "type",
    "directive",
)
RULE_STRATEGIES = {
    "duplicate_call": "consolidated",
    "excess_context": "shared-context",
    "redundant_handoff": "consolidated",
    "unnecessary_sequencing": "parallelized",
    "bottleneck": "parallelized",
}


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def clean_env(overrides: dict[str, str], blocked_prefixes: tuple[str, ...]) -> dict[str, str]:
    env = {}
    for key, value in os.environ.items():
        if any(key.startswith(prefix) for prefix in blocked_prefixes):
            continue
        env[key] = value
    env.update(overrides)
    return env


class ManagedProcess:
    def __init__(self, name: str, cmd: list[str], cwd: Path, env: dict[str, str], log_path: Path) -> None:
        self.name = name
        self.log_path = log_path
        self._log = log_path.open("wb")
        self.proc = subprocess.Popen(cmd, cwd=str(cwd), env=env, stdout=self._log, stderr=subprocess.STDOUT)
        self._stopped = False

    def logs(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
        except OSError:
            return ""

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self._log.close()


def wait_http(url: str, process: ManagedProcess, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if process.proc.poll() is not None:
            raise RuntimeError(f"{process.name} exited early:\n{process.logs()}")
        try:
            response = httpx.get(url, timeout=1.0)
            if response.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for {url}:\n{process.logs()}")


def wait_tcp(host: str, port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for tcp {host}:{port}")


class Api:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.client = httpx.Client(base_url=self.base_url, timeout=30.0)

    def close(self) -> None:
        self.client.close()

    def request(
        self,
        method: str,
        path: str,
        api_key: str,
        payload: Any | None = None,
        *,
        expected: int = 200,
    ) -> Any:
        response = self.client.request(
            method,
            path,
            json=payload,
            headers={"Authorization": f"Bearer {api_key}"} if api_key else {},
        )
        if response.status_code != expected:
            raise RuntimeError(
                f"{method} {path} status={response.status_code} want={expected} body={response.text[:600]}"
            )
        if not response.content:
            return {}
        return response.json()


def recommendation_complete(rec: dict[str, Any]) -> bool:
    for key in RECOMMENDATION_REQUIRED:
        if not rec.get(key):
            return False
    if not isinstance(rec.get("expected_cost_delta_micro_usd"), int):
        return False
    if not isinstance(rec.get("expected_latency_delta_ms"), int):
        return False
    if not isinstance(rec.get("affected_executions"), int):
        return False
    for interval_key in ("expected_cost_delta_interval", "expected_latency_delta_interval"):
        interval = rec.get(interval_key)
        if not isinstance(interval, dict) or "low" not in interval or "high" not in interval:
            return False
        if interval["low"] > interval["high"]:
            return False
    if not isinstance(rec.get("confidence"), (int, float)) or not 0 <= float(rec["confidence"]) <= 1:
        return False
    evidence = rec.get("evidence")
    return isinstance(evidence, list) and len(evidence) > 0


def finding_matches_label(label: str, finding: dict[str, Any]) -> bool:
    code = str(finding.get("code", ""))
    if label == "duplicate_call":
        return code == "duplicate_call"
    if label == "excess_context":
        return code == "excess_context"
    if label == "redundant_handoff":
        return code in {"redundant_handoff", "handoff_no_distinct_work", "handoff_ping_pong"}
    if label == "unnecessary_sequencing":
        return code == "unnecessary_sequencing"
    if label == "bottleneck":
        return code.startswith("bottleneck_")
    return False


def comparison_measured(comparison: dict[str, Any], quality_version: str) -> dict[str, Any]:
    cost = comparison["cost"]
    latency = comparison["latency"]
    tokens = comparison["tokens"]
    quality = comparison["quality"]
    return to_jsonable(
        {
            "tokens_baseline": tokens["baseline_total"],
            "tokens_optimized": tokens["optimized_total"],
            "tokens_delta": tokens["delta_total"],
            "cost_baseline_micro_usd": cost["baseline_total_micro_usd"],
            "cost_optimized_micro_usd": cost["optimized_total_micro_usd"],
            "cost_delta_micro_usd": cost["delta_total_micro_usd"],
            "cost_delta_ci_low_micro_usd": cost["delta_mean_ci95_low_micro_usd"],
            "cost_delta_ci_high_micro_usd": cost["delta_mean_ci95_high_micro_usd"],
            "latency_baseline_ms": latency["baseline_total_ms"],
            "latency_optimized_ms": latency["optimized_total_ms"],
            "latency_delta_ms": latency["delta_total_ms"],
            "latency_delta_ci_low_ms": latency["delta_mean_ci95_low_ms"],
            "latency_delta_ci_high_ms": latency["delta_mean_ci95_high_ms"],
            "quality_baseline_rate": quality["baseline_accuracy"],
            "quality_optimized_rate": quality["optimized_accuracy"],
            "quality_delta": quality["accuracy_delta"],
            "quality_delta_ci_low": quality["accuracy_delta_ci95_low"],
            "quality_delta_ci_high": quality["accuracy_delta_ci95_high"],
            "non_inferiority_margin": comparison["non_inferiority_margin"],
            "non_inferiority_pass": quality["non_inferiority_pass"],
            "mcnemar_p_value": quality["mcnemar"]["exact_two_sided_p_value"],
            "judged_proxy": bool(comparison.get("judged_subset", {}).get("proxy", True)),
            "quality_eval_version": quality_version,
        }
    )


def comparison_summary(comparison: dict[str, Any]) -> dict[str, Any]:
    return to_jsonable(
        {
            "tasks": comparison["tasks"],
            "non_inferiority_margin": comparison["non_inferiority_margin"],
            "declared_before_run": comparison["declared_before_run"],
            "tokens": comparison["tokens"],
            "cost": comparison["cost"],
            "latency": comparison["latency"],
            "quality": comparison["quality"],
            "judged_subset": comparison["judged_subset"],
            "methodology": comparison["methodology"],
            "quality_eval_version": comparison.get("quality_eval_version", ""),
        }
    )


def start_wfi(tmp_dir: Path) -> tuple[ManagedProcess, str, int]:
    grpc_port = free_port()
    http_port = free_port()
    env = clean_env(
        {
            "WORKFLOW_INTEL_GRPC_ADDR": f"tcp://127.0.0.1:{grpc_port}",
            "WORKFLOW_INTEL_HTTP_PORT": str(http_port),
            "WORKFLOW_INTEL_HOST": "127.0.0.1",
            "WORKFLOW_INTEL_LOG_LEVEL": "WARNING",
            "WORKFLOW_INTEL_GRPC_SHUTDOWN_GRACE": "0.5",
        },
        ("WORKFLOW_INTEL_", "WFI_", "GRPC_ADDR", "GRPC_SHUTDOWN_GRACE", "LOG_LEVEL"),
    )
    process = ManagedProcess(
        "workflow-intelligence",
        [sys.executable, "-m", "app.entrypoint"],
        WFI_ROOT,
        env,
        tmp_dir / "wfi.log",
    )
    wait_http(f"http://127.0.0.1:{http_port}/healthz", process, timeout=30.0)
    wait_tcp("127.0.0.1", grpc_port)
    return process, f"tcp://127.0.0.1:{grpc_port}", http_port


def build_gateway(tmp_dir: Path) -> Path:
    binary = tmp_dir / "gateway"
    result = subprocess.run(
        ["go", "build", "-o", str(binary), "./cmd/gateway"],
        cwd=str(ROOT / "services" / "gateway-go"),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"gateway build failed:\n{result.stderr}")
    return binary


def write_gateway_config(tmp_dir: Path) -> tuple[Path, Path, Path]:
    tenants = {
        "version": "workflow-accept-tenants-v1",
        "tenants": [
            {
                "id": TENANT_ID,
                "keys": [
                    {
                        "id": "key-ingest",
                        "sha256": sha256_hex(INGEST_KEY),
                        "scopes": ["workflows:read", "workflows:write", "workflows:analyze"],
                    },
                    {
                        "id": "key-approve",
                        "sha256": sha256_hex(APPROVE_KEY),
                        "scopes": ["workflows:read", "workflow:approve"],
                    },
                ],
                "allowed_models": ["fast", "cheap", "big"],
                "rate_limit": {
                    "requests_per_second": 1000000,
                    "burst": 1000000,
                    "tokens_per_minute": 1000000000,
                },
                "budget": {
                    "daily_microdollars": 1000000000,
                    "monthly_microdollars": 5000000000,
                    "per_request_microdollars": 1000000000,
                },
                "cache_enabled": False,
                "cache_semantic_enabled": False,
            }
        ],
    }
    pricing = {
        "version": "workflow-accept-pricing-synthetic-v1",
        "models": {
            "fast": {
                "provider": "local",
                "input_microdollars_per_million_tokens": 1000000,
                "output_microdollars_per_million_tokens": 2000000,
            },
            "cheap": {
                "provider": "local",
                "input_microdollars_per_million_tokens": 100000,
                "output_microdollars_per_million_tokens": 200000,
            },
            "big": {
                "provider": "local",
                "input_microdollars_per_million_tokens": 2000000,
                "output_microdollars_per_million_tokens": 4000000,
            },
        },
    }
    policy = {
        "version": "workflow-accept-policy-v1",
        "strategy": "static",
        "static_map": {"fast": "fast", "cheap": "cheap", "big": "big", "standard": "fast"},
        "fallback_chain": ["fast", "cheap"],
        "context_windows": {"fast": 100000, "cheap": 100000, "big": 100000, "standard": 100000},
        "default_context_window": 100000,
    }
    paths = []
    for name, payload in (("tenants.json", tenants), ("pricing.json", pricing), ("policy.json", policy)):
        path = tmp_dir / name
        path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
        paths.append(path)
    return paths[0], paths[1], paths[2]


def start_gateway(
    tmp_dir: Path, binary: Path, provider_url: str, grpc_addr: str
) -> tuple[ManagedProcess, str]:
    tenants_path, pricing_path, policy_path = write_gateway_config(tmp_dir)
    port = free_port()
    wal_dir = tmp_dir / "wal"
    wal_dir.mkdir(parents=True, exist_ok=True)
    optimization_policy = {
        "allowed_types": [
            "duplicate_suppression",
            "handoff_reduction",
            "parallelization",
            "consolidation",
            "advisory",
        ],
        "max_quality_risk": "high",
        "holdout_fraction": HOLDOUT_FRACTION_BPS / 10000.0,
        "auto_apply": False,
    }
    env = clean_env(
        {
            "GATEWAY_ADDR": f"127.0.0.1:{port}",
            "GATEWAY_PORT": str(port),
            "GATEWAY_LOG_LEVEL": "error",
            "GATEWAY_SHUTDOWN_TIMEOUT": "2s",
            "GATEWAY_REQUEST_TIMEOUT": "15s",
            "GATEWAY_PROVIDER_LOCAL_BASE_URL": provider_url,
            "GATEWAY_MODEL_MAP": json.dumps(
                {"fast": "local", "cheap": "local", "big": "local", "standard": "local"}
            ),
            "GATEWAY_WORKFLOW_HMAC_SECRET": "workflow-accept-hmac-secret",
            "CONFIG_TENANTS_PATH": str(tenants_path),
            "CONFIG_PRICING_PATH": str(pricing_path),
            "CONFIG_POLICY_PATH": str(policy_path),
            "CACHE_ENABLED": "false",
            "SEMANTIC_ENABLED": "false",
            "AUDIT_WAL_DIR": str(wal_dir),
            "AUDIT_FAILURE_MODE": "degrade",
            "AUDIT_POSTGRES_DSN": "",
            "SEMANTIC_POSTGRES_DSN": "",
            "INTEL_ENABLED": "true",
            "INTEL_ADDR": grpc_addr,
            "INTEL_WORKFLOW_TIMEOUT": "10s",
            "WORKFLOW_OPTIMIZATION_POLICY": json.dumps(optimization_policy),
        },
        (
            "GATEWAY_",
            "CONFIG_",
            "CACHE_",
            "SEMANTIC_",
            "AUDIT_",
            "EVENT_",
            "WORKFLOW_",
            "INTEL_",
            "OTEL_",
            "METRICS_",
        ),
    )
    process = ManagedProcess("gateway", [str(binary)], ROOT, env, tmp_dir / "gateway.log")
    base_url = f"http://127.0.0.1:{port}"
    wait_http(base_url + "/healthz", process, timeout=30.0)
    return process, base_url


def inject_and_analyze(api: Api) -> dict[str, Any]:
    records: dict[str, dict[str, Any]] = {}
    summary = []
    all_recs: list[dict[str, Any]] = []
    for index, label in enumerate(INJECTED_LABELS):
        record = generate_workflow(
            SEED,
            workflow_index=index,
            label=label,
            tenant_id=TENANT_ID,
            noise=True,
        )
        workflow_id = record["workflow_id"]
        api.request("POST", "/api/v1/workflows", INGEST_KEY, {"workflow_id": workflow_id})
        api.request(
            "POST",
            f"/api/v1/workflows/{workflow_id}/events",
            INGEST_KEY,
            {"events": record["events"]},
        )
        graph = api.request("GET", f"/api/v1/workflows/{workflow_id}/graph", INGEST_KEY)
        analysis = api.request("POST", f"/api/v1/workflows/{workflow_id}/analyze", INGEST_KEY)
        findings = analysis.get("findings", [])
        recommendations = analysis.get("recommendations", [])
        for rec in recommendations:
            if not recommendation_complete(rec):
                raise RuntimeError(f"incomplete recommendation for {label}: {rec}")
        all_recs.extend(recommendations)
        detected = any(finding_matches_label(label, finding) for finding in findings)
        expected_executions = len(record["graph"]["executions"])
        expected_edges = len(record["graph"]["edges"])
        reconstructed_executions = len(graph.get("executions", []))
        reconstructed_edges = len(graph.get("edges", []))
        if reconstructed_executions != expected_executions or reconstructed_edges < expected_edges:
            raise RuntimeError(
                f"graph reconstruction mismatch for {label}: executions "
                f"{reconstructed_executions}/{expected_executions} edges {reconstructed_edges}/{expected_edges}"
            )
        if not detected:
            raise RuntimeError(f"injected inefficiency {label} not detected by analyzer")
        item = {
            "label": label,
            "workflow_id": workflow_id,
            "expected_executions": expected_executions,
            "expected_edges": expected_edges,
            "reconstructed_executions": reconstructed_executions,
            "reconstructed_edges": reconstructed_edges,
            "finding_count": len(findings),
            "matching_finding_codes": sorted(
                str(finding.get("code", ""))
                for finding in findings
                if finding_matches_label(label, finding)
            ),
            "detected": detected,
            "recommendation_count": len(recommendations),
            "recommendations_complete": True,
            "recommendation_ids": [rec.get("recommendation_id", "") for rec in recommendations],
        }
        summary.append(item)
        records[label] = {
            "record": record,
            "graph": graph,
            "analysis": analysis,
            "summary": item,
            "recommendations": recommendations,
        }
    return {"records": records, "summary": summary, "all_recommendations": all_recs}


def pick_recommendation(
    records: dict[str, dict[str, Any]], label: str, preferred_types: tuple[str, ...]
) -> dict[str, Any] | None:
    recs = records[label]["recommendations"]
    for rec_type in preferred_types:
        for rec in recs:
            if rec.get("type") == rec_type:
                return rec
    return recs[0] if recs else None


def calibrate(
    runner: WorkflowRunner,
    tasks: list[dict[str, Any]],
    injected: dict[str, Any],
    paired_result: dict[str, Any],
) -> dict[str, Any]:
    cal_tasks = tasks[:6]
    measured_by_strategy: dict[str, dict[str, Any]] = {}
    observations_by_rule: dict[str, dict[str, Any]] = {}
    for rule, strategy in sorted(RULE_STRATEGIES.items()):
        if strategy not in measured_by_strategy:
            if rule == "duplicate_call":
                comparison = paired_result["comparison"]
            else:
                def factory(task_id: str, strat: str, index: int, strategy_name: str = strategy) -> str:
                    return find_workflow_id(
                        f"wf-acc-cal-{strategy_name}-{task_id}-{SEED}-{index}",
                        want_holdout=False,
                        fraction_bps=HOLDOUT_FRACTION_BPS,
                    )

                run = runner.run_paired(
                    cal_tasks,
                    template_name=DEFAULT_TEMPLATE,
                    optimized_strategy=strategy,
                    baseline_strategy="baseline",
                    seed=SEED,
                    non_inferiority_margin=NON_INFERIORITY_MARGIN,
                    resamples=1000,
                    workflow_id_factory=factory,
                )
                comparison = run["comparison"]
            measured_by_strategy[strategy] = comparison
        else:
            comparison = measured_by_strategy[strategy]
        recommendations = injected["records"][rule]["recommendations"]
        matching = [rec for rec in recommendations if rule_for_recommendation(rec) == rule]
        if not matching:
            matching = recommendations[:1]
        if not matching:
            continue
        predicted_cost = sum(int(rec.get("expected_cost_delta_micro_usd", 0)) for rec in matching) // len(matching)
        predicted_latency = sum(int(rec.get("expected_latency_delta_ms", 0)) for rec in matching) // len(matching)
        interval = matching[0].get("expected_cost_delta_interval") or {}
        observations_by_rule[rule] = {
            "rule": rule,
            "predicted_cost_delta_micro_usd": predicted_cost,
            "measured_cost_delta_micro_usd": comparison["cost"]["delta_total_micro_usd"],
            "predicted_latency_delta_ms": predicted_latency,
            "measured_latency_delta_ms": comparison["latency"]["delta_total_ms"],
            "predicted_interval": interval,
            "recommendation_ids": [rec.get("recommendation_id", "") for rec in matching],
        }
    observations_list = [observations_by_rule[rule] for rule in sorted(observations_by_rule)]
    report = calibration_report(observations_list)
    relabel = apply_calibration(injected["all_recommendations"], report)
    return {
        "report": report,
        "observations": observations_list,
        "relabel_summary": {
            "total": len(relabel),
            "calibrated_count": sum(1 for item in relabel if item["calibrated"]),
            "rows": relabel,
        },
        "quality_eval_version": quality_eval_version(),
    }


def main() -> int:
    environment = environment_fingerprint()
    commit = environment.get("commit_hash", "unknown")
    started_at = now_utc()
    tmp_dir = Path(tempfile.mkdtemp(prefix="workflow-accept-"))
    processes: list[ManagedProcess] = []
    provider = ScriptedModelServer(latency_ms=3.0).start()
    api: Api | None = None
    runner: WorkflowRunner | None = None
    try:
        wfi_process, grpc_addr, _ = start_wfi(tmp_dir)
        processes.append(wfi_process)
        gateway_binary = build_gateway(tmp_dir)
        gateway_process, gateway_url = start_gateway(
            tmp_dir, gateway_binary, provider.base_url, grpc_addr
        )
        processes.append(gateway_process)
        api = Api(gateway_url)
        tasks = load_evaluation_tasks(split="test", seed=SEED, count=TASK_COUNT)
        if len(tasks) < TASK_COUNT:
            raise RuntimeError(f"only {len(tasks)} Phase 8 tasks available")
        injected = inject_and_analyze(api)
        records = injected["records"]
        primary_rec = pick_recommendation(records, "duplicate_call", ("duplicate_suppression",))
        if primary_rec is None:
            raise RuntimeError("no primary recommendation generated")
        secondary_label = next(
            (label for label in INJECTED_LABELS if label != "duplicate_call" and records[label]["recommendations"]),
            "",
        )
        secondary_rec = pick_recommendation(
            records,
            secondary_label,
            ("handoff_reduction", "parallelization", "consolidation", "advisory"),
        )
        if secondary_rec is None:
            raise RuntimeError("no secondary recommendation generated")
        primary_workflow = records["duplicate_call"]["record"]["workflow_id"]
        secondary_workflow = records[secondary_label]["record"]["workflow_id"]
        approved_primary = api.request(
            "POST",
            f"/api/v1/recommendations/{primary_rec['recommendation_id']}/approve",
            APPROVE_KEY,
            {"reason": "acceptance measured benefit"},
        )
        approved_secondary = api.request(
            "POST",
            f"/api/v1/recommendations/{secondary_rec['recommendation_id']}/approve",
            APPROVE_KEY,
            {"reason": "acceptance quality regression injection"},
        )
        for name, approved, expected_rec in (
            ("primary", approved_primary, primary_rec),
            ("secondary", approved_secondary, secondary_rec),
        ):
            if approved.get("status") != "applied" or not approved.get("policy_version"):
                raise RuntimeError(f"{name} recommendation was not applied within policy: {approved}")
            if approved.get("recommendation_id") != expected_rec["recommendation_id"]:
                raise RuntimeError(f"{name} approval id mismatch")

        runner = WorkflowRunner(gateway_url, INGEST_KEY)

        def treatment_factory(task_id: str, strategy: str, index: int) -> str:
            return find_workflow_id(
                f"wf-acc-treatment-{strategy}-{task_id}-{SEED}-{index}",
                want_holdout=False,
                fraction_bps=HOLDOUT_FRACTION_BPS,
            )

        def holdout_factory(task_id: str, strategy: str, index: int) -> str:
            return find_workflow_id(
                f"wf-acc-holdout-{strategy}-{task_id}-{SEED}-{index}",
                want_holdout=True,
                fraction_bps=HOLDOUT_FRACTION_BPS,
            )

        paired_result = runner.run_paired(
            tasks,
            template_name=DEFAULT_TEMPLATE,
            baseline_strategy="baseline",
            optimized_strategy="consolidated",
            seed=SEED,
            non_inferiority_margin=NON_INFERIORITY_MARGIN,
            resamples=RESAMPLES,
            workflow_id_factory=treatment_factory,
        )
        comparison = paired_result["comparison"]
        measured_benefit = bool(
            comparison["cost"]["delta_total_micro_usd"] < 0
            and comparison["cost"]["reduction_significant"]
            and comparison["quality"]["non_inferiority_pass"]
            and detect_offline_regression(comparison)["regression"] is False
        )
        paired_payload = {
            **paired_result,
            "comparison": comparison_summary(comparison),
            "commit_hash": commit,
            "environment": environment,
        }
        write_json(RESULTS_DIR / "paired-benefit.json", paired_payload)

        holdout_records = runner.run_strategy_records(
            tasks,
            template_name=DEFAULT_TEMPLATE,
            strategy="baseline",
            seed=SEED,
            workflow_id_factory=holdout_factory,
            holdout=True,
        )
        applied_records = []
        for row in paired_result["rows"]:
            optimized = row["optimized"]
            applied_records.append(
                {
                    "task_id": row["task_id"],
                    "workflow_id": optimized.get("workflow_id", ""),
                    "overlay_applied": True,
                    "holdout": False,
                    "tokens": optimized["tokens"],
                    "cost_micro_usd": optimized["cost_micro_usd"],
                    "latency_ms": optimized["latency_ms"],
                    "passed": optimized.get("passed"),
                }
            )
        online_signal = detect_online_regression(
            applied_records + holdout_records,
            holdout_fraction_bps=HOLDOUT_FRACTION_BPS,
            non_inferiority_margin=NON_INFERIORITY_MARGIN,
            resamples=RESAMPLES,
            seed=SEED,
        )
        if online_signal["regression"]:
            raise RuntimeError(f"online holdout regression falsely detected: {online_signal['signals']}")
        online_payload = {
            "signal": online_signal,
            "holdout_fraction_bps": HOLDOUT_FRACTION_BPS,
            "commit_hash": commit,
        }
        write_json(RESULTS_DIR / "online-regression.json", online_payload)

        evaluation_body = {
            "recommendation_id": primary_rec["recommendation_id"],
            "strategy": "consolidated",
            "baseline_workflow_id": paired_result["rows"][0]["baseline"]["workflow_id"],
            "optimized_workflow_id": paired_result["rows"][0]["optimized"]["workflow_id"],
            "quality_eval_version": paired_result["quality_eval_version"],
            "non_inferiority_margin": NON_INFERIORITY_MARGIN,
            "measured": comparison_measured(comparison, paired_result["quality_eval_version"]),
            "regression": False,
            "regression_signals": [],
            "evidence_links": [
                "file:benchmarks/workflow/results/paired-benefit.json",
                "file:benchmarks/workflow/results/online-regression.json",
                "file:benchmarks/workflow/results/acceptance.json",
                f"workflow:{primary_workflow}",
            ],
            "paired_comparison": comparison_summary(comparison),
        }
        recorded_evaluation = api.request(
            "POST",
            f"/api/v1/workflows/{primary_workflow}/evaluation",
            INGEST_KEY,
            evaluation_body,
        )
        workflow_evaluation = api.request(
            "GET", f"/api/v1/workflows/{primary_workflow}/evaluation", INGEST_KEY
        )
        recommendation_evaluation = api.request(
            "GET",
            f"/api/v1/recommendations/{primary_rec['recommendation_id']}/evaluation",
            INGEST_KEY,
        )
        if not workflow_evaluation.get("evaluations") or not recommendation_evaluation.get("evaluations"):
            raise RuntimeError("evaluation API did not return persisted measurement")
        evaluation_api = {
            "workflow_evaluation_id": recorded_evaluation.get("evaluation_id", ""),
            "recommendation_evaluation_id": (
                recommendation_evaluation["evaluations"][0].get("evaluation_id", "")
                if recommendation_evaluation.get("evaluations")
                else ""
            ),
            "workflow_evaluations": len(workflow_evaluation.get("evaluations", [])),
            "recommendation_evaluations": len(recommendation_evaluation.get("evaluations", [])),
            "regression_flag": bool(workflow_evaluation.get("regression", False)),
            "evidence_links": recorded_evaluation.get("evidence_links", []),
            "predicted_cost_delta_micro_usd": (
                recorded_evaluation.get("predicted", {}).get("cost_delta_micro_usd")
                if isinstance(recorded_evaluation.get("predicted"), dict)
                else None
            ),
            "measured_cost_delta_micro_usd": (
                recorded_evaluation.get("measured", {}).get("cost_delta_micro_usd")
                if isinstance(recorded_evaluation.get("measured"), dict)
                else None
            ),
        }

        def degraded_factory(task_id: str, strategy: str, index: int) -> str:
            return find_workflow_id(
                f"wf-acc-degraded-{strategy}-{task_id}-{SEED}-{index}",
                want_holdout=False,
                fraction_bps=HOLDOUT_FRACTION_BPS,
            )

        degraded_result = runner.run_paired(
            tasks,
            template_name=DEFAULT_TEMPLATE,
            baseline_strategy="baseline",
            optimized_strategy="degraded",
            seed=SEED,
            non_inferiority_margin=NON_INFERIORITY_MARGIN,
            resamples=RESAMPLES,
            workflow_id_factory=degraded_factory,
        )
        regression_signal = detect_offline_regression(
            degraded_result["comparison"], workflow_id=secondary_workflow
        )
        if not regression_signal["regression"]:
            raise RuntimeError("injected quality-degrading optimization was not detected as regression")
        rollback_client = RollbackClient(gateway_url, APPROVE_KEY, tenant_id=TENANT_ID)
        rollback_result = handle_regression(
            regression_signal,
            rollback_client,
            workflow_id=secondary_workflow,
            tenant_id=TENANT_ID,
            reason="regression detected: " + ",".join(regression_signal["signals"]),
        )
        if (
            not rollback_result.get("success")
            or not rollback_result.get("audited")
            or rollback_result.get("rolled_back_count", 0) < 1
        ):
            raise RuntimeError(f"audited automatic rollback failed: {rollback_result}")
        if secondary_rec["recommendation_id"] not in rollback_result.get("rolled_back_recommendation_ids", []):
            raise RuntimeError(f"expected recommendation was not rolled back: {rollback_result}")
        secondary_after = api.request(
            "GET",
            f"/api/v1/recommendations/{secondary_rec['recommendation_id']}",
            INGEST_KEY,
        )
        if secondary_after.get("status") != "rolled_back":
            raise RuntimeError(f"rollback did not persist: {secondary_after}")
        regression_payload = {
            "workflow_id": secondary_workflow,
            "recommendation_id": secondary_rec["recommendation_id"],
            "comparison": comparison_summary(degraded_result["comparison"]),
            "signal": regression_signal,
            "rollback": rollback_result,
            "commit_hash": commit,
        }
        write_json(RESULTS_DIR / "quality-regression.json", regression_payload)
        regression_evaluation = api.request(
            "POST",
            f"/api/v1/workflows/{secondary_workflow}/evaluation",
            INGEST_KEY,
            {
                "recommendation_id": secondary_rec["recommendation_id"],
                "strategy": "degraded",
                "quality_eval_version": degraded_result["quality_eval_version"],
                "non_inferiority_margin": NON_INFERIORITY_MARGIN,
                "measured": comparison_measured(
                    degraded_result["comparison"], degraded_result["quality_eval_version"]
                ),
                "regression": True,
                "regression_signals": regression_signal["signals"],
                "evidence_links": [
                    "file:benchmarks/workflow/results/quality-regression.json",
                    f"recommendation:{secondary_rec['recommendation_id']}",
                ],
                "paired_comparison": comparison_summary(degraded_result["comparison"]),
            },
        )

        calibration = calibrate(runner, tasks, injected, paired_result)
        calibration_payload = {
            **calibration,
            "commit_hash": commit,
        }
        write_json(RESULTS_DIR / "calibration.json", calibration_payload)

        acceptance_payload = {
            "schema_version": "workflow-acceptance-v1",
            "generated_at": started_at,
            "commit_hash": commit,
            "environment": environment,
            "tenant_id": TENANT_ID,
            "seed": SEED,
            "task_count": len(tasks),
            "task_ids": [str(task.get("task_id", "")) for task in tasks],
            "task_source": "Phase 8 checker-based objective test split",
            "template": DEFAULT_TEMPLATE,
            "strategies": {
                "baseline": "baseline",
                "benefit_optimized": "consolidated",
                "quality_degrading": "degraded",
            },
            "non_inferiority_margin": NON_INFERIORITY_MARGIN,
            "declared_before_run": True,
            "holdout_fraction_bps": HOLDOUT_FRACTION_BPS,
            "quality_eval_version": paired_result["quality_eval_version"],
            "injected": injected["summary"],
            "all_injected_detected": all(item["detected"] for item in injected["summary"]),
            "approval": {
                "primary_recommendation_id": primary_rec["recommendation_id"],
                "primary_workflow_id": primary_workflow,
                "primary_type": primary_rec.get("type", ""),
                "primary_status": approved_primary.get("status", ""),
                "primary_policy_version": approved_primary.get("policy_version", ""),
                "primary_holdout": bool(approved_primary.get("holdout", False)),
                "secondary_recommendation_id": secondary_rec["recommendation_id"],
                "secondary_workflow_id": secondary_workflow,
                "secondary_type": secondary_rec.get("type", ""),
                "secondary_status": approved_secondary.get("status", ""),
                "secondary_policy_version": approved_secondary.get("policy_version", ""),
                "secondary_holdout": bool(approved_secondary.get("holdout", False)),
            },
            "measured_benefit_verified": measured_benefit,
            "paired_benefit_summary": comparison_summary(comparison),
            "online_regression": {
                "regression": online_signal["regression"],
                "signals": online_signal["signals"],
                "applied_runs": online_signal["online"]["applied_runs"],
                "holdout_runs": online_signal["online"]["holdout_runs"],
                "holdout_workflow_count": online_signal["online"]["holdout_workflow_count"],
            },
            "quality_regression": {
                "regression": regression_signal["regression"],
                "signals": regression_signal["signals"],
                "rollback_called": rollback_result["rollback_called"],
                "rolled_back_count": rollback_result["rolled_back_count"],
                "audited": rollback_result["audited"],
                "rolled_back_recommendation_ids": rollback_result["rolled_back_recommendation_ids"],
                "regression_evaluation_id": regression_evaluation.get("evaluation_id", ""),
            },
            "evaluation_api": evaluation_api,
            "calibration": {
                "rules_checked": calibration["report"]["rules_checked"],
                "calibrated_rules": calibration["report"]["calibrated_rules"],
                "rule_confidence_rules": calibration["report"]["rule_confidence_rules"],
                "calibrated_count": calibration["relabel_summary"]["calibrated_count"],
            },
        }
        write_json(RESULTS_DIR / "acceptance.json", acceptance_payload)
        generate_report(
            acceptance_payload,
            paired_payload,
            regression_payload,
            online_payload,
            calibration_payload,
        )
        errors = workflow_claims_check.check()
        if errors:
            raise RuntimeError("workflow claims check failed:\n" + "\n".join(errors))
        print(json.dumps({
            "status": "ok",
            "measured_benefit": measured_benefit,
            "regression_detected": regression_signal["regression"],
            "rollback_audited": rollback_result["audited"],
            "report": "docs/benchmarks/workflow-intelligence.md",
        }, sort_keys=True))
        return 0
    finally:
        if runner is not None:
            runner.close()
        if api is not None:
            api.close()
        for process in reversed(processes):
            process.stop()
        provider.stop()


if __name__ == "__main__":
    raise SystemExit(main())
