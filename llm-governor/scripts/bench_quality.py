#!/usr/bin/env python3
"""Phase 8 quality/cost/cache benchmark orchestrator and report generator.

Runs local OpenAI-compatible models through the gateway, labels quality with
objective checkers, evaluates baselines, exercises exact/semantic caches, and
writes committed raw results plus the two benchmark docs.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import hashlib
import json
import math
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PY_DIR = ROOT / "services" / "intelligence-python"
GO_DIR = ROOT / "services" / "gateway-go"
sys.path.insert(0, str(PY_DIR))

from evaluation.quality.checkers import check_response, ensure_sandbox_image  # noqa: E402
from evaluation.quality.dataset import DATASET_PATH, load_tasks, quality_eval_version  # noqa: E402
from evaluation.quality.env import (  # noqa: E402
    SYNTHETIC_LABEL, aggregate_cells, environment_fingerprint, median_min_max,
    synthetic_cost_fields, wilson_interval, write_json,
)
from evaluation.quality.hdr import HdrHistogram  # noqa: E402

CONFIG_DIR = ROOT / "benchmarks" / "config"
MODELS_CFG = CONFIG_DIR / "quality-models.json"
PRICING_CFG = CONFIG_DIR / "quality-pricing.json"
POLICY_CFG = CONFIG_DIR / "quality-policy.json"
TENANTS_CFG = CONFIG_DIR / "quality-tenants.json"
HEURISTICS_CFG = CONFIG_DIR / "quality-heuristics.json"
SEMANTIC_PROBES = ROOT / "benchmarks" / "caching" / "testdata" / "semantic_correctness_pairs.jsonl"
API_KEY = "bench-tenant-key"
TENANT_ID = "tenant-quality"
PG_CONTAINER = "conflux-quality-pg"
REDIS_CONTAINER = "conflux-quality-redis"
PG_PORT = 15432
REDIS_PORT = 16379
GATEWAY_PORT = 18080
INTEL_HTTP_PORT = 18081
INTEL_GRPC_PORT = 15051
GATEWAY_URL = f"http://127.0.0.1:{GATEWAY_PORT}"
INTEL_GRPC_ADDR = f"tcp://127.0.0.1:{INTEL_GRPC_PORT}"
INTEL_HTTP_URL = f"http://127.0.0.1:{INTEL_HTTP_PORT}"
PG_DSN = f"postgres://conflux:conflux@127.0.0.1:{PG_PORT}/conflux?sslmode=disable"
OLLAMA_URL = "http://127.0.0.1:11434"
RATE = float(os.environ.get("QUALITY_BENCH_RATE", "4.0"))
WARMUP_DISCARD = 2
LATENCY_RUNS = int(os.environ.get("QUALITY_BENCH_RUNS", "5"))
JUDGE_RUBRIC_VERSION = "judge-rubric-v1"


class BenchError(RuntimeError):
    pass


def load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def sql_quote(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def run_cmd(args: list[str], *, input_text: str | None = None, timeout: float = 120, cwd: Path | None = None,
            env: dict[str, str] | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        args, input=input_text, capture_output=True, text=True, timeout=timeout,
        cwd=str(cwd) if cwd else None, env=env, check=False,
    )
    if check and result.returncode != 0:
        tail = (result.stdout + "\n" + result.stderr)[-2000:]
        raise BenchError(f"command failed ({result.returncode}): {' '.join(args)}\n{tail}")
    return result


def wait_tcp(host: str, port: int, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise BenchError(f"timed out waiting for {host}:{port}")


def wait_http(url: str, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1) as resp:
                if 200 <= resp.status < 300:
                    return
        except Exception as exc:  # noqa: BLE001
            last = str(exc)
        time.sleep(0.2)
    raise BenchError(f"timed out waiting for {url}: {last}")


def http_json(url: str, timeout: float = 10) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class Harness:
    def __init__(self, results_dir: Path, *, allow_dirty: bool = False) -> None:
        self.results_dir = results_dir
        self.allow_dirty = allow_dirty
        self.tmp = Path(tempfile.mkdtemp(prefix="conflux-quality-", dir="/tmp"))
        self.env_fp = environment_fingerprint()
        self.models_cfg = load_json(MODELS_CFG)
        self.pricing = load_json(PRICING_CFG)
        self.policy = load_json(POLICY_CFG)
        self.tenants = load_json(TENANTS_CFG)
        self.heuristics = load_json(HEURISTICS_CFG)
        self.model_meta: dict[str, Any] = {}
        self.gateway_proc: subprocess.Popen[str] | None = None
        self.intel_proc: subprocess.Popen[str] | None = None
        self.gateway_log = self.tmp / "gateway.log"
        self.intel_log = self.tmp / "intel.log"
        self.run_id = uuid.uuid4().hex[:10]
        self.eval_version = quality_eval_version(DATASET_PATH)
        self.gateway_bin = self.tmp / "gateway"
        self.responses: dict[tuple[str, str], str] = {}
        self.usage: dict[tuple[str, str], dict[str, Any]] = {}

    def log(self, message: str) -> None:
        print(f"[bench-quality] {message}", flush=True)

    def docker_start(self) -> None:
        run_cmd(["docker", "rm", "-f", PG_CONTAINER], check=False)
        run_cmd(["docker", "rm", "-f", REDIS_CONTAINER], check=False)
        run_cmd([
            "docker", "run", "-d", "--rm", "--name", PG_CONTAINER,
            "-e", "POSTGRES_USER=conflux", "-e", "POSTGRES_PASSWORD=conflux",
            "-e", "POSTGRES_DB=conflux", "-p", f"127.0.0.1:{PG_PORT}:5432",
            "pgvector/pgvector:0.8.0-pg16",
        ])
        run_cmd([
            "docker", "run", "-d", "--rm", "--name", REDIS_CONTAINER,
            "-p", f"127.0.0.1:{REDIS_PORT}:6379", "redis:7.4.2-alpine",
            "redis-server", "--save", "", "--appendonly", "no",
        ])
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            result = run_cmd(
                ["docker", "exec", PG_CONTAINER, "psql", "-U", "conflux", "-d", "conflux", "-At", "-c", "SELECT 1"],
                check=False,
            )
            if result.returncode == 0 and result.stdout.strip() == "1":
                break
            time.sleep(0.3)
        else:
            raise BenchError("postgres did not become ready")
        wait_tcp("127.0.0.1", REDIS_PORT, 15)
        for path in sorted((ROOT / "database" / "migrations").glob("*.sql")):
            self.log(f"applying migration {path.name}")
            run_cmd(
                ["docker", "exec", "-i", PG_CONTAINER, "psql", "-v", "ON_ERROR_STOP=1", "-q", "-U", "conflux", "-d", "conflux"],
                input_text=path.read_text(encoding="utf-8"), timeout=120,
            )

    def psql(self, sql: str, *, timeout: float = 60) -> str:
        result = run_cmd(
            ["docker", "exec", PG_CONTAINER, "psql", "-U", "conflux", "-d", "conflux", "-At", "-F", "\t", "-v", "ON_ERROR_STOP=1", "-c", sql],
            timeout=timeout,
        )
        return result.stdout.strip()

    def psql_script(self, sql: str, *, timeout: float = 120) -> None:
        run_cmd(
            ["docker", "exec", "-i", PG_CONTAINER, "psql", "-U", "conflux", "-d", "conflux", "-q", "-v", "ON_ERROR_STOP=1"],
            input_text=sql, timeout=timeout,
        )

    def redis_flush(self) -> None:
        run_cmd(["docker", "exec", REDIS_CONTAINER, "redis-cli", "FLUSHALL"])

    def redis_dbsize(self) -> int:
        return int(run_cmd(["docker", "exec", REDIS_CONTAINER, "redis-cli", "DBSIZE"]).stdout.strip())

    def preflight(self) -> None:
        if not self.allow_dirty and not self.env_fp["tracked_tree_clean"]:
            raise BenchError("tracked source tree is dirty; commit source before generating results")
        run_cmd(["docker", "info"], check=True)
        version = http_json(f"{OLLAMA_URL}/api/version")
        tags = http_json(f"{OLLAMA_URL}/api/tags")
        by_name = {m["model"]: m for m in tags.get("models", [])}
        for role, cfg in self.models_cfg["models"].items():
            label = cfg["label"]
            if label not in by_name:
                raise BenchError(f"required local model {label!r} not installed in Ollama")
            meta = by_name[label]
            self.model_meta[role] = {
                "role": role,
                "label": label,
                "provider": cfg["provider"],
                "parameter_size": meta.get("details", {}).get("parameter_size", cfg.get("parameter_size")),
                "digest": meta.get("digest", ""),
                "family": meta.get("details", {}).get("family", ""),
                "quantization": meta.get("details", {}).get("quantization_level", ""),
                "context_length": meta.get("details", {}).get("context_length"),
                "server_version": version.get("version", ""),
                "seed_requested": int(self.models_cfg["seed"]),
                "temperature": float(self.models_cfg["temperature"]),
            }
        judge_role = self.models_cfg["judge"]["role"]
        if judge_role not in self.model_meta:
            raise BenchError("judge role missing from models config")
        for cfg in self.models_cfg["models"].values():
            host = urllib.parse.urlparse(cfg["base_url"]).hostname
            if host not in {"127.0.0.1", "localhost", "::1"}:
                raise BenchError(f"only loopback local model endpoints are allowed: {cfg['base_url']}")
        ensure_sandbox_image()
        self.log("building gateway binary")
        run_cmd(["go", "build", "-o", str(self.gateway_bin), "./cmd/gateway"], cwd=GO_DIR, timeout=180)

    def gateway_env(self, *, cache_enabled: bool, semantic_enabled: bool, tenants_path: Path,
                    intel_enabled: bool = False, epoch: str = "1") -> dict[str, str]:
        env = os.environ.copy()
        env.update({
            "GATEWAY_ADDR": f"127.0.0.1:{GATEWAY_PORT}",
            "GATEWAY_LOG_LEVEL": "error",
            "GATEWAY_REQUEST_TIMEOUT": "180s",
            "GATEWAY_MAX_INFLIGHT": "128",
            "GATEWAY_QUEUE_WAIT_TIMEOUT": "10s",
            "GATEWAY_MODEL_MAP": json.dumps({m["label"]: m["provider"] for m in self.models_cfg["models"].values()}),
            "CONFIG_TENANTS_PATH": str(tenants_path),
            "CONFIG_POLICY_PATH": str(POLICY_CFG),
            "CONFIG_PRICING_PATH": str(PRICING_CFG),
            "AUDIT_POSTGRES_DSN": PG_DSN,
            "AUDIT_WAL_DIR": str(self.tmp / "wal"),
            "AUDIT_FAILURE_MODE": "degrade",
            "EVENT_QUEUE_SIZE": "8192",
            "EVENT_FSYNC_INTERVAL": "10ms",
            "GATEWAY_BUILD": self.env_fp["commit_hash"],
            "CACHE_ENABLED": "true" if cache_enabled else "false",
            "CACHE_REDIS_ADDR": f"127.0.0.1:{REDIS_PORT}",
            "CACHE_TTL": "5m",
            "CACHE_EPOCH": epoch,
            "SEMANTIC_ENABLED": "true" if semantic_enabled else "false",
            "SEMANTIC_POSTGRES_DSN": PG_DSN,
            "SEMANTIC_THRESHOLD": "0.95",
            "SEMANTIC_EMBED_TIMEOUT": "500ms",
            "SEMANTIC_SEARCH_TIMEOUT": "500ms",
            "INTEL_ENABLED": "true" if intel_enabled else "false",
            "INTEL_ADDR": INTEL_GRPC_ADDR,
            "INTEL_EMBED_TIMEOUT": "500ms",
            "INTEL_ROUTE_TIMEOUT": "100ms",
            "INTEL_MAX_INFLIGHT": "64",
            "BUDGET_STORE": "memory",
            "RATELIMIT_STORE": "memory",
        })
        for cfg in self.models_cfg["models"].values():
            provider_env = cfg["provider"].upper()
            env[f"GATEWAY_PROVIDER_{provider_env}_BASE_URL"] = cfg["base_url"]
            env[f"GATEWAY_PROVIDER_{provider_env}_TIMEOUT"] = "180s"
        return env

    def start_gateway(self, *, cache_enabled: bool, semantic_enabled: bool = False,
                      threshold: float | None = None, intel_enabled: bool = False,
                      epoch: str = "1") -> None:
        self.stop_gateway()
        tenants_path = TENANTS_CFG
        if threshold is not None:
            tenants = json.loads(json.dumps(self.tenants))
            tenants["tenants"][0]["cache_semantic_threshold"] = threshold
            tenants_path = self.tmp / f"tenants-{threshold}.json"
            tenants_path.write_text(json.dumps(tenants), encoding="utf-8")
        if intel_enabled:
            self.start_intel()
        env = self.gateway_env(
            cache_enabled=cache_enabled, semantic_enabled=semantic_enabled,
            tenants_path=tenants_path, intel_enabled=intel_enabled, epoch=epoch,
        )
        log_fh = self.gateway_log.open("a", encoding="utf-8")
        self.gateway_proc = subprocess.Popen(
            [str(self.gateway_bin)], env=env, stdout=log_fh, stderr=subprocess.STDOUT, text=True,
        )
        wait_http(f"{GATEWAY_URL}/healthz", 30)
        self.log(f"gateway started cache={cache_enabled} semantic={semantic_enabled} threshold={threshold}")

    def stop_gateway(self) -> None:
        if self.gateway_proc is not None and self.gateway_proc.poll() is None:
            self.gateway_proc.terminate()
            try:
                self.gateway_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.gateway_proc.kill()
        self.gateway_proc = None

    def start_intel(self) -> None:
        if self.intel_proc is not None and self.intel_proc.poll() is None:
            return
        env = os.environ.copy()
        env.update({
            "INTEL_ENVIRONMENT": "benchmark",
            "INTEL_HOST": "127.0.0.1",
            "INTEL_HTTP_PORT": str(INTEL_HTTP_PORT),
            "INTEL_GRPC_ADDR": INTEL_GRPC_ADDR,
            "INTEL_GATEWAY_URL": GATEWAY_URL,
            "INTEL_EMBED_BACKEND": "real",
            "INTEL_EMBED_MODEL": "sentence-transformers/all-MiniLM-L6-v2",
            "INTEL_EMBED_DIM": "384",
            "INTEL_LOG_LEVEL": "WARNING",
            "HF_HUB_OFFLINE": "1",
        })
        log_fh = self.intel_log.open("a", encoding="utf-8")
        self.intel_proc = subprocess.Popen(
            ["uv", "run", "python", "-m", "app.entrypoint"], cwd=str(PY_DIR), env=env,
            stdout=log_fh, stderr=subprocess.STDOUT, text=True,
        )
        wait_http(f"{INTEL_HTTP_URL}/healthz", 120)
        wait_tcp("127.0.0.1", INTEL_GRPC_PORT, 30)
        self.log("intelligence embedding service started")

    def stop_intel(self) -> None:
        if self.intel_proc is not None and self.intel_proc.poll() is None:
            self.intel_proc.terminate()
            try:
                self.intel_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.intel_proc.kill()
        self.intel_proc = None

    def cleanup(self) -> None:
        self.stop_gateway()
        self.stop_intel()
        run_cmd(["docker", "rm", "-f", PG_CONTAINER], check=False)
        run_cmd(["docker", "rm", "-f", REDIS_CONTAINER], check=False)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def chat(self, *, model: str, messages: list[dict[str, str]], max_tokens: int,
             request_id: str, temperature: float = 0.0, seed: int = 0,
             extra: dict[str, Any] | None = None, timeout: float = 180.0,
             retries: int = 1) -> tuple[bytes, dict[str, Any], float]:
        body: dict[str, Any] = {
            "model": model,
            "messages": messages,
            "stream": False,
            "temperature": temperature,
            "max_tokens": max_tokens,
            "seed": seed,
        }
        if extra:
            body.update(extra)
        payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {API_KEY}",
            "X-Request-ID": request_id,
        }
        last_exc: Exception | None = None
        for attempt in range(retries + 1):
            req = urllib.request.Request(f"{GATEWAY_URL}/v1/chat/completions", data=payload, headers=headers, method="POST")
            started = time.monotonic()
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    raw = resp.read()
                    completed = time.monotonic()
                parsed = json.loads(raw.decode("utf-8"))
                return raw, parsed, completed
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode("utf-8", "replace")[:500]
                last_exc = BenchError(f"HTTP {exc.code} for {request_id}: {detail}")
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
            if attempt < retries:
                time.sleep(0.5)
        raise BenchError(f"request failed after {retries + 1} attempts: {last_exc}")

    @staticmethod
    def content_of(parsed: dict[str, Any]) -> str:
        return parsed.get("choices", [{}])[0].get("message", {}).get("content", "") or ""

    def wait_events(self, prefix: str, expected: int, timeout: float = 120.0) -> None:
        deadline = time.monotonic() + timeout
        sql = f"SELECT count(DISTINCT request_id) FROM execution_events WHERE request_id LIKE {sql_quote(prefix + '%')}"
        while time.monotonic() < deadline:
            value = self.psql(sql)
            if value and int(value) >= expected:
                return
            time.sleep(0.3)
        raise BenchError(f"timed out waiting for {expected} event requests with prefix {prefix}")

    def cache_outcomes(self, prefix: str) -> dict[str, str]:
        sql = (
            "SELECT request_id, COALESCE(string_agg(DISTINCT NULLIF(payload->'cache_outcome'->>'outcome',''), ','), '') "
            f"FROM execution_events WHERE request_id LIKE {sql_quote(prefix + '%')} GROUP BY request_id"
        )
        out: dict[str, str] = {}
        for line in self.psql(sql).splitlines():
            if not line:
                continue
            parts = line.split("\t")
            if len(parts) == 2:
                out[parts[0]] = parts[1]
        return out

    def close(self) -> None:
        self.cleanup()


def price_table(h: Harness) -> dict[str, dict[str, int]]:
    return h.pricing["models"]


def model_labels(h: Harness) -> dict[str, str]:
    return {role: cfg["label"] for role, cfg in h.models_cfg["models"].items()}


def cost_micros(h: Harness, label: str, prompt_tokens: int, completion_tokens: int) -> int:
    price = price_table(h)[label]
    inp = (int(prompt_tokens) * int(price["input_microdollars_per_million_tokens"]) + 999_999) // 1_000_000
    out = (int(completion_tokens) * int(price["output_microdollars_per_million_tokens"]) + 999_999) // 1_000_000
    return int(inp + out)


def metric_cache_count(h: Harness, metric: str, layer: str) -> int:
    text = urllib.request.urlopen(f"{GATEWAY_URL}/metrics", timeout=5).read().decode("utf-8")
    pattern = re.compile(rf"^{re.escape(metric)}\{{[^}}]*layer=\"{re.escape(layer)}\"[^}}]*\}}\s+([0-9.eE+-]+)$")
    total = 0.0
    for line in text.splitlines():
        match = pattern.match(line)
        if match:
            total += float(match.group(1))
    return int(round(total))


def max_tokens_for(task: dict[str, Any], *, judged: bool = False) -> int:
    if judged or task.get("judged"):
        return 128
    tier = int(task.get("tier", 1))
    if tier >= 4:
        return 256
    if tier == 3:
        return 128
    return 32


def strip_response_text(text: str) -> str:
    return (text or "").strip()


def check_exact(answer: str, expected: str) -> bool:
    return strip_response_text(answer) == str(expected)


def open_loop_latency(
    h: Harness,
    items: list[dict[str, Any]],
    *,
    rate: float,
    prefix: str,
    max_tokens: int = 16,
    warmup_discard: int = WARMUP_DISCARD,
    timeout: float = 180.0,
) -> dict[str, Any]:
    """Run a constant-arrival-rate open-loop pass; latency is completion - intended start."""
    hist = HdrHistogram()
    lag_hist = HdrHistogram()
    usages: list[dict[str, Any]] = []
    start = time.monotonic()
    futures: list[tuple[int, float, float, str, concurrent.futures.Future[Any]]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=128) as executor:
        for index, item in enumerate(items):
            intended = start + index / rate
            delay = intended - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            actual_send = time.monotonic()
            rid = f"{prefix}{index:04d}"
            messages = []
            if item.get("system"):
                messages.append({"role": "system", "content": item["system"]})
            messages.append({"role": "user", "content": item["prompt"]})
            future = executor.submit(
                h.chat, model=item["model"], messages=messages, max_tokens=max_tokens,
                request_id=rid, temperature=0.0, seed=0, timeout=timeout, retries=1,
            )
            futures.append((index, intended, actual_send, rid, future))
        measured = 0
        for index, intended, actual_send, rid, future in futures:
            _raw, parsed, completed = future.result()
            if index >= warmup_discard:
                latency_us = max(0.0, (completed - intended) * 1_000_000.0)
                lag_us = max(0.0, (actual_send - intended) * 1_000_000.0)
                hist.record(latency_us)
                lag_hist.record(lag_us)
                measured += 1
                usage = parsed.get("usage", {})
                usages.append({
                    "prompt_tokens": int(usage.get("prompt_tokens", 0)),
                    "completion_tokens": int(usage.get("completion_tokens", 0)),
                })
    histogram = hist.to_dict()
    return {
        "requests": len(items),
        "measured_requests": measured,
        "warmup_discarded": warmup_discard,
        "arrival_rate_rps": rate,
        "histogram": histogram,
        "p50_ms": histogram["percentiles_ms"]["p50_ms"],
        "p90_ms": histogram["percentiles_ms"]["p90_ms"],
        "p99_ms": histogram["percentiles_ms"]["p99_ms"],
        "p99.9_ms": histogram["percentiles_ms"]["p99.9_ms"],
        "max_ms": histogram["percentiles_ms"]["max_ms"],
        "mean_ms": histogram["percentiles_ms"]["mean_ms"],
        "send_lag_p50_ms": lag_hist.to_dict()["percentiles_ms"]["p50_ms"],
        "usages": usages,
    }


def aggregate_latency_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for metric in ("p50_ms", "p90_ms", "p99_ms", "p99.9_ms", "max_ms"):
        summary[metric] = aggregate_cells(runs, metric)
    summary["unstable"] = summary["p50_ms"]["unstable"]
    summary["runs"] = [
        {k: run[k] for k in ("requests", "measured_requests", "warmup_discarded", "arrival_rate_rps", "p50_ms", "p90_ms", "p99_ms", "p99.9_ms", "max_ms", "mean_ms", "send_lag_p50_ms", "histogram")}
        for run in runs
    ]
    return summary


def run_labeling(h: Harness, tasks: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    h.log("starting labeling run through gateway")
    h.start_gateway(cache_enabled=False, semantic_enabled=False, intel_enabled=False)
    prefix = f"qual-{h.run_id}-label-"
    labels_by_role = model_labels(h)
    rows: list[dict[str, Any]] = []
    expected_objective = 0
    for role in ("small", "medium", "large"):
        label = labels_by_role[role]
        h.log(f"labeling with {role}={label} ({len(tasks)} tasks)")
        for task in tasks:
            task_id = task["task_id"]
            rid = f"{prefix}{role}-{task_id}"
            started = time.monotonic()
            _raw, parsed, completed = h.chat(
                model=label,
                messages=[{"role": "user", "content": task["prompt"]}],
                max_tokens=max_tokens_for(task),
                request_id=rid,
            )
            elapsed_ms = (time.monotonic() - started) * 1000.0
            content = h.content_of(parsed)
            h.responses[(task_id, role)] = content
            usage = parsed.get("usage", {})
            prompt_tokens = int(usage.get("prompt_tokens", 0))
            completion_tokens = int(usage.get("completion_tokens", 0))
            judged = bool(task.get("judged"))
            score: int | None = None
            reason = "judged_task"
            if not judged:
                expected_objective += 1
                checked = check_response(task, content)
                score = 1 if checked["passed"] else 0
                reason = checked["reason"]
            row = {
                "task_id": task_id,
                "tier": task["tier"],
                "split": task["split"],
                "judged": judged,
                "model_role": role,
                "model_label": label,
                "model_digest": h.model_meta[role]["digest"],
                "request_id": rid,
                "quality_score": score,
                "quality_source": None if judged else "checker",
                "quality_eval_version": None if judged else h.eval_version,
                "checker_reason": reason,
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "cost_micros": cost_micros(h, label, prompt_tokens, completion_tokens),
                "elapsed_ms": round(elapsed_ms, 3),
                "seed": int(h.models_cfg["seed"]),
                "temperature": float(h.models_cfg["temperature"]),
            }
            row.update(synthetic_cost_fields())
            rows.append(row)
            h.usage[(task_id, role)] = {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "cost_micros": row["cost_micros"],
            }
    h.log("waiting for routing/event shipping")
    h.wait_events(prefix, len(rows), timeout=180)
    objective_rows = [row for row in rows if not row["judged"]]
    values = ", ".join(
        f"({sql_quote(row['request_id'])}, {row['quality_score']}::double precision, {sql_quote(h.eval_version)})"
        for row in objective_rows
    )
    h.log(f"writing {len(objective_rows)} checker quality labels into routing_history/execution_events")
    h.psql_script(
        "BEGIN;\n"
        f"UPDATE routing_history AS r SET quality_score=v.score, quality_source='checker', quality_eval_version=v.ver "
        f"FROM (VALUES {values}) AS v(request_id, score, ver) WHERE r.request_id=v.request_id;\n"
        f"UPDATE execution_events AS e SET quality_score=v.score, quality_source='checker', quality_eval_version=v.ver "
        f"FROM (VALUES {values}) AS v(request_id, score, ver) WHERE e.request_id=v.request_id;\n"
        "COMMIT;\n"
    )
    expected: dict[str, tuple[str, str, str]] = {}
    for row in rows:
        expected[row["request_id"]] = (
            row["model_label"],
            "" if row["quality_score"] is None else str(row["quality_score"]),
            "" if row["judged"] else h.eval_version,
        )
    view_rows: dict[str, tuple[str, str, str]] = {}
    sql = (
        "SELECT request_id, chosen_model, COALESCE(quality_score::text,''), COALESCE(quality_source,''), COALESCE(quality_eval_version,'') "
        f"FROM routing_training_view WHERE request_id LIKE {sql_quote(prefix + '%')}"
    )
    for line in h.psql(sql).splitlines():
        parts = line.split("\t")
        if len(parts) == 5:
            view_rows[parts[0]] = (parts[1], parts[2], parts[3], parts[4])
    missing = []
    mismatches = []
    for rid, want_model, want_score, want_source, want_ver in [
        (rid, v[0], v[1], ("checker" if v[1] != "" else ""), v[2]) for rid, v in expected.items()
    ]:
        got = view_rows.get(rid)
        if got is None:
            missing.append(rid)
        elif got != (want_model, want_score, want_source, want_ver):
            mismatches.append({"request_id": rid, "expected": [want_model, want_score, want_source, want_ver], "got": list(got)})
    if missing or mismatches:
        raise BenchError(f"routing_training_view coverage failed: missing={len(missing)} mismatches={mismatches[:3]}")
    coverage = {"splits": {}, "tiers": {}, "objective_labeled": 0, "judged_unscored": 0}
    for row in rows:
        if row["judged"]:
            coverage["judged_unscored"] += 1
            continue
        coverage["objective_labeled"] += 1
        coverage["splits"][row["split"]] = coverage["splits"].get(row["split"], 0) + 1
        key = str(row["tier"])
        coverage["tiers"][key] = coverage["tiers"].get(key, 0) + 1
    if set(coverage["splits"]) != {"train", "val", "test"}:
        raise BenchError(f"not all splits populated: {coverage['splits']}")
    h.label_rows = rows  # type: ignore[attr-defined]
    h.prefix = prefix  # type: ignore[attr-defined]
    labels_path = h.results_dir / "quality_labels.jsonl"
    labels_path.parent.mkdir(parents=True, exist_ok=True)
    with labels_path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    per_model: dict[str, Any] = {}
    for role in ("small", "medium", "large"):
        role_rows = [r for r in objective_rows if r["model_role"] == role and r["split"] == "test"]
        correct = sum(1 for r in role_rows if r["quality_score"] == 1)
        cost = sum(int(r["cost_micros"]) for r in role_rows)
        per_model[role] = {
            "model_label": labels_by_role[role],
            "test_tasks": len(role_rows),
            "accuracy": wilson_interval(correct, len(role_rows)),
            "synthetic_cost_micros": cost,
            **synthetic_cost_fields(),
        }
    result = {
        "result_kind": "quality_labeling",
        "environment": h.env_fp,
        "run_id": h.run_id,
        "dataset_path": str(DATASET_PATH.relative_to(ROOT)),
        "dataset_sha256": hashlib.sha256(DATASET_PATH.read_bytes()).hexdigest(),
        "quality_eval_version": h.eval_version,
        "models": h.model_meta,
        "judge": h.models_cfg["judge"],
        "pricing_version": h.pricing["version"],
        "pricing_basis": h.pricing["pricing_basis"],
        "seed": int(h.models_cfg["seed"]),
        "temperature": float(h.models_cfg["temperature"]),
        "runs_total": len(rows),
        "objective_runs": expected_objective,
        "coverage": coverage,
        "coverage_assertion": {"passed": True, "missing": 0, "mismatches": 0},
        "per_model_test": per_model,
        "synthetic_cost_fields": synthetic_cost_fields(),
    }
    write_json(h.results_dir / "labeling.json", result)
    h.log(f"labeling complete: {len(rows)} runs, {len(objective_rows)} checker labels")
    return rows, result


def run_judge(h: Harness, tasks: list[dict[str, Any]], labels: list[dict[str, Any]]) -> dict[str, Any]:
    h.log("running pairwise judge on judged subset")
    judged_tasks = [t for t in tasks if t.get("judged")]
    if not judged_tasks:
        raise BenchError("no judged tasks")
    judge_role = h.models_cfg["judge"]["role"]
    judge_model = model_labels(h)[judge_role]
    prefix = f"qual-{h.run_id}-judge-"
    pairs = [("small", "medium"), ("small", "large"), ("medium", "large")]
    rows: list[dict[str, Any]] = []
    parse_errors = 0
    for task in judged_tasks:
        task_id = task["task_id"]
        for role_a, role_b in pairs:
            answers = {"A": h.responses[(task_id, role_a)], "B": h.responses[(task_id, role_b)]}
            order_results = []
            for order_index, (first, second) in enumerate([(role_a, role_b), (role_b, role_a)]):
                prompt = (
                    f"Rubric {JUDGE_RUBRIC_VERSION}: judge relevance, correctness, clarity, and completeness. "
                    "Compare Answer A and Answer B for the task. Return only JSON with key winner set to A, B, or tie.\n\n"
                    f"Task:\n{task['prompt']}\n\nAnswer A:\n{answers['A' if first == role_a else 'B']}\n\n"
                    f"Answer B:\n{answers['B' if first == role_a else 'A']}\n"
                )
                rid = f"{prefix}{task_id}-{role_a}-{role_b}-{order_index}"
                winner = None
                for attempt in range(2):
                    _raw, parsed, _completed = h.chat(
                        model=judge_model,
                        messages=[{"role": "user", "content": prompt}],
                        max_tokens=64,
                        request_id=f"{rid}-a{attempt}",
                    )
                    text = h.content_of(parsed)
                    try:
                        candidate = json.loads(text[text.find("{"): text.rfind("}") + 1])
                        value = str(candidate.get("winner", "")).strip()
                        if value in {"A", "B", "tie"}:
                            winner = value
                            break
                    except Exception:  # noqa: BLE001
                        pass
                    match = re.search(r'"winner"\s*:\s*"(A|B|tie)"', text, flags=re.I)
                    if match:
                        winner = match.group(1).upper() if match.group(1).lower() != "tie" else "tie"
                        break
                if winner is None:
                    parse_errors += 1
                    winner = "tie"
                order_results.append({
                    "order": "AB" if order_index == 0 else "BA",
                    "winner_label": winner,
                    "winner_role": (
                        first if winner == "A" else second if winner == "B" else "tie"
                    ),
                })
            first_win = order_results[0]["winner_role"]
            second_win = order_results[1]["winner_role"]
            position_consistent = first_win == second_win
            resolved = first_win if position_consistent else "tie"
            rows.append({
                "task_id": task_id,
                "split": task["split"],
                "pair": f"{role_a}-vs-{role_b}",
                "role_a": role_a,
                "role_b": role_b,
                "orders": order_results,
                "position_consistent": position_consistent,
                "resolved_winner_role": resolved,
                "judge_model": judge_model,
            })
    consistent = sum(1 for r in rows if r["position_consistent"])
    self_pairs = [r for r in rows if judge_role in (r["role_a"], r["role_b"])]
    self_wins = sum(1 for r in self_pairs if r["resolved_winner_role"] == judge_role)
    self_losses = sum(1 for r in self_pairs if r["resolved_winner_role"] not in {judge_role, "tie"})
    self_ties = len(self_pairs) - self_wins - self_losses
    order_a = sum(1 for r in rows for o in r["orders"] if o["winner_label"] == "A")
    order_b = sum(1 for r in rows for o in r["orders"] if o["winner_label"] == "B")
    order_ties = sum(1 for r in rows for o in r["orders"] if o["winner_label"] == "tie")
    human_rows = []
    human_mapping = []
    for index, task in enumerate(judged_tasks, 1):
        task_id = task["task_id"]
        pair = ("small", "large")
        order_ab = (int(hashlib.sha256(task_id.encode()).hexdigest()[:2], 16) % 2 == 0)
        role_a, role_b = pair if order_ab else (pair[1], pair[0])
        item_id = f"h-{index:03d}"
        human_rows.append({
            "item_id": item_id,
            "task_id": task_id,
            "prompt": task["prompt"],
            "answer_a": h.responses[(task_id, role_a)],
            "answer_b": h.responses[(task_id, role_b)],
            "preferred": "",
            "notes": "",
            "rubric_version": JUDGE_RUBRIC_VERSION,
        })
        matching = next(
            (r for r in rows if r["task_id"] == task_id and set((r["role_a"], r["role_b"])) == set(pair)),
            None,
        )
        human_mapping.append({
            "item_id": item_id,
            "task_id": task_id,
            "role_a": role_a,
            "role_b": role_b,
            "judge_resolved_winner_role": matching["resolved_winner_role"] if matching else "tie",
        })
    template_path = h.results_dir / "judge_human_template.jsonl"
    with template_path.open("w", encoding="utf-8") as fh:
        for row in human_rows:
            fh.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    result = {
        "result_kind": "judge_pairwise",
        "environment": h.env_fp,
        "rubric_version": JUDGE_RUBRIC_VERSION,
        "quality_eval_version": f"{h.eval_version};rubric={JUDGE_RUBRIC_VERSION}",
        "judge_role": judge_role,
        "judge_model": judge_model,
        "judge_model_metadata": h.model_meta[judge_role],
        "judged_tasks": len(judged_tasks),
        "pairs_per_task": len(pairs),
        "comparisons": len(rows),
        "positions": len(rows) * 2,
        "position_consistency": wilson_interval(consistent, len(rows)),
        "position_bias": {"A_wins": order_a, "B_wins": order_b, "ties": order_ties},
        "self_preference": {
            "judge_role": judge_role,
            "comparisons_involving_judge": len(self_pairs),
            "judge_wins": self_wins,
            "judge_losses": self_losses,
            "ties": self_ties,
            "win_rate_excluding_ties": round(self_wins / (self_wins + self_losses), 6) if (self_wins + self_losses) else None,
        },
        "parse_errors": parse_errors,
        "human_sample": human_mapping,
        "judge_human_agreement": {
            "status": "not_reported",
            "reason": "no human labels supplied; template committed with empty preferred fields",
            "template_path": str(template_path.relative_to(ROOT)),
            "sample_size": len(human_rows),
        },
        "pairwise_results": rows,
    }
    write_json(h.results_dir / "judge_pairwise.json", result)
    h.log(f"judge complete: {len(rows)} pairwise comparisons, position consistency {consistent}/{len(rows)}")
    return result


def select_strategy_roles(h: Harness, task: dict[str, Any], strategy_name: str, strategy_cfg: dict[str, Any],
                          labels_by_role: dict[str, str]) -> str:
    kind = strategy_cfg["kind"]
    if kind == "always":
        return strategy_cfg["role"]
    if kind == "tier_rule":
        return strategy_cfg["mapping"][str(task["tier"])]
    if kind == "cheapest_eligible":
        candidates = []
        for role, cfg in h.models_cfg["models"].items():
            if int(cfg.get("max_tier", 1)) >= int(task["tier"]):
                price = price_table(h)[labels_by_role[role]]
                price_score = int(price["input_microdollars_per_million_tokens"]) + int(price["output_microdollars_per_million_tokens"])
                candidates.append((price_score, labels_by_role[role], role))
        if not candidates:
            raise BenchError(f"no eligible model for tier {task['tier']}")
        return sorted(candidates)[0][2]
    raise BenchError(f"unknown strategy kind {kind}")


def run_baselines(h: Harness, tasks: list[dict[str, Any]], labels: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
    h.log("computing static strategy baselines and oracle on test split")
    labels_by_role = model_labels(h)
    objective_rows = [r for r in labels if not r["judged"]]
    row_index = {(r["task_id"], r["model_role"]): r for r in objective_rows}
    test_tasks = [t for t in tasks if not t.get("judged") and t["split"] == "test"]
    if not test_tasks:
        raise BenchError("no objective test tasks")
    strategies_cfg = h.heuristics["strategies"]
    strategies: dict[str, Any] = {}
    selected_by_strategy: dict[str, list[tuple[dict[str, Any], str]]] = {}
    for name, cfg in strategies_cfg.items():
        chosen = []
        correct = 0
        total_cost = 0
        role_counts: dict[str, int] = {}
        for task in test_tasks:
            role = select_strategy_roles(h, task, name, cfg, labels_by_role)
            chosen.append((task, role))
            row = row_index[(task["task_id"], role)]
            correct += int(row["quality_score"] == 1)
            total_cost += int(row["cost_micros"])
            role_counts[role] = role_counts.get(role, 0) + 1
        strategies[name] = {
            "kind": cfg["kind"],
            "config": cfg,
            "test_tasks": len(test_tasks),
            "role_counts": role_counts,
            "accuracy": wilson_interval(correct, len(test_tasks)),
            "synthetic_cost_micros": total_cost,
            "synthetic_cost_per_task_micros": round(total_cost / len(test_tasks), 3),
            **synthetic_cost_fields(),
        }
        selected_by_strategy[name] = chosen
    oracle_rows = []
    solved = 0
    oracle_cost = 0
    for task in test_tasks:
        options = []
        for role in ("small", "medium", "large"):
            row = row_index[(task["task_id"], role)]
            if row["quality_score"] == 1:
                options.append((int(row["cost_micros"]), role))
        if options:
            solved += 1
            best_cost, best_role = sorted(options)[0]
            oracle_cost += best_cost
            oracle_rows.append({
                "task_id": task["task_id"], "tier": task["tier"],
                "cheapest_correct_role": best_role, "cost_micros": best_cost,
            })
        else:
            oracle_rows.append({
                "task_id": task["task_id"], "tier": task["tier"],
                "cheapest_correct_role": None, "cost_micros": None,
            })
    oracle = {
        "definition": "per task, cheapest model whose checker score is 1; unsolved tasks have no correct model",
        "test_tasks": len(test_tasks),
        "solved_tasks": solved,
        "unsolved_tasks": len(test_tasks) - solved,
        "accuracy": wilson_interval(solved, len(test_tasks)),
        "synthetic_cost_micros": oracle_cost,
        "synthetic_cost_per_solved_task_micros": round(oracle_cost / solved, 3) if solved else None,
        "tasks": oracle_rows,
        **synthetic_cost_fields(),
    }
    h.log(f"measuring open-loop latency for {len(strategies)} strategy cells at {RATE} rps")
    for name, chosen in selected_by_strategy.items():
        runs = []
        for run_index in range(LATENCY_RUNS):
            items = [
                {"prompt": task["prompt"], "model": labels_by_role[role], "task_id": task["task_id"]}
                for task, role in chosen
            ]
            prefix = f"qual-{h.run_id}-lat-{name.replace('-', '')}-{run_index}-"
            measured = open_loop_latency(h, items, rate=RATE, prefix=prefix, max_tokens=int(os.environ.get("QUALITY_LATENCY_MAX_TOKENS", "16")))
            measured["run_index"] = run_index
            measured.pop("usages", None)
            runs.append(measured)
        strategies[name]["latency"] = aggregate_latency_runs(runs)
        strategies[name]["latency_basis"] = {
            "method": "open-loop constant-arrival-rate; latency from intended scheduled start to completion",
            "rate_rps": RATE,
            "runs": LATENCY_RUNS,
            "warmup_discarded": WARMUP_DISCARD,
            "max_tokens": int(os.environ.get("QUALITY_LATENCY_MAX_TOKENS", "16")),
            "histogram": "base-2 HDR, 3 significant digits, microseconds",
        }
    pareto_points = []
    for name, data in strategies.items():
        pareto_points.append({
            "strategy": name,
            "accuracy": data["accuracy"]["rate"],
            "accuracy_wilson": data["accuracy"],
            "synthetic_cost_micros": data["synthetic_cost_micros"],
            "latency_p50_ms_median": data["latency"]["p50_ms"]["median"],
            "latency_p99_ms_median": data["latency"]["p99_ms"]["median"],
            "unstable": data["latency"]["unstable"],
            **synthetic_cost_fields(),
        })
    pareto_points.append({
        "strategy": "oracle",
        "accuracy": oracle["accuracy"]["rate"],
        "accuracy_wilson": oracle["accuracy"],
        "synthetic_cost_micros": oracle["synthetic_cost_micros"],
        "latency_p50_ms_median": None,
        "latency_p99_ms_median": None,
        "unstable": False,
        "note": "cost sums cheapest correct model per solved task; unsolved tasks excluded from cost",
        **synthetic_cost_fields(),
    })
    result = {
        "result_kind": "static_strategy_baselines",
        "environment": h.env_fp,
        "pricing_version": h.pricing["version"],
        "pricing_basis": h.pricing["pricing_basis"],
        "heuristics_version": h.heuristics["version"],
        "heuristics_note": h.heuristics["note"],
        "models": h.model_meta,
        "test_tasks": len(test_tasks),
        "strategies": strategies,
        "oracle": oracle,
        "pareto": pareto_points,
        "synthetic_cost_fields": synthetic_cost_fields(),
    }
    pareto = {
        "result_kind": "quality_cost_pareto",
        "environment": h.env_fp,
        "pricing_version": h.pricing["version"],
        "pricing_basis": h.pricing["pricing_basis"],
        "points": pareto_points,
        "oracle": {k: oracle[k] for k in ("definition", "test_tasks", "solved_tasks", "unsolved_tasks", "accuracy", "synthetic_cost_micros", "synthetic_cost_per_solved_task_micros")},
        **synthetic_cost_fields(),
    }
    write_json(h.results_dir / "baselines.json", result)
    write_json(h.results_dir / "pareto.json", pareto)
    h.log("baselines complete")
    return result, pareto


def run_exact_cache(h: Harness, tasks: list[dict[str, Any]]) -> dict[str, Any]:
    h.log("running exact cache correctness")
    cache_role = "medium"
    small_model = model_labels(h)[cache_role]
    h.redis_flush()
    h.start_gateway(cache_enabled=True, semantic_enabled=False, intel_enabled=False, epoch="quality-exact")
    objective = [t for t in tasks if not t.get("judged")]
    sample = []
    seen_prompts: set[str] = set()
    for task in sorted(objective, key=lambda t: (int(t["tier"]), t["task_id"])):
        if task["prompt"] in seen_prompts:
            continue
        seen_prompts.add(task["prompt"])
        sample.append(task)
        if len(sample) == 100:
            break
    if len(sample) < 100:
        raise BenchError("need 100 unique objective prompts for exact cache sample")
    base_prefix = f"qual-{h.run_id}-exact-base-"
    hit_prefix = f"qual-{h.run_id}-exact-hit-"
    mut_prefix = f"qual-{h.run_id}-exact-mut-"
    live_bodies: list[bytes] = []
    live_contents: list[bytes] = []
    for index, task in enumerate(sample):
        raw, parsed, _ = h.chat(
            model=small_model,
            messages=[{"role": "user", "content": task["prompt"]}],
            max_tokens=64,
            request_id=f"{base_prefix}{index:03d}",
        )
        live_bodies.append(raw)
        live_contents.append(h.content_of(parsed).encode("utf-8"))
    exact_misses_after_base = metric_cache_count(h, "cache_misses_total", "exact")
    exact_hits_after_base = metric_cache_count(h, "cache_hits_total", "exact")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if h.redis_dbsize() >= len(sample):
            break
        time.sleep(0.1)
    else:
        raise BenchError(f"exact cache did not populate 100 entries (dbsize={h.redis_dbsize()})")
    cached_bodies: list[bytes] = []
    cached_contents: list[bytes] = []
    for index, task in enumerate(sample):
        raw, parsed, _ = h.chat(
            model=small_model,
            messages=[{"role": "user", "content": task["prompt"]}],
            max_tokens=64,
            request_id=f"{hit_prefix}{index:03d}",
        )
        cached_bodies.append(raw)
        cached_contents.append(h.content_of(parsed).encode("utf-8"))
    exact_hits_after_hits = metric_cache_count(h, "cache_hits_total", "exact")
    # 100 single-field request mutations, ten per field.
    fields = [
        "max_tokens", "top_p", "seed", "stop", "temperature",
        "system_prompt", "user_text", "model", "presence_penalty", "history",
    ]
    mutation_records = []
    medium_model = model_labels(h)["large"]
    for index, task in enumerate(sample):
        field = fields[index % len(fields)]
        messages = [{"role": "user", "content": task["prompt"]}]
        kwargs: dict[str, Any] = {
            "model": small_model, "messages": messages, "max_tokens": 64,
            "request_id": f"{mut_prefix}{index:03d}", "temperature": 0.0, "seed": 0,
        }
        if field == "max_tokens":
            kwargs["max_tokens"] = 68
        elif field == "top_p":
            kwargs["extra"] = {"top_p": 0.8}
        elif field == "seed":
            kwargs["seed"] = 1
        elif field == "stop":
            kwargs["extra"] = {"stop": ["END"]}
        elif field == "temperature":
            kwargs["temperature"] = 0.1
        elif field == "system_prompt":
            kwargs["messages"] = [{"role": "system", "content": "Answer briefly."}, *messages]
        elif field == "user_text":
            kwargs["messages"] = [{"role": "user", "content": task["prompt"] + " "}]
        elif field == "model":
            kwargs["model"] = medium_model
        elif field == "presence_penalty":
            kwargs["extra"] = {"presence_penalty": 0.2}
        elif field == "history":
            kwargs["messages"] = [
                {"role": "user", "content": task["prompt"]},
                {"role": "assistant", "content": "ok"},
                {"role": "user", "content": "Repeat the answer."},
            ]
        _raw, _parsed, _ = h.chat(**kwargs)
        mutation_records.append({"index": index, "field": field, "request_id": kwargs["request_id"]})
    exact_hits_after_mutations = metric_cache_count(h, "cache_hits_total", "exact")
    semantic_hits_after_mutations = metric_cache_count(h, "cache_hits_total", "semantic")
    answer_identical = 0
    body_identical = 0
    for index in range(len(sample)):
        if live_bodies[index] == cached_bodies[index]:
            body_identical += 1
        if live_contents[index] == cached_contents[index]:
            answer_identical += 1
    live_misses = exact_misses_after_base
    cached_hits = exact_hits_after_hits
    mutation_hits_count = max(0, exact_hits_after_mutations - exact_hits_after_hits)
    mutation_misses = len(sample) - mutation_hits_count
    mutation_hits = [] if mutation_hits_count == 0 else [{"count": mutation_hits_count, "note": "exact cache metric increased during mutations"}]
    result = {
        "result_kind": "exact_cache_correctness",
        "environment": h.env_fp,
        "model": small_model,
        "sample_size": len(sample),
        "assertions": {
            "answer_bytes_identical": {"passed": answer_identical == len(sample), "count": answer_identical, "expected": len(sample)},
            "full_body_bytes_identical": {"passed": body_identical == len(sample), "count": body_identical, "expected": len(sample)},
            "live_first_request_miss": {"passed": live_misses == len(sample), "count": live_misses, "expected": len(sample)},
            "cached_second_request_hit": {"passed": cached_hits == len(sample), "count": cached_hits, "expected": len(sample)},
            "param_mutation_miss": {"passed": mutation_misses == len(sample), "count": mutation_misses, "expected": len(sample)},
        },
        "mutation_fields": fields,
        "mutation_hits": mutation_hits,
        "all_assertions_passed": all([
            answer_identical == len(sample), body_identical == len(sample),
            live_misses == len(sample), cached_hits == len(sample), mutation_misses == len(sample),
        ]),
        "synthetic_cost_fields": synthetic_cost_fields(),
    }
    write_json(h.results_dir / "exact_cache.json", result)
    h.log(f"exact cache complete: answer_identical={answer_identical}/100 body_identical={body_identical}/100 mutations_missed={mutation_misses}/100")
    if not result["all_assertions_passed"]:
        raise BenchError(f"exact cache assertions failed; see exact_cache.json: {result['assertions']}")
    return result


def run_semantic_cache(h: Harness, tasks: list[dict[str, Any]]) -> dict[str, Any]:
    h.log("running semantic cache correctness sweep")
    probes = [json.loads(line) for line in SEMANTIC_PROBES.read_text(encoding="utf-8").splitlines() if line.strip()]
    thresholds = [0.90, 0.95, 0.98]
    cache_role = "medium"
    small_model = model_labels(h)[cache_role]
    positive_probes = [p for p in probes if p["kind"] == "positive"]
    threshold_results = []
    for threshold in thresholds:
        h.redis_flush()
        h.psql_script("DELETE FROM semantic_cache_entries;")
        h.start_gateway(cache_enabled=True, semantic_enabled=True, threshold=threshold, intel_enabled=True, epoch=f"sem-{threshold}")
        tag = str(threshold).replace(".", "")
        prefix = f"qual-{h.run_id}-sem-{tag}-"
        item_records = []
        for index, probe in enumerate(probes):
            system_text = f"Semantic correctness case {probe['id']}. Follow the user instruction exactly."
            base_rid = f"{prefix}base-{probe['id']}"
            query_rid = f"{prefix}query-{probe['id']}"
            _raw, base_parsed, _ = h.chat(
                model=small_model,
                messages=[{"role": "system", "content": system_text}, {"role": "user", "content": probe["base_prompt"]}],
                max_tokens=64, request_id=base_rid,
            )
            base_answer = h.content_of(base_parsed)
            base_correct = check_exact(base_answer, probe["base_expected"])
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                count = int(h.psql("SELECT count(*) FROM semantic_cache_entries;") or "0")
                if count >= index + 1:
                    break
                time.sleep(0.05)
            semantic_hits_before = metric_cache_count(h, "cache_hits_total", "semantic")
            _raw, query_parsed, _ = h.chat(
                model=small_model,
                messages=[{"role": "system", "content": system_text}, {"role": "user", "content": probe["query_prompt"]}],
                max_tokens=64, request_id=query_rid,
            )
            semantic_hits_after = metric_cache_count(h, "cache_hits_total", "semantic")
            hit = semantic_hits_after > semantic_hits_before
            query_answer = h.content_of(query_parsed)
            query_correct = check_exact(query_answer, probe["query_expected"])
            item_records.append({
                "id": probe["id"], "kind": probe["kind"], "base_request_id": base_rid,
                "query_request_id": query_rid, "base_correct": base_correct,
                "query_correct": query_correct, "semantic_hit": hit,
                "cache_outcome": "semantic_hit" if hit else "miss",
            })
        hit_count = 0
        hit_correct = 0
        false_hits = 0
        false_hits_by_kind = {"positive": 0, "negative": 0}
        hits_by_kind = {"positive": 0, "negative": 0}
        for record in item_records:
            hit = bool(record["semantic_hit"])
            if hit:
                hit_count += 1
                hits_by_kind[record["kind"]] += 1
                if record["query_correct"]:
                    hit_correct += 1
                else:
                    false_hits += 1
                    false_hits_by_kind[record["kind"]] += 1
        # Open-loop latency cells: semantic hit vs guaranteed-partition miss.
        hit_runs = []
        miss_runs = []
        miss_usages = []
        latency_probe_count = 10
        for run_index in range(LATENCY_RUNS):
            hit_items = []
            for probe in positive_probes[:latency_probe_count]:
                hit_items.append({
                    "prompt": probe["query_prompt"],
                    "system": f"Semantic correctness case {probe['id']}. Follow the user instruction exactly.",
                    "model": small_model,
                })
            hit_prefix = f"qual-{h.run_id}-semlat-hit-{tag}-{run_index}-"
            hit_run = open_loop_latency(h, hit_items, rate=RATE, prefix=hit_prefix, max_tokens=64)
            hit_run["run_index"] = run_index
            hit_run.pop("usages", None)
            hit_runs.append(hit_run)
            miss_items = []
            run_salt = uuid.uuid4().hex[:8]
            for probe in positive_probes[:latency_probe_count]:
                miss_items.append({
                    "prompt": probe["query_prompt"],
                    "system": f"Unseen semantic miss case {probe['id']} {run_salt}.",
                    "model": small_model,
                })
            miss_prefix = f"qual-{h.run_id}-semlat-miss-{tag}-{run_index}-"
            miss_run = open_loop_latency(h, miss_items, rate=RATE, prefix=miss_prefix, max_tokens=64)
            usages = miss_run.pop("usages", [])
            if run_index == 0:
                miss_usages = usages
            miss_run["run_index"] = run_index
            miss_runs.append(miss_run)
        hit_latency = aggregate_latency_runs(hit_runs)
        miss_latency = aggregate_latency_runs(miss_runs)
        total = len(probes)
        hit_rate = wilson_interval(hit_count, total)
        false_hit_rate = wilson_interval(false_hits, total)
        hit_correctness = wilson_interval(hit_correct, hit_count)
        avg_miss_cost = 0.0
        if miss_usages:
            costs = [
                cost_micros(h, small_model, u["prompt_tokens"], u["completion_tokens"])
                for u in miss_usages
            ]
            avg_miss_cost = sum(costs) / len(costs)
        latency_saved = (
            hit_latency["p50_ms"]["median"] is not None and miss_latency["p50_ms"]["median"] is not None
            and round(miss_latency["p50_ms"]["median"] - hit_latency["p50_ms"]["median"], 4)
        )
        threshold_results.append({
            "threshold": threshold,
            "total_queries": total,
            "positive_queries": len(positive_probes),
            "negative_queries": total - len(positive_probes),
            "semantic_hits": hit_count,
            "hit_rate": hit_rate,
            "hit_answer_correctness": hit_correctness,
            "checked_hit_answers": hit_count,
            "false_hits": false_hits,
            "false_hit_rate": false_hit_rate,
            "false_hit_definition": "semantic cache hit whose returned answer fails the task checker, divided by all queries",
            "false_hits_by_kind": false_hits_by_kind,
            "hits_by_kind": hits_by_kind,
            "base_seed_correct": sum(1 for r in item_records if r["base_correct"]),
            "overall_query_correct": sum(1 for r in item_records if r["query_correct"]),
            "latency": {
                "hit": hit_latency,
                "miss": miss_latency,
                "latency_saved_p50_ms": latency_saved,
                "basis": {
                    "method": "open-loop constant-arrival-rate; latency from intended scheduled start to completion",
                    "rate_rps": RATE,
                    "runs": LATENCY_RUNS,
                    "warmup_discarded": WARMUP_DISCARD,
                    "probes_per_run": latency_probe_count,
                    "histogram": "base-2 HDR, 3 significant digits, microseconds",
                },
            },
            "synthetic_cost_saved_per_request_microdollars": round(avg_miss_cost, 4),
            "synthetic_cost_saved_for_100_queries_microdollars": round(avg_miss_cost * total, 4),
            "cost_basis": SYNTHETIC_LABEL,
            "cost_synthetic": True,
            "probes": item_records,
        })
        write_json(h.results_dir / f"semantic_threshold_{threshold:.2f}.json", {
            "result_kind": "semantic_cache_correctness_threshold",
            "environment": h.env_fp,
            "threshold": threshold,
            "model": small_model,
            "summary": {k: v for k, v in threshold_results[-1].items() if k != "probes"},
            "probes": item_records,
            "synthetic_cost_fields": synthetic_cost_fields(),
        })
        h.log(
            f"semantic threshold {threshold}: hits={hit_count}/{total}, correctness={hit_correct}/{hit_count}, "
            f"false_hits={false_hits}/{total}, p50 saved={latency_saved}"
        )
    safe_thresholds = [
        item["threshold"] for item in threshold_results
        if item["false_hits"] == 0 and item["false_hit_rate"]["high"] <= 0.05
    ]
    result = {
        "result_kind": "semantic_cache_correctness_sweep",
        "environment": h.env_fp,
        "model": small_model,
        "embedding_backend": "real",
        "embedding_model": "sentence-transformers/all-MiniLM-L6-v2",
        "thresholds": thresholds,
        "safety_criterion": "recommend only if false_hits == 0 and 95% Wilson upper bound on false_hit_rate <= 0.05",
        "safe_thresholds": safe_thresholds,
        "safe_to_recommend": bool(safe_thresholds),
        "recommendation": (
            f"thresholds {safe_thresholds} meet the predeclared safety criterion"
            if safe_thresholds else "none: no tested threshold meets the predeclared safety criterion"
        ),
        "results": [{k: v for k, v in item.items() if k != "probes"} for item in threshold_results],
        "pricing_version": h.pricing["version"],
        "pricing_basis": h.pricing["pricing_basis"],
        "synthetic_cost_fields": synthetic_cost_fields(),
    }
    write_json(h.results_dir / "semantic_cache.json", result)
    write_json(h.results_dir / "semantic_false_hits.json", {
        "result_kind": "semantic_false_hit_table",
        "environment": h.env_fp,
        "false_hit_definition": "semantic cache hit whose returned answer fails the task checker, divided by all queries",
        "rows": [
            {
                "threshold": item["threshold"],
                "queries": item["total_queries"],
                "hits": item["semantic_hits"],
                "hit_rate": item["hit_rate"],
                "hit_answer_correctness": item["hit_answer_correctness"],
                "false_hits": item["false_hits"],
                "false_hit_rate": item["false_hit_rate"],
                "false_hits_by_kind": item["false_hits_by_kind"],
            }
            for item in threshold_results
        ],
        "safety_criterion": result["safety_criterion"],
        "safe_thresholds": safe_thresholds,
        "synthetic_cost_fields": synthetic_cost_fields(),
    })
    h.log(f"semantic cache complete: safe_to_recommend={bool(safe_thresholds)}")
    return result


def fmt_ci(interval: dict[str, Any], digits: int = 4) -> str:
    return f"{interval['rate']:.{digits}f} [{interval['low']:.{digits}f}, {interval['high']:.{digits}f}]"


def fmt_ms(stat: dict[str, Any]) -> str:
    if stat.get("median") is None:
        return "n/a"
    return f"{stat['median']:.3f} ({stat['min']:.3f}-{stat['max']:.3f})"


def write_docs(h: Harness, labeling: dict[str, Any], judge: dict[str, Any],
               baselines: dict[str, Any], exact: dict[str, Any], semantic: dict[str, Any]) -> None:
    docs_dir = ROOT / "docs" / "benchmarks"
    docs_dir.mkdir(parents=True, exist_ok=True)
    env = h.env_fp
    lines = []
    lines.append("# Quality and cost benchmarks (Phase 8)\n")
    lines.append("Generated from committed raw results by `make bench-quality`. Every cost number below is derived from prices labelled **synthetic, tier-proportional, not real vendor pricing**.\n")
    lines.append("## Methodology\n")
    lines.append(f"- Source commit: `{env['commit_hash']}`; tracked tree clean: `{env['tracked_tree_clean']}`. Environment: {env['cpu_model']}, {env['cores']} cores, {env['ram_bytes']} bytes RAM, kernel `{env['kernel']}`, CPU governor `{env['cpu_governor']}`, Go `{env['go_version']}`, Python `{env['python_version']}`, Docker `{env['docker_version']}`. Container limits: `{json.dumps(env['container_limits'], sort_keys=True)}`.")
    lines.append("- Dataset: authored tasks in `benchmarks/routing/testdata/quality_tasks.jsonl`; split is SHA-256(task_id) 60/20/20; objective checkers are exact, regex, JSON schema, and Docker-sandboxed Python unit tests with a timeout. Judged open-ended tasks are separate and excluded from checker scoring and baseline accuracy/oracle.")
    lines.append("- Labeling dogfoods the gateway at temperature 0 with seed 0; Phase 7 routing events populate `routing_training_view`; checker scores are written with `quality_source='checker'` and a dataset/checker versioned `quality_eval_version`.")
    lines.append(f"- Pricing version `{h.pricing['version']}`: **synthetic, tier-proportional, not real vendor pricing** ({h.pricing['pricing_basis']}). Models are local OpenAI-compatible Ollama endpoints used through the gateway's generic provider.")
    lines.append(f"- Strategy latency uses open-loop constant-arrival-rate load at {RATE} rps, measures completion from the intended scheduled start (no coordinated omission), discards {WARMUP_DISCARD} warmup requests per run, records base-2 HDR histograms (3 significant digits), and reports median/min-max across {LATENCY_RUNS} runs. A cell is flagged `UNSTABLE` when p50 CV across runs exceeds 10%.\n")
    lines.append("## Models\n")
    lines.append("| role | model | params | digest | server | seed | temp |")
    lines.append("|---|---|---|---|---|---:|---:|")
    for role, meta in h.model_meta.items():
        lines.append(f"| {role} | `{meta['label']}` | {meta['parameter_size']} | `{meta['digest'][:16]}` | {meta['server_version']} | {meta['seed_requested']} | {meta['temperature']} |")
    cov = labeling["coverage"]
    lines.append("\n## Dataset coverage and labels\n")
    lines.append(f"- Total runs through gateway: {labeling['runs_total']} ({labeling['objective_runs']} checker-labeled objective runs + {cov['judged_unscored']} judged unscored runs).")
    lines.append(f"- Objective labels by split: train={cov['splits'].get('train', 0)}, val={cov['splits'].get('val', 0)}, test={cov['splits'].get('test', 0)}; by tier: {json.dumps(cov['tiers'], sort_keys=True)}.")
    lines.append(f"- `routing_training_view` coverage assertion passed: `{labeling['coverage_assertion']['passed']}`; missing={labeling['coverage_assertion']['missing']}, mismatches={labeling['coverage_assertion']['mismatches']}.\n")
    lines.append("### Per-model test-split quality and synthetic cost\n")
    lines.append("| role | model | accuracy (Wilson 95% CI) | synthetic cost (micro-USD) |")
    lines.append("|---|---|---|---:|")
    for role in ("small", "medium", "large"):
        item = labeling["per_model_test"][role]
        lines.append(f"| {role} | `{item['model_label']}` | {fmt_ci(item['accuracy'])} | {item['synthetic_cost_micros']} |")
    lines.append("\n_Costs use synthetic, tier-proportional, not real vendor pricing._\n")
    lines.append("## Static strategy baselines and oracle\n")
    lines.append(f"Test split objective tasks: {baselines['test_tasks']}. Heuristics version `{baselines['heuristics_version']}`: {baselines['heuristics_note']}\n")
    lines.append("| strategy | accuracy (Wilson 95% CI) | synthetic cost (micro-USD) | latency p50 ms median (min-max) | latency p99 ms median (min-max) | flag |")
    lines.append("|---|---|---:|---|---|---|")
    for name, item in baselines["strategies"].items():
        lat = item["latency"]
        flag = "UNSTABLE" if lat["unstable"] else "stable"
        lines.append(
            f"| {name} | {fmt_ci(item['accuracy'])} | {item['synthetic_cost_micros']} | "
            f"{fmt_ms(lat['p50_ms'])} | {fmt_ms(lat['p99_ms'])} | {flag} |"
        )
    oracle = baselines["oracle"]
    lines.append(
        f"| oracle (upper bound) | {fmt_ci(oracle['accuracy'])} | {oracle['synthetic_cost_micros']} | n/a | n/a | n/a |"
    )
    lines.append(
        f"\nOracle definition: {oracle['definition']}. Solved {oracle['solved_tasks']}/{oracle['test_tasks']} tasks; "
        f"{oracle['unsolved_tasks']} had no correct model. Oracle synthetic cost sums the cheapest correct model only for solved tasks. "
        "Cost-quality Pareto points are in `benchmarks/results/<date>-quality/pareto.json` and `baselines.json`; all costs are **synthetic, tier-proportional, not real vendor pricing**.\n"
    )
    lines.append("## Pairwise judge (open-ended subset)\n")
    lines.append(f"- Rubric `{judge['rubric_version']}`; judge role/model: {judge['judge_role']} = `{judge['judge_model']}` ({judge['judge_model_metadata']['parameter_size']}).")
    lines.append(f"- Comparisons: {judge['comparisons']} across {judge['judged_tasks']} tasks, with both position orders ({judge['positions']} judge calls). Position consistency: {fmt_ci(judge['position_consistency'])}. Position counts: {json.dumps(judge['position_bias'], sort_keys=True)}.")
    sp = judge["self_preference"]
    lines.append(f"- Judge self-preference probe: {sp['judge_wins']} wins, {sp['judge_losses']} losses, {sp['ties']} ties across {sp['comparisons_involving_judge']} comparisons involving the judge model; win rate excluding ties = {sp['win_rate_excluding_ties']}.")
    lines.append(f"- Judge-human agreement is **not reported**: {judge['judge_human_agreement']['reason']}. The 30-item template is `{judge['judge_human_agreement']['template_path']}` with blank `preferred` fields.")
    lines.append("- Limitations: the judge is a local {0} model (not a frontier judge), may prefer its own outputs, and the open-ended subset is small ({1} tasks).".format(judge['judge_model_metadata']['parameter_size'], judge['judged_tasks']))
    lines.append("\n## Limitations\n")
    lines.append("- Tasks are authored synthetic tasks; results do not establish performance on production traffic or external benchmarks.")
    lines.append("- Synthetic tier-proportional prices are illustrative only and are not real vendor pricing; cost conclusions are conditional on these prices.")
    lines.append("- Local model digests and server version are environment-specific; rerunning on different hardware, quantization, or Ollama versions can change results. The roster is constrained by local hardware (1B, 7.6B, and 8B models); medium and large differ only modestly in parameter count.")
    lines.append("- Strategy latency is measured at a single offered rate with short latency-probe outputs; it is not a saturation study. Any `UNSTABLE` flag means p50 CV > 10% across the five runs.")
    lines.append("- Checker scoring is objective but limited to the specified checker semantics; it does not measure style or open-ended quality. Judged tasks use pairwise judging only.")
    (docs_dir / "quality-cost.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    clines = []
    clines.append("# Cache correctness benchmarks (Phase 8)\n")
    clines.append("Generated from committed raw results by `make bench-quality`. Cost numbers use **synthetic, tier-proportional, not real vendor pricing**.\n")
    clines.append("## Methodology\n")
    clines.append(f"- Source commit `{env['commit_hash']}` with the environment fingerprint recorded in every result JSON: {env['cpu_model']}, {env['cores']} cores, kernel `{env['kernel']}`, CPU governor `{env['cpu_governor']}`, Go `{env['go_version']}`, Python `{env['python_version']}`, Docker `{env['docker_version']}`.")
    clines.append("- Exact cache checks run through the gateway with Redis; first requests must miss, cache hits must return byte-identical answer content to the live answer for the same key, and 100 single-field request mutations (ten per key field) must miss.")
    clines.append("- Semantic cache uses the real `sentence-transformers/all-MiniLM-L6-v2` embedder behind the gateway over a 100-item known-answer paraphrase/negative corpus with unique hard partitions. Thresholds are swept at 0.90, 0.95, and 0.98.")
    clines.append("- False hit definition: a semantic cache hit whose returned answer fails the task checker, divided by all queries (positive + negative). Hit-answer correctness is the checker pass rate among semantic hits. Wilson 95% confidence intervals are reported.")
    clines.append(f"- Semantic latency uses open-loop constant-arrival-rate load at {RATE} rps, intended-start latency, base-2 HDR histograms (3 significant digits), {WARMUP_DISCARD} discarded warmups, and {LATENCY_RUNS} runs per hit/miss cell; p50 CV > 10% flags `UNSTABLE`.\n")
    clines.append("## Exact cache\n")
    a = exact["assertions"]
    clines.append(f"Sample size: {exact['sample_size']} unique requests using `{exact['model']}`.\n")
    clines.append("| assertion | result | count / expected |")
    clines.append("|---|---|---:|")
    labels = {
        "answer_bytes_identical": "cached answer bytes identical to live",
        "full_body_bytes_identical": "full HTTP response body bytes identical",
        "live_first_request_miss": "first request misses",
        "cached_second_request_hit": "second identical request hits exact cache",
        "param_mutation_miss": "changed-parameter request misses",
    }
    for key, label in labels.items():
        item = a[key]
        clines.append(f"| {label} | {'PASS' if item['passed'] else 'FAIL'} | {item['count']} / {item['expected']} |")
    clines.append(f"\nAll exact-cache assertions passed: `{exact['all_assertions_passed']}`. Mutation fields covered: {', '.join(exact['mutation_fields'])}.\n")
    clines.append("## Semantic cache threshold sweep\n")
    clines.append("| threshold | hits / queries (hit rate, Wilson CI) | hit-answer correctness (Wilson CI) | false hits / queries (false-hit rate, Wilson CI) | synthetic cost saved / 100 queries (micro-USD) | hit p50 ms median (min-max) | miss p50 ms median (min-max) | p50 saved ms | flag |")
    clines.append("|---:|---|---|---|---:|---|---|---:|---|")
    for item in semantic["results"]:
        lat = item["latency"]
        flag = "UNSTABLE" if (lat["hit"]["unstable"] or lat["miss"]["unstable"]) else "stable"
        saved = lat["latency_saved_p50_ms"]
        clines.append(
            f"| {item['threshold']:.2f} | {item['semantic_hits']} / {item['total_queries']} ({fmt_ci(item['hit_rate'])}) | "
            f"{fmt_ci(item['hit_answer_correctness'])} | {item['false_hits']} / {item['total_queries']} ({fmt_ci(item['false_hit_rate'])}) | "
            f"{item['synthetic_cost_saved_for_100_queries_microdollars']:.2f} | "
            f"{fmt_ms(lat['hit']['p50_ms'])} | {fmt_ms(lat['miss']['p50_ms'])} | {saved} | {flag} |"
        )
    clines.append(f"\nSafety criterion (predeclared): {semantic['safety_criterion']}. Safe thresholds: {semantic['safe_thresholds'] or 'none'}. Recommendation: {semantic['recommendation']}.\n")
    clines.append("### False-hit breakdown by probe kind\n")
    clines.append("| threshold | positive hits | positive false hits | negative hits | negative false hits |")
    clines.append("|---:|---:|---:|---:|---:|")
    for item in semantic["results"]:
        clines.append(
            f"| {item['threshold']:.2f} | {item['hits_by_kind']['positive']} | {item['false_hits_by_kind']['positive']} | "
            f"{item['hits_by_kind']['negative']} | {item['false_hits_by_kind']['negative']} |"
        )
    clines.append("\nRaw per-threshold tables are in `semantic_false_hits.json` and `semantic_cache.json`; full probes are in `semantic_threshold_*.json`. Cost figures use **synthetic, tier-proportional, not real vendor pricing**.\n")
    clines.append("## Limitations\n")
    clines.append("- Exact-cache body-byte equality is reported separately from answer-content equality because response envelopes can include gateway/provider metadata; the assertion is on answer bytes.")
    clines.append("- Semantic findings depend on the local embedding model version, corpus wording, and hard-partition construction; they do not guarantee safe thresholds on other corpora or embedding models.")
    clines.append("- The semantic corpus is deliberately small and authored; Wilson intervals reflect probe count, not production prevalence. A threshold with zero observed false hits can still have a non-zero false-hit upper bound.")
    clines.append("- Cache correctness is exercised through the gateway with local models; provider nondeterminism at other temperatures is out of scope (requests use temperature 0).")
    (docs_dir / "cache-correctness.md").write_text("\n".join(clines) + "\n", encoding="utf-8")


def write_manifest(h: Harness) -> None:
    files = []
    for path in sorted(h.results_dir.iterdir()):
        if path.is_file():
            files.append({
                "path": path.name,
                "bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            })
    result = {
        "result_kind": "manifest",
        "environment": h.env_fp,
        "run_id": h.run_id,
        "dataset_sha256": hashlib.sha256(DATASET_PATH.read_bytes()).hexdigest(),
        "quality_eval_version": h.eval_version,
        "pricing_basis": h.pricing["pricing_basis"],
        "files": files,
    }
    manifest_path = h.results_dir / "manifest.json"
    manifest_path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default=dt.date.today().isoformat())
    parser.add_argument("--results-dir", default="")
    parser.add_argument("--allow-dirty", action="store_true")
    args = parser.parse_args()
    results_dir = Path(args.results_dir) if args.results_dir else ROOT / "benchmarks" / "results" / f"{args.date}-quality"
    tasks = load_tasks(DATASET_PATH)
    h = Harness(results_dir, allow_dirty=args.allow_dirty)
    try:
        h.preflight()
        h.docker_start()
        results_dir.mkdir(parents=True, exist_ok=True)
        labels, labeling = run_labeling(h, tasks)
        judge = run_judge(h, tasks, labels)
        baselines, _pareto = run_baselines(h, tasks, labels)
        exact = run_exact_cache(h, tasks)
        semantic = run_semantic_cache(h, tasks)
        write_docs(h, labeling, judge, baselines, exact, semantic)
        write_manifest(h)
        h.log(f"results written to {results_dir}")
        return 0
    finally:
        h.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except BenchError as exc:
        print(f"bench-quality error: {exc}", file=sys.stderr)
        raise SystemExit(1)
