from __future__ import annotations

import json
import os
import re
import subprocess
import uuid
from pathlib import Path
from typing import Any

SANDBOX_IMAGE = os.environ.get("QUALITY_SANDBOX_IMAGE", "conflux-quality-sandbox:local")
SANDBOX_DOCKERFILE = Path(__file__).resolve().parents[4] / "benchmarks" / "routing" / "sandbox" / "Dockerfile"


def _json_candidate(text: str) -> Any:
    candidates = [text.strip()]
    fence = re.search(r"```(?:json)?\s*(.*?)```", text, flags=re.DOTALL | re.IGNORECASE)
    if fence:
        candidates.append(fence.group(1).strip())
    start, end = text.find("{"), text.rfind("}")
    if start != -1 and end > start:
        candidates.append(text[start : end + 1])
    for candidate in candidates:
        if not candidate:
            continue
        try:
            return json.loads(candidate)
        except json.JSONDecodeError:
            continue
    raise ValueError("response is not valid JSON")


def _type_ok(value: Any, expected: str) -> bool:
    if expected == "object":
        return isinstance(value, dict)
    if expected == "array":
        return isinstance(value, list)
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "null":
        return value is None
    return False


def validate_json_schema(value: Any, schema: dict[str, Any]) -> str | None:
    expected_type = schema.get("type")
    if expected_type and not _type_ok(value, expected_type):
        return f"expected type {expected_type}"
    if "const" in schema and value != schema["const"]:
        return f"expected const {schema['const']!r}"
    if "enum" in schema and value not in schema["enum"]:
        return "value not in enum"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            return "below minimum"
        if "maximum" in schema and value > schema["maximum"]:
            return "above maximum"
    if isinstance(value, dict):
        required = schema.get("required", [])
        for key in required:
            if key not in value:
                return f"missing required key {key}"
        properties = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            extra = set(value) - set(properties)
            if extra:
                return f"unexpected keys {sorted(extra)}"
        for key, sub_schema in properties.items():
            if key in value:
                problem = validate_json_schema(value[key], sub_schema)
                if problem:
                    return f"{key}: {problem}"
    if isinstance(value, list):
        if "minItems" in schema and len(value) < schema["minItems"]:
            return "too few items"
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            return "too many items"
        if "items" in schema:
            for index, item in enumerate(value):
                problem = validate_json_schema(item, schema["items"])
                if problem:
                    return f"item {index}: {problem}"
    return None


def _extract_code(text: str) -> str:
    match = re.search(r"```(?:python|py)?\s*(.*?)```", text, flags=re.DOTALL | re.IGNORECASE)
    return match.group(1).strip() if match else text.strip()


def _sandbox_script(code: str, tests: list[dict[str, Any]]) -> str:
    tests_json = json.dumps(tests, ensure_ascii=True)
    return f"""import json, sys
{code}

def __quality_result(ok, detail):
    print(json.dumps({{"passed": bool(ok), "detail": detail}}))
    sys.exit(0 if ok else 1)

tests = json.loads({tests_json!r})
fn = globals().get("solve")
if not callable(fn):
    __quality_result(False, "missing callable solve")
for index, case in enumerate(tests):
    try:
        got = fn(*case["args"])
    except Exception as exc:
        __quality_result(False, f"test {{index}} exception {{type(exc).__name__}}: {{exc}}")
    expected = case["expected"]
    if got != expected:
        __quality_result(False, f"test {{index}} got {{got!r}} expected {{expected!r}}")
__quality_result(True, "ok")
"""


def ensure_sandbox_image() -> str:
    image = os.environ.get("QUALITY_SANDBOX_IMAGE", SANDBOX_IMAGE)
    inspect = subprocess.run(
        ["docker", "image", "inspect", image],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    if inspect.returncode == 0:
        return image
    built = subprocess.run(
        ["docker", "build", "-t", image, "-f", str(SANDBOX_DOCKERFILE), str(SANDBOX_DOCKERFILE.parent)],
        capture_output=True,
        text=True,
        check=False,
    )
    if built.returncode != 0:
        raise RuntimeError(f"failed to build sandbox image {image}: {built.stderr[-500:]}")
    return image


def run_unit_test_sandbox(code: str, tests: list[dict[str, Any]], timeout_seconds: float = 5.0) -> dict[str, Any]:
    image = ensure_sandbox_image()
    name = f"quality-sandbox-{uuid.uuid4().hex[:12]}"
    cmd = [
        "docker", "run", "--rm", "--name", name,
        "--network", "none", "--read-only",
        "--tmpfs", "/tmp:rw,noexec,nosuid,size=16m",
        "--memory", "128m", "--pids-limit", "64", "--cpus", "0.5",
        "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--user", "65534:65534", "-i", image,
    ]
    script = _sandbox_script(code, tests)
    try:
        completed = subprocess.run(
            cmd, input=script.encode("utf-8"), capture_output=True,
            timeout=timeout_seconds, check=False,
        )
    except subprocess.TimeoutExpired:
        subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        return {"passed": False, "reason": "timeout"}
    finally:
        subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    lines = [line.strip() for line in completed.stdout.decode("utf-8", "replace").splitlines() if line.strip()]
    if lines:
        try:
            result = json.loads(lines[-1])
            if result.get("passed") and completed.returncode == 0:
                return {"passed": True, "reason": "ok", "detail": result.get("detail", "")}
            return {"passed": False, "reason": result.get("detail", "unit_test_failed")}
        except json.JSONDecodeError:
            pass
    stderr = completed.stderr.decode("utf-8", "replace")[-300:]
    return {"passed": False, "reason": f"unit_test_error:rc={completed.returncode}:{stderr}"}


def check_response(task: dict[str, Any], response_text: str, *, timeout_seconds: float | None = None) -> dict[str, Any]:
    if task.get("judged"):
        return {"passed": None, "reason": "judged_task"}
    checker = task.get("checker") or {}
    kind = checker.get("type")
    text = response_text or ""
    if kind == "exact":
        candidate = text.strip() if checker.get("normalize", "strip") == "strip" else text
        expected = str(checker.get("expected", ""))
        passed = candidate == expected
        return {"passed": passed, "reason": "ok" if passed else f"expected {expected!r}"}
    if kind == "regex":
        flags = re.MULTILINE if "MULTILINE" in checker.get("flags", "") else 0
        passed = re.search(checker.get("pattern", ""), text, flags=flags) is not None
        return {"passed": passed, "reason": "ok" if passed else "regex_mismatch"}
    if kind == "json_schema":
        try:
            parsed = _json_candidate(text)
        except ValueError as exc:
            return {"passed": False, "reason": str(exc)}
        problem = validate_json_schema(parsed, checker.get("schema", {}))
        return {"passed": problem is None, "reason": "ok" if problem is None else problem}
    if kind == "unit_test":
        code = _extract_code(text)
        timeout = timeout_seconds or float(checker.get("timeout_seconds", 5))
        result = run_unit_test_sandbox(code, checker.get("tests", []), timeout)
        return {"passed": bool(result["passed"]), "reason": result["reason"], "detail": result.get("detail", "")}
    return {"passed": False, "reason": f"unknown checker {kind!r}"}


def score_response(task: dict[str, Any], response_text: str) -> int | None:
    result = check_response(task, response_text)
    if result["passed"] is None:
        return None
    return 1 if result["passed"] else 0
