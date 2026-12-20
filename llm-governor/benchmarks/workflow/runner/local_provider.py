"""Deterministic local OpenAI-compatible scripted model server for offline runs."""

from __future__ import annotations

import json
import re
import threading
import time
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Self

_EXACT_RE = re.compile(r"Compute\s+(-?\d+)\s*([-+*])\s*(-?\d+)")
_ROUTE_RE = re.compile(r"Route\s+([A-Z0-9][A-Z0-9-]*)\s+is confirmed")
_JSON_RE = re.compile(r"a=(\d+)\s+and\s+b=(\d+)")
_UNIT_RE = re.compile(r"returns\s+x\s*\+\s*(\d+)")


def _json_compact(payload: dict[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def solve_task_prompt(prompt: str) -> str:
    match = _EXACT_RE.search(prompt)
    if match:
        left, op, right = int(match.group(1)), match.group(2), int(match.group(3))
        if op == "+":
            value = left + right
        elif op == "-":
            value = left - right
        else:
            value = left * right
        return str(value)
    match = re.search(r"Warehouse \w+ stores (\d+) sealed boxes", prompt)
    if match:
        return match.group(1)
    match = re.search(r"uppercase form of the word '([^']+)'", prompt)
    if match:
        return match.group(1).upper()
    match = re.search(r"number of letters in the word '([^']+)'", prompt)
    if match:
        return str(len(match.group(1)))
    match = re.search(r"word '([^']+)' reversed", prompt)
    if match:
        return match.group(1)[::-1]
    match = re.search(
        r"first letter of the word '([^']+)' followed by its last letter, lowercase", prompt
    )
    if match:
        word = match.group(1)
        return (word[0] + word[-1]).lower()
    match = re.search(r"starts at (\d+) and increases by (\d+)", prompt)
    if match:
        return str(int(match.group(1)) + int(match.group(2)) * 4)
    match = re.search(r"Compute (\d+) times (\d+)", prompt)
    if match:
        return f"product={int(match.group(1)) * int(match.group(2))}"
    match = re.search(r"prefix '([^']+)' and the suffix '([^']+)'", prompt)
    if match:
        return f"{match.group(1)}-{match.group(2)}".upper()
    match = re.search(r"letters r or n \(case-insensitive\) in '([^']+)'", prompt)
    if match:
        word = match.group(1).lower()
        return f"count={word.count('r') + word.count('n')}"
    match = _ROUTE_RE.search(prompt)
    if match:
        return match.group(1)
    match = _JSON_RE.search(prompt)
    if match:
        a, b = int(match.group(1)), int(match.group(2))
        return _json_compact({"a": a, "b": b, "sum": a + b, "product": a * b})
    match = re.search(
        r"name=([A-Za-z]+); count=(\d+); active=(true|false)", prompt
    )
    if match:
        return _json_compact(
            {
                "name": match.group(1),
                "count": int(match.group(2)),
                "active": match.group(3) == "true",
            }
        )
    match = re.search(r"For the list \[([0-9, -]+)\]", prompt)
    if match:
        values = [int(item.strip()) for item in match.group(1).split(",") if item.strip()]
        return _json_compact({"min": min(values), "max": max(values), "count": len(values)})
    match = re.search(
        r"category '([^']+)' with label '([^']+)', score (\d+)", prompt
    )
    if match:
        category, label, score = match.group(1), match.group(2), int(match.group(3))
        return _json_compact(
            {"category": category, "label": label, "score": score, "tags": [category, label]}
        )
    match = _UNIT_RE.search(prompt)
    if match:
        return f"def solve(x):\n    return x + {int(match.group(1))}"
    return "ok"


def _extract_task_text(messages: list[dict[str, Any]]) -> str:
    texts = []
    for message in messages or []:
        content = message.get("content", "")
        if isinstance(content, list):
            content = " ".join(str(part.get("text", "")) for part in content if isinstance(part, dict))
        texts.append(str(content))
    joined = "\n".join(texts)
    match = re.search(r"Task \([^)]*\):\s*(.+)", joined)
    if match:
        first_line = match.group(1).splitlines()[0]
        if first_line.strip():
            return first_line
    for message in reversed(messages or []):
        if message.get("role") == "user":
            content = message.get("content", "")
            return content if isinstance(content, str) else str(content)
    return joined


def _estimate_tokens(text: str) -> int:
    return max(1, (len(text) + 3) // 4)


class ScriptedModelHandler(BaseHTTPRequestHandler):
    server_version = "ConfluxScriptedLocalModel/1.0"

    def log_message(self, format: str, *args: Any) -> None:
        del format, args

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if self.path in {"/healthz", "/v1/models"}:
            self._send_json(200, {"status": "ok", "object": "list", "data": []})
            return
        self._send_json(404, {"error": {"message": "not found"}})

    def do_POST(self) -> None:
        if self.path.rstrip("/") not in {"/v1/chat/completions", "/chat/completions"}:
            self._send_json(404, {"error": {"message": "not found"}})
            return
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            self._send_json(400, {"error": {"message": "invalid json"}})
            return
        model = str(body.get("model", ""))
        messages = body.get("messages", [])
        prompt_text = _extract_task_text(messages)
        configured = getattr(self.server, "scripted", None)
        delay_ms = float(getattr(configured, "latency_ms", 0.0))
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)
        if model == "cheap" or model.endswith("-cheap"):
            content = "WRONG"
        else:
            content = solve_task_prompt(prompt_text)
            if (
                configured is not None
                and getattr(configured, "malform_json", False)
                and content.startswith("{")
            ):
                content = "{}"
        all_prompt = "\n".join(str(message.get("content", "")) for message in messages)
        prompt_tokens = _estimate_tokens(all_prompt)
        completion_tokens = _estimate_tokens(content)
        counter = getattr(self.server, "counter", None)
        if counter is not None:
            with counter["lock"]:
                counter["requests"] += 1
                counter["models"][model] = counter["models"].get(model, 0) + 1
        self._send_json(
            200,
            {
                "id": "chatcmpl-scripted-local",
                "object": "chat.completion",
                "created": 1700000000,
                "model": model,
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


class ScriptedModelServer:
    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        latency_ms: float = 4.0,
        malform_json: bool = False,
    ) -> None:
        self.latency_ms = float(latency_ms)
        self.malform_json = bool(malform_json)
        self._server = ThreadingHTTPServer((host, port), ScriptedModelHandler)
        self._server.scripted = self
        self._server.counter = {"requests": 0, "models": {}, "lock": threading.Lock()}
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1"

    @property
    def request_count(self) -> int:
        with self._server.counter["lock"]:
            return int(self._server.counter["requests"])

    @property
    def model_counts(self) -> dict[str, int]:
        with self._server.counter["lock"]:
            return dict(self._server.counter["models"])

    def start(self) -> Self:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: types.TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        self.stop()
