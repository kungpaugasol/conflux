"""Replay evaluation CLI tests."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

SERVICE_ROOT = Path(__file__).resolve().parents[1]
FIXTURE = (
    SERVICE_ROOT.parent
    / "gateway-go"
    / "internal"
    / "routing"
    / "testdata"
    / "replay_requests.json"
)


def test_replay_eval_cli_outputs_metrics() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            str(SERVICE_ROOT / "evaluation" / "benchmarks" / "replay_eval.py"),
            str(FIXTURE),
        ],
        cwd=SERVICE_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    assert '"agreement"' in proc.stdout
    assert '"cost_delta_micro_usd"' in proc.stdout
    assert '"quality_proxy_delta"' in proc.stdout
    assert "Replay evaluation summary" in proc.stdout
    lines = proc.stdout.strip().splitlines()
    summary_index = lines.index("Replay evaluation summary")
    assert len(lines[summary_index:]) <= 10
    json_start = proc.stdout.index("{")
    json_end = proc.stdout.rindex("}") + 1
    parsed = json.loads(proc.stdout[json_start:json_end])
    assert parsed["fixture_requests"] >= 50
    assert parsed["agreement"]["total"] == parsed["fixture_requests"]
    assert parsed["model_version"]["version"] == "heuristic-v0"
