from __future__ import annotations

import json

from evaluation.quality.checkers import check_response, validate_json_schema
from evaluation.quality.dataset import DATASET_PATH, load_tasks, quality_eval_version, split_for
from evaluation.quality.env import wilson_interval
from evaluation.quality.hdr import HdrHistogram


def test_quality_dataset_contract():
    rows = load_tasks(DATASET_PATH)
    assert len(rows) >= 330
    objective = [r for r in rows if not r["judged"]]
    judged = [r for r in rows if r["judged"]]
    assert len(objective) >= 300
    assert 0 < len(judged) <= 50
    assert {r["tier"] for r in objective} == {1, 2, 3, 4}
    assert {r["split"] for r in rows} == {"train", "val", "test"}
    assert all(r["split"] == split_for(r["task_id"]) for r in rows)
    assert quality_eval_version(DATASET_PATH).startswith("quality-eval-v1;")


def test_checkers_objective_types():
    assert check_response({"checker": {"type": "exact", "expected": "42"}}, " 42\n")["passed"]
    assert not check_response({"checker": {"type": "exact", "expected": "42"}}, "43")["passed"]
    regex = {"checker": {"type": "regex", "pattern": r"^\s*sum=7\s*$", "flags": "MULTILINE"}}
    assert check_response(regex, "sum=7\n")["passed"]
    assert not check_response(regex, "sum=8")["passed"]
    schema = {
        "type": "object",
        "required": ["x"],
        "additionalProperties": False,
        "properties": {"x": {"type": "integer", "const": 3}},
    }
    assert validate_json_schema({"x": 3}, schema) is None
    assert validate_json_schema({"x": 4}, schema) is not None
    assert not validate_json_schema({"x": 3, "y": 1}, schema) is None
    json_task = {"checker": {"type": "json_schema", "schema": schema}}
    assert check_response(json_task, '```json\n{"x":3}\n```')["passed"]
    assert not check_response(json_task, '{"x":4}')["passed"]


def test_wilson_and_hdr_histogram():
    interval = wilson_interval(0, 100)
    assert interval["rate"] == 0.0
    assert 0.0 < interval["high"] < 0.05
    hist = HdrHistogram()
    for value in [1000, 2000, 3000, 4000, 5000]:
        hist.record(value)
    assert hist.total == 5
    assert 2900 <= hist.value_at_quantile(0.5) <= 3200
    assert hist.to_dict()["percentiles_ms"]["p99_ms"] >= 4.9


def test_dataset_checker_fixtures_match_expected_modes():
    rows = json.loads(DATASET_PATH.read_text().splitlines()[0])
    assert rows["task_id"]
    tasks = load_tasks(DATASET_PATH)
    assert any(t["checker"] and t["checker"]["type"] == "unit_test" for t in tasks)
    assert any(t["checker"] and t["checker"]["type"] == "json_schema" for t in tasks)
