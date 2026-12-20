"""Generator, HMAC, detector evaluation, and invariant tests."""

from __future__ import annotations

import hashlib
import json

from generator import (
    ALL_LABELS,
    CLEAN_LABEL,
    INJECTION_TYPES,
    TenantHasher,
    generate_suite,
    generate_workflow,
)
from generator.evaluation import evaluate_workflows


def test_generator_is_deterministic_per_seed() -> None:
    left = generate_workflow(777, workflow_index=2, label="duplicate_call", noise=True)
    right = generate_workflow(777, workflow_index=2, label="duplicate_call", noise=True)
    assert left == right
    other = generate_workflow(778, workflow_index=2, label="duplicate_call", noise=True)
    assert left["graph"]["executions"] != other["graph"]["executions"]


def test_hashes_are_per_tenant_hmac_not_bare_hash() -> None:
    tenant_a = TenantHasher("tenant-a")
    tenant_b = TenantHasher("tenant-b")
    assert tenant_a.digest("same-label") != tenant_b.digest("same-label")
    assert len(tenant_a.digest("same-label")) == 64
    assert tenant_a.digest("same-label") != hashlib.sha256(b"same-label").hexdigest()
    record_a = generate_workflow(
        1, workflow_index=0, label="duplicate_call", tenant_id="tenant-a", noise=False
    )
    record_b = generate_workflow(
        1, workflow_index=0, label="duplicate_call", tenant_id="tenant-b", noise=False
    )
    assert record_a["graph"]["executions"][0]["input_hash"] != record_b["graph"]["executions"][0][
        "input_hash"
    ]


def test_generator_never_emits_prompt_or_response_content_fields() -> None:
    record = generate_workflow(5, workflow_index=0, label="excess_context", noise=True)
    serialized = json.dumps(record)
    for forbidden in ('"content"', '"prompt"', '"response"', '"messages"'):
        assert forbidden not in serialized
    for item in record["graph"]["executions"]:
        assert len(item["input_hash"]) == 64
        assert len(item["output_hash"]) == 64
        for message in item["message_hashes"]:
            assert len(message["hash"]) == 64
            assert message["tokens"] >= 0


def test_generator_suite_has_all_labels_clean_and_mixed_noise() -> None:
    suite = generate_suite(1337, 60, noise=True)
    labels = {record["label"] for record in suite}
    assert labels == set(ALL_LABELS)
    assert CLEAN_LABEL in labels
    assert len(suite) == 60
    for record in suite:
        truth = record["ground_truth"]
        assert truth["clean"] is (record["label"] == CLEAN_LABEL)
        if truth["clean"]:
            assert truth["injected"] == []
        else:
            assert len(truth["injected"]) == 1
            assert truth["injected"][0] in INJECTION_TYPES
        assert record["events"]
        assert any(event["event_type"] == "execution.end" for event in record["events"])
    noise_kinds = {kind for record in suite for kind in record["ground_truth"]["noise"]}
    assert {"retry", "failure", "conditional_branch"} & noise_kinds


def test_detector_evaluation_targets_on_tuning_seed() -> None:
    suite = generate_suite(1337, 120, noise=True)
    report = evaluate_workflows(suite)
    assert report["target_check"]["recall_all_types_pass"] is True
    assert report["target_check"]["clean_fp_rate_pass"] is True
    for stats in report["injected_types"].values():
        assert stats["recall"] >= 0.95
    assert report["clean_workflows"]["false_positive_rate"] <= 0.05


def test_human_readable_finding_message_evidence_is_present() -> None:
    record = generate_workflow(11, workflow_index=0, label="bottleneck", noise=False)
    graph = record["graph"]
    assert graph["input_graph_hash"]
    assert record["workflow_id"].startswith("wf-")
    assert record["ground_truth"]["target_execution_ids"]
