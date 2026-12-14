"""Round-trip tests for generated intelligence protobuf stubs."""

from __future__ import annotations

import json
from pathlib import Path

from common.v1 import common_pb2
from intelligence.v1 import intelligence_pb2


def test_features_round_trip_preserves_schema_version() -> None:
    features = intelligence_pb2.Features(
        feature_schema_version=3,
        prompt_tokens_lower_bound=10,
        prompt_tokens_upper_bound=100,
        completion_tokens_lower_bound=5,
        completion_tokens_upper_bound=50,
        message_count=2,
        has_code=True,
        has_tools=False,
        language_hint=intelligence_pb2.LANGUAGE_HINT_GO,
        length_bucket=intelligence_pb2.LENGTH_BUCKET_SHORT,
        tenant_tags=["tier:pro", "region:us"],
    )
    parsed = intelligence_pb2.Features()
    parsed.ParseFromString(features.SerializeToString())
    assert parsed == features
    assert parsed.feature_schema_version == 3


def test_route_request_embedding_contract_round_trip() -> None:
    request = intelligence_pb2.RouteRequest(
        ctx=common_pb2.CorrelationContext(request_id="req-1", tenant_id="tenant-a"),
        features=intelligence_pb2.Features(feature_schema_version=1),
        candidates=[
            intelligence_pb2.Candidate(
                provider="p1",
                model="fast",
                est_cost_micro_usd=42,
                context_limit=8192,
            )
        ],
        policy_version="policy-v1",
    )
    parsed = intelligence_pb2.RouteRequest()
    parsed.ParseFromString(request.SerializeToString())
    assert parsed == request
    assert parsed.ctx.tenant_id == "tenant-a"
    feature_fields = {field.name for field in intelligence_pb2.Features.DESCRIPTOR.fields}
    assert not ({"prompt", "prompt_text", "text"} & feature_fields)


def test_replay_fixture_schema() -> None:
    fixture_path = (
        Path(__file__).resolve().parents[2]
        / "gateway-go"
        / "internal"
        / "routing"
        / "testdata"
        / "replay_requests.json"
    )
    fixture = json.loads(fixture_path.read_text())
    requests = fixture["requests"]
    assert len(requests) >= 50
    required = {
        "tenant_id",
        "features",
        "candidate_set",
        "deterministic_choice",
    }
    for request in requests:
        assert required <= request.keys()
        assert request["features"]["feature_schema_version"] != 0
    assert all(len(scenario["expected"]) == len(requests) for scenario in fixture["scenarios"])
