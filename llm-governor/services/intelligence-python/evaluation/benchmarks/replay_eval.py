"""Offline replay evaluation for the heuristic route predictor."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

SERVICE_ROOT = Path(__file__).resolve().parents[2]
if str(SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVICE_ROOT))

from app.config import Settings
from routing.inference import Predictor
from routing.inference.predictor import QUALITY_PROXY_DISCLAIMER

DEFAULT_FIXTURE = (
    SERVICE_ROOT.parent
    / "gateway-go"
    / "internal"
    / "routing"
    / "testdata"
    / "replay_requests.json"
)


def evaluate(fixture: dict[str, Any], settings: Settings | None = None) -> dict[str, Any]:
    cfg = settings or Settings()
    predictor = Predictor(quality_tiers=cfg.quality_tiers)
    requests = fixture.get("requests", [])
    matches = 0
    cost_delta_total = 0
    predicted_cost_total = 0
    deterministic_cost_total = 0
    quality_delta_total = 0.0
    predicted_quality_total = 0.0
    deterministic_quality_total = 0.0
    unsupported = 0
    policy_versions: set[str] = set()

    for request in requests:
        candidates = request.get("candidate_set", [])
        deterministic = request.get("deterministic_choice", {})
        policy_version = str(deterministic.get("policy_version", ""))
        if policy_version:
            policy_versions.add(policy_version)
        decision = predictor.recommend(
            request.get("features", {}),
            candidates,
            policy_version=policy_version,
        )
        top = decision.recommendations[0]
        predicted = candidates[top.candidate_index]
        predicted_key = (predicted.get("provider"), predicted.get("model"))
        deterministic_key = (deterministic.get("provider"), deterministic.get("model"))
        if predicted_key == deterministic_key:
            matches += 1

        det_candidate = next(
            (
                c
                for c in candidates
                if (c.get("provider"), c.get("model")) == deterministic_key
            ),
            None,
        )
        if det_candidate is None:
            unsupported += 1
            det_cost = 0
            det_quality = cfg.quality_tier(str(deterministic_key[0] or ""), str(deterministic_key[1] or ""))
        else:
            det_cost = int(det_candidate.get("est_cost_micro_usd", 0))
            det_quality = cfg.quality_tier(
                str(det_candidate.get("provider", "")),
                str(det_candidate.get("model", "")),
            )
        pred_cost = int(predicted.get("est_cost_micro_usd", 0))
        pred_quality = cfg.quality_tier(
            str(predicted.get("provider", "")), str(predicted.get("model", ""))
        )
        predicted_cost_total += pred_cost
        deterministic_cost_total += det_cost
        cost_delta_total += pred_cost - det_cost
        predicted_quality_total += pred_quality
        deterministic_quality_total += det_quality
        quality_delta_total += pred_quality - det_quality

    count = len(requests)
    return {
        "fixture_requests": count,
        "model_version": {
            "name": predictor.model_version.name,
            "version": predictor.model_version.version,
        },
        "model_kind": "heuristic baseline, explicitly NOT ML",
        "agreement": {
            "matches": matches,
            "total": count,
            "rate": round(matches / count, 6) if count else 0.0,
        },
        "cost_delta_micro_usd": {
            "total": cost_delta_total,
            "mean": round(cost_delta_total / count, 6) if count else 0.0,
            "predicted_total": predicted_cost_total,
            "deterministic_total": deterministic_cost_total,
        },
        "quality_proxy_delta": {
            "total": round(quality_delta_total, 6),
            "mean": round(quality_delta_total / count, 6) if count else 0.0,
            "predicted_total": round(predicted_quality_total, 6),
            "deterministic_total": round(deterministic_quality_total, 6),
            "note": QUALITY_PROXY_DISCLAIMER,
            "table": dict(cfg.quality_tiers),
        },
        "policy_versions": sorted(policy_versions),
        "missing_deterministic_candidates": unsupported,
    }


def summary_lines(result: dict[str, Any]) -> list[str]:
    agreement = result["agreement"]
    cost = result["cost_delta_micro_usd"]
    quality = result["quality_proxy_delta"]
    model = result["model_version"]
    return [
        "Replay evaluation summary",
        f"requests: {result['fixture_requests']}",
        f"model_version: {model['name']}/{model['version']} (heuristic baseline, NOT ML)",
        f"agreement: {agreement['matches']}/{agreement['total']} ({agreement['rate']:.4f})",
        f"cost_delta_total_micro_usd: {cost['total']}",
        f"cost_delta_mean_micro_usd: {cost['mean']:.4f}",
        f"quality_proxy_delta_total: {quality['total']:.4f}",
        f"quality_proxy_delta_mean: {quality['mean']:.4f}",
        f"quality_proxy_note: {quality['note']}",
        f"policy_versions: {', '.join(result['policy_versions']) or 'none'}",
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay routing fixture against Predictor offline")
    parser.add_argument("fixture", nargs="?", default=str(DEFAULT_FIXTURE))
    parser.add_argument("--json-out", default="", help="optional path to also write JSON results")
    args = parser.parse_args(argv)
    fixture_path = Path(args.fixture)
    fixture = json.loads(fixture_path.read_text())
    result = evaluate(fixture)
    output = json.dumps(result, indent=2, sort_keys=True)
    print(output)
    if args.json_out:
        Path(args.json_out).write_text(output + "\n")
    print("\n".join(summary_lines(result)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
