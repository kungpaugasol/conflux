"""CLI entry point for running workflow templates against the gateway."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
WFI_ROOT = ROOT / "services" / "workflow-intelligence"
if str(WFI_ROOT) not in sys.path:
    sys.path.insert(0, str(WFI_ROOT))

from evaluation.quality_evaluator import load_evaluation_tasks
from evaluation.serde import write_json

from .runner import run_paired_workflows, run_strategy_workflows
from .templates import DEFAULT_TEMPLATE, STRATEGY_VARIANTS


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run scripted workflow strategies via the gateway")
    sub = parser.add_subparsers(dest="command", required=True)
    paired = sub.add_parser("paired", help="run a paired baseline vs optimized comparison")
    paired.add_argument("--gateway-url", required=True)
    paired.add_argument("--api-key", required=True)
    paired.add_argument("--template", default=DEFAULT_TEMPLATE)
    paired.add_argument("--baseline-strategy", default="baseline")
    paired.add_argument("--optimized-strategy", default="consolidated")
    paired.add_argument("--tasks", type=int, default=24)
    paired.add_argument("--seed", type=int, default=20261220)
    paired.add_argument("--resamples", type=int, default=10000)
    paired.add_argument("--margin", type=float, default=-0.02)
    paired.add_argument("--output")
    single = sub.add_parser("strategy", help="run one strategy and emit per-task records")
    single.add_argument("--gateway-url", required=True)
    single.add_argument("--api-key", required=True)
    single.add_argument("--template", default=DEFAULT_TEMPLATE)
    single.add_argument("--strategy", choices=STRATEGY_VARIANTS, required=True)
    single.add_argument("--tasks", type=int, default=24)
    single.add_argument("--seed", type=int, default=20261220)
    single.add_argument("--holdout", choices=["true", "false"])
    single.add_argument("--output")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    tasks = load_evaluation_tasks(split="test", seed=args.seed, count=args.tasks)
    if args.command == "paired":
        result = run_paired_workflows(
            args.gateway_url,
            args.api_key,
            tasks,
            template_name=args.template,
            baseline_strategy=args.baseline_strategy,
            optimized_strategy=args.optimized_strategy,
            seed=args.seed,
            non_inferiority_margin=args.margin,
            resamples=args.resamples,
        )
    else:
        holdout = None
        if args.holdout is not None:
            holdout = args.holdout == "true"
        result = run_strategy_workflows(
            args.gateway_url,
            args.api_key,
            tasks,
            template_name=args.template,
            strategy=args.strategy,
            seed=args.seed,
            holdout=holdout,
        )
    if args.output:
        write_json(args.output, result)
    else:
        import json

        from evaluation.serde import to_jsonable

        print(json.dumps(to_jsonable(result), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
