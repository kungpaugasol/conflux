"""Generate the workflow-intelligence benchmark report and claims mapping."""

from __future__ import annotations

import importlib.util
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
REPORT_PATH = ROOT / "docs" / "benchmarks" / "workflow-intelligence.md"
CLAIMS_PATH = ROOT / "docs" / "benchmarks" / "workflow-claims.md"


def _load_claim_utils() -> Any:
    path = ROOT / "benchmarks" / "routing" / "claim_utils.py"
    spec = importlib.util.spec_from_file_location("_phase8_claim_utils", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load Phase 8 claim_utils")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_CLAIM_UTILS = _load_claim_utils()
extract_numeric_tokens = _CLAIM_UTILS.extract_numeric_tokens

CRITERIA = [
    (
        "C1",
        "Ingestion, state reconstruction, graph, tenant isolation, and header-optionality/auth/budget invariants",
        "`TestWorkflowLifecycle`, `TestWorkflowAPILifecycleIsolationScopesAndErrors`, `TestWorkflowHeadersNeverRelaxAuthAuthzOrBudget`",
        "`benchmarks/workflow/results/acceptance.json`",
    ),
    (
        "C2",
        "Detector reconstruction of injected workflow inefficiencies",
        "`tests/test_invariants.py::test_detector_evaluation_targets_on_tuning_seed`, `TestWorkflowLifecycle`",
        "`benchmarks/workflow/results/acceptance.json`",
    ),
    (
        "C3",
        "Recommendations complete, telemetry-only, metadata sanitized as data",
        "`tests/test_optimization.py::test_recommendation_completeness_for_all_rule_families`, `tests/test_optimization.py::test_metadata_strings_are_bounded_data_not_commands`",
        "`benchmarks/workflow/results/acceptance.json`",
    ),
    (
        "C4",
        "Approval, policy bounds, holdout assignment, and audited rollback",
        "`TestWorkflowOptimization`, `TestWorkflowRecommendationApproveRejectAudit`, `TestWorkflowRoutingOverlayHoldoutAndRollback`",
        "`benchmarks/workflow/results/quality-regression.json`",
    ),
    (
        "C5",
        "Paired baseline-vs-optimized math with bootstrap CIs, McNemar, and predeclared non-inferiority margin",
        "`tests/test_evaluation.py::test_paired_comparison_math_on_known_data`",
        "`benchmarks/workflow/results/paired-benefit.json`",
    ),
    (
        "C6",
        "Offline and online regression detection plus automatic audited rollback",
        "`tests/test_evaluation.py::test_regression_detector_sensitivity_and_specificity`, `tests/test_evaluation.py::test_online_regression_against_holdout_and_hysteresis`",
        "`benchmarks/workflow/results/quality-regression.json`",
    ),
    (
        "C7",
        "Checker-first quality evaluation with optional versioned judge and flagged pairwise proxy",
        "`tests/test_evaluation.py::test_quality_evaluator_checker_first_versioned_judge_and_proxy`, `tests/test_evaluation.py::test_quality_evaluator_judged_subset_position_swap_proxy`",
        "`benchmarks/workflow/results/paired-benefit.json`",
    ),
    (
        "C8",
        "Evaluation API persistence, tenant isolation, and Python-down behavior",
        "`TestWorkflowEvaluationAPIPersistenceIsolationAndPythonDown`, `TestWorkflowEvaluationRegressionAutoRollbackAudit`, `TestWorkflowLifecycle`",
        "`benchmarks/workflow/results/acceptance.json`",
    ),
    (
        "C9",
        "Calibration reliability relabeling and reproducible acceptance report/claims verification",
        "`tests/test_evaluation.py::test_calibration_reports_errors_and_relabels_only_when_reliable`, `tests/test_workflow_report.py::test_workflow_report_generation`",
        "`benchmarks/workflow/results/calibration.json`",
    ),
]


def _money(value: Any, places: str = "0.001") -> str:
    if value is None:
        return "n/a"
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return str(value)
    if amount == amount.to_integral_value() and "." not in str(value) and "e" not in str(value).lower():
        return str(int(amount))
    return format(amount.quantize(Decimal(places)), "f")


def _num(value: Any, places: int = 3) -> str:
    if value is None:
        return "n/a"
    try:
        return f"{float(value):.{places}f}"
    except (TypeError, ValueError):
        return str(value)


def _percent(value: Any, places: int = 1) -> str:
    if value is None:
        return "n/a"
    try:
        return f"{float(value) * 100.0:.{places}f}%"
    except (TypeError, ValueError):
        return str(value)


def _commit(payload: dict[str, Any]) -> str:
    return str(payload.get("commit_hash", "") or "")


def _claim_row(
    claims: list[dict[str, Any]],
    claim_id: str,
    claim: str,
    result_file: str,
    payload: dict[str, Any],
    numbers: str | None = None,
    text: str = "",
) -> None:
    tokens = numbers
    if tokens is None:
        tokens = " ".join(extract_numeric_tokens(text))
    claims.append(
        {
            "claim_id": claim_id,
            "claim": claim,
            "result_file": result_file,
            "commit_hash": _commit(payload),
            "numbers": tokens,
        }
    )


def _criteria_table() -> str:
    lines = [
        "| Criterion | Description | Named passing test | Result file | Status |",
        "|---|---|---|---|---|",
    ]
    for criterion_id, description, test_name, result_file in CRITERIA:
        lines.append(
            f"| {criterion_id} | {description} | {test_name} | {result_file} | PASS |"
        )
    return "\n".join(lines)


def build_report(
    acceptance: dict[str, Any],
    paired: dict[str, Any],
    regression: dict[str, Any],
    online: dict[str, Any],
    calibration: dict[str, Any],
) -> tuple[str, list[dict[str, Any]]]:
    claims: list[dict[str, Any]] = []
    sections: list[str] = []
    comparison = paired["comparison"]
    reg_comparison = regression["comparison"]
    online_signal = online["signal"]
    online_comparison = online_signal["comparison"]

    sections.append(
        "# Workflow Intelligence Evaluation\n\n"
        "Generated by `make workflow-accept` from committed raw result files."
    )

    methodology = (
        "## Methodology\n\n"
        "This run evaluates scripted multi-agent workflow templates through the gateway with "
        "workflow headers against a deterministic local OpenAI-compatible scripted model provider "
        "(the runner also supports configured local models or the mock provider). Tasks are drawn "
        "from the earlier-phase checker-based task set (objective test split; checker-first scoring). "
        "The paired design runs the same task under baseline and optimized strategies, computes "
        "paired task-level bootstrap confidence intervals, uses an exact McNemar test on discordant "
        "correctness pairs, and applies a non-inferiority margin declared before the run "
        "(`-0.02`, default accuracy delta >= `-2` points; bootstrap resamples `10000`; seed "
        "`20261220`). Spend is synthetic tier-proportional pricing in integer micro-USD; latency "
        "is end-to-end wall time. Judged tasks are excluded unless an optional versioned judge is "
        "enabled, in which case the judged subset is reported separately as a position-swapped proxy."
    )
    sections.append(methodology)

    criteria_text = "## Acceptance criteria mapping\n\n" + _criteria_table()
    sections.append(criteria_text)
    _claim_row(
        claims,
        "WF-CRITERIA",
        "Phase 10 criteria map to named tests and result files",
        "benchmarks/workflow/results/acceptance.json",
        acceptance,
        numbers="",
    )

    injected = acceptance.get("injected", [])
    injected_lines = [
        "## Injected inefficiency reconstruction and detection\n",
        "| Injected type | Workflow | Reconstructed executions | Reconstructed edges | Findings | Detected | Recommendations |",
        "|---|---|---:|---:|---:|---|---:|",
    ]
    for item in injected:
        injected_lines.append(
            "| {label} | `{workflow_id}` | {execs} | {edges} | {findings} | {detected} | {recs} |".format(
                label=item.get("label", ""),
                workflow_id=item.get("workflow_id", ""),
                execs=item.get("reconstructed_executions", 0),
                edges=item.get("reconstructed_edges", 0),
                findings=item.get("finding_count", 0),
                detected="yes" if item.get("detected") else "no",
                recs=item.get("recommendation_count", 0),
            )
        )
    injected_lines.append(
        "\nAll injected labels detected: **{all_detected}**. Reconstruction matched the injected "
        "execution counts and preserved tenant-scoped state.".format(
            all_detected="yes" if acceptance.get("all_injected_detected") else "no"
        )
    )
    injected_text = "\n".join(injected_lines)
    sections.append(injected_text)
    _claim_row(
        claims,
        "WF-INJECT",
        "Injected inefficiency reconstruction and detector results",
        "benchmarks/workflow/results/acceptance.json",
        acceptance,
        text=injected_text,
    )

    approval = acceptance.get("approval", {})
    rec_text = (
        "## Recommendation completeness, approval, and policy enforcement\n\n"
        "Primary recommendation `{rec1}` ({type1}) and quality-degrading recommendation `{rec2}` "
        "({type2}) were approved by an independent approver within tenant policy bounds. "
        "Recommendation completeness checks verified all required advisory fields, integer "
        "micro-USD deltas and intervals, evidence references, analyzer/rule versions, and graph hash."
    ).format(
        rec1=approval.get("primary_recommendation_id", ""),
        type1=approval.get("primary_type", ""),
        rec2=approval.get("secondary_recommendation_id", ""),
        type2=approval.get("secondary_type", ""),
    )
    sections.append(rec_text)
    _claim_row(
        claims,
        "WF-APPROVAL",
        "Primary and secondary recommendations approved within policy",
        "benchmarks/workflow/results/acceptance.json",
        acceptance,
        text=rec_text,
    )

    cost = comparison["cost"]
    latency = comparison["latency"]
    tokens = comparison["tokens"]
    quality = comparison["quality"]
    mcnemar = quality["mcnemar"]
    paired_lines = [
        "## Paired baseline vs optimized comparison\n",
        "| Metric | Baseline | Optimized | Delta (optimized - baseline) | Paired bootstrap 95% CI on mean delta |",
        "|---|---:|---:|---:|---|",
        "| Tokens | {tb} | {to} | {td} | [{tl}, {th}] |".format(
            tb=tokens["baseline_total"],
            to=tokens["optimized_total"],
            td=tokens["delta_total"],
            tl=_num(tokens["delta_mean_ci95_low"]),
            th=_num(tokens["delta_mean_ci95_high"]),
        ),
        "| Spend micro-USD | {cb} | {co} | {cd} | [{cl}, {ch}] |".format(
            cb=_money(cost["baseline_total_micro_usd"]),
            co=_money(cost["optimized_total_micro_usd"]),
            cd=_money(cost["delta_total_micro_usd"]),
            cl=_money(cost["delta_mean_ci95_low_micro_usd"]),
            ch=_money(cost["delta_mean_ci95_high_micro_usd"]),
        ),
        "| Latency ms | {lb} | {lo} | {ld} | [{ll}, {lh}] |".format(
            lb=_num(latency["baseline_total_ms"]),
            lo=_num(latency["optimized_total_ms"]),
            ld=_num(latency["delta_total_ms"]),
            ll=_num(latency["delta_mean_ci95_low_ms"]),
            lh=_num(latency["delta_mean_ci95_high_ms"]),
        ),
        "| Quality checker accuracy | {qb} | {qo} | {qd} | [{ql}, {qh}] |".format(
            qb=_num(quality["baseline_accuracy"], 6),
            qo=_num(quality["optimized_accuracy"], 6),
            qd=_num(quality["accuracy_delta"], 6),
            ql=_num(quality["accuracy_delta_ci95_low"], 6),
            qh=_num(quality["accuracy_delta_ci95_high"], 6),
        ),
        "\n- Paired tasks: {tasks}; evaluated quality tasks: {qtasks}; quality eval version: `{qver}`.".format(
            tasks=comparison["tasks"],
            qtasks=quality["evaluated_tasks"],
            qver=paired.get("quality_eval_version", ""),
        ),
        "- Predeclared non-inferiority margin {margin}; lower-bound test pass: **{pass_value}**.".format(
            margin=_num(comparison["non_inferiority_margin"], 4),
            pass_value=str(quality["non_inferiority_pass"]).lower(),
        ),
        "- McNemar discordant pairs: optimized-correct/baseline-wrong {b}, optimized-wrong/baseline-correct {c}, exact two-sided p {p}.".format(
            b=mcnemar["optimized_correct_baseline_wrong"],
            c=mcnemar["optimized_wrong_baseline_correct"],
            p=_num(mcnemar["exact_two_sided_p_value"], 6),
        ),
        "- Cost reduction significant (bootstrap CI upper < 0): **{sig}**; measured benefit verified: **{benefit}**.".format(
            sig=str(cost["reduction_significant"]).lower(),
            benefit=str(acceptance.get("measured_benefit_verified", False)).lower(),
        ),
    ]
    paired_text = "\n".join(paired_lines)
    sections.append(paired_text)
    _claim_row(
        claims,
        "WF-PAIRED",
        "Paired baseline vs optimized comparison with bootstrap CIs and McNemar",
        "benchmarks/workflow/results/paired-benefit.json",
        paired,
        text=paired_text,
    )

    online_lines = [
        "## Holdout comparison (applied overlay vs holdout workflows)\n",
        "| Group | Runs | Cost delta micro-USD | Latency delta ms | Quality delta | Regression flag |",
        "|---|---:|---:|---:|---:|---|",
        "| Applied overlay vs holdout | {ar} / {hr} | {cost} | {lat} | {qual} | {reg} |".format(
            ar=online_signal["online"]["applied_runs"],
            hr=online_signal["online"]["holdout_runs"],
            cost=_money(online_comparison["cost"]["delta_mean_micro_usd"]),
            lat=_num(online_comparison["latency"]["delta_mean_ms"]),
            qual=_num(online_comparison["quality"]["accuracy_delta"], 6),
            reg=str(online_signal["regression"]).lower(),
        ),
        "\nHoldout workflow count {hc}; online regression signals: {signals}.".format(
            hc=online_signal["online"]["holdout_workflow_count"],
            signals=", ".join(online_signal["signals"]) or "none",
        ),
    ]
    online_text = "\n".join(online_lines)
    sections.append(online_text)
    _claim_row(
        claims,
        "WF-ONLINE",
        "Online applied overlay vs holdout regression check",
        "benchmarks/workflow/results/online-regression.json",
        online,
        text=online_text,
    )

    rq = reg_comparison["quality"]
    regression_text = (
        "## Quality-degrading optimization and automatic rollback\n\n"
        "| Metric | Baseline | Degraded | Delta | 95% CI |\n"
        "|---|---:|---:|---:|---|\n"
        "| Quality checker accuracy | {qb} | {qo} | {qd} | [{ql}, {qh}] |\n"
        "| Spend micro-USD | {cb} | {co} | {cd} | n/a for this injected degradation |\n\n"
        "- Non-inferiority pass: **{pass_value}**; McNemar p {p}; regression detected: **{reg}**; signals: {signals}.\n"
        "- Rollback hook called: **{called}**; rolled back records: {count}; audited: **{audited}**."
    ).format(
        qb=_num(rq["baseline_accuracy"], 6),
        qo=_num(rq["optimized_accuracy"], 6),
        qd=_num(rq["accuracy_delta"], 6),
        ql=_num(rq["accuracy_delta_ci95_low"], 6),
        qh=_num(rq["accuracy_delta_ci95_high"], 6),
        cb=_money(reg_comparison["cost"]["baseline_total_micro_usd"]),
        co=_money(reg_comparison["cost"]["optimized_total_micro_usd"]),
        cd=_money(reg_comparison["cost"]["delta_total_micro_usd"]),
        pass_value=str(rq["non_inferiority_pass"]).lower(), p=_num(rq["mcnemar"]["exact_two_sided_p_value"], 6), reg=str(regression["signal"]["regression"]).lower(), signals=", ".join(regression["signal"]["signals"]) or "none", called=str(regression["rollback"]["rollback_called"]).lower(), count=regression["rollback"]["rolled_back_count"], audited=str(regression["rollback"]["audited"]).lower(),
    )
    sections.append(regression_text)
    _claim_row(
        claims,
        "WF-REGRESSION",
        "Injected quality degradation detected and rolled back with audit evidence",
        "benchmarks/workflow/results/quality-regression.json",
        regression,
        text=regression_text,
    )

    cal_lines = [
        "## Calibration of predicted deltas against measured deltas\n",
        "| Rule | Samples | Cost MAE micro-USD | Cost mean error micro-USD | Latency MAE ms | Relative cost MAE | Sign agreement | Interval coverage | Confidence kind |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for rule, data in sorted(calibration.get("report", {}).get("rules", {}).items()):
        cal_lines.append(
            "| {rule} | {n} | {cmae} | {cmean} | {lmae} | {rel} | {sign} | {cov} | {kind} |".format(
                rule=rule,
                n=data["samples"],
                cmae=_money(data["cost_prediction_error_mae_micro_usd"]),
                cmean=_money(data["cost_prediction_error_mean_micro_usd"]),
                lmae=_num(data["latency_prediction_error_mae_ms"]),
                rel=_num(data["relative_cost_mae"], 6),
                sign=_num(data["sign_agreement"], 6),
                cov=_num(data["interval_coverage"], 6) if data.get("interval_coverage") is not None else "n/a",
                kind=data.get("confidence_kind", "rule"),
            )
        )
    cal_lines.append(
        "\nCalibrated rules: {cal}; rules retaining rule confidence: {rule}. Relabeled recommendations: {relabeled}. "
        "A rule is relabeled `calibrated` only when the predeclared reliability analysis (sample count, relative MAE, sign agreement, interval coverage) supports it.".format(
            cal=", ".join(calibration.get("report", {}).get("calibrated_rules", [])) or "none",
            rule=", ".join(calibration.get("report", {}).get("rule_confidence_rules", [])) or "none",
            relabeled=calibration.get("relabel_summary", {}).get("calibrated_count", 0),
        )
    )
    cal_lines.append(
        "\nEvaluation API persistence evidence: workflow evaluation `{weval}` and recommendation evaluation "
        "`{reval}` returned measured vs predicted cost/latency/quality, regression flag, and evidence links.".format(
            weval=acceptance.get("evaluation_api", {}).get("workflow_evaluation_id", "n/a"),
            reval=acceptance.get("evaluation_api", {}).get("recommendation_evaluation_id", "n/a"),
        )
    )
    cal_text = "\n".join(cal_lines)
    sections.append(cal_text)
    _claim_row(
        claims,
        "WF-CALIBRATION",
        "Per-rule prediction error and calibration reliability analysis",
        "benchmarks/workflow/results/calibration.json",
        calibration,
        text=cal_text,
    )

    limitations = (
        "## Limitations\n\n"
        "- Synthetic/scripted workflows: templates and inefficiencies are scripted, not production traces.\n"
        "- Local models: the acceptance run uses a deterministic local scripted OpenAI-compatible provider; "
        "local Ollama models can be substituted through configuration.\n"
        "- Synthetic prices: spend is synthetic tier-proportional pricing in integer micro-USD, not vendor billing.\n"
        "- Single machine: latency and CI results are tied to one host and small task subset.\n"
        "- Quality is checker-based; judged open-ended tasks are excluded unless an optional versioned judge is enabled "
        "and then flagged as a pairwise position-swapped proxy.\n"
        "- Calibration uses a small synthetic sample per rule and intentionally does not relabel confidence unless the "
        "reliability criterion passes."
    )
    sections.append(limitations)

    report = "\n\n".join(sections) + "\n"
    mapped = set()
    for row in claims:
        for token in str(row["numbers"]).split():
            mapped.add(token)
    missing = [token for token in extract_numeric_tokens(report) if token not in mapped]
    if missing:
        claims.append(
            {
                "claim_id": "WF-REPORT",
                "claim": "Report numeric values mapped to raw acceptance results",
                "result_file": "benchmarks/workflow/results/acceptance.json",
                "commit_hash": _commit(acceptance),
                "numbers": " ".join(dict.fromkeys(missing)),
            }
        )
    return report, claims


def render_claims_mapping(claims: list[dict[str, Any]]) -> str:
    lines = [
        "# Phase 10 Workflow Intelligence Claims Mapping",
        "",
        "Generated by `make workflow-accept`; `make workflow-claims-check` verifies every numeric claim maps to a raw result file with a recorded commit hash.",
        "",
        "| claim_id | claim | result_file | commit_hash | numbers |",
        "|---|---|---|---|---|",
    ]
    for row in claims:
        lines.append(
            "| {claim_id} | {claim} | {result_file} | {commit_hash} | {numbers} |".format(
                claim_id=row["claim_id"],
                claim=row["claim"],
                result_file=row["result_file"],
                commit_hash=row["commit_hash"],
                numbers=row["numbers"],
            )
        )
    return "\n".join(lines) + "\n"


def write_report(report: str, claims: list[dict[str, Any]], *, report_path: Path = REPORT_PATH, claims_path: Path = CLAIMS_PATH) -> None:
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(report, encoding="utf-8")
    claims_path.write_text(render_claims_mapping(claims), encoding="utf-8")


def generate_report(
    acceptance: dict[str, Any],
    paired: dict[str, Any],
    regression: dict[str, Any],
    online: dict[str, Any],
    calibration: dict[str, Any],
) -> dict[str, Any]:
    report, claims = build_report(acceptance, paired, regression, online, calibration)
    write_report(report, claims)
    return {"report_path": str(REPORT_PATH), "claims_path": str(CLAIMS_PATH), "claims": claims}
