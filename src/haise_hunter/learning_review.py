"""Bounded, evidence-only review of ML forecasts and matured curve marks.

This module reads the isolated forward research ledger and immutable experiment
reports. It never labels unknown exits as losses or wins, changes model weights,
or writes to the production SQLite database.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_LAB = ROOT / "outputs" / "ml_lab"


def _read_json(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _append_jsonl(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(value, sort_keys=True, allow_nan=False) + "\n")


def _finite(value: object) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _score_object(value: object) -> dict:
    if not isinstance(value, str):
        return {}
    try:
        parsed = json.loads(value)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _ledger_rows(database: Path) -> list[tuple]:
    if not database.is_file():
        return []
    uri = database.as_uri() + "?mode=ro"
    try:
        with closing(sqlite3.connect(uri, uri=True, timeout=0.5)) as connection:
            return list(
                reversed(
                    connection.execute(
                        """select mint,run,at,chosen,approved,scores,result,pnl,outcome_version
                           from prediction order by at desc,mint desc limit 5000"""
                    ).fetchall()
                )
            )
    except sqlite3.OperationalError:
        return []


def _prediction_metrics(rows: list[tuple]) -> dict:
    curve_rows = [row for row in rows if row[8] == "curve_marks_v2"]
    matured = [row for row in curve_rows if row[6] is not None]
    marked = [row for row in matured if row[6] == "mark_based_exit" and _finite(row[7]) is not None]
    returns: list[float] = []
    errors: list[float] = []
    brier: list[float] = []
    q10_covered: list[bool] = []
    chosen_returns: list[float] = []
    for row in marked:
        score = _score_object(row[5])
        marked_return = float(row[7]) / 0.05
        returns.append(marked_return)
        predicted_mean = _finite(score.get("mean"))
        probability = _finite(score.get("prob_positive_priced_outcome"))
        q10 = _finite(score.get("q10"))
        if predicted_mean is not None:
            errors.append(abs(predicted_mean - marked_return))
        if probability is not None:
            brier.append((probability - float(marked_return > 0)) ** 2)
        if q10 is not None:
            q10_covered.append(marked_return <= q10)
        if bool(row[3]):
            chosen_returns.append(marked_return)

    gains = sum(value for value in returns if value > 0)
    losses = -sum(value for value in returns if value < 0)
    selected_gains = sum(value for value in chosen_returns if value > 0)
    selected_losses = -sum(value for value in chosen_returns if value < 0)
    unchosen_returns = [
        float(row[7]) / 0.05 for row in marked if not bool(row[3]) and _finite(row[7]) is not None
    ]
    unchosen_gains = sum(value for value in unchosen_returns if value > 0)
    unchosen_losses = -sum(value for value in unchosen_returns if value < 0)
    positive_rate = sum(value > 0 for value in returns) / len(returns) if returns else None
    base_rate_brier = positive_rate * (1 - positive_rate) if positive_rate is not None else None
    observed_brier = mean(brier) if brier else None
    status_counts: dict[str, int] = {}
    for row in matured:
        status_counts[str(row[6])] = status_counts.get(str(row[6]), 0) + 1

    return {
        "sample_window": "most recent 5,000 predictions per review",
        "forecast_count": len(curve_rows),
        "matured_count": len(matured),
        "mark_based_exit_count": len(marked),
        "unavailable_or_reserve_blocked_count": len(matured) - len(marked),
        "matured_result_counts": status_counts,
        "marked_outcomes": {
            "count": len(returns),
            "mean_mark_return": mean(returns) if returns else None,
            "median_mark_return": sorted(returns)[len(returns) // 2]
            if len(returns) % 2
            else (sum(sorted(returns)[len(returns) // 2 - 1 : len(returns) // 2 + 1]) / 2)
            if returns
            else None,
            "positive_mark_rate": sum(value > 0 for value in returns) / len(returns)
            if returns
            else None,
            "positive_rate_baseline_brier": base_rate_brier,
            "observation_profit_factor_proxy": gains / losses if losses > 0 else None,
            "mean_absolute_prediction_error": mean(errors) if errors else None,
            "brier_score_on_marked_outcomes": observed_brier,
            "brier_skill_vs_observed_base_rate": (
                1 - observed_brier / base_rate_brier
                if observed_brier is not None and base_rate_brier
                else None
            ),
            "q10_observed_coverage": mean(q10_covered) if q10_covered else None,
        },
        "chosen_marked_outcomes": {
            "count": len(chosen_returns),
            "mean_mark_return": mean(chosen_returns) if chosen_returns else None,
            "median_mark_return": sorted(chosen_returns)[len(chosen_returns) // 2]
            if len(chosen_returns) % 2
            else (
                sum(
                    sorted(chosen_returns)[
                        len(chosen_returns) // 2 - 1 : len(chosen_returns) // 2 + 1
                    ]
                )
                / 2
            )
            if chosen_returns
            else None,
            "positive_mark_rate": sum(value > 0 for value in chosen_returns) / len(chosen_returns)
            if chosen_returns
            else None,
            "observation_profit_factor_proxy": selected_gains / selected_losses
            if selected_losses > 0
            else None,
        },
        "unchosen_marked_outcomes": {
            "count": len(unchosen_returns),
            "mean_mark_return": mean(unchosen_returns) if unchosen_returns else None,
            "median_mark_return": sorted(unchosen_returns)[len(unchosen_returns) // 2]
            if len(unchosen_returns) % 2
            else (
                sum(
                    sorted(unchosen_returns)[
                        len(unchosen_returns) // 2 - 1 : len(unchosen_returns) // 2 + 1
                    ]
                )
                / 2
            )
            if unchosen_returns
            else None,
            "observation_profit_factor_proxy": unchosen_gains / unchosen_losses
            if unchosen_losses > 0
            else None,
        },
        "interpretation": "These are simulated curve marks after modeled fees, not executed or sellability-verified trades.",
    }


def _hypotheses(v2_report: dict, metrics: dict) -> list[dict]:
    hypotheses = []
    population = v2_report.get("economic_targets", {}).get("oos_label_population", {})
    coverage = _finite(population.get("known_mark_coverage"))
    if coverage is not None and coverage < 0.10:
        hypotheses.append(
            {
                "id": "mark_coverage_bias",
                "statement": "Observed 15-minute marks cover only a small fraction of the launch population; the measured cohort may be selection-biased.",
                "evidence": {
                    "known_mark_coverage": coverage,
                    "known_marks": population.get("known_15m_curve_marks"),
                    "oos_launches": population.get("total_launches"),
                },
                "next_test": "On the next untouched cohort, reconcile every create event to a later mark, explicit failure, or still-unknown outcome; do not map unknowns to profit or loss.",
            }
        )

    expected = v2_report.get("economic_targets", {}).get("expected_net_return_proxy", {})
    top = expected.get("oos", {}).get("top_decile", {})
    top_median = _finite(top.get("median_proxy_adjusted_curve_mark"))
    if top_median is not None and top_median <= 0:
        hypotheses.append(
            {
                "id": "right_tail_vs_median",
                "statement": "Positive-label ranking may select a right-tailed group without a typical positive outcome; test return-distribution ranking against sign classification.",
                "evidence": {
                    "expected_return_top_decile_median_mark": top_median,
                    "expected_return_top_decile_mean_mark": _finite(
                        top.get("mean_proxy_adjusted_curve_mark")
                    ),
                },
                "next_test": "Freeze the next challenger before collecting its non-overlapping forward block; compare median, lower-tail return, profit factor and no-trade/random baselines.",
            }
        )

    wallet = (
        v2_report.get("economic_targets", {}).get("wallet_feature_ablation", {}).get("results", {})
    )
    full = wallet.get("full_feature_set", {}).get("top_decile_proxy_adjusted_mark", {})
    no_wallet = wallet.get("without_wallet_aggregate_features", {}).get(
        "top_decile_proxy_adjusted_mark", {}
    )
    if full and no_wallet:
        hypotheses.append(
            {
                "id": "wallet_feature_incremental_value",
                "statement": "Early wallet-aggregate features should be retained only if they improve future marked-return distributions beyond price, reserve and activity features.",
                "evidence": {
                    "full_top_decile_median_mark": _finite(
                        full.get("median_proxy_adjusted_curve_mark")
                    ),
                    "without_wallet_top_decile_median_mark": _finite(
                        no_wallet.get("median_proxy_adjusted_curve_mark")
                    ),
                    "wallet_profit_history_available": False,
                },
                "next_test": "Compare full and wallet-ablated challengers on a future untouched cohort; require adequate sample and disclose that no historical wallet P/L or funding graph exists.",
            }
        )

    marked = metrics["marked_outcomes"]["count"]
    if metrics["matured_count"] >= 30 and marked / metrics["matured_count"] < 0.70:
        hypotheses.append(
            {
                "id": "forward_outcome_coverage",
                "statement": "Fewer than 70% of matured forecasts have reserve-sufficient marked outcomes; complete-case return metrics may be selection-biased.",
                "evidence": {
                    "matured_forecasts": metrics["matured_count"],
                    "marked_outcomes": marked,
                    "mark_coverage_of_matured": marked / metrics["matured_count"],
                    "unavailable_status_counts": metrics["matured_result_counts"],
                },
                "next_test": "Stratify the next prospective cohort by unavailable reason and report outcomes only where observed; do not impute exits or weaken entry gates.",
            }
        )

    chosen = metrics["chosen_marked_outcomes"]
    if chosen["count"] >= 10 and chosen["mean_mark_return"] is not None:
        chosen_pf = chosen["observation_profit_factor_proxy"]
        if chosen["mean_mark_return"] <= 0 or (chosen_pf is not None and chosen_pf < 1.0):
            hypotheses.append(
                {
                    "id": "forward_selected_cohort_underperformance",
                    "statement": "The currently selected prospective model cohort has not shown positive average marked returns; compare the frozen threshold with matched no-trade and random baselines on a future block.",
                    "evidence": {
                        "selected_mark_count": chosen["count"],
                        "selected_mean_mark_return": chosen["mean_mark_return"],
                        "selected_median_mark_return": chosen["median_mark_return"],
                        "selected_profit_factor_proxy": chosen_pf,
                    },
                    "next_test": "Keep the serving decision unchanged; collect at least 100 further independent outcomes before evaluating a challenger on a non-overlapping block.",
                }
            )

    calibration_count = metrics["marked_outcomes"]["count"]
    q10_coverage = metrics["marked_outcomes"]["q10_observed_coverage"]
    if calibration_count >= 50 and q10_coverage is not None and abs(q10_coverage - 0.10) >= 0.05:
        hypotheses.append(
            {
                "id": "downside_quantile_calibration",
                "statement": "The prospective q10 return forecast is materially miscalibrated on marked outcomes; treat its downside estimate as diagnostic only.",
                "evidence": {
                    "marked_sample_count": calibration_count,
                    "nominal_q10_coverage": 0.10,
                    "observed_q10_coverage": q10_coverage,
                },
                "next_test": "Reassess calibration after a larger untouched forward block; do not use this quantile alone for position sizing or permission.",
            }
        )

    brier_skill = _finite(metrics["marked_outcomes"].get("brier_skill_vs_observed_base_rate"))
    if calibration_count >= 30 and brier_skill is not None and brier_skill <= 0:
        hypotheses.append(
            {
                "id": "forward_probability_no_skill",
                "statement": "Forecast probability Brier score is no better than the observed positive-rate baseline on marked outcomes; probability confidence is not yet demonstrated.",
                "evidence": {
                    "marked_sample_count": calibration_count,
                    "brier_score": metrics["marked_outcomes"].get("brier_score_on_marked_outcomes"),
                    "base_rate_brier": metrics["marked_outcomes"].get(
                        "positive_rate_baseline_brier"
                    ),
                    "brier_skill": brier_skill,
                },
                "next_test": "Freeze probability calibration before a non-overlapping future cohort and compare Brier skill against the cohort base rate; do not use probabilities as profit odds.",
            }
        )

    if marked < 100:
        hypotheses.append(
            {
                "id": "forward_sample_size",
                "statement": "The prospective sample is below the minimum 100 completed marked outcomes; continue collecting rather than promoting a model.",
                "evidence": {"completed_mark_outcomes": marked, "minimum": 100},
                "next_test": "Wait for at least 100 independent matured outcomes and preserve unavailable marks as unavailable.",
            }
        )

    hypotheses.append(
        {
            "id": "executable_exit_evidence",
            "statement": "Curve reserves and price marks do not establish that a token can be sold at the simulated size.",
            "evidence": {"verified_executable_exit_labels": 0},
            "next_test": "Do not promote an executable-profit model until an authorized, read-only-compatible sell simulation or verified paper route outcome is available; maintain strict risk gates.",
        }
    )
    return hypotheses


def run_review(lab: Path = DEFAULT_LAB, now: datetime | None = None) -> dict:
    """Review latest forward outcomes once per new evidence signature."""
    lab = Path(lab)
    now = now or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    forward_path = lab / "forward.sqlite3"
    rows = _ledger_rows(forward_path)
    metrics = _prediction_metrics(rows)
    base_report = _read_json(lab / "latest.json")
    v2_report = _read_json(lab / "runs" / "pumpfun_v2" / "latest.json")
    serving = _read_json(lab / "serving.json")
    progress = _read_json(lab / "progress.json")
    hypotheses = _hypotheses(v2_report, metrics)
    last_prediction_at = max((float(row[2]) for row in rows), default=0.0)
    signature_source = {
        "base_run": base_report.get("run"),
        "v2_run": v2_report.get("run_id"),
        "forecast_count": metrics["forecast_count"],
        "matured_count": metrics["matured_count"],
        "review_metrics": {
            "marked_outcomes": metrics["marked_outcomes"],
            "chosen_marked_outcomes": metrics["chosen_marked_outcomes"],
            "unchosen_marked_outcomes": metrics["unchosen_marked_outcomes"],
            "matured_result_counts": metrics["matured_result_counts"],
        },
        "last_prediction_at": last_prediction_at,
        "hypothesis_ids": [item["id"] for item in hypotheses],
    }
    signature = hashlib.sha256(
        json.dumps(signature_source, sort_keys=True).encode("utf-8")
    ).hexdigest()
    progress_path = lab / "learning_progress.json"
    previous = _read_json(progress_path)
    new_record = previous.get("signature") != signature
    state = {
        "updated_at": now.astimezone(UTC).isoformat(),
        "signature": signature,
        "new_evidence_reviewed": new_record,
        "learning_status": "collecting_forward_evidence"
        if metrics["marked_outcomes"]["count"] < 100
        else "reviewed_marked_outcomes_execution_unverified",
        "active_model_status": serving.get("status", "not_configured"),
        "base_candidate_run": base_report.get("run"),
        "base_candidate_status": base_report.get("status", "not_trained"),
        "pumpfun_v2_run": v2_report.get("run_id"),
        "pumpfun_v2_status": v2_report.get("status", "not_trained"),
        "last_training_phase": progress.get("phase", "not_started"),
        "forward_metrics": metrics,
        "research_hypotheses": hypotheses,
        "promotion_policy": {
            "status": "no_model_promoted_by_learning_review",
            "required_samples": 100,
            "profit_factor_target": 1.5,
            "requires_positive_untouched_periods": True,
            "requires_verified_sellability_for_executable_claim": True,
            "strict_entry_gates_can_be_bypassed": False,
        },
    }
    lab.mkdir(parents=True, exist_ok=True)
    temp = progress_path.with_suffix(".tmp")
    temp.write_text(json.dumps(state, indent=2, allow_nan=False), encoding="utf-8")
    temp.replace(progress_path)
    if new_record:
        _append_jsonl(lab / "learning_history.jsonl", state)
        for hypothesis in hypotheses:
            _append_jsonl(
                lab / "research_hypotheses.jsonl",
                {
                    "recorded_at": now.astimezone(UTC).isoformat(),
                    "signature": signature,
                    **hypothesis,
                },
            )
    return state
