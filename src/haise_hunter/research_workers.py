"""Deterministic quantitative research workers backed only by supplied evidence.

These are bounded Python analyses, not conversational or generative agents. Every
worker reports the evidence it inspected and says when its required evidence is
missing. The module has no database, network, model-training, or trading side effects.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def evaluate_research_workers(evidence: Mapping[str, Any]) -> dict[str, Any]:
    hypotheses = _sequence(evidence.get("hypotheses"))
    experiments = _sequence(evidence.get("experiments"))
    portfolios = _sequence(evidence.get("portfolios"))
    wallet_watchlist = _sequence(evidence.get("wallet_watchlist"))
    wallet_associations = _sequence(evidence.get("wallet_associations"))
    capabilities = _sequence(evidence.get("capabilities"))
    observations = _number(evidence.get("observation_count"))
    distinct_days = _number(evidence.get("distinct_observation_days"))
    professional_sources = _sequence(evidence.get("professional_sources"))
    candle_observations = _number(evidence.get("candle_observation_count"))
    technical_summaries = _number(evidence.get("technical_summary_count"))
    tracked_wallet_count = _number(evidence.get("tracked_wallet_count"))
    observed_wallet_trades = _number(evidence.get("observed_wallet_trade_count"))
    complete_wallet_trades = _number(evidence.get("complete_wallet_trade_count"))
    model_state = _mapping(evidence.get("model_state"))

    runs = [item for item in experiments if isinstance(item, dict)]
    evaluated = [
        item
        for item in runs
        if isinstance(item.get("result"), dict)
        and isinstance(item["result"].get("out_of_sample"), dict)
    ]
    eligible_research_runs = []
    for item in evaluated:
        result = item["result"].get("out_of_sample", {})
        trades = _number(result.get("closed_mark_trades"))
        expectancy = _finite_number(result.get("net_expectancy_sol_per_closed_mark_trade"))
        if trades >= 100 and expectancy is not None and expectancy > 0:
            eligible_research_runs.append(item)
    adversarial_reviews = [
        {
            "run_id": item.get("id"),
            **adversarial_review(item["result"]),
        }
        for item in evaluated
    ]

    weak_or_unavailable_risk = [
        item
        for item in capabilities
        if isinstance(item, dict)
        and item.get("required_for_strict_entry")
        and item.get("status") not in {"available", "verified"}
    ]
    return {
        "basis": "deterministic worker diagnostics over current persisted application evidence; no LLM, fabricated activity, or trading permissions",
        "workers": [
            {
                "id": "research",
                "state": "reviewed" if hypotheses or runs else "idle_no_registered_experiments",
                "work": "Counted pre-registered hypotheses and their persisted experiment records.",
                "evidence": {"hypothesis_count": len(hypotheses), "experiment_count": len(runs)},
                "finding": "Review prior registrations before creating new variants; experiment history is preserved.",
            },
            {
                "id": "machine_learning",
                "state": _model_state(model_state),
                "work": "Read the existing model registry and serving/validation status.",
                "evidence": _model_evidence(model_state),
                "finding": "Model metrics are not treated as evidence of net trading profitability.",
            },
            {
                "id": "quantitative",
                "state": "evaluated" if evaluated else "awaiting_completed_independent_replays",
                "work": "Inspected persisted Strategy Studio out-of-sample trade counts and net expectancy.",
                "evidence": {
                    "completed_replays": len(evaluated),
                    "runs_meeting_initial_sample_and_expectancy_screen": len(
                        eligible_research_runs
                    ),
                    "qualification_targets": {
                        "minimum_completed_marks": 100,
                        "positive_net_expectancy": True,
                    },
                },
                "finding": "A screening pass is exploratory only; replay marks still require executable sellability evidence and independent forward validation.",
            },
            {
                "id": "wallet_intelligence",
                "state": "coverage_observed"
                if wallet_watchlist or wallet_associations
                else "insufficient_wallet_history",
                "work": "Counted configured public wallets and recorded relationship evidence.",
                "evidence": {
                    "tracked_wallets": len(wallet_watchlist),
                    "wallet_associations": len(wallet_associations),
                },
                "finding": "Historical realized wallet skill is unavailable unless complete point-in-time holdings, fills, fees, and losses can be reconciled.",
            },
            {
                "id": "market_intelligence",
                "state": "observations_available"
                if observations
                else "no_persisted_market_observations",
                "work": "Measured persisted observation volume and distinct UTC date coverage.",
                "evidence": {
                    "observation_count": observations,
                    "distinct_observation_days": distinct_days,
                },
                "finding": "A market regime classification is withheld until point-in-time features and sufficient independent periods are available.",
            },
            {
                "id": "risk",
                "state": "mandatory_evidence_gaps"
                if weak_or_unavailable_risk
                else "capabilities_reported_available",
                "work": "Inspected current mandatory risk capability statuses.",
                "evidence": {
                    "mandatory_capability_count": sum(
                        1
                        for item in capabilities
                        if isinstance(item, dict) and item.get("required_for_strict_entry")
                    ),
                    "unavailable_or_unverified_count": len(weak_or_unavailable_risk),
                },
                "finding": "Risk gaps remain blockers for strict entries and do not prevent isolated research replay.",
            },
            {
                "id": "critic",
                "state": "challenged_persisted_results"
                if evaluated
                else "awaiting_results_to_challenge",
                "work": "Applied explicit adversarial checks to sample size, costs, baselines, point-in-time evidence, and exit executability.",
                "evidence": {
                    "runs_challenged": len(evaluated),
                    "passes_initial_screen": len(eligible_research_runs),
                    "reviews": adversarial_reviews[:100],
                    "limitations_checked": [
                        "small samples",
                        "negative expectancy",
                        "missing baselines",
                        "mark-only exits",
                        "unverified point-in-time features",
                    ],
                },
                "finding": "An initial screen is not a qualification. Unknown baseline, point-in-time, or executable-exit evidence remains explicitly unresolved and blocks any profitability claim.",
            },
            {
                "id": "portfolio",
                "state": "isolated_portfolios_present"
                if portfolios
                else "no_isolated_portfolio_evidence",
                "work": "Counted persisted isolated paper portfolio summaries without changing balances or orders.",
                "evidence": {"portfolio_count": len(portfolios)},
                "finding": "This worker does not allocate capital or open positions.",
            },
            {
                "id": "professional_trader_researcher",
                "state": "sources_persisted"
                if professional_sources
                else "awaiting_reviewed_sources",
                "work": "Read the persistent, provenance-tagged public-source catalog and its preregisterable hypotheses.",
                "evidence": {
                    "sources": len(professional_sources),
                    "reviewed_or_reference_only": sum(
                        1
                        for item in professional_sources
                        if isinstance(item, dict)
                        and str(item.get("review_status", "")).startswith("reviewed")
                    ),
                    "testable_hypotheses": sum(
                        1
                        for item in professional_sources
                        if isinstance(item, dict) and item.get("programmable_hypothesis")
                    ),
                },
                "finding": "Source summaries are paraphrased; fame, published backtests, and source claims are not HAISE performance evidence.",
            },
            {
                "id": "chart_analyst",
                "state": "candle_evidence_persisted"
                if candle_observations
                else "awaiting_eligible_dex_pools",
                "work": "Counted completed source OHLCV bars and derived chart snapshots; incomplete indicators remain unknown.",
                "evidence": {
                    "completed_candle_observations": candle_observations,
                    "technical_snapshots": technical_summaries,
                    "timeframes_supported_by_adapter": ["1m", "5m", "15m", "1h", "4h", "1d"],
                    "seconds_timeframes_supported": False,
                },
                "finding": "GeckoTerminal covers indexed DEX pools. Pump.fun bonding-curve snapshots are not converted into OHLCV candles.",
            },
            {
                "id": "smart_money_analyst",
                "state": "observed_wallet_activity"
                if observed_wallet_trades
                else "awaiting_public_wallet_history",
                "work": "Separated monitored public-wallet activity from closed trade records with documented basis, proceeds, fees, and close time.",
                "evidence": {
                    "tracked_public_wallets": tracked_wallet_count,
                    "observed_trade_like_records": observed_wallet_trades,
                    "records_with_complete_cost_fields": complete_wallet_trades,
                },
                "finding": "No wallet is ranked for realized skill unless complete trade economics and adequate point-in-time history can be reconstructed; common funding alone is not proof of coordination.",
            },
        ],
    }


def adversarial_review(result: Mapping[str, Any]) -> dict[str, Any]:
    """Challenge a persisted replay without promoting or mutating its result."""
    oos = _mapping(result.get("out_of_sample"))
    trades = _number(oos.get("closed_mark_trades", oos.get("completed_trades")))
    expectancy = _finite_number(
        oos.get("net_expectancy_sol_per_closed_mark_trade", oos.get("net_expectancy_sol"))
    )
    random = _mapping(result.get("matched_random_baseline_out_of_sample"))
    random_expectancy = _finite_number(
        random.get("net_expectancy_sol_per_closed_mark_trade", random.get("net_expectancy_sol"))
    )
    executable_count = _number(
        oos.get("executable_exit_count", oos.get("sellability_verified_trade_count"))
    )
    checks = {
        "minimum_independent_trade_count": "pass" if trades >= 100 else "fail",
        "positive_net_expectancy": (
            "pass" if expectancy is not None and expectancy > 0 else "fail"
        ),
        "matched_random_baseline": "pass" if random else "unknown",
        "beats_matched_random": (
            "pass"
            if random
            and expectancy is not None
            and random_expectancy is not None
            and expectancy > random_expectancy
            else "fail"
            if random and expectancy is not None and random_expectancy is not None
            else "unknown"
        ),
        "executable_exit_evidence": "pass" if executable_count > 0 else "unknown",
        "point_in_time_audit": (
            "pass" if result.get("point_in_time_audited") is True else "unknown"
        ),
        "untouched_forward_holdout": (
            "pass" if result.get("untouched_forward_holdout") is True else "unknown"
        ),
    }
    return {
        "checks": checks,
        "unresolved_or_failed": [key for key, state in checks.items() if state != "pass"],
        "profitability_qualification": False,
        "interpretation": "Persisted replay marks can pass a numeric screen while executable exits, baseline superiority, and data-timing audits remain unknown.",
    }


def _sequence(value: Any) -> Sequence[Any]:
    return value if isinstance(value, (list, tuple)) else ()


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _number(value: Any) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError, OverflowError):
        return 0


def _finite_number(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if number == number and number not in (float("inf"), float("-inf")) else None


def _model_state(model_state: Mapping[str, Any]) -> str:
    serving = _mapping(model_state.get("serving"))
    return str(serving.get("status") or model_state.get("status") or "status_unreported")


def _model_evidence(model_state: Mapping[str, Any]) -> dict[str, Any]:
    models = _sequence(model_state.get("models"))
    return {
        "model_status": _model_state(model_state),
        "model_registry_entries": len(models),
        "active_model": _mapping(model_state.get("active_model")).get("model_id"),
    }
