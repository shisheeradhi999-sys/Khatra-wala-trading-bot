"""Bounded, restricted strategy hypotheses and an independent research replay.

This module intentionally does not call the production strategy engine or paper-order
manager. Its outputs are historical/forward price marks for research only; it cannot
open a portfolio position or create a live order.
"""

from __future__ import annotations

import hashlib
import math
import random
from collections import defaultdict
from datetime import UTC, datetime
from statistics import mean, median, stdev
from typing import Any

FEATURES: dict[str, dict[str, Any]] = {
    "recent_unique_buyer_growth": {
        "label": "Recent unique-buyer growth",
        "unit": "wallets per observed window",
        "description": "Count change only; it does not establish independent ownership or exclude coordinated wallets.",
        "minimum": -100_000,
        "maximum": 100_000,
        "default_operator": "gte",
        "default_threshold": 3.0,
    },
    "liquidity_change_fraction": {
        "label": "Observed liquidity change",
        "unit": "fraction",
        "description": "Provider-reported change between observations; missing or stale values are unavailable.",
        "minimum": -1.0,
        "maximum": 100.0,
        "default_operator": "gte",
        "default_threshold": 0.05,
    },
    "volume_acceleration_ratio": {
        "label": "Volume acceleration ratio",
        "unit": "ratio",
        "description": "Observed trade-notional acceleration; it may still include manipulation or wash activity.",
        "minimum": 0.0,
        "maximum": 1_000_000.0,
        "default_operator": "gte",
        "default_threshold": 1.5,
    },
    "price_change_fraction": {
        "label": "Observed price change",
        "unit": "fraction",
        "description": "Point-in-time price change from the source observation.",
        "minimum": -1.0,
        "maximum": 1_000.0,
        "default_operator": "gte",
        "default_threshold": 0.02,
    },
    "buy_sell_ratio": {
        "label": "Buy/sell activity ratio",
        "unit": "ratio",
        "description": "Ratio of observed buy to sell activity, where supplied by the event aggregator.",
        "minimum": 0.0,
        "maximum": 1_000_000.0,
        "default_operator": "gte",
        "default_threshold": 1.2,
    },
    "window_trade_count": {
        "label": "Observed trade count",
        "unit": "transactions per observed window",
        "description": "Provider-observed activity count; not a unique-trader or organic-volume proof.",
        "minimum": 0.0,
        "maximum": 10_000_000.0,
        "default_operator": "gte",
        "default_threshold": 10.0,
    },
    "liquidity_sol": {
        "label": "Observed SOL liquidity estimate",
        "unit": "SOL",
        "description": "Source-reported liquidity estimate; it is not executable reserve or sellability evidence.",
        "minimum": 0.0,
        "maximum": 1_000_000_000.0,
        "default_operator": "gte",
        "default_threshold": 5.0,
    },
    "market_cap_sol": {
        "label": "Observed market cap estimate",
        "unit": "SOL",
        "description": "Source-reported estimate; its source and age remain part of the observation evidence.",
        "minimum": 0.0,
        "maximum": 1_000_000_000_000.0,
        "default_operator": "lte",
        "default_threshold": 1_000.0,
    },
    "source_creation_age_seconds": {
        "label": "Source creation age",
        "unit": "seconds",
        "description": "Age from source creation time when verified; distinct from time since local discovery.",
        "minimum": 0.0,
        "maximum": 31_536_000.0,
        "default_operator": "lte",
        "default_threshold": 900.0,
    },
    "pump_curve_progress_delta_fraction": {
        "label": "Bonding-curve progress change",
        "unit": "fraction",
        "description": "Observed bonding-curve progress delta; it is not post-migration DEX liquidity.",
        "minimum": -1.0,
        "maximum": 1.0,
        "default_operator": "gte",
        "default_threshold": 0.01,
    },
}


def parse_hypothesis_text(text: str) -> dict[str, Any]:
    """Map only a small explicit phrase set to editable rule suggestions."""
    normalized = " ".join(text.lower().split())
    suggestions: list[dict[str, Any]] = []
    mapped_terms: list[str] = []
    warnings: list[str] = []
    if any(term in normalized for term in ("buyer growth", "unique buyer", "independent buyer")):
        feature = FEATURES["recent_unique_buyer_growth"]
        suggestions.append(
            {
                "feature": "recent_unique_buyer_growth",
                "operator": feature["default_operator"],
                "threshold": feature["default_threshold"],
                "unit": feature["unit"],
                "mapping_reason": feature["description"],
            }
        )
        mapped_terms.append("buyer growth")
        if "independent" in normalized:
            warnings.append(
                "The available unique-buyer count does not prove wallets are independent or unrelated."
            )
    if "liquidity" in normalized and any(
        term in normalized for term in ("growth", "increase", "increasing", "rising")
    ):
        feature = FEATURES["liquidity_change_fraction"]
        suggestions.append(
            {
                "feature": "liquidity_change_fraction",
                "operator": feature["default_operator"],
                "threshold": feature["default_threshold"],
                "unit": feature["unit"],
                "mapping_reason": feature["description"],
            }
        )
        mapped_terms.append("liquidity growth")
    if "volume" in normalized and any(
        term in normalized for term in ("acceleration", "accelerating", "increase", "increasing")
    ):
        feature = FEATURES["volume_acceleration_ratio"]
        suggestions.append(
            {
                "feature": "volume_acceleration_ratio",
                "operator": feature["default_operator"],
                "threshold": feature["default_threshold"],
                "unit": feature["unit"],
                "mapping_reason": feature["description"],
            }
        )
        mapped_terms.append("volume acceleration")
    if any(
        term in normalized for term in ("price momentum", "price acceleration", "positive price")
    ):
        feature = FEATURES["price_change_fraction"]
        suggestions.append(
            {
                "feature": "price_change_fraction",
                "operator": feature["default_operator"],
                "threshold": feature["default_threshold"],
                "unit": feature["unit"],
                "mapping_reason": feature["description"],
            }
        )
        mapped_terms.append("price change")
    if not suggestions:
        warnings.append(
            "No supported template matched. Use one of: unique-buyer growth, liquidity growth, volume acceleration, or price momentum."
        )
    return {
        "parser": "restricted phrase templates v1; no language model or generated code",
        "statement": text.strip()[:500],
        "suggestions": suggestions,
        "mapped_terms": mapped_terms,
        "warnings": warnings,
        "requires_user_review": True,
        "ready_to_register": bool(suggestions),
    }


def validate_conditions(conditions: list[dict[str, Any]]) -> list[str]:
    errors: list[str] = []
    if not 1 <= len(conditions) <= 3:
        return ["Provide one to three supported entry conditions."]
    seen: set[str] = set()
    for index, condition in enumerate(conditions):
        feature = condition.get("feature")
        if feature not in FEATURES:
            errors.append(f"Condition {index + 1} uses an unsupported feature.")
            continue
        if feature in seen:
            errors.append(f"Condition {index + 1} duplicates a feature.")
        seen.add(feature)
        if condition.get("operator") not in {"gte", "lte"}:
            errors.append(f"Condition {index + 1} uses an unsupported operator.")
        value = _finite(condition.get("threshold"))
        bounds = FEATURES[feature]
        if value is None or not bounds["minimum"] <= value <= bounds["maximum"]:
            errors.append(f"Condition {index + 1} threshold is outside supported bounds.")
    return errors


def run_independent_replay(
    snapshots: list[Any],
    *,
    conditions: list[dict[str, Any]],
    max_holding_seconds: int,
    stop_loss_fraction: float | None,
    take_profit_fraction: float | None,
    trailing_stop_fraction: float | None,
    liquidity_drop_exit_fraction: float,
    settings: Any,
    seed: str,
    max_rows: int = 5_000,
) -> dict[str, Any]:
    """Cross-check rule outcomes with independent portfolio accounting.

    Data are sorted by source observation timestamp. Entry conditions use only that
    row's stored features. Later rows are consumed only to manage an existing paper
    research position. No strict risk eligibility or order path is changed.
    """
    if len(snapshots) > max_rows:
        snapshots = snapshots[:max_rows]
    rows = sorted(snapshots, key=lambda row: _utc(row.observed_at))
    timepoints = sorted({_utc(row.observed_at) for row in rows})
    split_index = max(1, int(len(timepoints) * 0.7)) if len(timepoints) >= 2 else 0
    split_at = timepoints[split_index] if split_index < len(timepoints) else None
    embargo = max_holding_seconds
    training_rows = [
        row for row in rows if split_at and (_utc(row.observed_at) + _seconds(embargo)) < split_at
    ]
    test_rows = [row for row in rows if split_at and _utc(row.observed_at) >= split_at]
    feature_eligible = [
        row for row in rows if _conditions_match(row.metrics, conditions) is not None
    ]
    strategy_signals = [
        row for row in feature_eligible if _conditions_match(row.metrics, conditions)
    ]
    entry_eligible = [row for row in feature_eligible if _entry_candidate(row, settings)]
    entry_signal_ids = {id(row) for row in entry_eligible}
    executable_strategy_signals = [row for row in strategy_signals if id(row) in entry_signal_ids]
    random_signals = _matched_random_signals(entry_eligible, executable_strategy_signals, seed)
    out_of_sample_signals = [
        row for row in executable_strategy_signals if split_at and _utc(row.observed_at) >= split_at
    ]
    out_of_sample_random_signals = _matched_random_signals(
        [row for row in entry_eligible if split_at and _utc(row.observed_at) >= split_at],
        out_of_sample_signals,
        seed + ":oos-random-match",
    )
    return {
        "engine": "independent_studio_accounting_v1",
        "mode": "isolated historical research replay; no orders or portfolio ledger writes",
        "source_observations": len(rows),
        "source_timestamps": len(timepoints),
        "feature_evaluable_observations": len(feature_eligible),
        "research_signal_count": len(strategy_signals),
        "entry_data_eligible_signal_count": len(executable_strategy_signals),
        "feature_unavailable_count": len(rows) - len(feature_eligible),
        "feature_coverage": _condition_coverage(rows, conditions),
        "entry_data_coverage": _entry_coverage(rows, settings),
        "random_baseline_matching": {
            "requested_entries": len(executable_strategy_signals),
            "matched_entries": len(random_signals),
            "match_rate": len(random_signals) / len(executable_strategy_signals)
            if executable_strategy_signals
            else None,
            "matching_basis": "same prior 15-minute block, migration state, order-of-magnitude liquidity band, and price-momentum sign; different mint only",
        },
        "chronological_split": {
            "kind": "70/30 timestamp split with max-holding-period purge before test",
            "split_at": split_at.isoformat() if split_at else None,
            "embargo_seconds": embargo,
            "training_observation_count": len(training_rows),
            "out_of_sample_observation_count": len(test_rows),
        },
        "cost_assumptions": {
            "simulated_stake_sol": min(
                0.05, float(settings.max_position_sol), float(settings.initial_portfolio_sol)
            ),
            "swap_fee_bps_each_side": int(settings.estimated_swap_fee_bps),
            "network_fee_sol_each_attempt": float(settings.estimated_network_fee_sol),
            "priority_fee_sol_each_attempt": float(settings.trade_priority_fee_sol),
            "extra_slippage_bps_each_side": int(settings.paper_slippage_bps),
            "failure_rate_scenario": float(settings.paper_failure_rate),
            "liquidity_proxy": "source-reported liquidity is interpreted as twice the SOL reserve; constant-product mark approximation only",
            "exit_participation_limit": "10% of estimated SOL reserve per observation; scenario assumption, not a venue quote",
        },
        "all_observations": _simulate(
            rows,
            strategy_signals,
            max_holding_seconds=max_holding_seconds,
            stop_loss_fraction=stop_loss_fraction,
            take_profit_fraction=take_profit_fraction,
            trailing_stop_fraction=trailing_stop_fraction,
            liquidity_drop_exit_fraction=liquidity_drop_exit_fraction,
            settings=settings,
            seed=seed,
        ),
        "out_of_sample": _simulate(
            test_rows,
            [row for row in strategy_signals if split_at and _utc(row.observed_at) >= split_at],
            max_holding_seconds=max_holding_seconds,
            stop_loss_fraction=stop_loss_fraction,
            take_profit_fraction=take_profit_fraction,
            trailing_stop_fraction=trailing_stop_fraction,
            liquidity_drop_exit_fraction=liquidity_drop_exit_fraction,
            settings=settings,
            seed=seed + ":oos",
        ),
        "training_descriptive": _simulate(
            training_rows,
            [
                row
                for row in strategy_signals
                if split_at and (_utc(row.observed_at) + _seconds(embargo)) < split_at
            ],
            max_holding_seconds=max_holding_seconds,
            stop_loss_fraction=stop_loss_fraction,
            take_profit_fraction=take_profit_fraction,
            trailing_stop_fraction=trailing_stop_fraction,
            liquidity_drop_exit_fraction=liquidity_drop_exit_fraction,
            settings=settings,
            seed=seed + ":train",
        ),
        "matched_random_baseline": _simulate(
            rows,
            random_signals,
            max_holding_seconds=max_holding_seconds,
            stop_loss_fraction=stop_loss_fraction,
            take_profit_fraction=take_profit_fraction,
            trailing_stop_fraction=trailing_stop_fraction,
            liquidity_drop_exit_fraction=liquidity_drop_exit_fraction,
            settings=settings,
            seed=seed + ":random",
        ),
        "matched_random_baseline_out_of_sample": _simulate(
            test_rows,
            out_of_sample_random_signals,
            max_holding_seconds=max_holding_seconds,
            stop_loss_fraction=stop_loss_fraction,
            take_profit_fraction=take_profit_fraction,
            trailing_stop_fraction=trailing_stop_fraction,
            liquidity_drop_exit_fraction=liquidity_drop_exit_fraction,
            settings=settings,
            seed=seed + ":random:oos",
        ),
        "no_trade_baseline": {
            "trade_count": 0,
            "net_pnl_sol": 0.0,
            "net_expectancy_sol": 0.0,
            "status": "zero exposure reference",
        },
        "limitations": [
            "Simulated constant-product marks are not executable quotes, sellability checks, or fills.",
            "Missing/stale entry fields or exit observations remain unavailable; no return is imputed.",
            "One entry per mint and a single open position bound this diagnostic account; it is not a live portfolio simulation.",
            "The random baseline samples only from other eligible tokens observed at or before a matched decision time; it is still retrospective research.",
            "Random baseline matching is limited to observed 15-minute block, migration state, liquidity magnitude band, and price-change sign; sparse data can lower match coverage.",
            "Results are exploratory. No multiple-testing correction or untouched final holdout is implied by this single replay.",
            "All parameter choices were registered before this run; the same data window is exploratory and must not be repeatedly optimized.",
        ],
    }


def _simulate(
    rows: list[Any],
    signal_rows: list[Any],
    *,
    max_holding_seconds: int,
    stop_loss_fraction: float | None,
    take_profit_fraction: float | None,
    trailing_stop_fraction: float | None,
    liquidity_drop_exit_fraction: float,
    settings: Any,
    seed: str,
) -> dict[str, Any]:
    signal_ids = {id(row) for row in signal_rows}
    used_mints: set[str] = set()
    position: dict[str, Any] | None = None
    closed: list[dict[str, Any]] = []
    failed_entries = failed_exits = partial_exits = stale_exit_observations = 0
    entry_rejects: dict[str, int] = defaultdict(int)
    fees = slippage_cost = failed_costs = 0.0
    stake = min(0.05, float(settings.max_position_sol), float(settings.initial_portfolio_sol))
    fixed_fee = float(settings.estimated_network_fee_sol) + float(settings.trade_priority_fee_sol)
    fee_rate = float(settings.estimated_swap_fee_bps) / 10_000
    slip_rate = float(settings.paper_slippage_bps) / 10_000

    for row in rows:
        observed_at = _utc(row.observed_at)
        mint = str(row.mint)
        metrics = row.metrics if isinstance(row.metrics, dict) else {}
        price = _finite(row.price_sol)
        if position is not None and position["mint"] == mint:
            if not _fresh_price(metrics, settings) or price is None or price <= 0:
                stale_exit_observations += 1
                continue
            elapsed = max(0.0, (observed_at - position["opened_at"]).total_seconds())
            position["peak_price"] = max(position["peak_price"], price)
            mark_return = price / position["entry_price"] - 1
            peak_return = price / position["peak_price"] - 1
            liquidity = _fresh_liquidity(metrics, settings)
            exit_reason = None
            if stop_loss_fraction is not None and mark_return <= -stop_loss_fraction:
                exit_reason = "stop_loss_observed_gap_mark"
            elif take_profit_fraction is not None and mark_return >= take_profit_fraction:
                exit_reason = "take_profit"
            elif (
                trailing_stop_fraction is not None
                and peak_return <= -trailing_stop_fraction
                and position["peak_price"] > position["entry_price"]
            ):
                exit_reason = "trailing_stop_observed_mark"
            elif liquidity is not None and liquidity <= position["entry_liquidity"] * (
                1 - liquidity_drop_exit_fraction
            ):
                exit_reason = "liquidity_deterioration"
            elif elapsed >= max_holding_seconds:
                exit_reason = "maximum_holding_time"
            if not exit_reason:
                continue
            if _simulated_failure(
                seed, mint, observed_at, "sell", float(settings.paper_failure_rate)
            ):
                failed_exits += 1
                failed_costs += fixed_fee
                fees += fixed_fee
                continue
            if liquidity is None:
                entry_rejects["exit_liquidity_unavailable"] += 1
                continue
            reserve_sol = liquidity / 2
            desired_notional = position["quantity"] * price
            max_notional = reserve_sol * 0.10
            fill_fraction = (
                min(1.0, max_notional / desired_notional) if desired_notional > 0 else 0.0
            )
            if fill_fraction <= 0:
                entry_rejects["exit_capacity_zero"] += 1
                continue
            if fill_fraction < 0.999999:
                partial_exits += 1
            token_amount = position["quantity"] * fill_fraction
            token_reserve = reserve_sol / price
            pool_output = reserve_sol * token_amount / (token_reserve + token_amount)
            gross_proceeds = pool_output * (1 - slip_rate)
            swap_fee = gross_proceeds * fee_rate
            net_proceeds = max(0.0, gross_proceeds - swap_fee - fixed_fee)
            allocated_basis = position["remaining_basis"] * fill_fraction
            trade_pnl = net_proceeds - allocated_basis
            position["realized_pnl"] += trade_pnl
            position["quantity"] -= token_amount
            position["remaining_basis"] -= allocated_basis
            position["exit_attempts"] += 1
            position["exit_reasons"].append(exit_reason)
            fees += swap_fee + fixed_fee
            slippage_cost += max(0.0, token_amount * price - gross_proceeds)
            if position["quantity"] <= max(1e-12, position["original_quantity"] * 1e-8):
                closed.append(
                    {
                        "mint": mint,
                        "entry_at": position["opened_at"].isoformat(),
                        "exit_at": observed_at.isoformat(),
                        "holding_seconds": elapsed,
                        "net_pnl_sol": position["realized_pnl"],
                        "net_return_on_cost": position["realized_pnl"] / position["cost_basis"],
                        "exit_reasons": list(dict.fromkeys(position["exit_reasons"])),
                        "mark_only": True,
                    }
                )
                position = None
            continue

        if position is not None or id(row) not in signal_ids:
            continue
        if mint in used_mints:
            entry_rejects["one_entry_per_mint"] += 1
            continue
        # A registered hypothesis receives one entry attempt per mint, even if its
        # first qualifying observation lacks the minimum execution fields.
        used_mints.add(mint)
        if price is None or price <= 0 or not _fresh_price(metrics, settings):
            entry_rejects["entry_price_missing_or_stale"] += 1
            continue
        liquidity = _fresh_liquidity(metrics, settings)
        if liquidity is None or liquidity <= 0:
            entry_rejects["entry_liquidity_missing_or_stale"] += 1
            continue
        network_cost = fixed_fee
        swap_fee = stake * fee_rate
        effective_input = max(0.0, stake - swap_fee)
        reserve_sol = liquidity / 2
        token_reserve = reserve_sol / price
        tokens = token_reserve * effective_input / (reserve_sol + effective_input)
        tokens *= max(0.0, 1 - slip_rate)
        if tokens <= 0:
            entry_rejects["entry_capacity_or_price_invalid"] += 1
            continue
        if _simulated_failure(seed, mint, observed_at, "buy", float(settings.paper_failure_rate)):
            failed_entries += 1
            failed_costs += network_cost
            fees += network_cost
            continue
        fees += swap_fee + network_cost
        slippage_cost += max(0.0, effective_input - tokens * price)
        position = {
            "mint": mint,
            "opened_at": observed_at,
            "entry_price": stake / tokens,
            "peak_price": price,
            "entry_liquidity": liquidity,
            "quantity": tokens,
            "original_quantity": tokens,
            "remaining_basis": stake + network_cost,
            "cost_basis": stake + network_cost,
            "realized_pnl": 0.0,
            "exit_attempts": 0,
            "exit_reasons": [],
        }

    returns = [item["net_return_on_cost"] for item in closed]
    profits = sum(item["net_pnl_sol"] for item in closed if item["net_pnl_sol"] > 0)
    losses = -sum(item["net_pnl_sol"] for item in closed if item["net_pnl_sol"] < 0)
    equity = float(settings.initial_portfolio_sol)
    high_water = equity
    max_drawdown = 0.0
    for item in sorted(closed, key=lambda trade: trade["exit_at"]):
        equity += float(item["net_pnl_sol"])
        high_water = max(high_water, equity)
        if high_water > 0:
            max_drawdown = max(max_drawdown, (high_water - equity) / high_water)
    daily_clusters: dict[str, list[float]] = defaultdict(list)
    for item in closed:
        daily_clusters[item["exit_at"][:10]].append(float(item["net_pnl_sol"]))
    ci = _cluster_bootstrap_mean(daily_clusters, seed)
    open_mark = None
    if position is not None:
        latest = next(
            (
                row
                for row in reversed(rows)
                if str(row.mint) == position["mint"]
                and _finite(row.price_sol) is not None
                and _finite(row.price_sol) > 0
                and _fresh_price(row.metrics if isinstance(row.metrics, dict) else {}, settings)
            ),
            None,
        )
        if latest is not None:
            current_price = float(latest.price_sol)
            latest_metrics = latest.metrics if isinstance(latest.metrics, dict) else {}
            current_liquidity = _fresh_liquidity(latest_metrics, settings)
            if current_liquidity is not None:
                reserve = current_liquidity / 2
                notional = position["quantity"] * current_price
                sellable_scenario_notional = min(notional, reserve * 0.10)
                fill_fraction = sellable_scenario_notional / notional if notional > 0 else 0.0
                scenario_quantity = position["quantity"] * fill_fraction
                token_reserve = reserve / current_price
                gross = (
                    reserve * scenario_quantity / (token_reserve + scenario_quantity)
                    if scenario_quantity > 0
                    else 0.0
                )
                gross *= 1 - slip_rate
                net = max(0.0, gross * (1 - fee_rate) - fixed_fee)
                open_mark = {
                    "mint": position["mint"],
                    "opened_at": position["opened_at"].isoformat(),
                    "marked_at": _utc(latest.observed_at).isoformat(),
                    "remaining_quantity_fraction": position["quantity"]
                    / position["original_quantity"],
                    "hypothetical_net_liquidation_value_sol": net,
                    "unrealized_net_pnl_sol": net - position["remaining_basis"],
                    "exit_capacity_fraction": fill_fraction,
                    "basis": "scenario estimate using observed liquidity; not a quote, proof of sellability, or executable return",
                }
    return {
        "status": "descriptive_only" if len(closed) >= 20 else "insufficient_completed_sample",
        "research_signal_count": len(signal_ids),
        "closed_mark_trades": len(closed),
        "open_mark_positions": 1 if position is not None else 0,
        "unrealized_mark_pnl_sol": open_mark["unrealized_net_pnl_sol"] if open_mark else None,
        "open_position": open_mark,
        "open_position_reason": "position remains open because a modeled exit was not confirmed"
        if position
        else None,
        "execution_rejections": dict(entry_rejects),
        "failed_entries": failed_entries,
        "failed_exits": failed_exits,
        "partial_exits": partial_exits,
        "stale_exit_observations": stale_exit_observations,
        "net_pnl_sol": sum(item["net_pnl_sol"] for item in closed),
        "net_expectancy_sol_per_closed_mark_trade": mean([item["net_pnl_sol"] for item in closed])
        if closed
        else None,
        "median_net_return": median(returns) if returns else None,
        "win_rate": sum(value > 0 for value in returns) / len(returns) if returns else None,
        "profit_factor": profits / losses if losses else None,
        "max_drawdown_fraction_on_closed_marks": max_drawdown,
        "unannualized_trade_sharpe": _trade_sharpe(returns),
        "mean_net_pnl_day_cluster_bootstrap_95pct": ci,
        "fees_and_network_cost_sol": fees,
        "failed_transaction_cost_sol": failed_costs,
        "estimated_slippage_cost_sol": slippage_cost,
        "trade_examples": closed[-50:],
        "return_basis": "hypothetical constant-product curve marks; not executable or realized profits",
    }


def _matched_random_signals(pool: list[Any], signals: list[Any], seed: str) -> list[Any]:
    if not pool or not signals:
        return []
    buckets: dict[tuple[str, bool, int, int], list[Any]] = defaultdict(list)
    for row in pool:
        buckets[_market_match_key(row)].append(row)
    rng = random.Random(int.from_bytes(hashlib.sha256(seed.encode()).digest()[:8], "big"))
    result: list[Any] = []
    selected_ids: set[int] = set()
    for signal in sorted(signals, key=lambda row: _utc(row.observed_at)):
        key = _market_match_key(signal)
        decision_time = _utc(signal.observed_at)
        candidates = [
            row
            for row in buckets.get(key, [])
            if _utc(row.observed_at) <= decision_time
            and id(row) not in selected_ids
            and str(row.mint) != str(signal.mint)
        ]
        if not candidates:
            continue
        sampled = rng.choice(candidates)
        selected_ids.add(id(sampled))
        result.append(sampled)
    return result


def _market_match_key(row: Any) -> tuple[str, bool, int, int]:
    observed_at = _utc(row.observed_at)
    block = observed_at.replace(minute=observed_at.minute // 15 * 15, second=0, microsecond=0)
    metrics = row.metrics if isinstance(row.metrics, dict) else {}
    liquidity = _finite(metrics.get("liquidity_sol"))
    liquidity_band = int(math.floor(math.log10(liquidity))) if liquidity and liquidity > 0 else -99
    momentum = _finite(metrics.get("price_change_fraction"))
    momentum_sign = (
        1
        if momentum is not None and momentum > 0
        else -1
        if momentum is not None and momentum < 0
        else 0
    )
    return (block.isoformat(), bool(getattr(row, "migrated", False)), liquidity_band, momentum_sign)


def _entry_candidate(row: Any, settings: Any) -> bool:
    metrics = row.metrics if isinstance(row.metrics, dict) else {}
    price = _finite(row.price_sol)
    return (
        price is not None
        and price > 0
        and _fresh_price(metrics, settings)
        and _fresh_liquidity(metrics, settings) is not None
        and metrics.get("research_liquidity_eligible") is not False
    )


def _condition_coverage(rows: list[Any], conditions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Count available and passing values for each preregistered condition."""
    output = []
    for condition in conditions:
        values = [
            _finite(
                (row.metrics if isinstance(row.metrics, dict) else {}).get(condition["feature"])
            )
            for row in rows
        ]
        available = [value for value in values if value is not None]
        threshold = float(condition["threshold"])
        passing = sum(
            value >= threshold if condition["operator"] == "gte" else value <= threshold
            for value in available
        )
        output.append(
            {
                "feature": condition["feature"],
                "operator": condition["operator"],
                "threshold": threshold,
                "unit": FEATURES[condition["feature"]]["unit"],
                "available_observations": len(available),
                "missing_observations": len(rows) - len(available),
                "condition_passing_observations": passing,
            }
        )
    return output


def _entry_coverage(rows: list[Any], settings: Any) -> dict[str, int]:
    counts = {
        "observations": len(rows),
        "positive_price": 0,
        "fresh_price": 0,
        "positive_liquidity": 0,
        "fresh_liquidity": 0,
        "eligible_research_liquidity_source": 0,
        "entry_data_eligible": 0,
    }
    for row in rows:
        metrics = row.metrics if isinstance(row.metrics, dict) else {}
        price = _finite(getattr(row, "price_sol", None))
        liquidity = _finite(metrics.get("liquidity_sol"))
        if price is not None and price > 0:
            counts["positive_price"] += 1
            if _fresh_price(metrics, settings):
                counts["fresh_price"] += 1
        if liquidity is not None and liquidity > 0:
            counts["positive_liquidity"] += 1
            if _fresh_liquidity(metrics, settings) is not None:
                counts["fresh_liquidity"] += 1
        if metrics.get("research_liquidity_eligible") is not False:
            counts["eligible_research_liquidity_source"] += 1
        if _entry_candidate(row, settings):
            counts["entry_data_eligible"] += 1
    return counts


def _conditions_match(metrics: dict[str, Any], conditions: list[dict[str, Any]]) -> bool | None:
    if not isinstance(metrics, dict):
        return None
    values = [_finite(metrics.get(condition["feature"])) for condition in conditions]
    if any(value is None for value in values):
        return None
    return all(
        value >= float(condition["threshold"])
        if condition["operator"] == "gte"
        else value <= float(condition["threshold"])
        for value, condition in zip(values, conditions, strict=True)
    )


def _fresh_price(metrics: dict[str, Any], settings: Any) -> bool:
    age = _finite(metrics.get("data_age_seconds"))
    return age is not None and 0 <= age <= float(settings.max_market_data_age_s)


def _fresh_liquidity(metrics: dict[str, Any], settings: Any) -> float | None:
    age = _finite(metrics.get("liquidity_data_age_seconds"))
    liquidity = _finite(metrics.get("liquidity_sol"))
    if (
        age is None
        or not 0 <= age <= float(settings.max_market_data_age_s)
        or liquidity is None
        or liquidity <= 0
    ):
        return None
    return liquidity


def _simulated_failure(seed: str, mint: str, at: datetime, side: str, rate: float) -> bool:
    if rate <= 0:
        return False
    if rate >= 1:
        return True
    digest = hashlib.sha256(f"{seed}|{mint}|{at.isoformat()}|{side}".encode()).digest()
    return int.from_bytes(digest[:8], "big") / (2**64) < rate


def _cluster_bootstrap_mean(clusters: dict[str, list[float]], seed: str) -> dict[str, Any]:
    keys = sorted(clusters)
    if len(keys) < 5:
        return {"status": "insufficient_independent_day_clusters", "n_days": len(keys)}
    rng = random.Random(int.from_bytes(hashlib.sha256((seed + ":ci").encode()).digest()[:8], "big"))
    draws = []
    for _ in range(500):
        sampled_days = [rng.choice(keys) for _ in keys]
        values = [pnl for day in sampled_days for pnl in clusters[day]]
        if values:
            draws.append(mean(values))
    draws.sort()
    return {
        "status": "exploratory_cluster_bootstrap",
        "n_days": len(keys),
        "replicates": len(draws),
        "lower_95": draws[int(len(draws) * 0.025)],
        "upper_95": draws[min(len(draws) - 1, int(len(draws) * 0.975))],
    }


def _trade_sharpe(returns: list[float]) -> float | None:
    if len(returns) < 3:
        return None
    deviation = stdev(returns)
    return mean(returns) / deviation if deviation > 0 else None


def _finite(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _seconds(value: int):
    from datetime import timedelta

    return timedelta(seconds=value)
