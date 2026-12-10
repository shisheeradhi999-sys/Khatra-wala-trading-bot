"""Conservative, explicitly non-executable shadow-trade cost estimates."""

from __future__ import annotations

import math
from typing import Any


def calculate_shadow_costs(
    *,
    gross_return_fraction: float,
    liquidity_sol: float | None,
    position_size_sol: float,
    swap_fee_bps_each_side: float,
    slippage_bps_each_side: float,
    network_fee_sol_each_side: float,
    priority_fee_sol_each_side: float,
) -> dict[str, Any]:
    """Estimate proceeds with constant-product screening math, without claiming sellability.

    Indexed aggregate liquidity is split evenly into assumed quote-side depth. The
    position is out of domain when either swap leg would consume more than that
    assumed depth. Price impact and slippage reduce modeled proceeds; they are not
    subtracted again from P/L. Network, priority and swap fees are then charged.
    """
    values = (
        gross_return_fraction,
        position_size_sol,
        swap_fee_bps_each_side,
        slippage_bps_each_side,
        network_fee_sol_each_side,
        priority_fee_sol_each_side,
    )
    if any(not math.isfinite(float(value)) for value in values):
        return {"in_domain": False, "reason": "invalid_non_finite_cost_input"}
    if (
        position_size_sol <= 0
        or gross_return_fraction < -1
        or min(
            swap_fee_bps_each_side,
            slippage_bps_each_side,
            network_fee_sol_each_side,
            priority_fee_sol_each_side,
        )
        < 0
        or swap_fee_bps_each_side >= 10_000
        or slippage_bps_each_side >= 10_000
    ):
        return {"in_domain": False, "reason": "invalid_cost_assumption"}
    if liquidity_sol is None or not math.isfinite(float(liquidity_sol)) or liquidity_sol <= 0:
        return {"in_domain": False, "reason": "unknown_missing_liquidity"}

    depth = liquidity_sol / 2
    if position_size_sol > depth:
        return {
            "in_domain": False,
            "reason": "impact_model_out_of_domain_position_exceeds_one_side_depth",
            "side_depth_sol": depth,
        }

    fee_rate = swap_fee_bps_each_side / 10_000
    slippage_rate = slippage_bps_each_side / 10_000
    if fee_rate >= 1 or slippage_rate >= 1:
        return {"in_domain": False, "reason": "invalid_cost_assumption"}

    gross_mark_value = position_size_sol * (1 + gross_return_fraction)
    buy_impact_ratio = depth / (depth + position_size_sol)
    held_value_before_slippage = gross_mark_value * buy_impact_ratio
    if held_value_before_slippage > depth:
        return {
            "in_domain": False,
            "reason": "impact_model_out_of_domain_position_exceeds_one_side_depth",
            "side_depth_sol": depth,
            "gross_mark_value_sol": gross_mark_value,
            "held_value_sol": held_value_before_slippage,
        }

    exit_without_slippage = (
        held_value_before_slippage * depth / (depth + held_value_before_slippage)
    )
    held_value = held_value_before_slippage * (1 - slippage_rate)
    exit_before_sell_slippage = held_value * depth / (depth + held_value)
    exit_proceeds = exit_before_sell_slippage * (1 - slippage_rate)

    impact_cost = max(0.0, gross_mark_value - exit_without_slippage)
    slippage_cost = max(0.0, exit_without_slippage - exit_proceeds)
    buy_fee = position_size_sol * fee_rate
    sell_fee = exit_proceeds * fee_rate
    swap_fees = buy_fee + sell_fee
    network_fees = 2 * (network_fee_sol_each_side + priority_fee_sol_each_side)
    total_fees = swap_fees + network_fees
    net_return = (exit_proceeds - sell_fee - network_fees - position_size_sol - buy_fee) / (
        position_size_sol
    )
    impact_bps = (
        impact_cost / (position_size_sol + gross_mark_value) * 10_000
        if position_size_sol + gross_mark_value > 0
        else 0.0
    )
    return {
        "in_domain": True,
        "reason": None,
        "side_depth_sol": depth,
        "gross_mark_value_sol": gross_mark_value,
        "held_value_after_buy_impact_sol": held_value_before_slippage,
        "exit_proceeds_sol": exit_proceeds,
        "estimated_net_return_fraction": net_return,
        "estimated_fees_sol": total_fees,
        "estimated_swap_fees_sol": swap_fees,
        "estimated_network_and_priority_fees_sol": network_fees,
        "estimated_slippage_sol": slippage_cost,
        "estimated_price_impact_sol": impact_cost,
        "estimated_price_impact_bps": impact_bps,
    }


def calculate_pump_curve_shadow_costs(
    *,
    anchor_curve: dict[str, Any],
    mark_curve: dict[str, Any],
    position_size_sol: float,
    swap_fee_bps_each_side: float,
    slippage_bps_each_side: float,
    network_fee_sol_each_side: float,
    priority_fee_sol_each_side: float,
) -> dict[str, Any]:
    """Model a hypothetical Pump curve buy/sell from verified reserve snapshots.

    This uses the documented constant-product curve with state at the anchor and
    at the future mark. It is a research estimate, not a transaction simulation.
    An exit exceeding the documented real quote reserve plus the hypothetical
    entry's quote contribution is marked out of domain, never clipped to fit.
    """
    values = (
        position_size_sol,
        swap_fee_bps_each_side,
        slippage_bps_each_side,
        network_fee_sol_each_side,
        priority_fee_sol_each_side,
    )
    if any(not math.isfinite(float(value)) for value in values):
        return {"in_domain": False, "reason": "invalid_non_finite_cost_input"}
    if (
        position_size_sol <= 0
        or min(
            swap_fee_bps_each_side,
            slippage_bps_each_side,
            network_fee_sol_each_side,
            priority_fee_sol_each_side,
        )
        < 0
        or swap_fee_bps_each_side >= 10_000
        or slippage_bps_each_side >= 10_000
    ):
        return {"in_domain": False, "reason": "invalid_cost_assumption"}
    try:
        decimals = int(anchor_curve["token_decimals"])
        if int(mark_curve["token_decimals"]) != decimals:
            return {"in_domain": False, "reason": "pump_curve_token_decimals_changed"}
        entry_sol = int(anchor_curve["virtual_sol_reserves_raw"]) / 1_000_000_000
        entry_tokens = int(anchor_curve["virtual_token_reserves_raw"]) / (10**decimals)
        exit_sol = int(mark_curve["virtual_sol_reserves_raw"]) / 1_000_000_000
        exit_tokens = int(mark_curve["virtual_token_reserves_raw"]) / (10**decimals)
        exit_real_sol = int(mark_curve["real_sol_reserves_raw"]) / 1_000_000_000
        initial_real_tokens = int(anchor_curve["initial_real_token_reserves_raw"]) / (10**decimals)
    except (KeyError, TypeError, ValueError, OverflowError, ZeroDivisionError):
        return {"in_domain": False, "reason": "pump_curve_reserve_evidence_unavailable"}
    if min(entry_sol, entry_tokens, exit_sol, exit_tokens, initial_real_tokens) <= 0:
        return {"in_domain": False, "reason": "pump_curve_reserves_not_positive"}

    fee_rate = swap_fee_bps_each_side / 10_000
    slippage_rate = slippage_bps_each_side / 10_000
    buy_curve_input = position_size_sol * (1 - fee_rate)
    tokens_before_slippage = entry_tokens * buy_curve_input / (entry_sol + buy_curve_input)
    tokens_bought = tokens_before_slippage * (1 - slippage_rate)
    if tokens_bought <= 0 or tokens_bought > initial_real_tokens:
        return {
            "in_domain": False,
            "reason": "pump_curve_entry_exceeds_real_token_reserves",
            "tokens_bought_estimate": tokens_bought,
        }
    spot_entry = entry_sol / entry_tokens
    effective_buy_price = position_size_sol / tokens_bought
    buy_impact_fraction = max(0.0, effective_buy_price / spot_entry - 1)

    sell_curve_output = exit_sol * tokens_bought / (exit_tokens + tokens_bought)
    max_real_quote_reserve = exit_real_sol + buy_curve_input
    if sell_curve_output > max_real_quote_reserve:
        return {
            "in_domain": False,
            "reason": "pump_curve_exit_exceeds_observed_real_quote_reserves",
            "modeled_gross_sell_sol": sell_curve_output,
            "available_real_quote_reserve_sol": max_real_quote_reserve,
        }
    sell_after_slippage = sell_curve_output * (1 - slippage_rate)
    sell_fee = sell_after_slippage * fee_rate
    network_fees = 2 * (network_fee_sol_each_side + priority_fee_sol_each_side)
    buy_fee = position_size_sol * fee_rate
    net_proceeds = sell_after_slippage - sell_fee - network_fees
    net_return = (net_proceeds - position_size_sol - buy_fee) / position_size_sol
    total_fees = buy_fee + sell_fee + network_fees
    return {
        "in_domain": True,
        "reason": None,
        "cost_model_version": "pump_curve_cp_v1",
        "tokens_bought_estimate": tokens_bought,
        "gross_mark_value_sol": position_size_sol
        * (1 + _gross_return(entry_sol, entry_tokens, exit_sol, exit_tokens)),
        "exit_proceeds_sol": sell_after_slippage,
        "estimated_net_return_fraction": net_return,
        "estimated_fees_sol": total_fees,
        "estimated_swap_fees_sol": buy_fee + sell_fee,
        "estimated_network_and_priority_fees_sol": network_fees,
        "estimated_slippage_sol": max(0.0, sell_curve_output - sell_after_slippage),
        "estimated_price_impact_sol": position_size_sol * buy_impact_fraction,
        "estimated_price_impact_bps": buy_impact_fraction * 10_000,
        "observed_real_quote_reserve_sol": exit_real_sol,
        "sellability_verified": False,
    }


def _gross_return(
    entry_sol: float, entry_tokens: float, exit_sol: float, exit_tokens: float
) -> float:
    entry_price = entry_sol / entry_tokens
    exit_price = exit_sol / exit_tokens
    return exit_price / entry_price - 1
