"""Conservative accounting for read-only Jupiter round-trip quote evidence."""

from __future__ import annotations

import math
from typing import Any


def assess_quote_round_trip(
    quote: dict[str, Any],
    *,
    estimated_network_fee_per_side_sol: float,
    priority_fee_per_side_sol: float = 0.0,
) -> dict[str, Any]:
    """Calculate a notional quote-based round-trip estimate without claiming a fill."""
    amount_sol = _positive(quote.get("notional_sol"))
    if amount_sol is None:
        return _unavailable("quote_notional_missing_or_invalid")
    buy = quote.get("buy") if isinstance(quote.get("buy"), dict) else {}
    sell = quote.get("sell") if isinstance(quote.get("sell"), dict) else {}
    if quote.get("sell_route_available") is not True:
        return _unavailable("two_sided_route_not_observed", amount_sol=amount_sol)
    try:
        input_lamports = int(str(buy.get("inAmount")))
        output_lamports = int(str(sell.get("outAmount")))
        bought_raw = int(str(buy.get("outAmount")))
        sell_input_raw = int(str(sell.get("inAmount")))
    except (TypeError, ValueError, OverflowError):
        return _unavailable("quote_amount_fields_invalid", amount_sol=amount_sol)
    expected_lamports = int(amount_sol * 1_000_000_000)
    if input_lamports != expected_lamports or bought_raw <= 0 or sell_input_raw != bought_raw:
        return _unavailable("quote_amounts_do_not_reconcile", amount_sol=amount_sol)
    network = _nonnegative(estimated_network_fee_per_side_sol)
    priority = _nonnegative(priority_fee_per_side_sol)
    if network is None or priority is None:
        return _unavailable("network_fee_assumption_missing_or_invalid", amount_sol=amount_sol)
    gross_quote_proceeds = output_lamports / 1_000_000_000
    quote_return = gross_quote_proceeds / amount_sol - 1.0
    network_and_priority = 2 * (network + priority)
    net_quote_proceeds = gross_quote_proceeds - network_and_priority
    return {
        "status": "quote_cost_estimate",
        "quote_observed_at": quote.get("quote_observed_at"),
        "mint": quote.get("mint"),
        "notional_sol": amount_sol,
        "buy_token_amount_raw": str(bought_raw),
        "sell_input_token_amount_raw": str(sell_input_raw),
        "gross_quote_proceeds_sol": gross_quote_proceeds,
        "gross_quote_return_fraction": quote_return,
        "network_and_priority_fee_assumption_sol": network_and_priority,
        "estimated_quote_net_proceeds_sol": net_quote_proceeds,
        "estimated_quote_net_return_fraction": net_quote_proceeds / amount_sol - 1.0,
        "platform_fees_handled_by_quote_output": True,
        "price_impact_handled_by_quote_output": True,
        "failed_transaction_costs_included": False,
        "liquidity_depth_verified": False,
        "sellability_verified": False,
        "position_opened": False,
        "interpretation": "Size-specific two-sided route quote plus explicit modeled network costs; not a transaction simulation, fill, or executable profit.",
    }


def _positive(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) and number > 0 else None
    except (TypeError, ValueError):
        return None


def _nonnegative(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) and number >= 0 else None
    except (TypeError, ValueError):
        return None


def _unavailable(reason: str, *, amount_sol: float | None = None) -> dict[str, Any]:
    return {
        "status": "unavailable",
        "reason": reason,
        "notional_sol": amount_sol,
        "sellability_verified": False,
        "position_opened": False,
        "interpretation": "No quote-based paper estimate was produced; missing information is not treated as a successful exit.",
    }
