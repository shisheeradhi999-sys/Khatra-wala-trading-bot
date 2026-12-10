"""Recalculate persisted shadow estimates with non-duplicated impact/slippage."""

from __future__ import annotations

import json
import math
from typing import Any

from sqlalchemy import Connection, select, update

from haise_hunter.models import ShadowResearchEpisode, ShadowResearchOutcome
from haise_hunter.shadow_costs import calculate_shadow_costs

revision = "0008_shadow_cost_v3"


def upgrade(connection: Connection) -> None:
    episodes = connection.execute(select(ShadowResearchEpisode.__table__)).mappings().all()
    by_id = {row["id"]: row for row in episodes}
    outcome_table = ShadowResearchOutcome.__table__
    for row in connection.execute(select(outcome_table)).mappings().all():
        if row["status"] != "observed":
            continue
        evidence = _as_dict(row["evidence"])
        if evidence.get("cost_model_version") == "shadow_cost_v3":
            continue
        episode = by_id.get(row["episode_id"])
        if episode is None:
            continue
        previous = {
            key: evidence.get(key)
            for key in (
                "cost_model_version",
                "estimated_net_return_fraction",
                "estimated_fees_sol",
                "estimated_slippage_sol",
                "estimated_price_impact_bps",
                "estimated_round_trip_impact_sol",
                "estimated_impact_assumption",
            )
        }
        previous.update(
            {
                "estimated_net_return_fraction": row["estimated_net_return_fraction"],
                "estimated_fees_sol": row["estimated_fees_sol"],
                "estimated_slippage_sol": row["estimated_slippage_sol"],
                "estimated_price_impact_bps": row["estimated_price_impact_bps"],
                "exit_feasibility": row["exit_feasibility"],
            }
        )
        evidence.setdefault("legacy_cost_model_v2", previous)
        assumptions = _as_dict(episode["execution_assumptions"])
        size = _positive(
            evidence.get("position_size_assumption_sol") or assumptions.get("position_size_sol")
        )
        anchor = _positive(episode["anchor_price_sol"])
        mark_price = _positive(row["price_sol"])
        fee_bps = _nonnegative(assumptions.get("swap_fee_bps_each_side"))
        slip_bps = _nonnegative(assumptions.get("configured_slippage_bps_each_side"))
        network_fee = _nonnegative(assumptions.get("network_fee_sol_each_side"))
        priority_fee = _nonnegative(assumptions.get("priority_fee_sol_each_side"))
        gross = mark_price / anchor - 1 if anchor and mark_price else row["gross_return_fraction"]
        inputs = (size, gross, fee_bps, slip_bps, network_fee, priority_fee)
        if all(value is not None for value in inputs):
            costs = calculate_shadow_costs(
                gross_return_fraction=gross,
                liquidity_sol=_nonnegative(row["liquidity_sol"]),
                position_size_sol=size,
                swap_fee_bps_each_side=fee_bps,
                slippage_bps_each_side=slip_bps,
                network_fee_sol_each_side=network_fee,
                priority_fee_sol_each_side=priority_fee,
            )
        else:
            costs = {"in_domain": False, "reason": "unknown_cost_model_inputs"}

        reason = costs.get("reason")
        if costs.get("in_domain"):
            feasibility = "liquidity_observed_sell_not_simulated"
            missing_reason = None
        elif reason == "unknown_missing_liquidity":
            feasibility = reason
            missing_reason = "Net estimate omitted: positive indexed liquidity is unavailable."
        elif reason == "unknown_cost_model_inputs":
            feasibility = reason
            missing_reason = "Net estimate omitted: legacy execution assumptions are incomplete."
        elif str(reason).startswith("impact_model_out_of_domain"):
            feasibility = reason
            missing_reason = (
                "Net estimate omitted: the assumed position exceeds the screening model's "
                "one-side pool-depth domain."
            )
        else:
            feasibility = "unknown_cost_model_inputs"
            missing_reason = "Net estimate omitted: cost assumptions could not be validated."

        evidence.update(
            {
                "cost_model_version": "shadow_cost_v3",
                "position_size_assumption_sol": size,
                "marked_value_assumption_sol": costs.get("gross_mark_value_sol"),
                "estimated_net_return_fraction": costs.get("estimated_net_return_fraction"),
                "estimated_fees_sol": costs.get("estimated_fees_sol"),
                "estimated_slippage_sol": costs.get("estimated_slippage_sol"),
                "estimated_price_impact_bps": costs.get("estimated_price_impact_bps"),
                "estimated_round_trip_impact_sol": costs.get("estimated_price_impact_sol"),
                "modeled_exit_proceeds_sol": costs.get("exit_proceeds_sol"),
                "side_depth_assumption_sol": costs.get("side_depth_sol"),
                "impact_model_in_domain": bool(costs.get("in_domain")),
                "estimated_impact_assumption": (
                    "Version 3 applies constant-product impact by reducing buy token value "
                    "and sell proceeds using half indexed aggregate liquidity as assumed side "
                    "depth; slippage reduces proceeds once, then fees are charged. No sell "
                    "simulation or executable quote was used."
                ),
            }
        )
        connection.execute(
            update(outcome_table)
            .where(outcome_table.c.id == row["id"])
            .values(
                gross_return_fraction=gross,
                estimated_net_return_fraction=costs.get("estimated_net_return_fraction"),
                estimated_fees_sol=costs.get("estimated_fees_sol"),
                estimated_slippage_sol=costs.get("estimated_slippage_sol"),
                estimated_price_impact_bps=costs.get("estimated_price_impact_bps"),
                exit_feasibility=feasibility,
                missing_reason=missing_reason,
                evidence=evidence,
            )
        )


def _as_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return {}
        return dict(parsed) if isinstance(parsed, dict) else {}
    return {}


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _positive(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number > 0 else None


def _nonnegative(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number >= 0 else None
