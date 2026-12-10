"""Correct legacy shadow cost estimates and time/provenance semantics."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Connection, select, update

from haise_hunter.models import ShadowResearchEpisode, ShadowResearchOutcome

revision = "0007_shadow_research_quality"


def upgrade(connection: Connection) -> None:
    """Repair legacy estimates without deleting their original values.

    The old impact formula capped each side at 99% and applied the same stake
    twice even when the assumed stake exceeded half the pool. Historical values
    are retained in JSON evidence before the domain-aware estimate is written.
    """
    episodes = connection.execute(select(ShadowResearchEpisode.__table__)).mappings().all()
    by_id = {row["id"]: row for row in episodes}
    episode_table = ShadowResearchEpisode.__table__
    outcome_table = ShadowResearchOutcome.__table__

    for row in episodes:
        if row["observation_mode"] != "forward_live":
            continue
        features = _as_dict(row["features"])
        old_discovered = row["discovered_at"]
        created_at = row["created_at"]
        if isinstance(old_discovered, datetime) and isinstance(created_at, datetime):
            old_utc = _utc(old_discovered)
            created_utc = _utc(created_at)
            if abs((old_utc - created_utc).total_seconds()) > 1:
                features.setdefault("legacy_discovered_at", _iso(old_utc))
            # created_at is the persisted time this research baseline entered
            # this app; it avoids conflating a provider's token creation time
            # with local discovery.
            connection.execute(
                update(episode_table)
                .where(episode_table.c.id == row["id"])
                .values(discovered_at=created_at)
            )
        if features.get("token_age_seconds") is not None:
            features.setdefault(
                "legacy_unverified_token_age_seconds", features["token_age_seconds"]
            )
            features["token_age_seconds"] = None
        if features.get("source_creation_age_seconds") is None:
            features["source_creation_age_seconds"] = None
        anchor_at = row["anchor_at"]
        signal_at = row["signal_at"]
        if isinstance(anchor_at, datetime):
            if "anchor_observation_quality" not in features:
                features["anchor_observation_quality"] = "legacy_anchor_provenance_unavailable"
            if not isinstance(features.get("anchor_observation"), dict):
                features["anchor_observation"] = {
                    "observed_at": _iso(_utc(anchor_at)),
                    "source": row["anchor_source"],
                    "price_sol": row["anchor_price_sol"],
                    "liquidity_sol": row["anchor_liquidity_sol"],
                    "evidence": {},
                    "quality": "raw_anchor_snapshot_not_persisted_by_legacy_version",
                }
            feature_at = _parse_time(features.get("feature_timestamp"))
            if (
                feature_at is None
                and isinstance(signal_at, datetime)
                and _utc(signal_at) <= _utc(anchor_at)
            ):
                features["feature_timestamp"] = _iso(_utc(signal_at))
                features["feature_timestamp_basis"] = (
                    "Legacy persisted signal_at; feature data was captured no later than the anchor."
                )
        connection.execute(
            update(episode_table).where(episode_table.c.id == row["id"]).values(features=features)
        )

    outcomes = connection.execute(select(outcome_table)).mappings().all()
    for row in outcomes:
        if row["status"] != "observed":
            continue
        episode = by_id.get(row["episode_id"])
        if episode is None:
            continue
        evidence = _as_dict(row["evidence"])
        if evidence.get("cost_model_version") == "shadow_cost_v2":
            continue
        if "legacy_cost_model" not in evidence:
            evidence["legacy_cost_model"] = {
                "estimated_net_return_fraction": row["estimated_net_return_fraction"],
                "estimated_fees_sol": row["estimated_fees_sol"],
                "estimated_slippage_sol": row["estimated_slippage_sol"],
                "estimated_price_impact_bps": row["estimated_price_impact_bps"],
                "exit_feasibility": row["exit_feasibility"],
            }
        assumptions = _as_dict(episode["execution_assumptions"])
        size = _positive(
            evidence.get("position_size_assumption_sol") or assumptions.get("position_size_sol")
        )
        anchor = _positive(episode["anchor_price_sol"])
        mark_price = _positive(row["price_sol"])
        liquidity = _nonnegative(row["liquidity_sol"])
        fee_bps = _nonnegative(assumptions.get("swap_fee_bps_each_side"))
        slippage_bps = _nonnegative(assumptions.get("configured_slippage_bps_each_side"))
        network_fee = _nonnegative(assumptions.get("network_fee_sol_each_side"))
        priority_fee = _nonnegative(assumptions.get("priority_fee_sol_each_side"))
        costs_known = all(
            x is not None
            for x in (size, anchor, mark_price, fee_bps, slippage_bps, network_fee, priority_fee)
        )
        gross = mark_price / anchor - 1 if anchor and mark_price else row["gross_return_fraction"]
        mark_value = size * (1 + gross) if size is not None and gross is not None else None
        swap_fees = (
            (size + mark_value) * fee_bps / 10_000
            if costs_known and mark_value is not None
            else None
        )
        network_fees = (
            2 * (network_fee + priority_fee)
            if costs_known and network_fee is not None and priority_fee is not None
            else None
        )
        slippage = (
            (size + mark_value) * slippage_bps / 10_000
            if costs_known and mark_value is not None
            else None
        )
        fees_total = (
            swap_fees + network_fees if swap_fees is not None and network_fees is not None else None
        )
        impact = None
        impact_bps = None
        net = None
        if (
            costs_known
            and liquidity is not None
            and liquidity > 0
            and size is not None
            and mark_value is not None
            and size <= liquidity / 2
            and mark_value <= liquidity / 2
        ):
            depth = liquidity / 2
            impact = size * size / (depth + size) + mark_value * mark_value / (depth + mark_value)
            notional = size + mark_value
            impact_bps = impact / notional * 10_000 if notional > 0 else None
            net = (mark_value - size - fees_total - slippage - impact) / size

        if not costs_known:
            feasibility = "unknown_cost_model_inputs"
            reason = "Net estimate omitted: legacy execution assumptions are incomplete."
        elif liquidity is None or liquidity <= 0:
            feasibility = "unknown_missing_liquidity"
            reason = "Net estimate omitted: legacy mark lacks positive indexed liquidity for the cost model."
        elif net is None:
            feasibility = "impact_model_out_of_domain_position_exceeds_one_side_depth"
            reason = "Net estimate omitted: assumed position or marked exit notional exceeds half of indexed total liquidity; legacy impact estimate was outside the model domain."
        else:
            feasibility = "liquidity_observed_sell_not_simulated"
            reason = None

        evidence.update(
            {
                "cost_model_version": "shadow_cost_v2",
                "position_size_assumption_sol": size,
                "marked_value_assumption_sol": mark_value,
                "round_trip_swap_fees_sol": swap_fees,
                "round_trip_network_and_priority_fees_sol": network_fees,
                "configured_round_trip_slippage_sol": slippage,
                "estimated_round_trip_impact_sol": impact,
                "estimated_impact_assumption": (
                    "Version 2 screening estimate uses separate buy notional and marked exit notional against half indexed total liquidity per side; no sell simulation or executable quote."
                ),
                "impact_model_in_domain": net is not None,
                "anchor_price_quality": _as_dict(
                    _as_dict(episode["features"]).get("anchor_observation")
                ).get("quality")
                or _as_dict(episode["features"]).get(
                    "anchor_observation_quality", "legacy_anchor_provenance_unavailable"
                ),
            }
        )
        connection.execute(
            update(outcome_table)
            .where(outcome_table.c.id == row["id"])
            .values(
                gross_return_fraction=gross,
                estimated_net_return_fraction=net,
                estimated_fees_sol=fees_total,
                estimated_slippage_sol=slippage,
                estimated_price_impact_bps=impact_bps,
                exit_feasibility=feasibility,
                missing_reason=reason,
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


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _iso(value: datetime) -> str:
    return _utc(value).isoformat().replace("+00:00", "Z")


def _parse_time(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _utc(value)
    if not isinstance(value, str):
        return None
    try:
        return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except ValueError:
        return None
