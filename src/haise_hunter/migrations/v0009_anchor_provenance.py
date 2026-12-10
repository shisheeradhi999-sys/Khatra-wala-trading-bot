"""Restore evidence-quality labels lost when anchor features were refreshed."""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy import Connection, select, update

from haise_hunter.models import ShadowResearchEpisode

revision = "0009_anchor_provenance"


def upgrade(connection: Connection) -> None:
    table = ShadowResearchEpisode.__table__
    for row in connection.execute(select(table)).mappings().all():
        if row["anchor_at"] is None:
            continue
        features = _as_dict(row["features"])
        anchor = _as_dict(features.get("anchor_observation"))
        if features.get("anchor_observation_quality"):
            continue
        evidence = _as_dict(anchor.get("evidence"))
        curve = _as_dict(evidence.get("pump_curve"))
        market = _as_dict(evidence.get("market_snapshot"))
        quality = _quality(curve, market, evidence)
        features["anchor_observation_quality"] = quality
        if anchor:
            anchor["quality"] = quality
            features["anchor_observation"] = anchor
        connection.execute(update(table).where(table.c.id == row["id"]).values(features=features))


def _quality(curve: dict[str, Any], market: dict[str, Any], evidence: dict[str, Any]) -> str:
    if (
        curve.get("status") == "observed"
        and curve.get("price_validation")
        == "reserve_ratio_matches_market_cap_and_documented_supply"
    ):
        return "provider_fields_cross_checked_not_chain_verified"
    if "consistent" in str(market.get("price_source_validation") or ""):
        return "dex_price_unit_consistency_checked_not_chain_verified"
    if evidence:
        return "source_observed_not_independently_verified"
    return "legacy_anchor_provenance_unavailable"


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
