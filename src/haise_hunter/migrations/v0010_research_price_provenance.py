"""Persist anchor and mark price-quality labels for horizon outcomes."""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy import Connection, select, update

from haise_hunter.models import ShadowResearchEpisode, ShadowResearchOutcome

revision = "0010_research_price_provenance"


def upgrade(connection: Connection) -> None:
    episodes = connection.execute(select(ShadowResearchEpisode.__table__)).mappings().all()
    by_id = {row["id"]: row for row in episodes}
    table = ShadowResearchOutcome.__table__
    for row in connection.execute(select(table)).mappings().all():
        if row["status"] != "observed":
            continue
        evidence = _as_dict(row["evidence"])
        episode = by_id.get(row["episode_id"])
        if episode is None:
            continue
        features = _as_dict(episode["features"])
        if not evidence.get("anchor_price_quality"):
            evidence["anchor_price_quality"] = features.get(
                "anchor_observation_quality", "legacy_anchor_provenance_unavailable"
            )
        if not evidence.get("mark_price_quality"):
            source_quality = evidence.get("price_source_validation")
            evidence["mark_price_quality"] = (
                source_quality
                if isinstance(source_quality, str) and source_quality
                else "legacy_mark_price_provenance_unavailable"
            )
        connection.execute(update(table).where(table.c.id == row["id"]).values(evidence=evidence))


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
