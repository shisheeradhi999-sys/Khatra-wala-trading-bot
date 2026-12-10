"""Audit all persisted relevant social events against committed local market evidence."""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
from bisect import bisect_left, bisect_right
from collections import Counter
from contextlib import closing
from datetime import timedelta
from pathlib import Path

from haise_hunter.narrative import NarrativeEvent, market_relevance_evidence, parse_timestamp
from haise_hunter.narrative_quote import launch_phrase_matches


def readonly(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def clock(value):
    return parse_timestamp(value)


def sql_clock(value):
    return value.replace(tzinfo=None).isoformat(sep=" ")


def public_post(row):
    source = row["source_uri"]
    status_id = row["external_id"].removeprefix("x:")
    if row["platform"] == "x" and status_id.isdecimal() and row["author_handle"]:
        return f"https://x.com/{row['author_handle']}/status/{status_id}"
    return source.split("?", 1)[0] if isinstance(source, str) else None


def after_entry_marks(db, mint, decision):
    start = decision + timedelta(seconds=30)
    end = decision + timedelta(minutes=15)
    marks = []
    for row in db.execute(
        "SELECT source, observed_at, observed_values FROM token_observations WHERE mint=? "
        "AND event_type='market_snapshot' AND observed_at BETWEEN ? AND ? ORDER BY observed_at LIMIT 5000",
        (mint, sql_clock(start), sql_clock(end)),
    ):
        values = json.loads(row["observed_values"] or "{}")
        price = values.get("price_sol_estimate")
        if (
            values.get("status") == "observed"
            and type(price) in (int, float)
            and math.isfinite(price)
            and price > 0
        ):
            marks.append((row["observed_at"], price, row["source"]))
    if not marks:
        return {"mark_count": 0, "execution": "no_historical_size_specific_quote"}
    anchor = marks[0]
    comparable = [mark for mark in marks[1:] if mark[2] == anchor[2]]
    gains = [row[1] / anchor[1] for row in comparable]
    return {
        "mark_count": len(marks),
        "comparable_later_mark_count": len(comparable),
        "first_sampled_mark": anchor,
        "delay_to_anchor_seconds": (clock(anchor[0]) - decision).total_seconds(),
        "last_comparable_mark": comparable[-1] if comparable else None,
        "highest_observed_multiple": max(gains, default=None),
        "lowest_observed_multiple": min(gains, default=None),
        "first_seen_at_or_above": {
            str(level): next(
                (
                    row[0]
                    for row, multiple in zip(comparable, gains, strict=True)
                    if multiple >= level
                ),
                None,
            )
            for level in (1.25, 1.5, 2, 5)
        }
        if comparable
        else None,
        "execution": "no_historical_size_specific_quote",
    }


def run(social, market):
    social_rows = social.execute(
        "SELECT * FROM narrative_events ORDER BY detected_at,event_id"
    ).fetchall()
    relevant = [
        row for row in social_rows if market_relevance_evidence(row["content"])["market_relevant"]
    ]
    if not relevant:
        return {"all_events": len(social_rows), "catalysts": []}
    first, last = clock(relevant[0]["detected_at"]), clock(relevant[-1]["detected_at"])
    launches = [
        dict(row)
        for row in market.execute(
            "SELECT mint,name,symbol,created_at,source_created_at FROM tokens WHERE created_at BETWEEN ? AND ? ORDER BY created_at LIMIT 250001",
            (sql_clock(first), sql_clock(last + timedelta(minutes=5))),
        )
    ]
    if len(launches) > 250000:
        raise SystemExit("Launch audit exceeded bounded capacity. Use a shorter fixed cohort.")
    timestamps = [clock(row["created_at"]) for row in launches]
    j7_count = sum(row["provider"] == "j7tracker" for row in social_rows)
    catalysts = []
    for row in relevant:
        detected = clock(row["detected_at"])
        best_available = {
            "event_id": row["event_id"],
            "provider": row["provider"],
            "author": row["author_handle"],
            "original_public_post": public_post(row),
            "published_at": row["published_at"],
            "received_at": row["detected_at"],
            "publication_to_receipt_signed_seconds": row["detection_latency_s"],
            "kind": row["event_kind"],
            "stale": bool(row["is_stale"]),
            "analysis_timestamp": None,
            "stored_associations": [],
            "subsequent_name_candidates": [],
        }
        matched = social.execute(
            "SELECT * FROM narrative_matches WHERE event_id=? ORDER BY match_id", (row["event_id"],)
        ).fetchall()
        mints = {match["mint"] for match in matched}
        for match in matched:
            outcomes = dict(
                social.execute(
                    "SELECT unavailable_reason,COUNT(*) FROM narrative_outcomes WHERE match_id=? GROUP BY 1",
                    (match["match_id"],),
                ).fetchall()
            )
            token = market.execute(
                "SELECT name,symbol FROM tokens WHERE mint=?", (match["mint"],)
            ).fetchone()
            decision = clock(match["match_detected_at"])
            first_launch = clock(match["token_discovered_at"])
            decision = max(detected, first_launch or detected, decision or detected)
            best_available["stored_associations"].append(
                {
                    "mint": match["mint"],
                    "token": dict(token) if token else None,
                    "association": match["association_status"],
                    "known_at": match["match_detected_at"],
                    "evidence": json.loads(match["match_evidence_json"]),
                    "outcome_reasons": outcomes,
                    "discovered_at": match["token_discovered_at"],
                    "marks": after_entry_marks(market, match["mint"], decision),
                }
            )
        if matched:
            best_available["analysis_timestamp"] = min(m["match_detected_at"] for m in matched)
        event = NarrativeEvent(
            row["platform"],
            row["provider"],
            row["external_id"],
            None,
            row["author_handle"],
            clock(row["published_at"]),
            detected,
            row["content"],
            row["event_kind"],
        )
        first_i, last_i = (
            bisect_left(timestamps, detected),
            bisect_right(timestamps, detected + timedelta(minutes=5)),
        )
        for token in launches[first_i:last_i]:
            if token["mint"] in mints or not launch_phrase_matches(event, token):
                continue
            best_available["subsequent_name_candidates"].append(
                {
                    **token,
                    "evidence": "unverified_name_or_symbol_after_receipt",
                    "marks": after_entry_marks(market, token["mint"], clock(token["created_at"])),
                }
            )
        best_available["disposition"] = (
            "stale_source_delivery"
            if row["is_stale"]
            else "unverified_identity_or_causal_link"
            if matched
            else "name_only_follow_up"
            if best_available["subsequent_name_candidates"]
            else "no_persisted_token_association"
        )
        catalysts.append(best_available)
    return {
        "all_events": len(social_rows),
        "j7_events": j7_count,
        "market_relevant": len(relevant),
        "fresh_relevant": sum(not row["is_stale"] for row in relevant),
        "stored_relevant": sum(
            json.loads(row["relevance_evidence_json"] or "{}").get("market_relevant") is True
            for row in social_rows
        ),
        "stored_fresh_relevant": sum(
            not row["is_stale"]
            and json.loads(row["relevance_evidence_json"] or "{}").get("market_relevant") is True
            for row in social_rows
        ),
        "launch_rows_reviewed": len(launches),
        "dispositions": dict(Counter(row["disposition"] for row in catalysts)),
        "method": "Read-only SQLite snapshots including committed WAL. Eligibility evidence at receipt only. Five-minute follow-up. 30-second latency before first sampled market mark. Same-source marks over 15 minutes. Missing prices and exits remain unknown.",
        "catalysts": catalysts,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--social", type=Path, default=Path("data/narrative_intelligence.sqlite3"))
    parser.add_argument("--market", type=Path, default=Path("haise.db"))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    with closing(readonly(args.social)) as social, closing(readonly(args.market)) as market:
        result = run(social, market)
    args.out.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print({key: value for key, value in result.items() if key != "catalysts"})


if __name__ == "__main__":
    main()
