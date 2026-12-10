from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import base58
import pytest

from haise_hunter.narrative import (
    NarrativeEngine,
    NarrativeEvent,
    NarrativeStore,
    classify_topics,
    exact_mint_mentions,
    market_relevance_evidence,
    match_token_mentions,
    parse_jetstream_message,
    parse_rss_feed,
    utc_now,
)


def _event(*, detected_at: datetime | None = None, text: str = "Solana update") -> NarrativeEvent:
    detected = detected_at or utc_now()
    return NarrativeEvent(
        platform="bluesky",
        provider="bluesky_jetstream",
        external_id="at://did:plc:test/app.bsky.feed.post/rkey1",
        author_did="did:plc:test",
        author_handle="source.example",
        published_at=detected,
        detected_at=detected,
        text=text,
        event_kind="post",
        source_uri="https://bsky.app/profile/source.example/post/rkey1",
    )


def _mint(byte: int = 1) -> str:
    return base58.b58encode(bytes([byte]) * 32).decode("ascii")


def test_jetstream_parser_preserves_source_and_detection_times_and_alt_text() -> None:
    detected = utc_now()
    published = detected - timedelta(seconds=2)
    message = {
        "kind": "commit",
        "did": "did:plc:publisher",
        "time_us": int(detected.timestamp() * 1_000_000),
        "commit": {
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": "abc123",
            "record": {
                "text": "New Solana launch",
                "createdAt": published.isoformat(),
                "langs": ["en"],
                "embed": {"images": [{"alt": "Purple frog meme"}]},
            },
        },
    }
    event = parse_jetstream_message(json.dumps(message), detected_at=detected)
    assert event is not None
    assert event.author_did == "did:plc:publisher"
    assert event.event_kind == "post"
    assert event.published_at == published
    assert "Purple frog meme" in event.text
    assert event.media_alt_text == ("Purple frog meme",)


def test_jetstream_parser_ignores_deletes_and_other_collections() -> None:
    for operation, collection in (
        ("delete", "app.bsky.feed.post"),
        ("create", "app.bsky.feed.like"),
    ):
        raw = {
            "kind": "commit",
            "did": "did:plc:publisher",
            "commit": {"operation": operation, "collection": collection, "rkey": "x", "record": {}},
        }
        assert parse_jetstream_message(json.dumps(raw)) is None


def test_jetstream_v2_parser_reads_payload_and_iso_event_time() -> None:
    detected = utc_now()
    published = detected - timedelta(milliseconds=250)
    message = {
        "$type": "message",
        "payload": {
            "$type": "network.bsky.jetstream.subscribeEvents#commit",
            "did": "did:plc:publisher",
            "seq": 24664288881,
            "time": detected.isoformat(),
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": "v2record1",
            "record": {
                "text": "Breaking Solana update",
                "createdAt": published.isoformat(),
                "langs": ["en"],
            },
        },
    }

    event = parse_jetstream_message(json.dumps(message), detected_at=detected)

    assert event is not None
    assert event.author_did == "did:plc:publisher"
    assert event.external_id.endswith("/v2record1")
    assert event.published_at == published
    assert event.provider_event_at == detected


def test_jetstream_v2_keeps_existing_timestamp_cursor_monotonic(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    with store._lock, store._connect() as db:
        db.execute(
            "INSERT INTO narrative_meta(key, value, updated_at) VALUES (?, ?, ?)",
            ("bluesky_jetstream_v1_cursor_us", "123456", utc_now().isoformat()),
        )

    store.save_bluesky_cursor(123450)
    assert store.get_meta("bluesky_jetstream_v1_cursor_us") == "123456"
    store.save_bluesky_cursor(123460)
    assert store.get_meta("bluesky_jetstream_v1_cursor_us") == "123460"


def test_rss_uses_real_publication_timestamp_and_rejects_unsafe_xml() -> None:
    xml = b"""<rss version='2.0'><channel><item><title>Solana listing</title>
      <description>Exchange announcement</description><link>https://example.com/1</link>
      <guid>item-1</guid><pubDate>Fri, 28 Nov 2026 00:00:00 +0000</pubDate></item></channel></rss>"""
    detected = datetime(2026, 11, 28, 0, 0, 5, tzinfo=UTC)
    items = parse_rss_feed(xml, detected_at=detected)
    assert len(items) == 1
    assert items[0].published_at == datetime(2026, 11, 28, 0, 0, tzinfo=UTC)
    assert items[0].detected_at == detected
    with pytest.raises(ValueError):
        parse_rss_feed(b"<!DOCTYPE rss [<!ENTITY e SYSTEM 'file:///secret'>]><rss/>")


def test_exact_mint_detection_requires_a_valid_32_byte_base58_address() -> None:
    mint = _mint()
    invalid = "A" * 33
    assert exact_mint_mentions(f"Address {mint} and fake {invalid}") == (mint,)


@pytest.mark.parametrize(
    "text",
    [
        "The latest AI laptop has a brighter OLED display.",
        "A consumer technology company launched a new smartphone and earbuds.",
        "Shop the latest robotics gadgets during this week's sale.",
    ],
)
def test_consumer_technology_without_crypto_anchor_is_not_market_relevant(text: str) -> None:
    evidence = market_relevance_evidence(text)
    assert evidence["market_relevant"] is False
    assert evidence["reason"] == "no_crypto_market_anchor"
    assert classify_topics(text) == ()


def test_crypto_context_keeps_ai_topic_and_valid_mint_is_an_anchor() -> None:
    mint = _mint(9)
    assert "ai_technology" in classify_topics(
        "Solana artificial intelligence token launches a new model."
    )
    evidence = market_relevance_evidence(f"Contract address: {mint}")
    assert evidence["market_relevant"] is True
    assert "valid_solana_mint_address" in evidence["matched_anchors"]


def test_symbol_collision_is_reported_ambiguous_not_assigned() -> None:
    catalog = [
        {"mint": _mint(1), "name": "Token One", "symbol": "ABC"},
        {"mint": _mint(2), "name": "Token Two", "symbol": "ABC"},
    ]
    result = match_token_mentions("Look at $ABC on Solana", catalog)
    assert result["matches"] == []
    assert set(result["ambiguous"]) == {_mint(1), _mint(2)}


def test_exact_mint_match_is_explicitly_unverified() -> None:
    mint = _mint()
    result = match_token_mentions(
        f"Contract: {mint}", [{"mint": mint, "name": "Unrelated", "symbol": "ZZZ"}]
    )
    assert result["matches"] == [
        {
            "mint": mint,
            "evidence": ["exact_mint_mention"],
            "association_status": "unverified_text_match",
        }
    ]


def test_event_deduplication_and_stale_classification(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    current = utc_now()
    event = _event(detected_at=current, text="Solana launch")
    event_id, inserted = store.record_event(event, source_configured=True)
    duplicate_id, duplicate_inserted = store.record_event(event, source_configured=True)
    assert inserted is True and duplicate_inserted is False
    assert event_id is not None and duplicate_id is None
    stale = NarrativeEvent(
        **(
            event.__dict__
            | {
                "external_id": "at://did:plc:test/app.bsky.feed.post/old",
                "published_at": current - timedelta(minutes=10),
            }
        )
    )
    stale_id, stale_inserted = store.record_event(stale, source_configured=True)
    assert stale_inserted is True and stale_id is not None
    assert store.recent_events(10, include_stale=False)[0]["external_id"] == event.external_id


def test_future_market_mark_cannot_be_used_as_the_social_entry_anchor(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    detected = utc_now()
    event_id, _ = store.record_event(_event(detected_at=detected), source_configured=True)
    assert event_id is not None
    token = {
        "mint": _mint(),
        "discovered_at": detected - timedelta(minutes=1),
        "source_created_at": None,
        "price_sol": 1.0,
        "price_observed_at": detected + timedelta(seconds=1),
        "price_source": "fixture",
    }
    match_id = store.record_match(event_id, token, ["exact_mint_mention"])
    assert match_id is not None
    row = store.matches_for_event(event_id)[0]
    assert row["entry_mark_price_sol"] is None
    assert row["entry_feasibility"] == "unavailable_or_not_time_aligned"


def test_time_aligned_mark_is_a_mark_and_never_verified_sellability(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    detected = utc_now() - timedelta(seconds=10)
    event_id, _ = store.record_event(_event(detected_at=detected), source_configured=True)
    assert event_id is not None
    mint = _mint()
    match_id = store.record_match(
        event_id,
        {
            "mint": mint,
            "discovered_at": detected - timedelta(minutes=1),
            "price_sol": 2.0,
            "price_observed_at": detected - timedelta(seconds=1),
            "price_source": "fixture",
        },
        ["exact_mint_mention"],
    )
    assert match_id is not None
    target = detected + timedelta(seconds=1)
    changed = store.record_market_mark(match_id, target, 2.2, 10.0, "fixture")
    assert changed >= 1
    with store._lock, store._connect() as db:
        row = db.execute(
            "SELECT status, gross_mark_return, executable_sellability_verified, exit_feasibility "
            "FROM narrative_outcomes WHERE match_id=? AND horizon_seconds=1",
            (match_id,),
        ).fetchone()
    assert row["status"] == "observed_mark"
    assert row["gross_mark_return"] == pytest.approx(0.1)
    assert row["executable_sellability_verified"] == 0
    assert row["exit_feasibility"] == "not_verified"
    match = store.matches_for_event(event_id)[0]
    assert len(match["hypothetical_outcomes"]) == 5
    assert match["timing_evidence"]["first_post_event_observed_mark_at"]
    assert match["timing_evidence"]["first_executable_entry_at"] is None
    assert match["evidence_availability"]["price_appreciation_before_detection"] == (
        "unavailable_from_single_entry_anchor"
    )


def test_registered_hypothesis_is_written_before_research_events(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    status = store.status()
    assert status["primary_hypothesis"]["registered_at"]
    assert len(status["primary_hypothesis"]["protocol_sha256"]) == 64
    hypotheses = store.hypotheses()
    assert len(hypotheses) == 6
    assert sum(item["classification"] == "primary_confirmatory" for item in hypotheses) == 1
    assert sum(item["classification"] == "exploratory" for item in hypotheses) == 5
    assert status["events_total"] == 0


def test_narrative_mark_extractor_rejects_raw_amount_ratio_and_curve_liquidity() -> None:
    from haise_hunter.api import _narrative_observation_values

    raw_trade = SimpleNamespace(
        observed_values={"solAmount": 1.2, "tokenAmount": 400_000},
        derived_metrics={},
        field_status={},
    )
    assert _narrative_observation_values(raw_trade) == (None, None)

    curve_only = SimpleNamespace(
        observed_values={
            "status": "observed",
            "liquidity_sol_estimate": 30.0,
            "liquidity_kind": "pump_curve_real_quote_reserve_not_dex_pool_liquidity",
        },
        derived_metrics={
            "pump_curve": {
                "status": "observed",
                "price_sol_estimate": 0.000002,
                "account_owner_verified": True,
                "mint_supply_crosscheck": "exact_match",
                "sellability_verified": False,
            }
        },
        field_status={"liquidity_sol_estimate": "available"},
    )
    assert _narrative_observation_values(curve_only) == (0.000002, None)

    market_snapshot = SimpleNamespace(
        observed_values={
            "status": "observed",
            "price_sol_estimate": 0.000003,
            "liquidity_sol_estimate": 18.5,
            "liquidity_kind": "indexed_dex_pool_liquidity",
        },
        derived_metrics={},
        field_status={
            "price_sol_estimate": "available",
            "liquidity_sol_estimate": "available",
        },
    )
    assert _narrative_observation_values(market_snapshot) == (0.000003, 18.5)


def test_bluesky_cursor_is_persisted_monotonically(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    store.save_bluesky_cursor(1_800_000_000_000_000)
    store.save_bluesky_cursor(1_799_999_000_000_000)
    assert store.get_meta("bluesky_jetstream_v1_cursor_us") == "1800000000000000"
    assert store.status()["bluesky_resume_cursor_at"] is not None


def test_edge_summary_reports_source_to_detection_latency_without_dropping_stale_items(
    tmp_path,
) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    detected = utc_now()
    for suffix, latency_s in (("short", 10), ("long", 40)):
        event = _event(detected_at=detected, text="Solana market update")
        event = NarrativeEvent(
            **(
                event.__dict__
                | {
                    "external_id": f"at://did:plc:test/app.bsky.feed.post/{suffix}",
                    "published_at": detected - timedelta(seconds=latency_s),
                }
            )
        )
        assert store.record_event(event, source_configured=True)[1]
    latency = store.edge_summary()["detection_latency_by_provider"][0]
    assert latency["event_count"] == 2
    assert latency["stale_event_count"] == 0
    assert latency["latency_sample_count"] == 2
    assert latency["min_seconds"] == pytest.approx(10)
    assert latency["median_seconds"] == pytest.approx(25)
    assert latency["max_seconds"] == pytest.approx(40)


def test_attention_dynamics_compares_bounded_utc_windows_and_labels_small_samples(
    tmp_path,
) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    now = utc_now()
    event_ids: list[int] = []
    for index in range(5):
        detected = now - timedelta(minutes=10 + index)
        event = _event(detected_at=detected, text="Solana market update")
        event = NarrativeEvent(
            **(
                event.__dict__
                | {
                    "external_id": f"at://did:plc:test/app.bsky.feed.post/current{index}",
                    "author_did": f"did:plc:source{index % 3}",
                }
            )
        )
        event_id, inserted = store.record_event(event, source_configured=True)
        assert inserted and event_id is not None
        event_ids.append(event_id)
    for index in range(3):
        detected = now - timedelta(minutes=70 + index)
        event = _event(detected_at=detected, text="Solana market update")
        event = NarrativeEvent(
            **(
                event.__dict__
                | {
                    "external_id": f"at://did:plc:test/app.bsky.feed.post/previous{index}",
                }
            )
        )
        assert store.record_event(event, source_configured=True)[1]

    with store._connect() as db:
        db.execute(
            "INSERT INTO narrative_matches "
            "(event_id,mint,match_evidence_json,association_status,match_detected_at,entry_feasibility) "
            "VALUES (?,?,?,'unverified_text_match',?,'unavailable_or_not_time_aligned')",
            (event_ids[0], _mint(), json.dumps(["exact_mint_mention"]), now.isoformat()),
        )

    dynamics = store.attention_dynamics(now)
    assert dynamics["state"] == "descriptive_only"
    assert dynamics["sampled_recent_events"] == 8
    theme = dynamics["themes"][0]
    assert theme["current_1h_mentions"] == 5
    assert theme["previous_1h_mentions"] == 3
    assert theme["attention_change_pct"] == pytest.approx(66.67)
    assert theme["sample_state"] == "sufficient_for_descriptive_comparison"
    assert theme["unique_configured_sources_1h"] == 3
    assert theme["repeated_content_share_1h"] is not None
    assert theme["unverified_mint_references_1h"] == 1
    assert "network-wide" in dynamics["scope"]


def test_attention_dynamics_does_not_invent_acceleration_without_baseline(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    now = utc_now()
    event = _event(detected_at=now - timedelta(minutes=2), text="Solana market update")
    assert store.record_event(event, source_configured=True)[1]
    theme = store.attention_dynamics(now)["themes"][0]
    assert theme["attention_change_pct"] is None
    assert theme["attention_change_state"] == "insufficient_sample"
    assert theme["repeated_content_share_1h"] is None


def test_consumer_technology_is_persisted_but_excluded_from_narrative_statistics(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    now = utc_now()
    relevant = _event(detected_at=now - timedelta(minutes=3), text="Solana DeFi liquidity update")
    irrelevant = NarrativeEvent(
        **(
            _event(
                detected_at=now - timedelta(minutes=2),
                text="A new consumer AI laptop and phone launch this week.",
            ).__dict__
            | {"external_id": "at://did:plc:test/app.bsky.feed.post/consumer"}
        )
    )
    assert store.record_event(relevant, source_configured=True)[1]
    irrelevant_id, inserted = store.record_event(irrelevant, source_configured=True)
    assert inserted is True and irrelevant_id is not None
    stored = store.recent_events(1)[0]
    assert stored["relevance_evidence"]["market_relevant"] is False
    assert stored["topics"] == []
    summary = store.edge_summary()
    assert summary["event_count"] == 2
    assert summary["market_relevant_events"] == 1
    assert summary["fresh_market_relevant_events"] == 1
    assert [item["topic"] for item in store.trending(now - timedelta(hours=1))] == ["solana"]
    dynamics = store.attention_dynamics(now)
    assert dynamics["sampled_recent_events"] == 1
    assert dynamics["non_market_events_excluded"] == 1


@pytest.mark.asyncio
async def test_stale_social_event_does_not_query_market_or_create_match(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    detected = utc_now()
    mint = _mint()
    event = _event(
        detected_at=detected,
        text=f"Solana launch {mint}",
    )
    event = NarrativeEvent(**(event.__dict__ | {"published_at": detected - timedelta(minutes=10)}))
    event_id, inserted = store.record_event(event, source_configured=True)
    assert inserted and event_id is not None
    market_requests: list[list[str]] = []

    async def catalog():
        return [{"mint": mint, "name": "Token", "symbol": "TOK", "discovered_at": detected}]

    async def market_provider(mints):
        market_requests.append(mints)
        return {}

    engine = NarrativeEngine(
        store, token_catalog_provider=catalog, token_market_provider=market_provider
    )
    engine.catalog = await catalog()
    await engine._match_event(event_id, event)
    assert market_requests == []
    assert store.matches_for_event(event_id) == []


@pytest.mark.asyncio
async def test_consumer_news_does_not_match_token_names_or_symbols(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    detected = utc_now() - timedelta(seconds=5)
    event = _event(detected_at=detected, text="New Apple phone features and camera review")
    event_id, inserted = store.record_event(event, source_configured=True)
    assert inserted and event_id is not None
    market_requests: list[list[str]] = []

    async def catalog():
        return [{"mint": _mint(3), "name": "Apple", "symbol": "APPLE", "discovered_at": detected}]

    async def market_provider(mints):
        market_requests.append(mints)
        return {}

    engine = NarrativeEngine(
        store, token_catalog_provider=catalog, token_market_provider=market_provider
    )
    engine.catalog = await catalog()
    await engine._match_event(event_id, event)
    assert market_requests == []
    assert store.matches_for_event(event_id) == []


@pytest.mark.asyncio
async def test_exact_match_fetches_market_evidence_on_demand(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    detected = utc_now() - timedelta(seconds=5)
    mint = _mint()
    event = _event(detected_at=detected, text=f"Contract {mint}")
    event_id, inserted = store.record_event(event, source_configured=True)
    assert inserted and event_id is not None
    market_requests: list[list[str]] = []

    async def catalog():
        return [
            {
                "mint": mint,
                "name": "Token",
                "symbol": "TOK",
                "discovered_at": detected - timedelta(minutes=1),
            }
        ]

    async def market_provider(mints):
        market_requests.append(mints)
        return {
            mint: {
                "price_sol": 0.00001,
                "liquidity_sol": 12.0,
                "observed_at": detected - timedelta(seconds=1),
                "source": "fixture-normalized-observation",
            }
        }

    engine = NarrativeEngine(
        store, token_catalog_provider=catalog, token_market_provider=market_provider
    )
    engine.catalog = await catalog()
    await engine._match_event(event_id, event)
    matches = store.matches_for_event(event_id)
    assert market_requests == [[mint]]
    assert matches[0]["entry_mark_price_sol"] == pytest.approx(0.00001)
    assert matches[0]["entry_liquidity_sol"] == pytest.approx(12.0)


@pytest.mark.asyncio
async def test_narrative_alert_is_emitted_once_for_a_duplicate_match(tmp_path) -> None:
    store = NarrativeStore(tmp_path / "narratives.sqlite3")
    store.initialize()
    detected = utc_now() - timedelta(seconds=5)
    mint = _mint()
    event = _event(detected_at=detected, text=f"New Solana token {mint}")
    event_id, inserted = store.record_event(event, source_configured=True)
    assert inserted and event_id is not None
    alerts: list[tuple[str, str]] = []

    async def catalog():
        return [
            {
                "mint": mint,
                "name": "Token",
                "symbol": "TOK",
                "discovered_at": detected - timedelta(minutes=1),
            }
        ]

    async def market_provider(_mints):
        return {}

    async def notify(message: str, key: str) -> bool:
        alerts.append((message, key))
        return True

    engine = NarrativeEngine(
        store,
        token_catalog_provider=catalog,
        token_market_provider=market_provider,
        notify=notify,
    )
    engine.catalog = await catalog()
    await engine._match_event(event_id, event)
    await engine._match_event(event_id, event)
    assert len(alerts) == 1
    assert alerts[0][1].startswith("research-watchlist:narrative:")
    assert "no order or portfolio position was created" in alerts[0][0]


def test_narrative_record_keeps_lexical_tags_and_uncalibrated_semantic_candidates(tmp_path):
    store = NarrativeStore(tmp_path / "semantic-research.sqlite3")
    store.initialize()
    event = _event(text="A public report describes a Solana meme coin security incident.")
    event_id, inserted = store.record_event(event, source_configured=True)
    row = store.recent_events(limit=1)[0]
    evidence = row["relevance_evidence"]
    assert inserted is True
    assert event_id == row["event_id"]
    assert set(row["topics"]) >= {"solana", "meme", "security"}
    assert evidence["semantic_scores_are_probabilities"] is False
    assert evidence["token_matches_are_not_identity_proof"] is True


def test_contextual_unique_ticker_is_only_an_unverified_candidate() -> None:
    mint = _mint(11)
    result = match_token_mentions(
        "A new BOOP token launched on Solana today.",
        [{"mint": mint, "symbol": "BOOP", "name": "Unknown Project"}],
    )
    assert result["matches"] == [
        {
            "mint": mint,
            "evidence": ["contextual_symbol_candidate_unverified"],
            "association_status": "unverified_text_match",
        }
    ]


def test_contextual_ticker_collision_is_reported_as_ambiguous() -> None:
    first, second = _mint(12), _mint(13)
    result = match_token_mentions(
        "The BOOP token launched on Solana.",
        [
            {"mint": first, "symbol": "BOOP", "name": "Project A"},
            {"mint": second, "symbol": "BOOP", "name": "Project B"},
        ],
    )
    assert result["matches"] == []
    assert result["ambiguous"] == sorted([first, second])
