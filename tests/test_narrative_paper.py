import asyncio
import json
import time
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from haise_hunter.config import Settings
from haise_hunter.narrative import NarrativeEvent
from haise_hunter.narrative_paper import (
    POLICIES,
    NarrativePaperLedger,
    NarrativePaperService,
    Route,
    format_narrative_paper_performance,
    quoted_route,
)
from haise_hunter.narrative_quote import NarrativeQuoteResearch, metadata_cites_post
from haise_hunter.telegram import TelegramControl

BONK = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"
SOL = "So11111111111111111111111111111111111111112"


def event(post_id="observed-post", text=None):
    now = datetime.now(UTC)
    return NarrativeEvent(
        "x",
        "j7tracker",
        post_id,
        None,
        "project_source",
        now,
        now,
        text or f"Solana project announces new trading pair for token {BONK}",
        "tweet",
    )


@pytest.mark.asyncio
async def test_verified_entry_and_matched_exit_policies_reconcile(tmp_path, monkeypatch):
    async def no_wait(_seconds):
        return None

    monkeypatch.setattr("haise_hunter.narrative_paper.asyncio.sleep", no_wait)
    ledger = NarrativePaperLedger(tmp_path / "sidecar.sqlite3", Settings(_env_file=None))
    ledger.initialize()
    sell_ratio = 1.0

    async def guards(mint, budget):
        assert mint == BONK and budget == ledger.budget
        return None

    async def buy(mint, amount):
        return Route(amount, 1000, 1000, time.time())

    async def sell(mint, amount):
        out = int(ledger.budget * sell_ratio * amount / 1000)
        return Route(amount, out, out, time.time())

    async def false(*_):
        return False

    flow = NarrativePaperService(ledger, guards, buy, sell, false, false, false)
    flow.running = True
    await flow.submit(1, event())
    key, accepted = flow.queue.get_nowait()
    await flow.evaluate(key, accepted)
    await flow.evaluate(key, accepted)
    opened = ledger.open_positions()
    assert len(opened) == len(POLICIES)
    assert all(row["remaining"] == 1000 for row in opened)
    assert all(row["entries"] == 1 for row in ledger.summary()["policies"])
    assert all(row["cash_sol"] == 0.95 for row in ledger.summary()["policies"])

    sell_ratio = 1.4
    await flow.mark_positions()
    open_after = {p["policy"]: p for p in ledger.open_positions()}
    assert "early_25pct" not in open_after
    assert open_after["partial_25pct"]["remaining"] == 500
    assert open_after["target_2x"]["remaining"] == 1000

    sell_ratio = 2.3
    await flow.mark_positions()
    sums = {p["policy"]: p for p in ledger.summary()["policies"]}
    assert sums["target_2x"]["closed"] == 1
    assert sums["target_2x"]["realized_sol"] > 0.05
    assert sums["early_25pct"]["realized_sol"] < sums["target_2x"]["realized_sol"]
    assert sums["partial_25pct"]["closed"] == 0
    sell_ratio = 0.1
    await flow.mark_positions()
    assert ledger.summary()["policies"][2]["closed"] == 1

    with ledger.db() as db:
        assert db.execute("SELECT COUNT(*) FROM fill WHERE kind='stop_loss'").fetchone()[0] >= 1
        assert db.execute("SELECT COUNT(*) FROM notice WHERE key LIKE 'exit:%'").fetchone()[0] >= 4


@pytest.mark.asyncio
async def test_rejected_and_missing_exit_route_never_book_cash(tmp_path):
    ledger = NarrativePaperLedger(tmp_path / "sidecar.sqlite3", Settings(_env_file=None))
    ledger.initialize()
    blocked, unavailable = True, False

    async def guard(*_):
        return "mandatory_sellability_unknown" if blocked else None

    async def buy(mint, amount):
        assert not blocked
        return Route(amount, 1000, 1000, time.time())

    async def sell(mint, amount):
        if unavailable:
            raise RuntimeError("provider unavailable")
        return Route(amount, ledger.budget, ledger.budget, time.time())

    async def false(*_):
        return False

    flow = NarrativePaperService(ledger, guard, buy, sell, false, false, false)
    await flow.evaluate(1, event())
    await flow.evaluate(2, event("repost"))
    assert ledger.open_positions() == []
    blocked = False
    await flow.evaluate(3, event("genuine-second-post", f"Solana token launch update for {BONK}"))
    unavailable = True
    await flow.mark_positions()
    assert all(
        r["locked"] == 1 and r["closed"] == 0 and r["cash_sol"] == 0.95
        for r in ledger.summary()["policies"]
    )


def test_quote_rejects_wrong_mint_size_or_excessive_impact():
    order = {
        "inputMint": SOL,
        "outputMint": BONK,
        "inAmount": "10000",
        "outAmount": "1000",
        "otherAmountThreshold": "1000",
        "slippageBps": 0,
        "priceImpactPct": "0.02",
        "routePlan": [{"swapInfo": {}}],
    }

    def route(payload):
        return quoted_route(
            payload,
            SOL,
            BONK,
            10000,
            slippage_bps=150,
            max_slippage_bps=500,
            observed_at=time.time(),
        )

    assert route(order).net_out == 985
    for fields in ({"outputMint": SOL}, {"inAmount": "10001"}, {"priceImpactPct": "0.9"}):
        with pytest.raises(ValueError, match="outside_execution_limits"):
            route({**order, **fields})


@pytest.mark.asyncio
async def test_book_drawdown_isolated_and_all_notice_types_reach_telegram(tmp_path, monkeypatch):
    ledger = NarrativePaperLedger(tmp_path / "notice-test.sqlite3", Settings(_env_file=None))
    ledger.initialize()
    with ledger.db(write=True) as db:
        db.execute("INSERT INTO capital_peak VALUES ('early_25pct',1500000000)")

    async def allow(*_):
        return None

    async def inactive(*_):
        return False

    async def buy(_mint, amount):
        return Route(amount, 1000, 1000, time.time())

    async def sell(_mint, amount):
        return Route(amount, ledger.budget, ledger.budget, time.time())

    async def config_get(_key, default):
        return default

    async def config_save(*_):
        return None

    sent_texts = []

    def telegram_server(request):
        payload = json.loads(request.content)
        assert request.url.path.endswith("/sendMessage") and payload["chat_id"] == "42"
        sent_texts.append(payload["text"])
        return httpx.Response(
            200, json={"ok": True, "result": {"message_id": 1, "chat": {"id": 42}}}
        )

    monkeypatch.setattr("haise_hunter.telegram.get_value", config_get)
    monkeypatch.setattr("haise_hunter.telegram.set_value", config_save)
    controller = TelegramControl(
        Settings(
            _env_file=None, telegram_bot_token="fixture-token", telegram_allowed_chat_ids="42"
        ),
        transport=httpx.MockTransport(telegram_server),
    )
    flow = NarrativePaperService(ledger, allow, buy, sell, controller.notify, inactive, inactive)
    await flow.evaluate(1, event())
    await flow.evaluate(2, event("unknown", "Solana launches a new trading product"))
    positions = {row["policy"]: row for row in ledger.open_positions()}
    assert set(positions) == set(POLICIES) - {"early_25pct"}
    position = positions["target_2x"]
    ledger.request_exit(position, "target_2x")
    quote = Route(1000, 110_000_000, 110_000_000, time.time())
    assert ledger.fill_exit(position, quote, "target_2x", quote.observed_at - 0.01)

    with ledger.db() as db:
        queued = db.execute("SELECT COUNT(*) FROM notice WHERE status='pending'").fetchone()[0]

    async def stop_after_delivery(_seconds):
        if len(sent_texts) >= queued:
            raise asyncio.CancelledError
        assert controller.last_notify_status == "delivered"

    monkeypatch.setattr("haise_hunter.narrative_paper.asyncio.sleep", stop_after_delivery)
    with pytest.raises(asyncio.CancelledError):
        await flow._outbox()
    assert ledger.summary()["notices"] == {"sent": queued}
    assert any("Narrative catalyst" in text for text in sent_texts)
    assert any("exact contract reference" in text for text in sent_texts)
    assert any("rejected unmatched catalyst" in text for text in sent_texts)
    assert any("Narrative entry" in text and "early_25pct" not in text for text in sent_texts)
    assert any("PAPER ONLY" in text and "Net modeled P/L" in text for text in sent_texts)
    report = format_narrative_paper_performance(ledger.summary())
    assert all(policy in report for policy in POLICIES)
    assert await controller.notify(report, "research-watchlist:test-performance")
    assert sent_texts[-1] == report


@pytest.mark.asyncio
async def test_linked_launch_quote_model_isolated_from_paused_strict_book(tmp_path, monkeypatch):
    async def no_wait(_):
        return None

    monkeypatch.setattr("haise_hunter.narrative_paper.asyncio.sleep", no_wait)
    cfg = Settings(_env_file=None)
    strict = NarrativePaperLedger(tmp_path / "strict.sqlite3", cfg)
    model = NarrativePaperLedger(tmp_path / "model.sqlite3", cfg, quote_only=True)
    strict.initialize()
    model.initialize()
    now = datetime.now(UTC)
    post = NarrativeEvent(
        "x",
        "j7tracker",
        "x:123456",
        None,
        "project_source",
        now - timedelta(seconds=6),
        now - timedelta(seconds=5),
        "Introducing Lunar Relay",
        "tweet",
    )
    launch = {
        "mint": BONK,
        "txType": "create",
        "name": "Lunar Relay",
        "symbol": "LUNAR",
        "_haise_received_at": now.isoformat(),
    }
    asset = {
        "id": BONK,
        "content": {"links": {"external_url": "https://x.com/other/status/123456"}},
    }

    async def get_asset(_):
        return asset

    async def no_guard(*_):
        return None

    async def inactive(*_):
        return False

    async def buy(_mint, amount):
        return Route(amount, 1000, 1000, time.time())

    missing = False

    async def sell(_mint, amount):
        if missing:
            raise RuntimeError("no quote")
        return Route(amount, model.budget, model.budget, time.time())

    flow = NarrativePaperService(model, no_guard, buy, sell, inactive, inactive, inactive)
    flow.running = True
    lane = NarrativeQuoteResearch(flow, get_asset)
    await lane.note_social(1, post)
    assert flow.queue.empty()
    lane.note_launch(launch)
    mint_data, matches = lane.launches.get_nowait()
    await lane.evaluate_launch(mint_data["mint"], matches)
    assert flow.queue.empty()
    assert lane.diagnostics()["missing_or_ambiguous_metadata_citation"] == 1

    asset["content"]["links"]["external_url"] = (
        "https://twitter.com/project_source/status/123456?s=20"
    )
    assert metadata_cites_post(post, asset)
    await lane.evaluate_launch(BONK, matches)
    key, received, association = flow.queue.get_nowait()
    assert not strict.claim(key, received, association)
    await flow.evaluate(key, received, association)
    summary = model.summary()
    assert summary["mode"] == "narrative_quote_only"
    assert (
        summary["latest"][0]["association_evidence"] == "creator_metadata_cites_exact_original_post"
    )
    assert len(model.open_positions()) == 4 and strict.open_positions() == []
    assert all(
        r["win_rate"] is None and r["net_expectancy_sol"] is None for r in summary["policies"]
    )
    missing = True
    await flow.mark_positions()
    assert all(r["locked"] == 1 and r["cash_sol"] == 0.95 for r in model.summary()["policies"])
