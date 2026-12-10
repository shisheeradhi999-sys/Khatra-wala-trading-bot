from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.schema import CreateTable

from haise_hunter.bus import EventBus
from haise_hunter.config import Settings
from haise_hunter.engine import HunterEngine
from haise_hunter.models import Base, ChainEvent, KillEntity, Token, TokenObservation
from haise_hunter.risk import RiskEngine, _top_owner_fraction


def test_holder_attribution_aggregates_multiple_sampled_accounts_by_owner() -> None:
    rows = [{"address": "account-a", "amount": "30"}, {"address": "account-b", "amount": "20"}]
    parsed = {
        "value": [
            {"data": {"parsed": {"info": {"owner": "wallet-a"}}}},
            {"data": {"parsed": {"info": {"owner": "wallet-a"}}}},
        ]
    }
    assert _top_owner_fraction(rows, parsed, total_supply_raw=100) == 0.5


def test_holder_attribution_is_unknown_when_rpc_response_is_incomplete() -> None:
    assert (
        _top_owner_fraction([{"address": "account-a", "amount": "1"}], {"value": []}, 100) is None
    )


def test_schema_ddl_compiles_for_postgresql_dialect() -> None:
    statements = [
        str(CreateTable(table).compile(dialect=postgresql.dialect()))
        for table in Base.metadata.sorted_tables
    ]
    assert len(statements) == len(Base.metadata.tables)
    assert any("CREATE TABLE portfolio_ledger" in statement for statement in statements)


@pytest.mark.asyncio
async def test_sqlite_json_and_event_data_survive_engine_restart(tmp_path) -> None:
    database = tmp_path / "restart.db"
    url = f"sqlite+aiosqlite:///{database.as_posix()}"
    engine = create_async_engine(url)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        session.add(
            ChainEvent(fingerprint="event-1", event_type="create", payload={"nested": [1, 2]})
        )
        await session.commit()
    await engine.dispose()

    restarted = create_async_engine(url)
    factory = async_sessionmaker(restarted, expire_on_commit=False)
    async with factory() as session:
        event = await session.scalar(select(ChainEvent).where(ChainEvent.fingerprint == "event-1"))
        assert event is not None
        assert event.payload == {"nested": [1, 2]}
    await restarted.dispose()


@pytest.mark.asyncio
async def test_duplicate_signature_event_is_persisted_once(tmp_path, monkeypatch) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'dedupe.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr("haise_hunter.engine.SessionFactory", factory)
    hunter = HunterEngine(Settings(_env_file=None), EventBus())
    event = {"mint": "same-mint", "name": "Same", "symbol": "SAME", "signature": "same-signature"}
    await hunter.handle_event(event)
    await hunter.handle_event(event)
    async with factory() as session:
        from haise_hunter.api import token_observations

        event_count = await session.scalar(select(func.count()).select_from(ChainEvent))
        token_rows = (await session.execute(select(Token))).scalars().all()
        observation_rows = (await session.execute(select(TokenObservation))).scalars().all()
        assert event_count == 1
        assert len(token_rows) == 1
        assert token_rows[0].id
        assert len(observation_rows) == 1
        assert observation_rows[0].confidence is None
        assert observation_rows[0].verification == "source_observed"
        assert observation_rows[0].field_status["creation_time"]["status"] == "unavailable"
        api_rows = await token_observations("same-mint", 100, None, session)
        assert len(api_rows) == 1
        assert api_rows[0]["source"] == "PumpPortal WebSocket"
        assert api_rows[0]["confidence"] is None
    await engine.dispose()


@pytest.mark.asyncio
async def test_telegram_alert_failure_does_not_drop_persisted_event(tmp_path, monkeypatch) -> None:
    from haise_hunter import engine as engine_module

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'alert-failure.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(engine_module, "SessionFactory", factory)
    hunter = HunterEngine(Settings(_env_file=None, min_opportunity_score=0), EventBus())

    async def fail_notification(_message: str, dedupe_key: str) -> None:
        raise RuntimeError(f"transport failed: {dedupe_key}")

    hunter.notify = fail_notification
    await hunter.handle_event({"mint": "alert-failure-mint", "name": "Alert", "symbol": "ALT"})

    async with factory() as session:
        event = await session.scalar(
            select(ChainEvent).where(ChainEvent.mint == "alert-failure-mint")
        )
        assert event is not None
    await engine.dispose()


@pytest.mark.asyncio
async def test_recent_market_window_recovers_from_persisted_events(tmp_path, monkeypatch) -> None:
    from haise_hunter import engine as engine_module

    database = tmp_path / "market-recovery.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{database.as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(engine_module, "SessionFactory", factory)
    now = datetime.now(UTC)
    async with factory() as session:
        session.add_all(
            [
                ChainEvent(
                    fingerprint="recovery-buy",
                    mint="recovery-mint",
                    event_type="buy",
                    observed_at=now - timedelta(seconds=20),
                    payload={
                        "mint": "recovery-mint",
                        "txType": "buy",
                        "solAmount": 2,
                        "traderPublicKey": "buyer-a",
                    },
                ),
                ChainEvent(
                    fingerprint="recovery-sell",
                    mint="recovery-mint",
                    event_type="sell",
                    observed_at=now - timedelta(seconds=10),
                    payload={
                        "mint": "recovery-mint",
                        "txType": "sell",
                        "solAmount": 0.5,
                        "traderPublicKey": "seller-a",
                    },
                ),
            ]
        )
        await session.commit()

    hunter = HunterEngine(Settings(_env_file=None), EventBus())
    assert await hunter.restore_market_windows() == 2
    from haise_hunter.market import market_intelligence

    stats = market_intelligence.observe({"mint": "recovery-mint", "type": "heartbeat"})
    assert stats["window_buys"] == 1
    assert stats["window_sells"] == 1
    assert stats["window_volume_sol"] == 2.5
    await engine.dispose()


@pytest.mark.asyncio
async def test_kill_list_blocks_confirmed_evidence_but_not_pending_false_positive_or_expired(
    tmp_path,
) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'kill.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        token = Token(mint="confirmed-mint", creator="creator-1")
        session.add_all(
            [
                KillEntity(
                    entity_type="mint",
                    entity_value="confirmed-mint",
                    reason="Evidence-backed drain",
                    evidence=[{"signature": "sig1"}],
                    confidence=0.95,
                    source="chain review",
                    review_status="confirmed",
                ),
                KillEntity(
                    entity_type="wallet",
                    entity_value="creator-1",
                    reason="Shared early trades only",
                    evidence=[{"note": "co-activity"}],
                    confidence=0.2,
                    source="co-activity",
                    review_status="pending",
                ),
                KillEntity(
                    entity_type="wallet",
                    entity_value="false-positive-wallet",
                    reason="Reviewed as unrelated",
                    evidence=[{"note": "common funder only"}],
                    confidence=0.9,
                    source="manual review",
                    review_status="false_positive",
                ),
                KillEntity(
                    entity_type="wallet",
                    entity_value="overridden-wallet",
                    reason="Operator-approved override",
                    evidence=[{"note": "reviewed and cleared"}],
                    confidence=0.95,
                    source="manual review",
                    review_status="confirmed",
                    manual_override=True,
                    override_note="Evidence was disproven",
                ),
                KillEntity(
                    entity_type="mint",
                    entity_value="expired-mint",
                    reason="Old finding",
                    evidence=[{"signature": "old"}],
                    confidence=0.9,
                    source="review",
                    review_status="confirmed",
                    expires_at=datetime.now(UTC) - timedelta(days=1),
                ),
            ]
        )
        await session.flush()
        result = {"checks": {}, "blockers": [], "warnings": []}
        await RiskEngine(Settings(_env_file=None))._check_kill_list(session, token, result)
        assert any("Confirmed kill-list match: mint" == item for item in result["blockers"])
        assert len(result["checks"]["kill_list"]) == 1

        risk = RiskEngine(Settings(_env_file=None))
        for mint, creator in (
            ("clean-mint", "creator-1"),
            ("clean-mint-2", "false-positive-wallet"),
            ("clean-mint-3", "overridden-wallet"),
        ):
            cleared = {"checks": {}, "blockers": [], "warnings": []}
            await risk._check_kill_list(session, Token(mint=mint, creator=creator), cleared)
            assert cleared["blockers"] == []

        expired = Token(mint="expired-mint")
        expired_result = {"checks": {}, "blockers": [], "warnings": []}
        await RiskEngine(Settings(_env_file=None))._check_kill_list(
            session, expired, expired_result
        )
        assert expired_result["blockers"] == []
    await engine.dispose()


@pytest.mark.asyncio
async def test_restart_marks_paper_orders_failed_and_live_orders_ambiguous(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import control
    from haise_hunter.models import SystemState, TradeOrder

    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'recovery.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", factory)
    async with factory() as session:
        session.add_all(
            [
                TradeOrder(
                    mint="paper", side="buy", mode="paper", status="submitting", amount="0.01"
                ),
                TradeOrder(
                    mint="live", side="buy", mode="live", status="submitting", amount="0.01"
                ),
            ]
        )
        await session.commit()
    await control.initialize_controls()
    async with factory() as session:
        paper = await session.scalar(select(TradeOrder).where(TradeOrder.mint == "paper"))
        live = await session.scalar(select(TradeOrder).where(TradeOrder.mint == "live"))
        paused = await session.get(SystemState, "paused")
        killed = await session.get(SystemState, "killed")
        reconcile = await session.get(SystemState, "reconcile_required")
        assert paper is not None and paper.status == "failed"
        assert live is not None and live.status == "ambiguous"
        assert paused and paused.value == "true"
        assert killed and killed.value == "true"
        assert reconcile and reconcile.value == "true"
    await engine.dispose()
