from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.bus import EventBus
from haise_hunter.config import Settings
from haise_hunter.engine import HunterEngine
from haise_hunter.models import Base, Position, Token, TokenObservation, TradeOrder


@pytest.mark.asyncio
async def test_position_monitor_skips_missing_and_stale_prices_then_persists_fresh_mark(
    tmp_path, monkeypatch
) -> None:
    database = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'monitor.db').as_posix()}")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr("haise_hunter.engine.SessionFactory", factory)
    monkeypatch.setattr("haise_hunter.trading.get_flag", _false_flag)
    monkeypatch.setattr("haise_hunter.engine.set_paused", _set_paused)
    settings = Settings(_env_file=None, paper_failure_rate=0, max_market_data_age_s=90)
    hunter = HunterEngine(settings, EventBus())
    now = datetime.now(UTC)
    async with factory() as session:
        token = Token(mint="monitor-mint", liquidity_sol=10)
        position = Position(
            mint=token.mint,
            mode="paper",
            state="open",
            entry_cost_sol=0.01,
            remaining_cost_basis_sol=0.01,
            token_amount=10,
            remaining_token_amount=10,
            entry_price_sol=0.001,
            entry_liquidity_sol=10,
            opened_at=now - timedelta(seconds=10),
        )
        session.add_all([token, position])
        await session.commit()

    async def unavailable(_mint: str):
        return None

    hunter.risk.dexscreener.token_market = unavailable
    result = await hunter.monitor_open_positions_once()
    assert result == {"checked": 1, "failures": 1, "actions": []}
    async with factory() as session:
        saved = await session.scalar(select(Position).where(Position.mint == "monitor-mint"))
        assert saved.mark_price_sol is None

    async def stale(_mint: str):
        return {
            "mint": "monitor-mint",
            "observed_at": (datetime.now(UTC) - timedelta(minutes=5)).isoformat(),
            "price_sol_estimate": 0.001,
            "liquidity_sol_estimate": 10,
        }

    hunter.risk.dexscreener.token_market = stale
    result = await hunter.monitor_open_positions_once()
    assert result["failures"] == 1
    async with factory() as session:
        assert await session.scalar(select(TokenObservation.id)) is None

    async def fresh(_mint: str):
        return {
            "mint": "monitor-mint",
            "observed_at": datetime.now(UTC).isoformat(),
            "price_sol_estimate": 0.00101,
            "liquidity_sol_estimate": 9.5,
            "price_usd": 0.1,
            "pair_address": "provider-pair",
        }

    hunter.risk.dexscreener.token_market = fresh
    result = await hunter.monitor_open_positions_once()
    assert result["failures"] == 0
    async with factory() as session:
        saved = await session.scalar(select(Position).where(Position.mint == "monitor-mint"))
        observation = await session.scalar(select(TokenObservation))
        assert saved.mark_price_sol == pytest.approx(0.00101)
        assert observation.event_type == "position_mark"
        assert observation.source_timestamp is None
        assert observation.observed_values["price_sol_estimate"] == pytest.approx(0.00101)
        assert await session.scalar(select(TradeOrder.id)) is None
    assert hunter.position_monitor_status["healthy"] is True
    await database.dispose()


@pytest.mark.asyncio
async def test_repeated_monitor_failures_pause_new_entries(tmp_path, monkeypatch) -> None:
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'monitor-circuit.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr("haise_hunter.engine.SessionFactory", factory)
    monkeypatch.setattr("haise_hunter.trading.get_flag", _false_flag)
    paused = []

    async def set_paused(value: bool, _reason: str) -> None:
        paused.append(("paused", value))

    monkeypatch.setattr("haise_hunter.engine.set_paused", set_paused)
    hunter = HunterEngine(Settings(_env_file=None), EventBus())
    async with factory() as session:
        token = Token(mint="monitor-outage-mint")
        session.add(token)
        session.add(
            Position(
                mint=token.mint,
                mode="paper",
                state="open",
                entry_cost_sol=0.01,
                remaining_cost_basis_sol=0.01,
                token_amount=1,
                remaining_token_amount=1,
                entry_price_sol=0.01,
            )
        )
        await session.commit()

    async def unavailable(_mint: str):
        raise TimeoutError

    hunter.risk.dexscreener.token_market = unavailable
    for _ in range(3):
        await hunter.monitor_open_positions_once()
    assert hunter.position_monitor_status["consecutive_failures"] == 3
    assert ("paused", True) in paused
    await database.dispose()


async def _false_flag(_name: str) -> bool:
    return False


async def _set_paused(_value: bool, _reason: str) -> None:
    return None


async def _set_paused(_value: bool, _reason: str) -> None:
    return None
