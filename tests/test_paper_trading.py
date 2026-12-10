from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.config import Settings
from haise_hunter.models import Base, PortfolioLedger, Position, PositionFill, Token, TradeOrder
from haise_hunter.trading import PaperExecutionFailure, PaperExecutionModel, TradingEngine


@pytest.mark.asyncio
async def test_paper_open_and_close_apply_fees_and_adverse_slippage(monkeypatch, tmp_path) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'paper.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    from haise_hunter import control

    monkeypatch.setattr(control, "SessionFactory", factory)
    monkeypatch.setattr("haise_hunter.trading.get_flag", _false_flag)
    settings = Settings(
        _env_file=None,
        initial_portfolio_sol=1,
        max_position_sol=0.05,
        max_daily_loss_sol=0.2,
        paper_slippage_bps=200,
        paper_failure_rate=0,
        estimated_swap_fee_bps=100,
        estimated_network_fee_sol=0.00002,
        trade_priority_fee_sol=0.00001,
    )
    trader = TradingEngine(settings, PaperExecutionModel(0, random.Random(1)))
    async with factory() as session:
        token = Token(mint="paper-mint", last_trade_price_sol=0.001)
        session.add(token)
        await session.flush()
        position = await trader.open(session, token, 0.01)
        assert position.mode == "paper"
        assert position.entry_price_sol == pytest.approx(0.00102)
        assert position.entry_cost_sol == pytest.approx(0.01003)
        assert position.token_amount == pytest.approx(0.01 * 0.99 / 0.00102)

        actions = await trader.mark_and_manage(session, token, 0.0016)
        assert actions[0]["action"] == "partially_closed"
        assert actions[0]["reason"] == "partial_take_profit"
        assert position.state == "open" and position.partial_take_profit_done
        assert position.remaining_token_amount == pytest.approx(position.token_amount * 0.5)
        assert actions[0]["pnl_sol"] < position.token_amount * 0.5 * 0.0016
        order = await session.scalar(select(TradeOrder).where(TradeOrder.side == "sell"))
        assert order is not None and order.status == "paper_filled"
        assert order.amount == "50%"
        assert order.details["assumed_slippage_bps"] == 200
        assert order.details["estimated_swap_fee_bps"] == 100
        fill = await session.scalar(select(PositionFill).where(PositionFill.order_id == order.id))
        assert fill is not None
        assert fill.allocated_cost_basis_sol == pytest.approx(position.entry_cost_sol * 0.5)

        actions = await trader.mark_and_manage(session, token, 0.0026)
        assert actions[0]["action"] == "closed"
        assert actions[0]["reason"] == "take_profit"
        assert position.remaining_token_amount == pytest.approx(0)
        assert position.realized_pnl_sol == pytest.approx(
            sum(
                item.realized_pnl_sol
                for item in (await session.execute(select(PositionFill))).scalars()
            )
        )
    await engine.dispose()


@pytest.mark.asyncio
async def test_fresh_liquidity_drop_triggers_paper_exit_but_stale_data_does_not(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import control

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'liquidity-exit.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", factory)
    monkeypatch.setattr("haise_hunter.trading.get_flag", _false_flag)
    settings = Settings(_env_file=None, paper_failure_rate=0, max_market_data_age_s=90)
    trader = TradingEngine(settings, PaperExecutionModel(0, random.Random(9)))
    async with factory() as session:
        now = datetime.now(UTC)
        token = Token(
            mint="fresh-liquidity-drop",
            last_trade_price_sol=0.001,
            liquidity_sol=5,
            liquidity_observed_at=now,
        )
        session.add(token)
        await session.flush()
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
        session.add(position)
        await session.commit()
        actions = await trader.mark_and_manage(session, token, 0.001)
        assert actions[0]["reason"] == "liquidity_deterioration"
        assert position.state == "closed"
    await engine.dispose()

    stale_engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'stale-liquidity.db').as_posix()}"
    )
    async with stale_engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    stale_factory = async_sessionmaker(stale_engine, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", stale_factory)
    async with stale_factory() as session:
        now = datetime.now(UTC)
        token = Token(
            mint="stale-liquidity-drop",
            last_trade_price_sol=0.001,
            liquidity_sol=1,
            liquidity_observed_at=now - timedelta(minutes=5),
        )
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
        actions = await trader.mark_and_manage(session, token, 0.001)
        assert actions == []
        assert position.state == "open"
    await stale_engine.dispose()


@pytest.mark.asyncio
async def test_paper_failed_transaction_is_recorded_and_charged_network_fee(
    tmp_path, monkeypatch
) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'paper-failure.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    from haise_hunter import control

    monkeypatch.setattr(control, "SessionFactory", factory)
    settings = Settings(
        _env_file=None,
        paper_failure_rate=1,
        estimated_network_fee_sol=0.00002,
        trade_priority_fee_sol=0.00001,
    )
    trader = TradingEngine(settings, PaperExecutionModel(1, random.Random(1)))
    async with factory() as session:
        token = Token(mint="failed-paper-mint", last_trade_price_sol=0.001)
        session.add(token)
        await session.flush()
        with pytest.raises(PaperExecutionFailure):
            await trader.open(session, token, 0.01)
        positions = (await session.execute(select(Position))).scalars().all()
        order = await session.scalar(select(TradeOrder))
        ledger = await session.scalar(select(PortfolioLedger))
        assert positions == []
        assert order is not None and order.status == "paper_failed"
        assert order.details["simulated_failure"] is True
        assert ledger is not None and ledger.amount_sol == pytest.approx(-0.00003)
    await engine.dispose()


@pytest.mark.asyncio
async def test_consecutive_losses_shutdown_persists_until_manual_resume(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import control

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'loss-shutdown.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", factory)
    settings = Settings(
        _env_file=None,
        max_consecutive_losses=3,
        paper_failure_rate=0,
        max_daily_loss_sol=0.05,
        max_drawdown_fraction=0.5,
    )
    trader = TradingEngine(settings, PaperExecutionModel(0, random.Random(2)))
    async with factory() as session:
        token = Token(mint="loss-sequence-mint", last_trade_price_sol=0.001)
        session.add(token)
        await session.flush()
        for _ in range(3):
            await trader.open(session, token, 0.01)
            actions = await trader.mark_and_manage(session, token, 0.0007)
            assert actions[0]["action"] == "closed"
            assert actions[0]["pnl_sol"] < 0
        allowed, reason = await trader.can_open(session, 0.01)
        assert allowed is False
        assert "consecutive-loss shutdown" in reason
        assert await control.get_flag("consecutive_loss_shutdown") is True
        await control.set_flag("consecutive_loss_shutdown", False)
        await control.set_value("consecutive_loss_count", "0")
        allowed, reason = await trader.can_open(session, 0.01)
        assert allowed is True
    await engine.dispose()


@pytest.mark.asyncio
async def test_explicit_open_exposure_cap_is_enforced_after_network_fee_adjustment(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import control

    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'exposure-cap.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", factory)
    settings = Settings(
        _env_file=None,
        max_position_sol=0.05,
        max_open_positions=3,
        max_open_exposure_sol=0.10,
        estimated_network_fee_sol=0.00002,
        trade_priority_fee_sol=0.00005,
    )
    trader = TradingEngine(settings, PaperExecutionModel(0, random.Random(3)))
    async with factory() as session:
        session.add_all(
            [
                Position(mint="exposure-one", state="open", entry_cost_sol=0.05007),
                Position(mint="exposure-two", state="open", entry_cost_sol=0.05007),
            ]
        )
        await session.commit()
        allowed, reason = await trader.can_open(session, 0.001)
        assert allowed is False
        assert reason == "portfolio exposure limit reached"
    await engine.dispose()


@pytest.mark.asyncio
async def test_daily_loss_guard_includes_realized_losses_fees_and_open_loss(
    tmp_path, monkeypatch
) -> None:
    from datetime import UTC, datetime

    from haise_hunter import control

    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'daily-loss.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", factory)
    settings = Settings(
        _env_file=None,
        max_daily_loss_sol=0.05,
        max_drawdown_fraction=0.5,
        max_open_exposure_sol=0.10,
    )
    trader = TradingEngine(settings, PaperExecutionModel(0, random.Random(4)))
    async with factory() as session:
        now = datetime.now(UTC)
        session.add_all(
            [
                Position(
                    mint="closed-loss",
                    state="closed",
                    mode="paper",
                    entry_cost_sol=0.05,
                    realized_pnl_sol=-0.04,
                    closed_at=now,
                ),
                Position(
                    mint="open-loss",
                    state="open",
                    mode="paper",
                    entry_cost_sol=0.01,
                    unrealized_pnl_sol=-0.01,
                ),
                PortfolioLedger(
                    mode="paper",
                    event_type="failed_transaction_fee",
                    amount_sol=-0.005,
                    occurred_at=now,
                ),
            ]
        )
        await session.commit()
        allowed, reason = await trader.can_open(session, 0.01)
        assert allowed is False
        assert reason == "daily loss limit reached"
    await engine.dispose()


async def _false_flag(_key: str) -> bool:
    return False
