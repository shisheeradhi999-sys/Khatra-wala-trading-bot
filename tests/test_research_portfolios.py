from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.config import Settings
from haise_hunter.models import (
    Base,
    Position,
    ResearchPortfolioAccount,
    ResearchPortfolioLedger,
    ResearchPortfolioPosition,
    ShadowResearchEpisode,
    SystemState,
    Token,
    TradeOrder,
)
from haise_hunter.research_portfolios import (
    apply_market_snapshot_to_research_portfolios,
    deliver_pending_portfolio_telegram_events,
    initialize_research_portfolios,
    portfolio_dashboard,
    record_strategy_signal_entry,
    record_strict_paper_entry,
)


def settings(**kwargs) -> Settings:
    return Settings(_env_file=None, live_trading_enabled=False, **kwargs)


async def isolated_db(tmp_path):
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'research-books.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


@pytest.mark.asyncio
async def test_research_portfolio_initialization_is_paper_only_and_idempotent(tmp_path):
    engine, factory = await isolated_db(tmp_path)
    async with factory() as session:
        first = await initialize_research_portfolios(session, settings())
        await session.commit()
        second = await initialize_research_portfolios(session, settings())
        await session.commit()
        dashboard = await portfolio_dashboard(session)
        assert first["created"] == 4
        assert second["created"] == 0
        assert first["portfolio_ids"] == ["A", "B", "C", "D"]
        assert dashboard["paper_only"] is True
        assert dashboard["live_trading_enabled"] is False
        assert [row["starting_balance_sol"] for row in dashboard["portfolios"]] == [
            0.3,
            0.6,
            1.0,
            1.0,
        ]
        experimental = dashboard["portfolios"][-1]
        assert experimental["portfolio_role"] == "independent_updated_strategy_cohort"
        assert experimental["cohort_active"] is True
        assert experimental["limits"]["max_position_sol"] == pytest.approx(0.025)
        assert experimental["limits"]["max_open_exposure_sol"] == pytest.approx(0.05)
        assert await session.scalar(select(func.count()).select_from(ResearchPortfolioLedger)) == 4
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
    await engine.dispose()


@pytest.mark.asyncio
async def test_research_book_requires_matching_strict_signal_and_fresh_market_data(tmp_path):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    async with factory() as session:
        await initialize_research_portfolios(session, settings())
        token = Token(
            mint="11111111111111111111111111111121",
            last_trade_price_sol=0.001,
            liquidity_sol=20.0,
            liquidity_observed_at=now,
        )
        position = Position(
            id="source-position",
            mint=token.mint,
            strategy_id="volume_acceleration",
            mode="paper",
            state="open",
            entry_cost_sol=0.05,
            opened_at=now,
        )
        session.add_all([token, position])
        await session.flush()
        blocked = await record_strict_paper_entry(session, position, token, settings())
        assert blocked["status"] == "blocked"
        assert blocked["reason"] == "no matching strict-eligible strategy evidence"
        assert (
            await session.scalar(select(func.count()).select_from(ResearchPortfolioPosition)) == 0
        )
        assert (await session.get(ResearchPortfolioAccount, "C")).available_balance_sol == 1.0
    await engine.dispose()


@pytest.mark.asyncio
async def test_strategy_signal_opens_independent_hypothetical_books_and_manages_exits(tmp_path):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    config = settings(partial_take_profit_fraction=0.10, take_profit_fraction=0.50)
    async with factory() as session:
        await initialize_research_portfolios(session, config)
        episode = ShadowResearchEpisode(
            id="d4d5ceae-993f-4f5b-b7d3-c4bf6fd7d7a1",
            fingerprint="independent-signal-episode",
            mint="11111111111111111111111111111129",
            strategy_id="momentum_heuristic",
            episode_kind="strategy_signal",
            observation_mode="forward_live",
            discovered_at=now,
            signal_at=now,
            anchor_at=now,
            anchor_price_sol=0.001,
            anchor_liquidity_sol=20.0,
            strategy_signal=True,
            strict_entry_eligible=False,
            strict_blockers=["risk evidence unavailable"],
            features={"strategy_evaluation": {"evaluation_status": "evaluable"}},
        )
        session.add(episode)
        await session.flush()
        opened = await record_strategy_signal_entry(session, episode, config)
        await session.commit()

        assert opened["status"] == "opened"
        assert set(opened["opened"]) == {"D"}
        positions = list((await session.execute(select(ResearchPortfolioPosition))).scalars())
        assert len(positions) == 1
        assert positions[0].portfolio_id == "D"
        assert all(
            row.evidence["entry_origin"] == "independent_strategy_signal_hypothesis"
            and row.evidence["strict_entry_eligible"] is False
            and row.evidence["sellability_verified"] is False
            for row in positions
        )
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
        assert await session.scalar(select(func.count()).select_from(ResearchPortfolioLedger)) == 6

        duplicate = await record_strategy_signal_entry(session, episode, config)
        assert duplicate["opened"] == []

        first_exit = await apply_market_snapshot_to_research_portfolios(
            session,
            {
                "status": "observed",
                "source": "controlled test market fixture",
                "mint": episode.mint,
                "observed_at": (now + timedelta(seconds=1)).isoformat(),
                "price_sol_estimate": 0.0012,
                "liquidity_sol_estimate": 20.0,
            },
            config,
        )
        await session.commit()
        assert first_exit["checked"] == 1
        assert all(row.partial_exit_done and row.state == "open" for row in positions)

        final_exit = await apply_market_snapshot_to_research_portfolios(
            session,
            {
                "status": "observed",
                "source": "controlled test market fixture",
                "mint": episode.mint,
                "observed_at": (now + timedelta(seconds=2)).isoformat(),
                "price_sol_estimate": 0.0017,
                "liquidity_sol_estimate": 20.0,
            },
            config,
        )
        await session.commit()
        assert final_exit["closed"] == 1
        assert all(row.state == "closed" for row in positions)
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        dashboard = await portfolio_dashboard(session)
        assert {
            row["portfolio_id"]: row["closed_positions"] for row in dashboard["portfolios"]
        } == {
            "A": 0,
            "B": 0,
            "C": 0,
            "D": 1,
        }
        assert (
            dashboard["portfolios"][-1]["strategy_performance"]["momentum_heuristic"][
                "closed_positions"
            ]
            == 1
        )
    await engine.dispose()


@pytest.mark.asyncio
async def test_fresh_experimental_cohort_is_independent_of_legacy_drawdown_and_strict_pause(
    tmp_path,
):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    config = settings()
    async with factory() as session:
        await initialize_research_portfolios(session, config)
        legacy = {
            portfolio_id: await session.get(ResearchPortfolioAccount, portfolio_id)
            for portfolio_id in ("A", "B", "C")
        }
        legacy_balances = {key: row.available_balance_sol for key, row in legacy.items()}
        legacy["A"].max_drawdown_sol = 0.03
        legacy["B"].consecutive_losses = 4
        legacy["C"].max_drawdown_sol = 0.12
        session.add(SystemState(key="paused", value="true"))
        episode = ShadowResearchEpisode(
            id="e5f54d07-01e2-43a4-80cc-5c69286c42f4",
            fingerprint="fresh-d-cohort-signal",
            mint="11111111111111111111111111111131",
            strategy_id="migration_momentum",
            episode_kind="strategy_signal",
            observation_mode="forward_live",
            discovered_at=now,
            signal_at=now,
            anchor_at=now,
            anchor_price_sol=0.001,
            anchor_liquidity_sol=20.0,
            strategy_signal=True,
            strict_entry_eligible=False,
            strict_blockers=["mandatory strict evidence unavailable"],
        )
        session.add(episode)
        await session.flush()

        entry = await record_strategy_signal_entry(session, episode, config)
        await session.commit()
        cohort = await session.get(ResearchPortfolioAccount, "D")
        assert entry["status"] == "opened"
        assert entry["opened"] == ["D"]
        assert cohort is not None
        assert cohort.starting_balance_sol == 1.0
        assert cohort.available_balance_sol < cohort.starting_balance_sol
        assert cohort.reserved_balance_sol == pytest.approx(0.025)
        assert cohort.limits["max_open_exposure_sol"] == pytest.approx(0.05)
        assert cohort.limits["max_daily_loss_sol"] == pytest.approx(0.05)
        for key in ("A", "B", "C"):
            legacy_after = await session.get(ResearchPortfolioAccount, key)
            assert legacy_after.available_balance_sol == pytest.approx(legacy_balances[key])
        position = await session.scalar(
            select(ResearchPortfolioPosition).where(ResearchPortfolioPosition.portfolio_id == "D")
        )
        assert position is not None
        assert position.evidence["strict_entry_eligible"] is False
        assert position.evidence["sellability_verified"] is False
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
    await engine.dispose()


@pytest.mark.asyncio
async def test_confirmed_strict_fill_mirrors_idempotently_and_marks_partial_then_full_exit(
    tmp_path,
):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    config = settings(partial_take_profit_fraction=0.10, take_profit_fraction=0.50)
    mint = "11111111111111111111111111111122"
    async with factory() as session:
        await initialize_research_portfolios(session, config)
        token = Token(
            mint=mint,
            last_trade_price_sol=0.001,
            liquidity_sol=20.0,
            liquidity_observed_at=now,
        )
        position = Position(
            id="confirmed-paper-position",
            mint=mint,
            strategy_id="volume_acceleration",
            mode="paper",
            state="open",
            entry_cost_sol=0.05,
            opened_at=now,
        )
        episode = ShadowResearchEpisode(
            fingerprint="strict-signal-for-research-books",
            mint=mint,
            strategy_id="volume_acceleration",
            episode_kind="strategy_signal",
            observation_mode="forward_live",
            discovered_at=now,
            signal_at=now,
            anchor_at=now,
            anchor_price_sol=0.001,
            strategy_signal=True,
            strict_entry_eligible=True,
        )
        session.add_all([token, position, episode])
        await session.flush()
        first = await record_strict_paper_entry(session, position, token, config)
        await session.flush()
        second = await record_strict_paper_entry(session, position, token, config)
        await session.commit()
        assert first["status"] == "opened"
        assert set(first["opened"]) == {"A", "B", "C"}
        assert second["opened"] == []
        assert (
            await session.scalar(select(func.count()).select_from(ResearchPortfolioPosition)) == 3
        )
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
        accounts = {
            row.portfolio_id: row
            for row in (await session.execute(select(ResearchPortfolioAccount))).scalars()
        }
        assert accounts["A"].reserved_balance_sol == pytest.approx(0.015)
        assert accounts["B"].reserved_balance_sol == pytest.approx(0.03)
        assert accounts["C"].reserved_balance_sol == pytest.approx(0.05)
        assert all(row.available_balance_sol >= 0 for row in accounts.values())

        position_rows = list((await session.execute(select(ResearchPortfolioPosition))).scalars())
        partial_snapshot = {
            "status": "observed",
            "source": "test fixture",
            "mint": mint,
            "observed_at": (now + timedelta(seconds=1)).isoformat(),
            "price_sol_estimate": 0.0012,
            "liquidity_sol_estimate": 20.0,
        }
        result = await apply_market_snapshot_to_research_portfolios(
            session, partial_snapshot, config
        )
        await session.commit()
        assert result["checked"] == 3
        assert all(row.partial_exit_done for row in position_rows)
        assert all(row.state == "open" for row in position_rows)

        full_snapshot = partial_snapshot | {
            "observed_at": (now + timedelta(seconds=2)).isoformat(),
            "price_sol_estimate": 0.0017,
        }
        result = await apply_market_snapshot_to_research_portfolios(session, full_snapshot, config)
        await session.commit()
        assert result["closed"] == 3
        assert all(row.state == "closed" for row in position_rows)
        assert all(row.realized_pnl_sol > 0 for row in position_rows)
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
        costs = await session.scalar(
            select(func.count())
            .select_from(ResearchPortfolioLedger)
            .where(ResearchPortfolioLedger.event_type == "paper_exit_costs")
        )
        assert costs == 6  # one modeled partial exit plus one final exit per research book
        books = await portfolio_dashboard(session)
        assert all(book["open_positions"] == 0 for book in books["portfolios"])
    await engine.dispose()


@pytest.mark.asyncio
async def test_unavailable_exit_liquidity_never_assumes_sellability(tmp_path):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    config = settings(partial_take_profit_fraction=0.10, take_profit_fraction=0.50)
    mint = "11111111111111111111111111111123"
    async with factory() as session:
        await initialize_research_portfolios(session, config)
        token = Token(
            mint=mint, last_trade_price_sol=0.001, liquidity_sol=20.0, liquidity_observed_at=now
        )
        position = Position(
            id="paper-without-exit-liquidity",
            mint=mint,
            strategy_id="volume_acceleration",
            mode="paper",
            state="open",
            entry_cost_sol=0.05,
            opened_at=now,
        )
        session.add_all(
            [
                token,
                position,
                ShadowResearchEpisode(
                    fingerprint="strict-signal-without-exit-liquidity",
                    mint=mint,
                    strategy_id="volume_acceleration",
                    episode_kind="strategy_signal",
                    observation_mode="forward_live",
                    discovered_at=now,
                    signal_at=now,
                    anchor_at=now,
                    anchor_price_sol=0.001,
                    strategy_signal=True,
                    strict_entry_eligible=True,
                ),
            ]
        )
        await session.flush()
        opened = await record_strict_paper_entry(session, position, token, config)
        assert opened["status"] == "opened"
        result = await apply_market_snapshot_to_research_portfolios(
            session,
            {
                "status": "observed",
                "source": "provider snapshot with no liquidity field",
                "mint": mint,
                "observed_at": (now + timedelta(seconds=1)).isoformat(),
                "price_sol_estimate": 0.0012,
                "liquidity_sol_estimate": None,
            },
            config,
        )
        await session.commit()
        rows = list((await session.execute(select(ResearchPortfolioPosition))).scalars())
        assert result["closed"] == 0
        assert all(row.state == "open" for row in rows)
        assert all(row.mark_liquidation_value_sol is None for row in rows)
        assert all(row.evidence["last_mark_sellability_verified"] is False for row in rows)
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
    await engine.dispose()


async def seed_experimental_position(session, now, config, mint="11111111111111111111111111111127"):
    await initialize_research_portfolios(session, config)
    episode = ShadowResearchEpisode(
        id="5d5c43df-00a0-4c00-9fb3-b5d4bc7e73fb",
        fingerprint=f"position-signal-{mint}",
        mint=mint,
        strategy_id="momentum_heuristic",
        episode_kind="strategy_signal",
        observation_mode="forward_live",
        discovered_at=now,
        signal_at=now,
        anchor_at=now,
        anchor_source="controlled test fixture",
        anchor_price_sol=0.001,
        anchor_liquidity_sol=20.0,
        strategy_signal=True,
        strict_entry_eligible=False,
        strict_blockers=["controlled fixture is shadow-only"],
    )
    session.add(episode)
    await session.flush()
    opened = await record_strategy_signal_entry(session, episode, config)
    assert opened["status"] == "opened"
    return episode


@pytest.mark.asyncio
async def test_shadow_stop_loss_reconciles_books_and_delivers_entry_exit_outbox(tmp_path):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    config = settings(
        stop_loss_fraction=0.20, partial_take_profit_fraction=1.0, take_profit_fraction=2.0
    )
    sent: list[tuple[str, str]] = []

    async def notify(message: str, dedupe_key: str) -> bool:
        sent.append((message, dedupe_key))
        return True

    async with factory() as session:
        episode = await seed_experimental_position(session, now, config)
        await session.commit()

    async def deliver():
        return await deliver_pending_portfolio_telegram_events(factory, notify)

    entry_result = await deliver()
    assert entry_result == {"attempted": 1, "delivered": 1}
    assert all("PAPER ONLY" in message and "SHADOW ENTRY" in message for message, _ in sent)
    assert await deliver() == {"attempted": 0, "delivered": 0}

    async with factory() as session:
        result = await apply_market_snapshot_to_research_portfolios(
            session,
            {
                "status": "observed",
                "source": "controlled test fixture",
                "mint": episode.mint,
                "observed_at": (now + timedelta(seconds=1)).isoformat(),
                "price_sol_estimate": 0.0007,
                "liquidity_sol_estimate": 20.0,
            },
            config,
        )
        await session.commit()
        positions = list((await session.execute(select(ResearchPortfolioPosition))).scalars())
        assert result["closed"] == 1
        assert all(row.state == "closed" and row.exit_reason == "stop_loss" for row in positions)
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
        accounts = list((await session.execute(select(ResearchPortfolioAccount))).scalars())
        for account in accounts:
            assert account.available_balance_sol == pytest.approx(
                account.starting_balance_sol + account.realized_pnl_sol
            )

    exit_result = await deliver()
    assert exit_result == {"attempted": 1, "delivered": 1}
    exit_messages = [message for message, _ in sent if "SHADOW EXIT" in message]
    assert len(exit_messages) == 1
    assert all(
        "stop_loss" in message and "simulated realized P/L" in message for message in exit_messages
    )

    async with factory() as session:
        rows = list((await session.execute(select(ResearchPortfolioLedger))).scalars())
        exit_rows = [row for row in rows if row.event_type == "simulated_realized_pnl"]
        assert len(exit_rows) == 1
        assert all(row.details["telegram_notification_state"] == "sent" for row in exit_rows)
        proceeds = next(row for row in rows if row.event_type == "paper_exit_proceeds")
        proceeds.details = {
            **proceeds.details,
            "position_id": exit_rows[0].details["position_id"],
            "observed_at": exit_rows[0].details["observed_at"],
            "telegram_notification_type": "experimental_exit",
            "telegram_notification_state": "pending",
        }
        await session.commit()
        dashboard = await portfolio_dashboard(
            session, max_market_data_age_s=90, now=now + timedelta(seconds=2)
        )
        assert all(book["open_positions"] == 0 for book in dashboard["portfolios"])
        assert all(
            book["equity_sol"] == pytest.approx(book["available_balance_sol"])
            for book in dashboard["portfolios"]
        )
    # Retire a legacy duplicate marker after its realized-P/L notice was confirmed.
    assert await deliver() == {"attempted": 0, "delivered": 0}
    async with factory() as session:
        proceeds = await session.scalar(
            select(ResearchPortfolioLedger).where(
                ResearchPortfolioLedger.event_type == "paper_exit_proceeds"
            )
        )
        assert (
            proceeds.details["telegram_notification_state"] == "superseded_by_realized_pnl_notice"
        )
    await engine.dispose()


@pytest.mark.asyncio
async def test_stale_mark_is_not_current_equity_and_stale_snapshot_cannot_exit(tmp_path):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    config = settings(
        stop_loss_fraction=0.20, partial_take_profit_fraction=1.0, take_profit_fraction=2.0
    )
    async with factory() as session:
        episode = await seed_experimental_position(session, now, config)
        await session.flush()
        positions = list((await session.execute(select(ResearchPortfolioPosition))).scalars())
        for row in positions:
            row.evidence = {
                **row.evidence,
                "last_market_observed_at": (now - timedelta(seconds=120)).isoformat(),
            }
        await session.commit()

        stale = await apply_market_snapshot_to_research_portfolios(
            session,
            {
                "status": "observed",
                "source": "delayed provider fixture",
                "mint": episode.mint,
                "observed_at": (now - timedelta(seconds=120)).isoformat(),
                "price_sol_estimate": 0.0001,
                "liquidity_sol_estimate": 20.0,
            },
            config,
        )
        assert stale["status"] == "stale_market_data"
        assert all(row.state == "open" and row.mark_price_sol == 0.001 for row in positions)
        dashboard = await portfolio_dashboard(session, max_market_data_age_s=90, now=now)
        for book in dashboard["portfolios"]:
            if book["portfolio_id"] == "D":
                assert book["equity_sol"] is None
                assert book["unrealized_pnl_sol"] is None
                assert (
                    book["market_data_freshness"]["open_positions_with_stale_or_missing_marks"] == 1
                )
                assert book["positions"][0]["mark_stale"] is True
                assert book["positions"][0]["mark_price_sol"] is None
                assert book["positions"][0]["last_observed_mark_price_sol"] == 0.001
            else:
                assert book["equity_sol"] == book["available_balance_sol"]
                assert book["unrealized_pnl_sol"] == 0
                assert (
                    book["market_data_freshness"]["open_positions_with_stale_or_missing_marks"] == 0
                )
                assert book["positions"] == []
    await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exit_case", "expected_reason"),
    [("trailing", "trailing_stop"), ("max_hold", "max_hold")],
)
async def test_shadow_trailing_and_max_hold_exits_use_fresh_observations(
    tmp_path, exit_case, expected_reason
):
    engine, factory = await isolated_db(tmp_path)
    now = datetime.now(UTC)
    config = settings(
        trailing_drawdown_fraction=0.25,
        max_holding_seconds=60,
        partial_take_profit_fraction=5.0,
        take_profit_fraction=6.0,
    )
    async with factory() as session:
        episode = await seed_experimental_position(
            session, now, config, mint="11111111111111111111111111111128"
        )
        await session.flush()
        positions = list((await session.execute(select(ResearchPortfolioPosition))).scalars())
        for row in positions:
            if exit_case == "trailing":
                row.peak_price_sol = 0.002
            else:
                row.opened_at = now - timedelta(seconds=120)
        await session.flush()
        result = await apply_market_snapshot_to_research_portfolios(
            session,
            {
                "status": "observed",
                "source": "controlled test fixture",
                "mint": episode.mint,
                "observed_at": (now + timedelta(seconds=1)).isoformat(),
                "price_sol_estimate": 0.0014 if exit_case == "trailing" else 0.001,
                "liquidity_sol_estimate": 20.0,
            },
            config,
        )
        await session.commit()
        assert result["closed"] == 1
        assert all(
            row.state == "closed" and row.exit_reason == expected_reason for row in positions
        )
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
    await engine.dispose()
