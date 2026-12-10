from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.models import Base, Position, Token, TokenObservation


async def _empty_curve_observations(mints: list[str]) -> dict[str, dict]:
    """Keep unit tests offline; Pump RPC behavior is covered in dedicated tests."""
    return {}


@pytest.mark.asyncio
async def test_market_enrichment_persists_source_snapshot_and_updates_only_verified_fields(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'market-enrichment.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    monkeypatch.setattr(api.pump_curve_reader, "observe_many", _empty_curve_observations)

    mint = "11111111111111111111111111111111"
    async with factory() as session:
        session.add(Token(mint=mint, last_event_at=datetime.now(UTC)))
        await session.commit()

    class DexScreener:
        async def token_markets(self, mints: list[str]) -> dict[str, dict]:
            assert mints == [mint]
            return {
                mint: {
                    "source": "DexScreener tokens API",
                    "observed_at": datetime.now(UTC).isoformat(),
                    "mint": mint,
                    "status": "observed",
                    "token_name": "Example Token",
                    "token_symbol": "EX",
                    "price_usd": 0.5,
                    "price_sol_estimate": 0.005,
                    "market_cap_usd": 10000,
                    "fdv_usd": 15000,
                    "liquidity_usd": 6000,
                    "liquidity_sol_estimate": 60,
                    "sol_price_usd": 100,
                    "volume": {"m5": {"usd": 1200, "sol_estimate": 12}},
                    "transactions": {"m5": {"buys": 9, "sells": 3}},
                    "price_change_fraction": {"m5": 0.1},
                    "unique_buyers": None,
                    "unique_sellers": None,
                }
            }

    monkeypatch.setattr(api, "dexscreener_client", DexScreener())

    result = await api.enrich_market_data_once(mint=mint, limit=1, force=True)

    assert result["status"] == "completed"
    assert result["tokens_with_pairs"] == 1
    async with factory() as session:
        token = await session.scalar(select(Token).where(Token.mint == mint))
        observation = await session.scalar(
            select(TokenObservation).where(TokenObservation.event_type == "market_snapshot")
        )
        market_view = await api._latest_market_snapshots(session, [mint])
    assert token.name == "Example Token"
    assert token.symbol == "EX"
    assert token.liquidity_sol == 60
    assert token.market_cap_sol == 100
    assert observation.source == "DexScreener tokens API"
    assert observation.verification == "provider_observed"
    assert observation.observed_values["transactions"]["m5"] == {"buys": 9, "sells": 3}
    assert observation.observed_values["unique_buyers"] is None
    assert observation.derived_metrics["provider_market_metrics"]["provider_market_source"] == (
        "DexScreener tokens API"
    )
    assert len(observation.derived_metrics["strategies"]) == 10
    provider_metrics = observation.derived_metrics["provider_market_metrics"]
    assert provider_metrics["data_age_seconds"] is not None
    assert 0 <= provider_metrics["data_age_seconds"] <= api.settings.max_market_data_age_s
    assert (
        observation.derived_metrics["strategies"]["momentum_heuristic"]["condition_states"][
            "market_data_fresh"
        ]
        == "passed"
    )
    assert market_view[mint]["status"] == "observed"
    assert not market_view[mint]["stale"]
    await database.dispose()


@pytest.mark.asyncio
async def test_pump_curve_enrichment_survives_dexscreener_failure(tmp_path, monkeypatch) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'curve-provider-fallback.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    mint = "11111111111111111111111111111111"
    async with factory() as session:
        session.add(Token(mint=mint, last_event_at=datetime.now(UTC)))
        await session.commit()

    class UnavailableDexScreener:
        async def token_markets(self, _mints: list[str]) -> dict[str, dict]:
            raise RuntimeError("provider endpoint unavailable")

    curve = {
        "status": "observed",
        "source": "Solana RPC Pump bonding-curve account",
        "observed_at": datetime.now(UTC).isoformat(),
        "price_sol_estimate": 0.00001,
        "market_cap_sol_estimate": 100.0,
        "real_sol_reserve_sol": 8.0,
        "price_source_validation": "documented reserve-ratio verification",
        "account_owner_verified": True,
        "account_discriminator_verified": True,
        "mint_supply_crosscheck": "exact_match",
    }

    class CurveReader:
        async def observe_many(self, mints: list[str]) -> dict[str, dict]:
            return {mint_value: curve for mint_value in mints}

    monkeypatch.setattr(api, "dexscreener_client", UnavailableDexScreener())
    monkeypatch.setattr(api, "pump_curve_reader", CurveReader())
    result = await api.enrich_market_data_once(mint=mint, limit=1, force=True)

    assert result["status"] == "completed"
    assert result["tokens_with_pairs"] == 0
    assert result["snapshots"][0]["source"] == curve["source"]
    assert result["snapshots"][0]["liquidity_kind"] == (
        "pump_curve_real_quote_reserve_not_dex_pool_liquidity"
    )
    async with factory() as session:
        observation = await session.scalar(
            select(TokenObservation).where(TokenObservation.event_type == "market_snapshot")
        )
    assert observation.source == curve["source"]
    assert observation.observed_values["pump_curve"]["mint_supply_crosscheck"] == "exact_match"
    await database.dispose()


def test_dex_strategy_metrics_use_real_provider_windows_and_leave_wallet_counts_unknown() -> None:
    from haise_hunter.api import _provider_strategy_metrics
    from haise_hunter.config import Settings
    from haise_hunter.strategy import IndependentStrategyEngine

    now = datetime.now(UTC)
    mint = "11111111111111111111111111111111"
    previous = TokenObservation(
        mint=mint,
        event_fingerprint="prior-provider-market",
        source="DexScreener tokens API",
        event_type="market_snapshot",
        observed_at=now.replace(microsecond=0),
        observed_values={
            "liquidity_sol_estimate": 10,
            "volume": {"m5": {"sol_estimate": 0.1}},
        },
    )
    current_at = (now.replace(microsecond=0)).isoformat()
    token = Token(mint=mint, migrated=True)
    metrics = _provider_strategy_metrics(
        token,
        {
            "source": "DexScreener tokens API",
            "observed_at": current_at,
            "liquidity_sol_estimate": 12,
            "volume": {"m5": {"sol_estimate": 0.3}},
            "transactions": {"m5": {"buys": 10, "sells": 2}},
            "price_change_fraction": {"m5": 0.1},
        },
        previous,
        now,
    )

    assert metrics["volume_acceleration_ratio"] is None
    assert metrics["volume_baseline_sol"] is None
    assert metrics["volume_acceleration_status"].startswith("unavailable")
    assert "window_unique_buyers" not in metrics
    assert metrics["time_windows"]["5m"]["unique_buyers"] is None
    assert metrics["time_windows"]["5m"]["trade_count"] == 12
    assert metrics["provider_market_freshness_basis"].startswith("local retrieval age")

    previous.observed_at = now.replace(microsecond=0) - timedelta(minutes=5)
    metrics = _provider_strategy_metrics(
        token,
        {
            "source": "DexScreener tokens API",
            "observed_at": current_at,
            "liquidity_sol_estimate": 12,
            "volume": {"m5": {"sol_estimate": 0.3}},
            "transactions": {"m5": {"buys": 10, "sells": 2}},
            "price_change_fraction": {"m5": 0.1},
        },
        previous,
        now,
    )
    strategy = IndependentStrategyEngine(
        Settings(_env_file=None, paper_entry_strategy="volume_acceleration")
    ).evaluate_all(token, metrics, risk_evidence=None, opportunity_score=90)["volume_acceleration"]

    assert metrics["volume_acceleration_ratio"] is None
    assert metrics["liquidity_change_fraction"] == pytest.approx(0.2)
    assert strategy["signal_detected"] is False
    assert strategy["evaluation_status"] == "partial"
    assert "acceleration_meets_minimum" in strategy["unavailable_conditions"]
    assert strategy["paper_entry_candidate"] is False
    assert strategy["evidence"]["recent_sol"] == pytest.approx(0.3)


def test_market_provider_does_not_inherit_zero_wallet_growth_without_trade_stream() -> None:
    from haise_hunter.api import _provider_strategy_metrics

    now = datetime.now(UTC)
    metrics = _provider_strategy_metrics(
        Token(mint="unsubscribed-wallet-mint"),
        {
            "source": "DexScreener tokens API",
            "observed_at": now.isoformat(),
            "status": "observed",
            "transactions": {"m5": {"buys": 4, "sells": 2}},
            "price_change_fraction": {"m5": 0.05},
        },
        None,
        now,
        trade_stream_enabled=False,
    )

    assert metrics["window_trade_count"] == 6
    assert metrics["recent_unique_buyer_growth"] is None
    assert metrics["trade_stream_subscription_configured"] is False
    assert metrics["trade_stream_completeness"] == "subscription_disabled"


@pytest.mark.asyncio
async def test_market_enrichment_records_missing_pair_as_unknown_data_not_zero_activity(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'market-no-pair.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    monkeypatch.setattr(api.pump_curve_reader, "observe_many", _empty_curve_observations)
    mint = "11111111111111111111111111111111"
    async with factory() as session:
        session.add(Token(mint=mint))
        await session.commit()

    class DexScreener:
        async def token_markets(self, mints: list[str]) -> dict[str, dict]:
            return {
                mints[0]: {
                    "source": "DexScreener tokens API",
                    "observed_at": datetime.now(UTC).isoformat(),
                    "mint": mints[0],
                    "status": "no_indexed_pool",
                    "interpretation": "No indexed pair returned; not proof of no trading.",
                }
            }

    monkeypatch.setattr(api, "dexscreener_client", DexScreener())
    result = await api.enrich_market_data_once(mint=mint, limit=1, force=True)

    assert result["tokens_without_indexed_pairs"] == 1
    async with factory() as session:
        observation = await session.scalar(
            select(TokenObservation).where(TokenObservation.event_type == "market_snapshot")
        )
        market = await api._latest_market_snapshots(session, [mint])
    assert observation.observed_values["status"] == "no_indexed_pool"
    assert "not proof" in observation.observed_values["interpretation"]
    assert market[mint]["values"].get("transactions") is None
    await database.dispose()


@pytest.mark.asyncio
async def test_market_enrichment_sorts_naive_sqlite_times_with_aware_times(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'market-naive-times.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    monkeypatch.setattr(api.pump_curve_reader, "observe_many", _empty_curve_observations)
    older_mint = "11111111111111111111111111111111"
    newer_mint = "So11111111111111111111111111111111111111112"
    now = datetime.now(UTC)
    async with factory() as session:
        session.add_all(
            [
                Token(mint=older_mint, last_event_at=now),
                Token(mint=newer_mint, last_event_at=now),
            ]
        )
        session.add(
            TokenObservation(
                mint=older_mint,
                event_fingerprint="prior-market-snapshot",
                source="DexScreener tokens API",
                event_type="market_snapshot",
                observed_at=now,
                observed_values={"status": "observed"},
            )
        )
        await session.commit()

    class DexScreener:
        async def token_markets(self, mints: list[str]) -> dict[str, dict]:
            assert set(mints) == {older_mint, newer_mint}
            return {
                mint: {
                    "source": "DexScreener tokens API",
                    "observed_at": datetime.now(UTC).isoformat(),
                    "mint": mint,
                    "status": "no_indexed_pool",
                }
                for mint in mints
            }

    monkeypatch.setattr(api, "dexscreener_client", DexScreener())
    result = await api.enrich_market_data_once(limit=2, force=True)

    assert result["status"] == "completed"
    assert result["requested"] == 2
    assert result["tokens_without_indexed_pairs"] == 2
    await database.dispose()


@pytest.mark.asyncio
async def test_price_trajectory_excludes_future_observations(tmp_path) -> None:
    from haise_hunter.api import _market_price_trajectory

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'trajectory-no-lookahead.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    mint = "11111111111111111111111111111111"
    now = datetime.now(UTC)
    source = "recorded fixture source"
    async with factory() as session:
        session.add_all(
            [
                TokenObservation(
                    mint=mint,
                    event_fingerprint=f"trajectory-{index}",
                    source=source,
                    event_type="market_snapshot",
                    observed_at=now - timedelta(minutes=minutes),
                    observed_values={
                        "source": source,
                        "price_sol_estimate": price,
                        "status": "observed",
                    },
                )
                for index, (minutes, price) in enumerate(((10, 1.0), (5, 0.8), (-1, 50.0)))
            ]
        )
        await session.commit()
        result = await _market_price_trajectory(
            session,
            mint,
            {"source": source, "observed_at": now.isoformat(), "price_sol_estimate": 0.9},
            now,
        )
    assert result["status"] == "observed"
    assert result["observation_count"] == 3
    assert result["drawdown_from_peak_fraction"] == pytest.approx(-0.2)
    assert result["recovery_from_trough_fraction"] == pytest.approx(0.125)
    future = await _market_price_trajectory(
        None,
        mint,
        {
            "source": source,
            "observed_at": (now + timedelta(seconds=1)).isoformat(),
            "price_sol_estimate": 0.9,
        },
        now,
    )
    assert future["status"] == "unavailable"
    assert "future" in future["reason"].lower()
    await database.dispose()


@pytest.mark.asyncio
async def test_read_only_risk_analysis_persists_evidence_without_creating_an_order(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'risk-analysis.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    mint = "11111111111111111111111111111111"
    observed_at = datetime.now(UTC)
    async with factory() as session:
        token = Token(mint=mint, migrated=True)
        session.add(token)
        session.add(
            TokenObservation(
                mint=mint,
                event_fingerprint="risk-market-snapshot",
                source="DexScreener tokens API",
                event_type="market_snapshot",
                observed_at=observed_at,
                observed_values={
                    "status": "observed",
                    "liquidity_sol_estimate": 12,
                    "transactions": {"m5": {"buys": 10, "sells": 2}},
                },
                derived_metrics={
                    "provider_market_metrics": {
                        "provider_market_retrieved_at": observed_at.isoformat(),
                        "liquidity_change_fraction": -0.1,
                    }
                },
            )
        )
        await session.commit()

        captured_metrics = {}

        async def inspect(_session, checked_token, market_metrics=None):
            assert checked_token.mint == mint
            captured_metrics.update(market_metrics or {})
            return {
                "mint": mint,
                "verified": False,
                "risk_classification": "UNKNOWN",
                "risk_score": 100,
                "blockers": ["Mandatory transaction simulation is unavailable"],
                "warnings": [],
                "checks": {"sellability": "unknown"},
                "provenance": {},
            }

        monkeypatch.setattr(api.engine.risk, "inspect", inspect)
        result = await api.analyze_token_risk(mint, session)
        persisted = await session.scalar(select(Token).where(Token.mint == mint))
        analysis = await session.scalar(
            select(TokenObservation).where(TokenObservation.event_type == "risk_analysis")
        )
        order_count = len((await session.execute(select(Position))).scalars().all())

    assert result["risk_evidence"]["risk_classification"] == "UNKNOWN"
    assert result["paper_order_created"] is False
    assert persisted.risk_state == "blocked"
    assert analysis.risk_evidence["checks"]["sellability"] == "unknown"
    assert order_count == 0
    assert captured_metrics["risk_source"] == "DexScreener 5m pair aggregate"
    assert captured_metrics["window_trade_count"] == 12
    assert captured_metrics["sell_transaction_fraction"] == pytest.approx(2 / 12)
    assert captured_metrics["unique_buyers"] is None
    await database.dispose()
