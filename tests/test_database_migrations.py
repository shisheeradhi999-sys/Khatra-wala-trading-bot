from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter import database
from haise_hunter.migrations import (
    v0009_anchor_provenance,
    v0010_research_price_provenance,
    v0012_dashboard_query_indexes,
    v0013_token_event_times,
    v0014_wallet_discovery,
    v0015_shadow_research_sampling_index,
)
from haise_hunter.models import (
    Base,
    ShadowResearchEpisode,
    ShadowResearchOutcome,
    Token,
    TokenObservation,
)


async def test_existing_sqlite_schema_gets_idempotent_position_migrations(
    tmp_path, monkeypatch
) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'legacy.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "CREATE TABLE positions (id VARCHAR(36) PRIMARY KEY, mint VARCHAR(64) NOT NULL, "
                "entry_cost_sol FLOAT NOT NULL)"
            )
        )
        await connection.execute(
            text(
                "INSERT INTO positions (id, mint, entry_cost_sol) VALUES ('legacy-id', 'legacy-mint', 0.055)"
            )
        )
    monkeypatch.setattr(database, "engine", engine)

    await database.initialize_database()
    await database.initialize_database()
    async with engine.connect() as connection:
        columns = await connection.run_sync(
            lambda sync_connection: {
                column["name"] for column in inspect(sync_connection).get_columns("positions")
            }
        )
        revisions = (
            (await connection.execute(text("SELECT revision FROM schema_migrations")))
            .scalars()
            .all()
        )
        remaining_cost = await connection.scalar(
            text("SELECT remaining_cost_basis_sol FROM positions WHERE id = 'legacy-id'")
        )
    assert "strategy_id" in columns
    assert revisions == [
        "0002_position_strategy_id",
        "0003_position_management_evidence",
        "0004_wallet_watchlist_state",
        "0005_shadow_research",
        "0006_shadow_liquidity_change",
        "0007_shadow_research_quality",
        "0008_shadow_cost_v3",
        "0009_anchor_provenance",
        "0010_research_price_provenance",
        "0011_research_portfolios",
        "0012_dashboard_query_indexes",
        "0013_token_event_times",
        "0014_wallet_discovery",
        "0015_shadow_research_sampling_index",
    ]
    assert {"remaining_cost_basis_sol", "entry_liquidity_sol", "partial_take_profit_done"}.issubset(
        columns
    )
    assert remaining_cost == 0.055
    async with engine.connect() as connection:
        indexes = set(
            (await connection.execute(text("SELECT name FROM sqlite_master WHERE type='index'")))
            .scalars()
            .all()
        )
    assert set(
        statement.split(" ON ")[0].split()[-1]
        for statement in v0012_dashboard_query_indexes.INDEX_STATEMENTS
        if "ix_positions_mode_state_closed" not in statement
    ).issubset(indexes)
    await engine.dispose()


@pytest.mark.asyncio
async def test_wallet_discovery_migration_is_idempotent_and_keeps_manual_provenance(
    tmp_path,
) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'wallet-discovery-migration.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "CREATE TABLE tracked_wallets (address VARCHAR(64) PRIMARY KEY, "
                "watch_enabled BOOLEAN NOT NULL DEFAULT 1, removed_at TIMESTAMP NULL)"
            )
        )
        await connection.execute(
            text(
                "INSERT INTO tracked_wallets(address, watch_enabled) "
                "VALUES ('11111111111111111111111111111111', 1)"
            )
        )
        await connection.run_sync(v0014_wallet_discovery.upgrade)
        await connection.run_sync(v0014_wallet_discovery.upgrade)
        columns = await connection.run_sync(
            lambda sync_connection: {
                row["name"] for row in inspect(sync_connection).get_columns("tracked_wallets")
            }
        )
        preserved = await connection.scalar(
            text(
                "SELECT discovery_source FROM tracked_wallets "
                "WHERE address='11111111111111111111111111111111'"
            )
        )
    assert {"discovery_source", "discovery_evidence", "discovered_at", "last_polled_at"}.issubset(
        columns
    )
    assert preserved == "manual"
    await engine.dispose()


@pytest.mark.asyncio
async def test_shadow_forward_sampling_index_avoids_full_pending_queue_sort(tmp_path) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'shadow-sampling-index.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "CREATE TABLE shadow_research_episodes ("
                "id VARCHAR(36) PRIMARY KEY, observation_mode VARCHAR(24), "
                "state VARCHAR(24), anchor_at TIMESTAMP, last_probe_at TIMESTAMP, "
                "created_at TIMESTAMP)"
            )
        )
        await connection.run_sync(v0015_shadow_research_sampling_index.upgrade)
        await connection.run_sync(v0015_shadow_research_sampling_index.upgrade)
        plan = (
            await connection.execute(
                text(
                    "EXPLAIN QUERY PLAN SELECT * FROM shadow_research_episodes "
                    "WHERE observation_mode='forward_live' "
                    "AND state IN ('awaiting_price','tracking') "
                    "ORDER BY (anchor_at IS NULL) DESC,last_probe_at,created_at LIMIT 10000"
                )
            )
        ).all()
        indexes = (
            await connection.execute(text("PRAGMA index_list(shadow_research_episodes)"))
        ).all()
    plan_text = " ".join(str(row[-1]) for row in plan)
    assert "ix_shadow_research_forward_pending_order" in plan_text
    assert "TEMP B-TREE" not in plan_text
    assert sum(row[1] == "ix_shadow_research_forward_pending_order" for row in indexes) == 1
    await engine.dispose()


async def test_token_time_migration_backfills_only_explicit_source_observations(tmp_path) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'token-times.db').as_posix()}")
    first_seen = datetime.now(UTC)
    source_created = first_seen - timedelta(minutes=3)
    migrated_at = first_seen + timedelta(minutes=2)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        token = Token(mint="11111111111111111111111111111127", created_at=first_seen, migrated=True)
        session.add(token)
        await session.flush()
        session.add_all(
            [
                TokenObservation(
                    mint=token.mint,
                    event_fingerprint="token-time-create",
                    source="PumpPortal WebSocket",
                    event_type="create",
                    observed_at=first_seen,
                    source_timestamp=source_created,
                    source_timestamp_field="blockTime",
                ),
                TokenObservation(
                    mint=token.mint,
                    event_fingerprint="token-time-migration",
                    source="PumpPortal WebSocket",
                    event_type="migration",
                    observed_at=migrated_at,
                ),
            ]
        )
        await session.commit()
    async with engine.begin() as connection:
        await connection.run_sync(v0013_token_event_times.upgrade)
    async with factory() as session:
        saved = await session.scalar(
            select(Token).where(Token.mint == "11111111111111111111111111111127")
        )
    assert saved is not None
    assert saved.source_created_at.replace(tzinfo=UTC) == source_created
    assert saved.migration_observed_at.replace(tzinfo=UTC) == migrated_at
    await engine.dispose()


@pytest.mark.asyncio
async def test_token_event_time_backfill_uses_mint_index_for_correlated_lookup(tmp_path) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'token-event-time-query-plan.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
        plan = await connection.execute(
            text(
                "EXPLAIN QUERY PLAN UPDATE tokens SET source_created_at = ("
                "SELECT source_timestamp FROM token_observations "
                "WHERE token_observations.mint = tokens.mint "
                "AND token_observations.event_type = 'create' "
                "AND token_observations.source_timestamp IS NOT NULL "
                "ORDER BY token_observations.observed_at, token_observations.id LIMIT 1) "
                "WHERE tokens.source_created_at IS NULL AND ("
                "SELECT source_timestamp FROM token_observations "
                "WHERE token_observations.mint = tokens.mint "
                "AND token_observations.event_type = 'create' "
                "AND token_observations.source_timestamp IS NOT NULL "
                "ORDER BY token_observations.observed_at, token_observations.id LIMIT 1) IS NOT NULL"
            )
        )
        detail = [str(row[3]) for row in plan]
    assert any("ix_token_observation_mint_time" in row for row in detail), detail
    assert not any("USING INDEX ix_token_observations_event_type" in row for row in detail), detail
    await engine.dispose()


async def test_anchor_provenance_migration_recovers_cross_checked_curve_quality(tmp_path) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'anchor-provenance.db').as_posix()}"
    )
    now = datetime.now(UTC)
    episode = ShadowResearchEpisode(
        fingerprint="missing-anchor-quality",
        mint="11111111111111111111111111111113",
        strategy_id="discovery_baseline",
        episode_kind="discovery_baseline",
        observation_mode="forward_live",
        discovered_at=now,
        anchor_at=now,
        anchor_price_sol=0.00000002898,
        features={
            "anchor_observation": {
                "observed_at": now.isoformat(),
                "evidence": {
                    "pump_curve": {
                        "status": "observed",
                        "price_validation": "reserve_ratio_matches_market_cap_and_documented_supply",
                    }
                },
            }
        },
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        session.add(episode)
        await session.commit()
    async with engine.begin() as connection:
        await connection.run_sync(v0009_anchor_provenance.upgrade)
    async with factory() as session:
        saved = await session.scalar(
            select(ShadowResearchEpisode).where(
                ShadowResearchEpisode.fingerprint == "missing-anchor-quality"
            )
        )
    assert saved is not None
    assert saved.features["anchor_observation_quality"] == (
        "provider_fields_cross_checked_not_chain_verified"
    )
    assert saved.features["anchor_observation"]["quality"] == (
        "provider_fields_cross_checked_not_chain_verified"
    )
    await engine.dispose()


async def test_outcome_migration_attaches_price_provenance_without_inventing_it(tmp_path) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'outcome-provenance.db').as_posix()}"
    )
    now = datetime.now(UTC)
    episode = ShadowResearchEpisode(
        fingerprint="verified-anchor-missing-outcome-quality",
        mint="11111111111111111111111111111116",
        strategy_id="discovery_baseline",
        episode_kind="discovery_baseline",
        observation_mode="forward_live",
        discovered_at=now,
        anchor_at=now,
        anchor_price_sol=0.001,
        features={"anchor_observation_quality": "provider_fields_cross_checked_not_chain_verified"},
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        session.add(episode)
        await session.flush()
        session.add(
            ShadowResearchOutcome(
                episode_id=episode.id,
                horizon_minutes=1,
                target_at=now,
                observed_at=now,
                status="observed",
                price_sol=0.0011,
                liquidity_sol=10,
                gross_return_fraction=0.1,
                estimated_net_return_fraction=0.05,
                evidence={
                    "price_source_validation": "native_quote_and_usd_sol_crosscheck_consistent"
                },
            )
        )
        await session.commit()
    async with engine.begin() as connection:
        await connection.run_sync(v0010_research_price_provenance.upgrade)
    async with factory() as session:
        outcome = await session.scalar(
            select(ShadowResearchOutcome).where(ShadowResearchOutcome.episode_id == episode.id)
        )
    assert outcome is not None
    assert outcome.evidence["anchor_price_quality"] == (
        "provider_fields_cross_checked_not_chain_verified"
    )
    assert outcome.evidence["mark_price_quality"] == (
        "native_quote_and_usd_sol_crosscheck_consistent"
    )
    await engine.dispose()


async def test_shadow_quality_migration_archives_legacy_costs_and_repairs_time_basis(
    tmp_path, monkeypatch
) -> None:
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'shadow-quality.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(UTC)
    episode = ShadowResearchEpisode(
        fingerprint="legacy-shadow-episode",
        mint="11111111111111111111111111111111",
        strategy_id="discovery_baseline",
        episode_kind="discovery_baseline",
        observation_mode="forward_live",
        discovered_at=now - timedelta(hours=11),
        signal_at=now - timedelta(hours=10),
        anchor_at=now - timedelta(hours=10),
        anchor_source="DexScreener indexed pair snapshot; local retrieval time",
        anchor_price_sol=0.001,
        features={"opportunity_score": 42, "token_age_seconds": 36000},
        execution_assumptions={
            "position_size_sol": 0.05,
            "swap_fee_bps_each_side": 50,
            "configured_slippage_bps_each_side": 150,
            "network_fee_sol_each_side": 0.00002,
            "priority_fee_sol_each_side": 0.00005,
        },
        created_at=now - timedelta(minutes=2),
    )
    drawdown_episode = ShadowResearchEpisode(
        fingerprint="legacy-extreme-drawdown",
        mint="11111111111111111111111111111112",
        strategy_id="discovery_baseline",
        episode_kind="discovery_baseline",
        observation_mode="forward_live",
        discovered_at=now - timedelta(minutes=2),
        signal_at=now - timedelta(minutes=1),
        anchor_at=now - timedelta(minutes=1),
        anchor_price_sol=0.001,
        execution_assumptions={
            "position_size_sol": 0.05,
            "swap_fee_bps_each_side": 50,
            "configured_slippage_bps_each_side": 150,
            "network_fee_sol_each_side": 0.00002,
            "priority_fee_sol_each_side": 0.00005,
        },
        created_at=now - timedelta(minutes=2),
    )
    async with factory() as session:
        session.add(episode)
        session.add(drawdown_episode)
        await session.flush()
        session.add(
            ShadowResearchOutcome(
                episode_id=episode.id,
                horizon_minutes=1,
                target_at=now - timedelta(minutes=1),
                status="observed",
                observed_at=now,
                price_sol=0.01,
                liquidity_sol=0.05,
                gross_return_fraction=9,
                estimated_net_return_fraction=-2.176,
                estimated_fees_sol=0.00064,
                estimated_slippage_sol=0.0015,
                estimated_price_impact_bps=19000,
                exit_feasibility="liquidity_observed_sell_not_simulated",
                evidence={"position_size_assumption_sol": 0.05},
            )
        )
        session.add(
            ShadowResearchOutcome(
                episode_id=drawdown_episode.id,
                horizon_minutes=1,
                target_at=now - timedelta(minutes=1),
                status="observed",
                observed_at=now,
                price_sol=0.0000194,
                liquidity_sol=0.126,
                gross_return_fraction=-0.9806,
                estimated_net_return_fraction=-1.44658,
                estimated_fees_sol=0.000395,
                estimated_slippage_sol=0.000765,
                estimated_price_impact_bps=4343,
                exit_feasibility="liquidity_observed_sell_not_simulated",
                evidence={
                    "cost_model_version": "shadow_cost_v2",
                    "position_size_assumption_sol": 0.05,
                    "estimated_net_return_fraction": -1.44658,
                },
            )
        )
        await session.commit()

    monkeypatch.setattr(database, "engine", engine)
    await database.initialize_database()
    await database.initialize_database()
    async with factory() as session:
        saved_episode = await session.scalar(
            select(ShadowResearchEpisode).where(
                ShadowResearchEpisode.fingerprint == "legacy-shadow-episode"
            )
        )
        saved_outcome = await session.scalar(
            select(ShadowResearchOutcome).where(ShadowResearchOutcome.episode_id == episode.id)
        )
        assert saved_episode is not None and saved_outcome is not None
        assert abs((saved_episode.discovered_at - saved_episode.created_at).total_seconds()) < 1
        assert saved_episode.features["legacy_unverified_token_age_seconds"] == 36000
        assert saved_episode.features["token_age_seconds"] is None
        assert saved_episode.features["anchor_observation_quality"] == (
            "legacy_anchor_provenance_unavailable"
        )
        assert saved_outcome.gross_return_fraction == 9
        assert saved_outcome.estimated_net_return_fraction is None
        assert saved_outcome.exit_feasibility == (
            "impact_model_out_of_domain_position_exceeds_one_side_depth"
        )
        assert saved_outcome.evidence["cost_model_version"] == "shadow_cost_v3"
        assert saved_outcome.evidence["legacy_cost_model"]["estimated_net_return_fraction"] == (
            -2.176
        )
        corrected = await session.scalar(
            select(ShadowResearchOutcome).where(
                ShadowResearchOutcome.episode_id == drawdown_episode.id
            )
        )
        assert corrected is not None
        assert corrected.estimated_net_return_fraction is not None
        assert -1 < corrected.estimated_net_return_fraction < -0.9806
        assert corrected.evidence["cost_model_version"] == "shadow_cost_v3"
        assert (
            corrected.evidence["legacy_cost_model_v2"]["estimated_net_return_fraction"] == -1.44658
        )
    await engine.dispose()
