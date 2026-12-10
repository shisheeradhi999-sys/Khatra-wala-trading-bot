from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.config import Settings
from haise_hunter.models import (
    Base,
    ChainEvent,
    PortfolioLedger,
    Position,
    ResearchPortfolioAccount,
    ResearchPortfolioPosition,
    ShadowResearchEpisode,
    ShadowResearchOutcome,
    SystemState,
    Token,
    TokenObservation,
    TradeOrder,
)
from haise_hunter.research import (
    _apply_market_outcome,
    _make_mark,
    _outcome_summary,
    audit_risk_evidence,
    build_features,
    historical_replay_once,
    historical_strategy_replay_once,
    record_forward_research,
    research_candidates,
    research_missed_opportunities,
    research_rank_comparison,
    research_shortlist,
    research_strategy_comparison,
    research_summary,
    research_walk_forward_thresholds,
    sample_forward_research_once,
)


def isolated_settings() -> Settings:
    return Settings(_env_file=None, live_trading_enabled=False)


@pytest.mark.asyncio
async def test_walk_forward_threshold_study_keeps_equal_times_together_and_never_changes_runtime(
    tmp_path,
) -> None:
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'walk-forward.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    async with factory() as session:
        for index in range(100):
            anchor = now - timedelta(hours=(100 - index) // 3 + 2)
            episode = ShadowResearchEpisode(
                fingerprint=f"walk-forward-{index}",
                mint=f"walk-forward-mint-{index}",
                strategy_id="discovery_baseline",
                episode_kind="discovery_baseline",
                observation_mode="forward_live",
                discovered_at=anchor - timedelta(minutes=1),
                signal_at=anchor,
                anchor_at=anchor,
                anchor_source="provider fixture",
                anchor_price_sol=0.001,
                anchor_liquidity_sol=25.0,
                features={
                    "feature_timestamp": (anchor - timedelta(seconds=1)).isoformat(),
                    "opportunity_score": float(index),
                    "risk_score": float(100 - index),
                    "liquidity_sol": 25.0,
                    "volume_5m_sol": 0.5,
                    "price_change_5m_fraction": 0.02,
                    "top_holder_fraction": 0.2,
                    "data_age_seconds": 10.0,
                },
            )
            session.add(episode)
            await session.flush()
            target = anchor + timedelta(minutes=60)
            session.add(
                ShadowResearchOutcome(
                    episode_id=episode.id,
                    horizon_minutes=60,
                    target_at=target,
                    status="observed",
                    observed_at=target + timedelta(seconds=5),
                    source="provider fixture",
                    price_sol=0.0011,
                    gross_return_fraction=0.1,
                    estimated_net_return_fraction=(index / 1000) - 0.02,
                    max_drawdown_fraction=-0.1,
                    evidence={
                        "impact_model_in_domain": True,
                        "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
                        "mark_price_quality": "native_quote_observed",
                        "pair_created_at_ms": int(anchor.timestamp() * 1000),
                    },
                )
            )
        await session.commit()
        result = await research_walk_forward_thresholds(
            session,
            observation_mode="forward_live",
            minimum_train=5,
            minimum_oos=5,
        )

    split = result["chronological_split"]
    assert result["eligible_price_and_cost_comparable_records"] == 100
    assert split["look_ahead_prevented"] is True
    assert split["same_timestamp_cohorts_kept_together"] is True
    assert split["training_end_at"] < split["oos_start_at"]
    assert split["training_count"] + split["oos_count"] == 100
    study = result["features"]["opportunity_score"]
    assert study["selected_threshold_from_training_only"] in {40, 50, 60, 70, 80, 90}
    assert study["training_selection"]["sample_count"] >= 5
    assert study["oos_unfiltered_feature_baseline"]["sample_count"] == split["oos_count"]
    assert result["thresholds_changed"] is False

    selected_threshold = study["selected_threshold_from_training_only"]
    oos_boundary = datetime.fromisoformat(split["oos_start_at"])
    pairs = (
        await session.execute(
            select(ShadowResearchEpisode, ShadowResearchOutcome)
            .join(
                ShadowResearchOutcome, ShadowResearchOutcome.episode_id == ShadowResearchEpisode.id
            )
            .where(ShadowResearchEpisode.anchor_at >= oos_boundary)
        )
    ).all()
    for _, outcome in pairs:
        outcome.estimated_net_return_fraction = -0.95
    await session.commit()
    changed_oos = await research_walk_forward_thresholds(
        session,
        observation_mode="forward_live",
        minimum_train=5,
        minimum_oos=5,
    )
    assert (
        changed_oos["features"]["opportunity_score"]["selected_threshold_from_training_only"]
        == selected_threshold
    )
    assert changed_oos["thresholds_changed"] is False
    await session.close()
    await database.dispose()


@pytest.mark.asyncio
async def test_shadow_signal_is_idempotent_separate_and_never_an_order(tmp_path) -> None:
    database = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'shadow.db').as_posix()}")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    mint = "11111111111111111111111111111111"
    risk = {
        "verified": False,
        "blockers": [
            "Top-holder owner exceeds configured concentration limit (observed 0.61)",
            "Token-specific sellability is unverified",
            "RPC lookup failed: timeout",
        ],
    }
    strategies = {
        "volume_acceleration": {
            "signal_detected": True,
            "paper_entry_candidate": False,
            "blockers": ["Unique buyer evidence unavailable"],
            "score": 76.0,
        }
    }

    async with factory() as session:
        token = Token(mint=mint, created_at=now - timedelta(seconds=10))
        session.add(token)
        await session.flush()
        created = await record_forward_research(
            session,
            token,
            discovered_at=now - timedelta(seconds=10),
            observed_at=now,
            event_type="buy",
            trade_price_sol=0.001,
            liquidity_sol=12.0,
            market_features={"opportunity_score": 76, "risk_score": 68},
            strategies=strategies,
            risk_evidence=risk,
            selected_strategy="disabled",
            paused=False,
            killed=False,
            settings=isolated_settings(),
        )
        await session.commit()
        assert created == 2

        created_again = await record_forward_research(
            session,
            token,
            discovered_at=now - timedelta(seconds=10),
            observed_at=now + timedelta(seconds=1),
            event_type="buy",
            trade_price_sol=0.0011,
            liquidity_sol=12.0,
            market_features={"opportunity_score": 76, "risk_score": 68},
            strategies=strategies,
            risk_evidence=risk,
            selected_strategy="disabled",
            paused=False,
            killed=False,
            settings=isolated_settings(),
        )
        await session.commit()

        episodes = list((await session.execute(select(ShadowResearchEpisode))).scalars())
        assert created_again == 0
        assert len(episodes) == 2
        signal = next(row for row in episodes if row.episode_kind == "strategy_signal")
        assert signal.strict_entry_eligible is False
        assert signal.anchor_price_sol == 0.001
        assert any("exceeds configured concentration" in item for item in signal.strict_blockers)
        assert any("sellability is unverified" in item.lower() for item in signal.strict_blockers)
        assert all(item["category"] == "observed_adverse" for item in signal.risk_facts)
        assert any(item["category"] == "capability_gap" for item in signal.capability_gaps)
        # Each of the baseline and strategy-signal episodes has separate horizon rows.
        assert await session.scalar(select(func.count()).select_from(ShadowResearchOutcome)) == 10
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
        assert await session.scalar(select(func.count()).select_from(PortfolioLedger)) == 0

        view = await research_candidates(session, mode="forward_live")
        assert len(view) == 2
        assert all(row["observation_mode"] == "forward_live" for row in view)
        assert all(row["strict_entry_eligible_at_anchor"] is False for row in view)

    await database.dispose()


@pytest.mark.asyncio
async def test_forward_market_snapshot_persists_evaluations_and_signals_separately(tmp_path):
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'strategy-cohorts.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    mint = "11111111111111111111111111111112"
    strategies = {
        "volume_acceleration": {
            "signal_detected": False,
            "paper_entry_candidate": False,
            "score": 25.0,
            "blockers": ["Acceleration evidence unavailable"],
        },
        "early_launch_momentum": {
            "signal_detected": True,
            "paper_entry_candidate": False,
            "score": 80.0,
            "blockers": ["Strict entry disabled"],
        },
    }
    market = {
        "mint": mint,
        "status": "observed",
        "source": "test fixture only",
        "observed_at": now.isoformat(),
        "price_sol_estimate": 0.001,
        "liquidity_sol_estimate": 20.0,
        "price_source_validation": "native_quote_and_usd_sol_crosscheck_consistent",
    }
    async with factory() as session:
        token = Token(mint=mint, created_at=now - timedelta(minutes=1))
        session.add(token)
        await session.flush()
        created = await record_forward_research(
            session,
            token,
            discovered_at=now - timedelta(minutes=1),
            observed_at=now,
            event_type="market_snapshot",
            trade_price_sol=0.001,
            liquidity_sol=20.0,
            market_features={"market_snapshot": market, "opportunity_score": 25.0},
            strategies=strategies,
            risk_evidence={"verified": False, "blockers": ["Risk evidence unavailable"]},
            selected_strategy="disabled",
            paused=True,
            killed=False,
            settings=isolated_settings(),
        )
        await session.commit()
        rows = list((await session.execute(select(ShadowResearchEpisode))).scalars())
        kinds = {(row.strategy_id, row.episode_kind, row.strategy_signal) for row in rows}
        assert created == 4  # baseline, two evaluations, one signal-only episode
        assert ("volume_acceleration", "strategy_evaluation", False) in kinds
        assert ("early_launch_momentum", "strategy_evaluation", True) in kinds
        assert ("early_launch_momentum", "strategy_signal", True) in kinds
        assert all(not row.strict_entry_eligible for row in rows)
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
    await database.dispose()


@pytest.mark.asyncio
async def test_historical_strategy_replay_records_non_signal_evaluations_point_in_time(tmp_path):
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'historical-strategy.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    mint = "11111111111111111111111111111113"
    anchor_at = datetime(2026, 1, 1, tzinfo=UTC)
    async with factory() as session:
        session.add(Token(mint=mint, created_at=anchor_at))
        await session.flush()
        for index, minutes_after in enumerate((0, 1, 5, 15, 30, 60)):
            observed = anchor_at + timedelta(minutes=minutes_after)
            price = 0.001 * (1 + index * 0.01)
            payload = {
                "mint": mint,
                "status": "observed",
                "source": "recorded test fixture only",
                "observed_at": observed.isoformat(),
                "price_sol_estimate": price,
                "price_usd": price * 100,
                "sol_price_usd": 100,
                "liquidity_sol_estimate": 20.0,
                "price_source_validation": "native_quote_and_usd_sol_crosscheck_consistent",
            }
            session.add(
                TokenObservation(
                    mint=mint,
                    event_fingerprint=f"market-{index}",
                    source="test fixture only",
                    event_type="market_snapshot",
                    observed_at=observed,
                    source_timestamp=observed,
                    source_timestamp_field="observed_at",
                    verification="test_fixture_only",
                    confidence=None,
                    confidence_basis="isolated test fixture",
                    field_status={},
                    observed_values=payload,
                    derived_metrics={
                        "strategies": {
                            "volume_acceleration": {
                                "signal_detected": False,
                                "paper_entry_candidate": False,
                                "blockers": ["insufficient volume evidence"],
                                "score": 0,
                            }
                        },
                        "opportunity_score": 0,
                    },
                )
            )
        await session.commit()

    result = await historical_strategy_replay_once(
        session_factory=factory, settings=isolated_settings()
    )
    assert result["status"] == "completed"
    assert result["episodes"] == 1
    async with factory() as session:
        episode = await session.scalar(
            select(ShadowResearchEpisode).where(
                ShadowResearchEpisode.episode_kind == "strategy_evaluation"
            )
        )
        assert episode is not None
        assert episode.strategy_signal is False
        assert episode.anchor_at.replace(tzinfo=UTC) == anchor_at
        outcomes = list(
            (
                await session.execute(
                    select(ShadowResearchOutcome).where(
                        ShadowResearchOutcome.episode_id == episode.id
                    )
                )
            ).scalars()
        )
        assert len(outcomes) == 5
        assert all(row.observed_at is None or row.observed_at >= row.target_at for row in outcomes)
        await session.execute(
            delete(SystemState).where(SystemState.key == "shadow_strategy_replay_v1")
        )
        await session.commit()
    retry = await historical_strategy_replay_once(
        session_factory=factory, settings=isolated_settings()
    )
    assert retry["status"] == "completed"
    assert retry["episodes"] == 0
    await database.dispose()


@pytest.mark.asyncio
async def test_strategy_comparison_uses_checked_costs_and_withholds_small_samples(tmp_path):
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'strategy-comparison.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC) - timedelta(seconds=10)
    evidence = {
        "cost_model_version": "shadow_cost_v3",
        "impact_model_in_domain": True,
        "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
        "mark_price_quality": "native_quote_and_usd_sol_crosscheck_consistent",
        "pair_created_at_ms": int((now - timedelta(minutes=2)).timestamp() * 1000),
    }
    async with factory() as session:
        baseline = ShadowResearchEpisode(
            fingerprint="baseline-comparison",
            mint="11111111111111111111111111111115",
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="forward_live",
            discovered_at=now - timedelta(minutes=2),
            anchor_at=now - timedelta(minutes=2),
            anchor_price_sol=0.001,
            features={
                "opportunity_score": 10,
                "feature_timestamp": (now - timedelta(minutes=2)).isoformat(),
            },
        )
        strategy_eval = ShadowResearchEpisode(
            fingerprint="strategy-eval-comparison",
            mint=baseline.mint,
            strategy_id="volume_acceleration",
            episode_kind="strategy_evaluation",
            observation_mode="forward_live",
            discovered_at=now - timedelta(minutes=2),
            anchor_at=now - timedelta(minutes=1),
            anchor_price_sol=0.001,
            features={
                "strategy_evaluation": {"signal_detected": True},
                "feature_timestamp": (now - timedelta(minutes=1)).isoformat(),
            },
        )
        signal = ShadowResearchEpisode(
            fingerprint="strategy-signal-comparison",
            mint=baseline.mint,
            strategy_id="volume_acceleration",
            episode_kind="strategy_signal",
            observation_mode="forward_live",
            discovered_at=now - timedelta(minutes=2),
            anchor_at=now - timedelta(minutes=1),
            anchor_price_sol=0.001,
            strategy_signal=True,
            features={
                "strategy_evaluation": {"signal_detected": True},
                "feature_timestamp": (now - timedelta(minutes=1)).isoformat(),
            },
        )
        session.add_all([baseline, strategy_eval, signal])
        await session.flush()
        for episode, target, result in (
            (baseline, baseline.anchor_at + timedelta(minutes=1), 0.1),
            (signal, signal.anchor_at + timedelta(minutes=1), 0.2),
        ):
            session.add(
                ShadowResearchOutcome(
                    episode_id=episode.id,
                    horizon_minutes=1,
                    target_at=target,
                    observed_at=target + timedelta(seconds=5),
                    status="observed",
                    gross_return_fraction=result,
                    estimated_net_return_fraction=result - 0.02,
                    estimated_fees_sol=0.001,
                    evidence=evidence,
                )
            )
        await session.commit()
        comparison = await research_strategy_comparison(session, observation_mode="forward_live")

    row = comparison["strategies"]["volume_acceleration"]
    horizon = row["horizons"][0]
    assert row["evaluation_episode_count"] == 1
    assert row["first_signal_episode_count"] == 1
    assert horizon["strategy_signal"]["net_estimate_sample_count"] == 1
    assert horizon["matched_discovery_baseline"]["net_estimate_sample_count"] == 1
    assert horizon["median_net_difference_vs_matched_discovery"] is None
    assert horizon["comparison_state"] == "insufficient_sample"
    assert horizon["no_trade"]["median_estimated_net_return_fraction"] == 0
    assert comparison["status"] == "descriptive_comparison_available"
    await database.dispose()


@pytest.mark.asyncio
async def test_strategy_comparison_handles_large_live_corpus_without_sqlite_bind_overflow(tmp_path):
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'large-strategy-corpus.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    async with factory() as session:
        session.add_all(
            [
                ShadowResearchEpisode(
                    fingerprint=f"large-ranking-baseline-{index}",
                    mint=f"large-ranking-mint-{index}",
                    strategy_id="discovery_baseline",
                    episode_kind="discovery_baseline",
                    observation_mode="forward_live",
                    discovered_at=datetime(2026, 1, 1, tzinfo=UTC),
                    anchor_at=datetime(2026, 1, 1, tzinfo=UTC),
                    anchor_price_sol=1.0,
                    features={"feature_timestamp": "2026-01-01T00:00:00+00:00"},
                )
                for index in range(1_100)
            ]
        )
        session.add(
            ShadowResearchEpisode(
                fingerprint="large-corpus-baseline",
                mint="large-corpus-mint",
                strategy_id="discovery_baseline",
                episode_kind="discovery_baseline",
                observation_mode="forward_live",
                discovered_at=datetime(2026, 1, 1, tzinfo=UTC),
                anchor_at=datetime(2026, 1, 1, tzinfo=UTC),
                anchor_price_sol=1.0,
                features={"feature_timestamp": "2026-01-01T00:00:00+00:00"},
            )
        )
        session.add_all(
            [
                ShadowResearchEpisode(
                    fingerprint=f"large-corpus-evaluation-{index}",
                    mint=f"large-corpus-evaluation-mint-{index}",
                    strategy_id="volume_acceleration",
                    episode_kind="strategy_evaluation",
                    observation_mode="forward_live",
                    discovered_at=datetime(2026, 1, 1, tzinfo=UTC),
                    strategy_signal=False,
                )
                for index in range(1_100)
            ]
        )
        await session.commit()
        result = await research_strategy_comparison(session, observation_mode="forward_live")
        ranking = await research_rank_comparison(session, observation_mode="forward_live")
    assert result["strategies"]["volume_acceleration"]["evaluation_episode_count"] == 1_100
    assert result["strategies"]["volume_acceleration"]["first_signal_episode_count"] == 0
    assert ranking["horizons"][0]["all_discovery_baseline"]["sample_count"] == 0
    await database.dispose()


@pytest.mark.asyncio
async def test_forward_strategy_signal_episodes_repeat_only_after_the_cooldown_slot(tmp_path):
    from haise_hunter.research import record_forward_research

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'repeated-forward-signals.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    observed = datetime(2026, 1, 1, 0, 0, 1, tzinfo=UTC)
    config = Settings(_env_file=None, paper_entry_strategy="disabled")
    async with factory() as session:
        token = Token(mint="repeated-forward-signal-mint")
        session.add(token)
        await session.flush()
        for timestamp in (
            observed,
            observed + timedelta(seconds=10),
            observed + timedelta(seconds=301),
        ):
            await record_forward_research(
                session,
                token,
                discovered_at=observed,
                observed_at=timestamp,
                event_type="market_snapshot",
                trade_price_sol=1.0,
                liquidity_sol=100.0,
                market_features={"feature_timestamp": timestamp.isoformat()},
                strategies={
                    "momentum_heuristic": {"signal_detected": True, "paper_entry_candidate": False}
                },
                risk_evidence=None,
                selected_strategy="disabled",
                paused=True,
                killed=False,
                settings=config,
            )
        signals = (
            (
                await session.execute(
                    select(ShadowResearchEpisode).where(
                        ShadowResearchEpisode.mint == token.mint,
                        ShadowResearchEpisode.episode_kind == "strategy_signal",
                        ShadowResearchEpisode.strategy_signal.is_(True),
                    )
                )
            )
            .scalars()
            .all()
        )
    assert len(signals) == 2
    assert all(row.observation_mode == "forward_live" for row in signals)
    assert all(row.strict_entry_eligible is False for row in signals)
    await database.dispose()


@pytest.mark.asyncio
async def test_missed_opportunity_report_uses_only_integrity_checked_future_marks(tmp_path):
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'missed-mark-analysis.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    anchor = datetime(2026, 1, 1, tzinfo=UTC)
    episode = ShadowResearchEpisode(
        fingerprint="missed-mark-baseline",
        mint="missed-mark-mint",
        strategy_id="discovery_baseline",
        episode_kind="discovery_baseline",
        observation_mode="forward_live",
        discovered_at=anchor,
        anchor_at=anchor,
        anchor_price_sol=0.001,
        anchor_source="DexScreener cross-checked discovery mark",
        strict_blockers=["mandatory risk evidence missing"],
        features={
            "feature_timestamp": anchor.isoformat(),
            "opportunity_score": 42,
            "ranking_missing_evidence": ["sellability"],
        },
    )
    async with factory() as session:
        session.add(episode)
        await session.flush()
        session.add(
            ShadowResearchOutcome(
                episode_id=episode.id,
                horizon_minutes=60,
                target_at=anchor + timedelta(minutes=60),
                observed_at=anchor + timedelta(minutes=61),
                status="observed",
                source="DexScreener indexed market observation",
                price_sol=0.0025,
                liquidity_sol=25.0,
                gross_return_fraction=1.5,
                estimated_net_return_fraction=1.1,
                max_drawdown_fraction=0.2,
                executable_sellability_verified=False,
                evidence={
                    "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
                    "mark_price_quality": "usd_sol_conversion_consistent",
                    "cost_model_version": "shadow_cost_v3",
                    "impact_model_in_domain": True,
                },
            )
        )
        await session.commit()
        result = await research_missed_opportunities(session, observation_mode="forward_live")
    assert result["count"] == 1
    assert result["entries"][0]["gross_return_fraction"] == pytest.approx(1.5)
    assert result["entries"][0]["estimated_net_return_fraction"] == pytest.approx(1.1)
    assert result["entries"][0]["sellability_verified"] is False
    assert "retrospective" in result["interpretation"].lower()
    await database.dispose()


@pytest.mark.asyncio
async def test_pump_curve_anchor_quality_survives_feature_snapshot_refresh(tmp_path) -> None:
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'curve-anchor.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    mint = "11111111111111111111111111111114"
    curve = {
        "status": "observed",
        "price_sol_estimate": 0.00000002898,
        "price_validation": "reserve_ratio_matches_market_cap_and_documented_supply",
        "liquidity_attestation": False,
        "sellability_verified": False,
    }
    async with factory() as session:
        token = Token(mint=mint, created_at=now)
        session.add(token)
        await session.flush()
        await record_forward_research(
            session,
            token,
            discovered_at=now,
            observed_at=now,
            event_type="create",
            trade_price_sol=None,
            liquidity_sol=None,
            market_features={"pump_curve": curve, "opportunity": {"score": 24}},
            strategies={},
            risk_evidence={"verified": False, "blockers": ["Risk evidence unavailable"]},
            selected_strategy="disabled",
            paused=False,
            killed=False,
            settings=isolated_settings(),
        )
        await session.commit()
        episode = await session.scalar(
            select(ShadowResearchEpisode).where(
                ShadowResearchEpisode.mint == mint,
                ShadowResearchEpisode.episode_kind == "discovery_baseline",
            )
        )
    assert episode is not None
    assert episode.features["anchor_observation_quality"] == (
        "provider_fields_cross_checked_not_chain_verified"
    )
    assert episode.features["anchor_observation"]["quality"] == (
        "provider_fields_cross_checked_not_chain_verified"
    )
    assert episode.anchor_liquidity_sol is None
    await database.dispose()


def test_risk_audit_separates_adverse_facts_from_capability_gaps() -> None:
    audit = audit_risk_evidence(
        {
            "verified": False,
            "blockers": [
                "Largest wallet owner exceeds configured concentration limit",
                "Token-specific sellability is unverified",
                "DexScreener lookup failed: timeout",
            ],
        }
    )
    assert [row["category"] for row in audit["all_blockers"]] == [
        "observed_adverse",
        "capability_gap",
        "provider_failure",
    ]
    assert audit["strict_entry_allowed"] is False
    assert audit["observed_adverse_findings"][0]["is_confirmed_malicious_finding"] is False
    assert audit["capability_gaps"][0]["is_confirmed_malicious_finding"] is False
    confirmed = audit_risk_evidence(
        {"verified": False, "blockers": ["Confirmed kill-list match: source evidence"]}
    )
    assert confirmed["observed_adverse_findings"][0]["is_confirmed_malicious_finding"] is True


def test_shadow_costs_and_liquidity_are_estimates_not_sellability_proof() -> None:
    now = datetime.now(UTC)
    episode = ShadowResearchEpisode(
        id="episode-1",
        mint="11111111111111111111111111111111",
        fingerprint="episode-fingerprint",
        strategy_id="volume_acceleration",
        observation_mode="forward_live",
        episode_kind="strategy_signal",
        discovered_at=now - timedelta(minutes=1),
        anchor_at=now - timedelta(minutes=1),
        anchor_price_sol=0.001,
        anchor_liquidity_sol=12.0,
        state="tracking",
    )
    market = {
        "observed_at": now,
        "source": "recorded test fixture (not a provider integration claim)",
        "price_sol": 0.0011,
        "liquidity_sol": 10.0,
        "raw": {"pair_address": "fixture"},
    }
    mark = _make_mark(episode, market, [0.001, 0.0012])
    outcome = ShadowResearchOutcome(horizon_minutes=1, target_at=now)
    _apply_market_outcome(outcome, episode, market, mark, isolated_settings())

    assert outcome.status == "observed"
    assert outcome.gross_return_fraction == pytest.approx(0.1)
    assert outcome.estimated_net_return_fraction < outcome.gross_return_fraction
    assert outcome.estimated_fees_sol > 0
    assert outcome.estimated_slippage_sol > 0
    assert outcome.liquidity_change_fraction == pytest.approx(10 / 12 - 1)
    assert outcome.max_drawdown_fraction == pytest.approx(-1 / 12)
    assert outcome.executable_sellability_verified is False
    assert outcome.exit_feasibility == "liquidity_observed_sell_not_simulated"
    assert "no sell simulation" in outcome.evidence["estimated_impact_assumption"].lower()
    assert outcome.evidence["cost_model_version"] == "shadow_cost_v3"
    assert outcome.estimated_net_return_fraction > -1
    assert outcome.evidence["estimated_impact_assumption"].find("reducing buy token value") >= 0


def test_shadow_cost_model_marks_out_of_domain_as_unavailable_not_clamped() -> None:
    now = datetime.now(UTC)
    episode = ShadowResearchEpisode(
        id="shallow-episode",
        mint="11111111111111111111111111111111",
        fingerprint="shallow-fingerprint",
        strategy_id="discovery_baseline",
        observation_mode="forward_live",
        episode_kind="discovery_baseline",
        discovered_at=now - timedelta(minutes=2),
        anchor_at=now - timedelta(minutes=1),
        anchor_price_sol=0.001,
        anchor_liquidity_sol=0.05,
        features={"anchor_observation_quality": "test_fixture_only"},
    )
    market = {
        "observed_at": now,
        "source": "test fixture only",
        "price_sol": 0.0009,
        "liquidity_sol": 0.05,
        "raw": {"price_source_validation": "test_fixture_only"},
    }
    mark = _make_mark(episode, market, [0.001])
    outcome = ShadowResearchOutcome(horizon_minutes=1, target_at=now)
    _apply_market_outcome(outcome, episode, market, mark, isolated_settings())

    assert outcome.status == "observed"
    assert outcome.gross_return_fraction == pytest.approx(-0.1)
    assert outcome.estimated_net_return_fraction is None
    assert outcome.estimated_price_impact_bps is None
    assert outcome.exit_feasibility == "impact_model_out_of_domain_position_exceeds_one_side_depth"
    assert "exceeds the screening model" in outcome.missing_reason
    assert outcome.executable_sellability_verified is False


def test_shadow_cost_model_does_not_double_charge_impact_and_keeps_fee_losses_explicit() -> None:
    now = datetime.now(UTC)
    episode = ShadowResearchEpisode(
        id="drawdown-episode",
        mint="11111111111111111111111111111111",
        fingerprint="drawdown-fingerprint",
        strategy_id="discovery_baseline",
        observation_mode="forward_live",
        episode_kind="discovery_baseline",
        discovered_at=now - timedelta(minutes=2),
        anchor_at=now - timedelta(minutes=1),
        anchor_price_sol=0.001,
        anchor_liquidity_sol=0.126,
    )
    market = {
        "observed_at": now,
        "source": "recorded test fixture only",
        "price_sol": 0.0000194,
        "liquidity_sol": 0.126,
        "raw": {},
    }
    outcome = ShadowResearchOutcome(horizon_minutes=1, target_at=now)
    _apply_market_outcome(
        outcome,
        episode,
        market,
        _make_mark(episode, market, [episode.anchor_price_sol]),
        isolated_settings(),
    )
    assert outcome.gross_return_fraction == pytest.approx(-0.9806)
    assert outcome.estimated_net_return_fraction is not None
    assert -1 < outcome.estimated_net_return_fraction < outcome.gross_return_fraction
    assert outcome.evidence["cost_model_version"] == "shadow_cost_v3"
    assert outcome.evidence["estimated_round_trip_impact_sol"] > 0
    assert outcome.estimated_fees_sol > 0
    assert outcome.estimated_slippage_sol > 0
    assert outcome.executable_sellability_verified is False

    collapsed = dict(market, price_sol=1e-30)
    collapse_outcome = ShadowResearchOutcome(horizon_minutes=1, target_at=now)
    _apply_market_outcome(
        collapse_outcome,
        episode,
        collapsed,
        _make_mark(episode, collapsed, [episode.anchor_price_sol]),
        isolated_settings(),
    )
    # A loss below -100% can remain valid when fixed network/priority costs exceed
    # the near-zero sale proceeds; it is not clamped away.
    assert collapse_outcome.estimated_net_return_fraction < -1


def test_extreme_gross_requires_both_anchor_and_mark_price_provenance_for_statistics() -> None:
    row = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=1.447,
        estimated_net_return_fraction=1.2,
        evidence={
            "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
            "mark_price_quality": "legacy_mark_price_provenance_unavailable",
        },
    )
    unverified = _outcome_summary([row])
    assert unverified["computed_net_estimate_count"] == 1
    assert unverified["net_estimate_sample_count"] == 0
    assert unverified["median_estimated_net_return_fraction"] is None
    assert unverified["unverified_extreme_gross_count"] == 1

    row.evidence["mark_price_quality"] = "native_quote_and_usd_sol_crosscheck_consistent"
    verified = _outcome_summary([row])
    assert verified["net_estimate_sample_count"] == 1
    assert verified["median_estimated_net_return_fraction"] == pytest.approx(1.2)
    assert verified["unverified_extreme_gross_count"] == 0


def test_very_large_gross_move_requires_chain_verified_prices_and_is_never_clamped() -> None:
    row = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=732_603_225.744186,
        estimated_net_return_fraction=732_603_225.7,
        evidence={
            "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
            "mark_price_quality": "native_quote_and_usd_sol_crosscheck_consistent",
        },
    )

    unverified = _outcome_summary([row])
    assert row.gross_return_fraction == pytest.approx(732_603_225.744186)
    assert unverified["raw_gross_observation_count"] == 1
    assert unverified["return_comparable_count"] == 0
    assert unverified["median_gross_return_fraction"] is None
    assert unverified["median_estimated_net_return_fraction"] is None
    assert unverified["unverified_100x_gross_count"] == 1

    row.evidence["anchor_price_quality"] = "pump_curve_account_and_mint_supply_verified_onchain"
    row.evidence["mark_price_quality"] = "pump_program_curve_and_mint_supply_verified_onchain"
    verified = _outcome_summary([row])
    assert verified["return_comparable_count"] == 1
    assert verified["median_gross_return_fraction"] == pytest.approx(732_603_225.744186)
    assert verified["median_estimated_net_return_fraction"] == pytest.approx(732_603_225.7)
    assert verified["unverified_100x_gross_count"] == 0


def test_100x_price_multiple_boundary_uses_return_ratio_correctly() -> None:
    evidence = {
        "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
        "mark_price_quality": "native_quote_and_usd_sol_crosscheck_consistent",
    }
    exactly_100x = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=99.0,
        estimated_net_return_fraction=98.0,
        evidence=dict(evidence),
    )
    above_100x = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=99.0001,
        estimated_net_return_fraction=98.0001,
        evidence=dict(evidence),
    )

    boundary_summary = _outcome_summary([exactly_100x])
    extreme_summary = _outcome_summary([above_100x])
    assert boundary_summary["return_comparable_count"] == 1
    assert boundary_summary["unverified_100x_gross_count"] == 0
    assert extreme_summary["return_comparable_count"] == 0
    assert extreme_summary["unverified_100x_gross_count"] == 1


def test_impossible_gross_loss_is_excluded_but_fee_loss_below_minus_100_percent_is_kept() -> None:
    evidence = {
        "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
        "mark_price_quality": "native_quote_and_usd_sol_crosscheck_consistent",
    }
    impossible = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=-1.01,
        estimated_net_return_fraction=-1.2,
        evidence=dict(evidence),
    )
    valid_zero_price = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=-1.0,
        estimated_net_return_fraction=-1.2,
        evidence=dict(evidence),
    )

    summary = _outcome_summary([impossible, valid_zero_price])
    assert impossible.gross_return_fraction == pytest.approx(-1.01)
    assert summary["invalid_gross_ratio_count"] == 1
    assert summary["return_comparable_count"] == 1
    assert summary["gross_return_sample_count"] == 1
    assert summary["median_gross_return_fraction"] == pytest.approx(-1.0)
    assert summary["median_estimated_net_return_fraction"] == pytest.approx(-1.2)


def test_dex_pool_timestamp_before_pump_create_anchor_is_excluded_from_comparisons() -> None:
    anchor_at = datetime(2026, 11, 24, 16, 20, tzinfo=UTC)
    pool_created_at = anchor_at - timedelta(days=96)
    episode = ShadowResearchEpisode(
        id="timestamp-conflict-episode",
        mint="11111111111111111111111111111111",
        strategy_id="discovery_baseline",
        episode_kind="discovery_baseline",
        observation_mode="forward_live",
        discovered_at=anchor_at,
        anchor_at=anchor_at,
        anchor_source="PumpPortal create reserves; normalized ratio",
    )
    outcome = ShadowResearchOutcome(
        episode_id=episode.id,
        horizon_minutes=1,
        status="observed",
        observed_at=anchor_at + timedelta(minutes=1),
        gross_return_fraction=0.5,
        estimated_net_return_fraction=0.4,
        evidence={
            "pair_created_at_ms": int(pool_created_at.timestamp() * 1000),
            "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
            "mark_price_quality": "usd_sol_conversion_consistent",
        },
    )

    summary = _outcome_summary([outcome], episodes_by_id={episode.id: episode})
    assert summary["timestamp_conflict_count"] == 1
    assert summary["return_integrity_status_counts"] == {"pool_predates_pump_launch_anchor": 1}
    assert summary["return_comparable_count"] == 0
    assert summary["median_gross_return_fraction"] is None
    assert summary["median_estimated_net_return_fraction"] is None


def test_cost_and_drawdown_summaries_exclude_unverified_price_outliers() -> None:
    checked = {
        "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
        "mark_price_quality": "usd_sol_conversion_consistent",
        "impact_model_in_domain": True,
    }
    valid = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=0.1,
        estimated_net_return_fraction=0.05,
        estimated_fees_sol=0.001,
        estimated_slippage_sol=0.002,
        max_drawdown_fraction=-0.03,
        evidence=dict(checked),
    )
    unverified = ShadowResearchOutcome(
        status="observed",
        gross_return_fraction=732_603_225.744186,
        estimated_net_return_fraction=0.0,
        estimated_fees_sol=9.7,
        estimated_slippage_sol=56.5,
        max_drawdown_fraction=-0.99,
        evidence={
            "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
            "mark_price_quality": "usd_sol_conversion_consistent",
            "impact_model_in_domain": True,
        },
    )

    summary = _outcome_summary([valid, unverified])
    assert summary["return_integrity_excluded_count"] == 1
    assert summary["cost_estimate_sample_count"] == 1
    assert summary["median_estimated_fees_sol"] == pytest.approx(0.001)
    assert summary["median_estimated_slippage_sol"] == pytest.approx(0.002)
    assert summary["median_sampled_drawdown_fraction"] == pytest.approx(-0.03)


def test_onchain_pump_curve_shadow_outcome_uses_curve_costs_and_keeps_sellability_unknown() -> None:
    now = datetime.now(UTC)
    validation = "pump_program_curve_and_mint_supply_verified_onchain"
    anchor_curve = {
        "status": "observed",
        "price_source_validation": validation,
        "account_owner_verified": True,
        "account_discriminator_verified": True,
        "mint_supply_crosscheck": "exact_match",
        "token_decimals": 6,
        "virtual_sol_reserves_raw": 30_000_000_000,
        "virtual_token_reserves_raw": 1_073_000_000_000_000,
        "real_sol_reserves_raw": 8_000_000_000,
        "initial_real_token_reserves_raw": 793_100_000_000_000,
    }
    mark_curve = {
        **anchor_curve,
        "virtual_sol_reserves_raw": 31_000_000_000,
        "virtual_token_reserves_raw": 1_050_000_000_000_000,
        "real_sol_reserves_raw": 8_400_000_000,
    }
    anchor_price = 30 / 1_073_000_000
    mark_price = 31 / 1_050_000_000
    episode = ShadowResearchEpisode(
        id="onchain-curve-episode",
        mint="11111111111111111111111111111111",
        fingerprint="onchain-curve-episode",
        strategy_id="discovery_baseline",
        episode_kind="discovery_baseline",
        observation_mode="forward_live",
        discovered_at=now - timedelta(minutes=2),
        anchor_at=now - timedelta(minutes=1),
        anchor_price_sol=anchor_price,
        anchor_liquidity_sol=8.0,
        features={
            "anchor_observation_quality": "pump_curve_account_and_mint_supply_verified_onchain",
            "anchor_observation": {"evidence": {"market_snapshot": {"pump_curve": anchor_curve}}},
        },
    )
    market = {
        "observed_at": now,
        "source": "Solana RPC Pump bonding-curve account",
        "price_sol": mark_price,
        "liquidity_sol": 8.4,
        "raw": {"price_source_validation": validation, "pump_curve": mark_curve},
    }
    mark = _make_mark(episode, market, [anchor_price])
    outcome = ShadowResearchOutcome(horizon_minutes=1, target_at=now)
    _apply_market_outcome(outcome, episode, market, mark, isolated_settings())

    assert outcome.gross_return_fraction > 0
    assert outcome.estimated_net_return_fraction is not None
    assert outcome.evidence["cost_model_version"] == "pump_curve_cp_v1"
    assert outcome.evidence["anchor_price_quality"] == (
        "pump_curve_account_and_mint_supply_verified_onchain"
    )
    assert outcome.evidence["mark_price_quality"] == validation
    assert outcome.executable_sellability_verified is False
    assert _outcome_summary([outcome])["net_estimate_sample_count"] == 1


def test_historical_feature_builder_does_not_join_mutable_latest_token_state() -> None:
    now = datetime.now(UTC)
    token = Token(
        mint="11111111111111111111111111111111",
        created_at=now - timedelta(minutes=10),
        score=98,
        liquidity_sol=900,
        unique_buyers=500,
        migrated=True,
        pool="raydium",
    )
    feature_data = build_features(
        token,
        {
            "opportunity": {"score": 42},
            "provider_market_metrics": {
                "liquidity_sol": 3.5,
                "window_volume_sol": 0.8,
                "migrated": False,
                "data_age_seconds": 12,
            },
        },
        {"verified": False, "blockers": ["Sellability is unverified"]},
        anchored_at=now,
    )
    assert feature_data["opportunity_score"] == 42
    assert feature_data["liquidity_sol"] == 3.5
    assert feature_data["unique_buyers"] is None
    assert feature_data["migrated"] is False
    assert feature_data["pool"] is None
    assert feature_data["token_age_seconds"] is None
    assert "no mutable current token state" in feature_data["feature_timestamp_basis"]


@pytest.mark.asyncio
async def test_rank_shortlist_and_comparison_use_only_pre_anchor_scores(tmp_path) -> None:
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'rank-compare.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    async with factory() as session:
        episodes = []
        configs = (
            ("rank-high", 82.0, now - timedelta(minutes=2), 0.1, -75),
            ("rank-low", 42.0, now - timedelta(minutes=2), -0.1, -75),
            ("rank-lookahead", 99.0, now + timedelta(seconds=1), 5.0, -75),
            ("rank-stale", 99.0, now - timedelta(minutes=22), 0.2, -21 * 60),
            ("rank-future-anchor", 100.0, now, 1.0, 60),
        )
        for fingerprint, score, feature_time, result, anchor_offset_seconds in configs:
            anchor_at = now + timedelta(seconds=anchor_offset_seconds)
            episode = ShadowResearchEpisode(
                fingerprint=fingerprint,
                mint=fingerprint + "11111111111111111111111111111111",
                strategy_id="discovery_baseline",
                episode_kind="discovery_baseline",
                observation_mode="forward_live",
                discovered_at=now - timedelta(minutes=2),
                signal_at=now - timedelta(minutes=2),
                anchor_at=anchor_at,
                anchor_source="test fixture only",
                anchor_price_sol=1e-8,
                strict_blockers=["Mandatory risk evidence missing"],
                features={
                    "opportunity_score": score,
                    "ranking_confidence": 0.75,
                    "ranking_dimensions": {"liquidity": {"available": True}},
                    "ranking_reasons_to_enter": ["liquidity evidence present"],
                    "ranking_missing_evidence": ["token sellability"],
                    "risk_classification": "UNKNOWN",
                    "feature_timestamp": feature_time.isoformat(),
                    "anchor_observation_quality": "provider_fields_cross_checked_not_chain_verified",
                },
            )
            session.add(episode)
            await session.flush()
            session.add(
                ShadowResearchOutcome(
                    episode_id=episode.id,
                    horizon_minutes=1,
                    target_at=episode.anchor_at + timedelta(minutes=1),
                    status="observed",
                    observed_at=episode.anchor_at + timedelta(minutes=1, seconds=5),
                    price_sol=1e-8 * (1 + result),
                    gross_return_fraction=result,
                    estimated_net_return_fraction=result,
                    liquidity_sol=10,
                    evidence={
                        "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
                        "mark_price_quality": "native_quote_and_usd_sol_crosscheck_consistent",
                    },
                )
            )
            episodes.append(episode)
        await session.commit()

        shortlist = await research_shortlist(session, limit=10, mode="forward_live")
        comparison = await research_rank_comparison(
            session, observation_mode="forward_live", minimum_score=70
        )

    assert shortlist["ranked_episode_count_with_pre_anchor_score"] == 3
    assert shortlist["fresh_ranked_episode_count"] == 2
    assert shortlist["stale_ranked_episode_count"] == 1
    assert shortlist["threshold_candidate_count"] == 1
    assert shortlist["stale_threshold_candidate_count"] == 1
    assert len(shortlist["entries"]) == 2
    assert shortlist["entries"][0]["opportunity_score"] == 82
    assert shortlist["entries"][0]["strict_entry_eligible"] is False
    assert shortlist["entries"][0]["missing_evidence"] == ["token sellability"]
    one_minute = comparison["horizons"][0]
    assert one_minute["all_discovery_baseline"]["sample_count"] == 4
    assert one_minute["scored_baseline"]["sample_count"] == 3
    assert one_minute["configured_threshold_ranked"]["sample_count"] == 2
    assert one_minute["median_net_difference_vs_scored_baseline"] is None
    assert one_minute["comparison_state"] == "insufficient_sample_for_comparison"
    await database.dispose()


@pytest.mark.asyncio
async def test_forward_sampler_uses_fresh_observation_and_marks_missed_window_unavailable(
    tmp_path,
) -> None:
    database = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'sampler.db').as_posix()}")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    mint = "11111111111111111111111111111111"
    async with factory() as session:
        episode = ShadowResearchEpisode(
            fingerprint="sample-episode",
            mint=mint,
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="forward_live",
            discovered_at=now - timedelta(minutes=2),
            signal_at=now - timedelta(minutes=2),
            anchor_at=now - timedelta(minutes=1, seconds=10),
            anchor_source="test fixture",
            anchor_price_sol=0.001,
            anchor_liquidity_sol=10,
            state="tracking",
        )
        session.add(episode)
        await session.flush()
        outcomes = []
        for minute in (1, 5, 15, 30, 60):
            row = ShadowResearchOutcome(
                episode_id=episode.id,
                horizon_minutes=minute,
                target_at=episode.anchor_at + timedelta(minutes=minute),
                status="pending",
            )
            outcomes.append(row)
            session.add(row)
        await session.commit()

    class FixtureMarketClient:
        async def token_markets(self, mints: list[str]) -> dict[str, dict]:
            assert mints == [mint]
            return {
                mint: {
                    "mint": mint,
                    "status": "observed",
                    "source": "test fixture only",
                    "observed_at": now.isoformat(),
                    "price_sol_estimate": 0.00105,
                    "liquidity_sol_estimate": 9.0,
                }
            }

    result = await sample_forward_research_once(
        session_factory=factory,
        market_client=FixtureMarketClient(),
        settings=isolated_settings(),
        now=now,
    )
    assert result["status"] == "completed"
    assert result["outcomes"] == 1

    async with factory() as session:
        saved = list(
            (
                await session.execute(
                    select(ShadowResearchOutcome).where(
                        ShadowResearchOutcome.episode_id == episode.id
                    )
                )
            ).scalars()
        )
        by_horizon = {row.horizon_minutes: row for row in saved}
        assert by_horizon[1].status == "observed"
        assert by_horizon[1].price_sol == 0.00105
        assert by_horizon[1].liquidity_sol == 9.0
        assert by_horizon[1].liquidity_change_fraction == pytest.approx(-0.1)
        assert by_horizon[1].executable_sellability_verified is False
        assert by_horizon[1].exit_feasibility == "liquidity_observed_sell_not_simulated"
        assert all(by_horizon[horizon].status == "pending" for horizon in (5, 15, 30, 60))
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0

    # A late run does not substitute an untimed later price for the missed one-minute mark.
    late = now + timedelta(minutes=1, seconds=46)
    async with factory() as session:
        late_episode = ShadowResearchEpisode(
            fingerprint="late-window-episode",
            mint=mint,
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="forward_live",
            discovered_at=late - timedelta(minutes=3),
            anchor_at=late - timedelta(minutes=2),
            anchor_price_sol=0.001,
            state="tracking",
        )
        session.add(late_episode)
        await session.flush()
        late_episode_id = late_episode.id
        for minute in (1, 5, 15, 30, 60):
            session.add(
                ShadowResearchOutcome(
                    episode_id=late_episode.id,
                    horizon_minutes=minute,
                    target_at=late_episode.anchor_at + timedelta(minutes=minute),
                    status="pending",
                )
            )
        await session.commit()
    result = await sample_forward_research_once(
        session_factory=factory,
        market_client=FixtureMarketClient(),
        settings=isolated_settings(),
        now=late,
    )
    assert result["missed"] >= 1
    async with factory() as session:
        saved_one = await session.scalar(
            select(ShadowResearchOutcome).where(
                ShadowResearchOutcome.episode_id == episode.id,
                ShadowResearchOutcome.horizon_minutes == 1,
            )
        )
        assert saved_one.status == "observed"
        missed_one = await session.scalar(
            select(ShadowResearchOutcome).where(
                ShadowResearchOutcome.horizon_minutes == 1,
                ShadowResearchOutcome.episode_id == late_episode_id,
            )
        )
        assert missed_one.status == "unavailable"
        assert await session.scalar(select(func.count()).select_from(Position)) == 0

    await database.dispose()


@pytest.mark.asyncio
async def test_forward_sampler_prioritizes_open_shadow_books_and_executes_fresh_stop(tmp_path):
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'open-book-monitor.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    open_mint = "11111111111111111111111111111141"
    backlog_mint = "11111111111111111111111111111142"
    async with factory() as session:
        session.add(
            ResearchPortfolioAccount(
                portfolio_id="A",
                starting_balance_sol=0.3,
                available_balance_sol=0.285,
                reserved_balance_sol=0.015,
                realized_pnl_sol=0.0,
                unrealized_pnl_sol=0.0,
                peak_equity_sol=0.3,
                max_drawdown_sol=0.0,
                consecutive_losses=0,
                limits={},
            )
        )
        session.add(
            ResearchPortfolioPosition(
                id="open-shadow-position",
                portfolio_id="A",
                source_position_id="open-shadow-source",
                mint=open_mint,
                strategy_id="momentum_heuristic",
                state="open",
                principal_sol=0.015,
                remaining_principal_sol=0.015,
                entry_fees_sol=0.0001,
                entry_price_sol=0.001,
                quantity=15.0,
                remaining_quantity=15.0,
                cost_basis_sol=0.0151,
                remaining_cost_basis_sol=0.0151,
                mark_price_sol=0.001,
                mark_liquidation_value_sol=0.014,
                entry_liquidity_sol=20.0,
                peak_price_sol=0.001,
                opened_at=now,
                evidence={"last_market_observed_at": now.isoformat()},
            )
        )
        session.add(
            ShadowResearchEpisode(
                fingerprint="older-unanchored-research-backlog",
                mint=backlog_mint,
                strategy_id="early_launch_momentum",
                episode_kind="strategy_signal",
                observation_mode="forward_live",
                discovered_at=now - timedelta(minutes=1),
                signal_at=now - timedelta(minutes=1),
                anchor_at=None,
                state="awaiting_price",
            )
        )
        await session.commit()

    class FixtureMarketClient:
        requested: list[str] = []

        async def token_markets(self, mints: list[str]) -> dict[str, dict]:
            self.requested = list(mints)
            return {
                open_mint: {
                    "mint": open_mint,
                    "status": "observed",
                    "source": "controlled monitoring fixture",
                    "observed_at": datetime.now(UTC).isoformat(),
                    "price_sol_estimate": 0.0007,
                    "liquidity_sol_estimate": 20.0,
                }
            }

    client = FixtureMarketClient()
    result = await sample_forward_research_once(
        session_factory=factory,
        market_client=client,
        settings=isolated_settings(),
        now=now,
        max_mints=1,
    )
    assert client.requested == [open_mint]
    assert result["open_book_positions_checked"] == 1
    assert result["open_book_exits"] == 1
    assert result["open_book_market_failures"] == 0
    async with factory() as session:
        position = await session.get(ResearchPortfolioPosition, "open-shadow-position")
        assert position.state == "closed"
        assert position.exit_reason == "stop_loss"
        assert position.evidence["last_market_source"] == "controlled monitoring fixture"
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
    await database.dispose()


@pytest.mark.asyncio
async def test_research_summary_and_realized_curve_use_isolated_paper_records(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'summary.db').as_posix()}")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api.settings, "initial_portfolio_sol", 1.0)
    now = datetime.now(UTC)
    async with factory() as session:
        session.add_all(
            [
                Position(
                    mint="paper-mint-a",
                    strategy_id="volume_acceleration",
                    mode="paper",
                    state="closed",
                    entry_cost_sol=0.05,
                    realized_pnl_sol=-0.01,
                    opened_at=now - timedelta(minutes=5),
                    closed_at=now - timedelta(minutes=4),
                ),
                Position(
                    mint="paper-mint-b",
                    strategy_id="volume_acceleration",
                    mode="paper",
                    state="closed",
                    entry_cost_sol=0.05,
                    realized_pnl_sol=0.02,
                    opened_at=now - timedelta(minutes=3),
                    closed_at=now - timedelta(minutes=2),
                ),
                Position(
                    mint="open-mint",
                    mode="paper",
                    state="open",
                    entry_cost_sol=0.05,
                    realized_pnl_sol=0,
                    opened_at=now,
                ),
                Position(
                    mint="other-mode-mint",
                    mode="live",
                    state="closed",
                    entry_cost_sol=0.05,
                    realized_pnl_sol=50,
                    opened_at=now - timedelta(minutes=2),
                    closed_at=now - timedelta(minutes=1),
                ),
            ]
        )
        forward_episode = ShadowResearchEpisode(
            fingerprint="forward-unavailable-count",
            mint="forward-unavailable-mint",
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="forward_live",
            discovered_at=now,
            anchor_at=now,
            state="complete",
        )
        historical_episode = ShadowResearchEpisode(
            fingerprint="historical-unavailable-count",
            mint="historical-unavailable-mint",
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="historical_replay",
            discovered_at=now,
            anchor_at=now,
            state="complete",
        )
        future_observed_episode = ShadowResearchEpisode(
            fingerprint="future-observed-time-window",
            mint="future-observed-mint",
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="forward_live",
            discovered_at=now,
            anchor_at=now,
            state="complete",
        )
        session.add_all([forward_episode, historical_episode, future_observed_episode])
        await session.flush()
        for episode in (forward_episode, historical_episode):
            session.add(
                ShadowResearchOutcome(
                    episode_id=episode.id,
                    horizon_minutes=1,
                    target_at=now + timedelta(minutes=1),
                    status="unavailable",
                )
            )
        session.add(
            ShadowResearchOutcome(
                episode_id=future_observed_episode.id,
                horizon_minutes=1,
                target_at=now + timedelta(minutes=1),
                observed_at=now + timedelta(minutes=2),
                status="observed",
                gross_return_fraction=0.2,
                estimated_net_return_fraction=0.1,
                evidence={
                    "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
                    "mark_price_quality": "usd_sol_conversion_consistent",
                },
            )
        )
        await session.commit()
        history = await api.performance_history(session)
        await session.close()
        async with factory() as fresh_session:
            summary = await api.research_dashboard_summary(fresh_session)

    assert history["data_available"] is True
    assert len(history["points"]) == 3
    assert history["points"][-1]["equity_sol"] == pytest.approx(1.01)
    assert history["points"][-1]["cumulative_realized_pnl_sol"] == pytest.approx(0.01)
    assert "unrealized returns excluded" in history["basis"]
    assert summary["strict_paper"]["mode"] == "strict_paper_only"
    assert summary["strict_paper"]["strict_gates_preserved"] is True
    assert summary["shadow_research"]["shadow_never_creates_orders"] is True
    assert summary["shadow_research"]["forward_unavailable_horizon_count"] == 1
    assert summary["shadow_research"]["historical_unavailable_horizon_count"] == 1
    assert summary["shadow_research"]["completed_observations"] == 0
    assert summary["shadow_research"]["raw_completed_observations"] == 1
    assert summary["shadow_research"]["invalid_horizon_timestamp_count"] == 1
    assert summary["capability_audit"]["strict_entry_possible_with_current_sources"] is False
    await database.dispose()


@pytest.mark.asyncio
async def test_research_summary_excludes_non_signal_evaluations_from_strategy_returns(
    tmp_path,
) -> None:
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'signal-summary.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    anchor_at = now - timedelta(minutes=10)
    target_at = anchor_at + timedelta(minutes=1)
    common_evidence = {
        "anchor_price_quality": "provider_fields_cross_checked_not_chain_verified",
        "mark_price_quality": "usd_sol_conversion_consistent",
        "gross_return_recomputed": True,
        "impact_model_in_domain": True,
    }
    async with factory() as session:
        baseline = ShadowResearchEpisode(
            fingerprint="summary-baseline",
            mint="summary-mint",
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="forward_live",
            discovered_at=anchor_at,
            anchor_at=anchor_at,
            state="complete",
        )
        evaluation = ShadowResearchEpisode(
            fingerprint="summary-non-signal-evaluation",
            mint="summary-mint",
            strategy_id="volume_acceleration",
            episode_kind="strategy_evaluation",
            observation_mode="forward_live",
            discovered_at=anchor_at,
            anchor_at=anchor_at,
            strategy_signal=False,
            state="complete",
        )
        signal = ShadowResearchEpisode(
            fingerprint="summary-real-signal",
            mint="summary-mint",
            strategy_id="volume_acceleration",
            episode_kind="strategy_signal",
            observation_mode="forward_live",
            discovered_at=anchor_at,
            signal_at=anchor_at,
            anchor_at=anchor_at,
            strategy_signal=True,
            state="complete",
        )
        session.add_all([baseline, evaluation, signal])
        await session.flush()
        for episode, gross, net in (
            (baseline, 0.10, 0.08),
            # This extreme is deliberately attached to a non-signal evaluation. It must
            # not appear in either the general discovery baseline or strategy returns.
            (evaluation, 9.00, 8.00),
            (signal, 0.20, 0.15),
        ):
            session.add(
                ShadowResearchOutcome(
                    episode_id=episode.id,
                    horizon_minutes=1,
                    target_at=target_at,
                    observed_at=target_at + timedelta(seconds=10),
                    status="observed",
                    gross_return_fraction=gross,
                    estimated_net_return_fraction=net,
                    evidence=common_evidence,
                )
            )
        await session.commit()

        summary = await research_summary(session)

    forward_baseline = summary["horizons"]["forward_live_1m"]
    strategy = summary["strategies"]["volume_acceleration"]
    forward_signal = strategy["results"]["forward_live_1m"]
    assert forward_baseline["sample_count"] == 1
    assert forward_baseline["computed_net_estimate_count"] == 1
    assert forward_baseline["median_estimated_net_return_fraction"] == pytest.approx(0.08)
    assert strategy["evaluation_episodes"] == 1
    assert strategy["forward_live_signal_episodes"] == 1
    assert strategy["signal_episodes_in_analysis_window"] == 1
    assert strategy["performance_basis"].startswith("actual strategy-signal episodes only")
    assert forward_signal["sample_count"] == 1
    assert forward_signal["computed_net_estimate_count"] == 1
    assert forward_signal["median_estimated_net_return_fraction"] == pytest.approx(0.15)
    assert summary["strategy_signal_completed_observations"] == 1
    assert summary["episode_counts_by_kind"]["forward_live_strategy_evaluations"] == 1
    assert summary["analytics_window_episode_count"] == 2
    await database.dispose()


@pytest.mark.asyncio
async def test_historical_replay_anchors_features_before_later_price_observation(tmp_path) -> None:
    database = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'replay.db').as_posix()}")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    mint = "11111111111111111111111111111111"
    anchor = datetime.now(UTC) - timedelta(minutes=10)
    async with factory() as session:
        # Deliberately set the current token row to later values. Historical features
        # must come from each persisted observation, not this mutable summary row.
        session.add(
            Token(
                mint=mint,
                created_at=anchor,
                score=99,
                liquidity_sol=999,
                unique_buyers=500,
                migrated=True,
                pool="raydium",
            )
        )
        session.add(
            ChainEvent(
                fingerprint="historical-create",
                mint=mint,
                event_type="create",
                observed_at=anchor,
            )
        )
        for index, (observed_at, price, liquidity, score, migrated) in enumerate(
            (
                (anchor, 0.001, 5.0, 42.0, False),
                (anchor + timedelta(minutes=1), 0.0011, 4.0, 77.0, True),
                (anchor + timedelta(minutes=5), 0.0012, 3.5, 88.0, True),
            )
        ):
            session.add(
                TokenObservation(
                    mint=mint,
                    event_fingerprint=f"historical-market-{index}",
                    source="persisted DexScreener snapshot",
                    event_type="market_snapshot",
                    observed_at=observed_at,
                    verification="provider_observed",
                    observed_values={
                        "mint": mint,
                        "status": "observed",
                        "observed_at": observed_at.isoformat(),
                        "price_sol_estimate": price,
                        "liquidity_sol_estimate": liquidity,
                    },
                    derived_metrics={
                        "opportunity": {"score": score},
                        "provider_market_metrics": {
                            "liquidity_sol": liquidity,
                            "window_volume_sol": 0.2,
                            "data_age_seconds": 0,
                            "migrated": migrated,
                        },
                    },
                )
            )
        await session.commit()

    result = await historical_replay_once(
        session_factory=factory,
        settings=isolated_settings(),
    )
    assert result["status"] == "completed"
    async with factory() as session:
        rows = await research_candidates(session, mode="historical_replay")
        baseline = next(row for row in rows if row["episode_kind"] == "discovery_baseline")
        assert baseline["features"]["opportunity_score"] == 42.0
        assert baseline["features"]["liquidity_sol"] == 5.0
        assert baseline["features"]["migrated"] is False
        one_minute = next(item for item in baseline["outcomes"] if item["horizon_minutes"] == 1)
        assert one_minute["status"] == "observed"
        assert one_minute["gross_return_fraction"] == pytest.approx(0.1)
        assert one_minute["liquidity_change_fraction"] == pytest.approx(-0.2)
        assert one_minute["executable_sellability_verified"] is False
        assert await session.scalar(select(func.count()).select_from(Position)) == 0
        assert await session.scalar(select(func.count()).select_from(TradeOrder)) == 0
    await database.dispose()
