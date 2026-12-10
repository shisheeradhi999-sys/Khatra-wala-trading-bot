from datetime import UTC, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter import engine as engine_module
from haise_hunter.bus import EventBus
from haise_hunter.config import Settings
from haise_hunter.engine import HunterEngine
from haise_hunter.models import Base, ChainEvent, ShadowResearchEpisode, TokenObservation


@pytest.mark.asyncio
async def test_persisted_event_callback_runs_after_commit_and_skips_duplicates(
    tmp_path, monkeypatch
) -> None:
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'crawler-events.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(engine_module, "SessionFactory", factory)

    hunter = HunterEngine(Settings(_env_file=None), EventBus())

    async def no_position_action(*_args, **_kwargs):
        return []

    monkeypatch.setattr(hunter.trader, "mark_and_manage", no_position_action)
    callback_observations = []

    async def after_commit(_raw: dict) -> None:
        async with factory() as session:
            event = await session.scalar(select(ChainEvent))
            callback_observations.append(event is not None)

    hunter.on_event_persisted = after_commit
    event = {
        "mint": "persistence-test-mint",
        "name": "Persistence test token",
        "symbol": "PTEST",
        "txType": "create",
        "_haise_received_at": datetime.now(UTC).isoformat(),
    }

    await hunter.handle_event(event)
    await hunter.handle_event(event)

    assert callback_observations == [True]
    await database.dispose()


@pytest.mark.asyncio
async def test_migration_triggers_risk_review_even_when_opportunity_score_is_low(
    tmp_path, monkeypatch
) -> None:
    from sqlalchemy import select

    from haise_hunter.models import Token, TokenObservation

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'migration-risk.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(engine_module, "SessionFactory", factory)
    hunter = HunterEngine(Settings(_env_file=None, min_opportunity_score=99), EventBus())

    async def no_position_action(*_args, **_kwargs):
        return []

    monkeypatch.setattr(hunter.trader, "mark_and_manage", no_position_action)
    calls = []

    async def inspect(_session, token, market_metrics=None):
        calls.append((token.mint, token.score))
        return {
            "verified": False,
            "risk_classification": "UNKNOWN",
            "risk_score": 100,
            "blockers": ["Mandatory source evidence is unavailable"],
            "warnings": [],
            "checks": {},
            "provenance": {},
        }

    monkeypatch.setattr(hunter.risk, "inspect", inspect)
    event = {
        "mint": "migration-risk-test-mint",
        "txType": "migration",
        "pool": "pump-amm",
        "_haise_received_at": datetime.now(UTC).isoformat(),
    }
    await hunter.handle_event(event)

    async with factory() as session:
        token = await session.scalar(select(Token).where(Token.mint == event["mint"]))
        observation = await session.scalar(
            select(TokenObservation).where(TokenObservation.mint == event["mint"])
        )
    assert calls and calls[0][0] == event["mint"]
    assert calls[0][1] < 99
    assert token.risk_state == "blocked"
    assert observation.risk_evidence["risk_classification"] == "UNKNOWN"
    await database.dispose()


@pytest.mark.asyncio
async def test_pumpportal_create_curve_is_persisted_as_derived_evidence(
    tmp_path, monkeypatch
) -> None:
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'pump-curve-evidence.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(engine_module, "SessionFactory", factory)
    hunter = HunterEngine(Settings(_env_file=None), EventBus())

    async def no_position_action(*_args, **_kwargs):
        return []

    monkeypatch.setattr(hunter.trader, "mark_and_manage", no_position_action)
    event = {
        "mint": "11111111111111111111111111111115",
        "name": "Curve evidence fixture",
        "symbol": "CURVE",
        "txType": "create",
        "pool": "pump",
        "vSolInBondingCurve": 30.05,
        "vTokensInBondingCurve": 1_070_000_000,
        "marketCapSol": 28.08,
        "solAmount": 0.05,
        "initialBuy": 1_700_000,
        "_haise_received_at": datetime.now(UTC).isoformat(),
    }
    await hunter.handle_event(event)
    async with factory() as session:
        observation = await session.scalar(
            select(TokenObservation).where(TokenObservation.mint == event["mint"])
        )
        episode = await session.scalar(
            select(ShadowResearchEpisode).where(
                ShadowResearchEpisode.mint == event["mint"],
                ShadowResearchEpisode.episode_kind == "discovery_baseline",
            )
        )
    assert observation is not None
    curve = observation.derived_metrics["pump_curve"]
    assert curve["status"] == "observed"
    assert curve["price_sol_estimate"] == pytest.approx(30.05 / 1_070_000_000)
    assert curve["liquidity_attestation"] is False
    assert curve["sellability_verified"] is False
    assert episode is not None
    assert episode.anchor_price_sol == pytest.approx(curve["price_sol_estimate"])
    assert episode.features["anchor_observation_quality"] == (
        "provider_fields_cross_checked_not_chain_verified"
    )
    await database.dispose()
