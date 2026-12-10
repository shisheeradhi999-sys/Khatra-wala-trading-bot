import re

import httpx
import pytest

from haise_hunter.api import app


@pytest.mark.asyncio
async def test_health_endpoint_exposes_instance_identity_for_lifecycle_verification() -> None:
    import os
    from datetime import datetime

    from haise_hunter import api

    health = await api.health()

    assert health["status"] == "ok"
    assert health["service"] == "haise-ai-hunter-pro"
    assert health["pid"] == os.getpid()
    assert len(health["instance_id"]) == 32
    assert len(health["project_fingerprint"]) == 16
    assert datetime.fromisoformat(health["started_at"]).tzinfo is not None
    assert "last_lag_seconds" in health["event_loop"]
    assert set(health["control_auth"]) == {
        "configured",
        "dotenv_configured",
        "loaded_setting_matches_dotenv",
        "effective_token_matches_dotenv",
    }


@pytest.mark.asyncio
async def test_authenticated_resume_preserves_loss_counter_and_refuses_active_guards(
    monkeypatch,
) -> None:
    from fastapi import HTTPException

    from haise_hunter import api

    flags = {
        "killed": False,
        "reconcile_required": False,
        "consecutive_loss_shutdown": False,
    }
    changes = []

    async def get_flag(key: str, default: bool = False) -> bool:
        return flags.get(key, default)

    async def set_paused(value: bool, reason: str) -> None:
        changes.append((value, reason))

    async def reject_flag_write(*_args, **_kwargs) -> None:
        raise AssertionError("resume must not erase global loss-guard history")

    monkeypatch.setattr(api, "get_flag", get_flag)
    monkeypatch.setattr(api, "set_paused", set_paused)
    monkeypatch.setattr(api, "set_flag", reject_flag_write)

    assert await api.resume() == {"paused": False, "consecutive_loss_shutdown": False}
    assert changes == [(False, "authenticated_api_resume")]

    flags["consecutive_loss_shutdown"] = True
    with pytest.raises(HTTPException) as error:
        await api.resume()
    assert error.value.status_code == 409
    assert changes == [(False, "authenticated_api_resume")]


@pytest.mark.asyncio
async def test_dashboard_analytics_cache_coalesces_concurrent_reads() -> None:
    import asyncio
    import uuid

    from haise_hunter import api

    key = f"test:{uuid.uuid4().hex}"
    calls = 0

    async def build() -> dict[str, int]:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.02)
        return {"sample_count": 7}

    results = await asyncio.gather(*(api._cached_dashboard_analytics(key, build) for _ in range(8)))
    assert calls == 1
    assert all(item["sample_count"] == 7 for item in results)
    assert all(item["dashboard_cache"]["age_seconds"] >= 0 for item in results)
    api._dashboard_analytics_cache.pop(key, None)
    api._dashboard_analytics_locks.pop(key, None)


@pytest.mark.asyncio
async def test_dashboard_analytics_background_refresh_serves_warming_then_fresh(
    tmp_path, monkeypatch
) -> None:
    import asyncio
    import uuid

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'dashboard-cache.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    key = f"test-warm:{uuid.uuid4().hex}"
    calls = 0

    async def build() -> dict[str, int]:
        raise AssertionError("production cache warming should use the background builder")

    async def background_build(_session) -> dict[str, int]:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        return {"sample_count": 4}

    first = await api._cached_dashboard_analytics(
        key,
        build,
        background_build=background_build,
        warming_value={"sample_count": None},
    )
    assert first["dashboard_cache"]["status"] == "warming"
    task = api._dashboard_analytics_refresh_tasks[key]
    await task
    second = await api._cached_dashboard_analytics(key, build)
    assert calls == 1
    assert second["sample_count"] == 4
    assert second["dashboard_cache"]["status"] == "fresh"
    api._dashboard_analytics_cache.pop(key, None)
    api._dashboard_analytics_locks.pop(key, None)
    await database.dispose()


def test_control_auth_diagnostics_detect_startup_mismatch_without_disclosing_tokens(
    tmp_path,
) -> None:
    from pydantic import SecretStr

    from haise_hunter.control_auth import ControlTokenResolver

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=file-only-secret\n", encoding="utf-8")
    resolver = ControlTokenResolver(env_file)

    diagnostics = resolver.diagnostics(SecretStr("inherited-process-secret"))

    assert diagnostics == {
        "configured": True,
        "dotenv_configured": True,
        "loaded_setting_matches_dotenv": False,
        "effective_token_matches_dotenv": False,
    }
    assert "file-only-secret" not in repr(diagnostics)
    assert "inherited-process-secret" not in repr(diagnostics)


def test_control_auth_diagnostics_track_dotenv_rotation_without_disclosing_tokens(
    tmp_path,
) -> None:
    from pydantic import SecretStr

    from haise_hunter.control_auth import ControlTokenResolver

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=old-file-secret\n", encoding="utf-8")
    resolver = ControlTokenResolver(env_file)
    env_file.write_text("API_CONTROL_TOKEN=new-file-secret\n", encoding="utf-8")

    diagnostics = resolver.diagnostics(SecretStr("old-file-secret"))

    assert diagnostics == {
        "configured": True,
        "dotenv_configured": True,
        "loaded_setting_matches_dotenv": False,
        "effective_token_matches_dotenv": True,
    }
    assert "old-file-secret" not in repr(diagnostics)
    assert "new-file-secret" not in repr(diagnostics)


@pytest.mark.asyncio
async def test_event_loop_lag_monitor_records_a_scheduling_stall() -> None:
    import asyncio
    import time

    from haise_hunter import api

    task = asyncio.create_task(api.event_loop_lag_monitor(interval_s=0.01))
    try:
        await asyncio.sleep(0)
        time.sleep(0.06)
        await asyncio.sleep(0.02)
        assert api._event_loop_diagnostics["max_lag_seconds_recent"] >= 0.03
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_health_endpoint_stays_responsive_while_provider_probes_hang(monkeypatch) -> None:
    import asyncio

    from haise_hunter import api
    from haise_hunter.provider_health import ProviderHealthRegistry

    registry = ProviderHealthRegistry()
    monkeypatch.setattr(api, "provider_health", registry)
    monkeypatch.setattr(api, "PROVIDER_HEALTH_PROBE_TIMEOUT_S", 0.02)

    async def never_finishes(*_args, **_kwargs):
        await asyncio.Event().wait()

    monkeypatch.setattr(api.dexscreener_client, "token_market", never_finishes)
    monkeypatch.setattr(api.jupiter_quote_client, "round_trip", never_finishes)
    task = asyncio.create_task(api.market_provider_health_monitor())
    try:
        await asyncio.sleep(0)
        transport = httpx.ASGITransport(app=api.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            response = await asyncio.wait_for(client.get("/health"), timeout=0.25)
        assert response.status_code == 200
        assert response.json()["status"] == "ok"
        await asyncio.sleep(0.08)
        statuses = {item["name"]: item for item in registry.snapshot()}
        assert statuses["dexscreener"]["last_error_code"] == "timeout"
        assert statuses["jupiter"]["last_error_code"] == "timeout"
        assert not task.done()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_sensitive_read_endpoints_are_closed_without_control_token(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver

    monkeypatch.setattr(api.settings, "api_control_token", None)
    monkeypatch.setattr(
        api, "control_token_resolver", ControlTokenResolver(tmp_path / "no-control-token.env")
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/portfolio")
        observations = await client.get("/tokens/sensitive-mint/observations")
        windows = await client.get("/tokens/sensitive-mint/market-windows")
        detail = await client.get("/tokens/sensitive-mint")
        ranked = await client.get("/opportunities")
        events = await client.get("/events")
        configuration = await client.get("/configuration")
        provider_setup = await client.get("/configuration/setup")
        provider_setup_write = await client.post(
            "/configuration/setup", json={"helius_api_key": "must-not-save"}
        )
        telegram_test = await client.post("/configuration/telegram/test")
        strategy_data = await client.get("/strategies")
        performance_data = await client.get("/performance")
        backtest_data = await client.get("/backtest")
        audit = await client.get("/audit")
        shutdown = await client.post("/control/shutdown")
        provider_health = await client.get("/providers/health")
        knowledge = await client.get("/research/knowledge")
        candle_replay = await client.get("/research/candle-replay")
        market_refresh = await client.post("/market/enrich")
        technical_analysis = await client.get(
            "/tokens/11111111111111111111111111111111/technical-analysis"
        )
        risk_analysis = await client.post("/tokens/sensitive-mint/analyze-risk")
        wallet_remove = await client.delete("/wallets/11111111111111111111111111111111")
    assert response.status_code == 503
    assert response.json()["detail"] == "Control API disabled: configure API_CONTROL_TOKEN"
    assert observations.status_code == 503
    assert windows.status_code == 503
    assert detail.status_code == 503
    assert ranked.status_code == 503
    assert events.status_code == 503
    assert configuration.status_code == 503
    assert provider_setup.status_code == 503
    assert provider_setup_write.status_code == 503
    assert telegram_test.status_code == 503
    assert strategy_data.status_code == 503
    assert performance_data.status_code == 503
    assert backtest_data.status_code == 503
    assert audit.status_code == 503
    assert shutdown.status_code == 503
    assert provider_health.status_code == 503
    assert knowledge.status_code == 503
    assert candle_replay.status_code == 503
    assert market_refresh.status_code == 503
    assert technical_analysis.status_code == 503
    assert risk_analysis.status_code == 503
    assert wallet_remove.status_code == 503


@pytest.mark.asyncio
async def test_strategy_endpoint_reports_each_condition_as_pass_fail_or_unavailable(
    tmp_path,
) -> None:
    from datetime import UTC, datetime

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base, TokenObservation

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'strategy-diagnostics.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    async with factory() as session:
        session.add(
            TokenObservation(
                mint="diagnostic-mint",
                event_fingerprint="strategy-diagnostics-latest",
                source="test fixture",
                event_type="market_snapshot",
                observed_at=now,
                derived_metrics={
                    "strategies": {
                        "momentum_heuristic": {
                            "signal_detected": False,
                            "evaluation_status": "partial",
                            "condition_states": {
                                "volume_present": "passed",
                                "launch_age_known": "unavailable",
                                "buy_pressure": "failed",
                            },
                            "blockers": ["buy_pressure"],
                            "unavailable_conditions": ["launch_age_known"],
                        }
                    }
                },
            )
        )
        await session.commit()
        result = await api.strategies(limit=20, session=session, compact=True)

    diagnostics = result["diagnostics"]["momentum_heuristic"]
    assert result["evaluated_token_count"] == 1
    assert diagnostics["evaluation_count"] == 1
    assert diagnostics["partial_count"] == 1
    assert diagnostics["signal_count"] == 0
    assert diagnostics["conditions"]["volume_present"] == {
        "passed": 1,
        "failed": 0,
        "unavailable": 0,
    }
    assert diagnostics["conditions"]["buy_pressure"]["failed"] == 1
    assert diagnostics["conditions"]["launch_age_known"]["unavailable"] == 1
    await database.dispose()


@pytest.mark.asyncio
async def test_portfolio_rejects_wrong_token_and_accepts_rotated_env_token(
    tmp_path, monkeypatch
) -> None:
    from pydantic import SecretStr
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver
    from haise_hunter.models import Base

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=old-control-token\n", encoding="utf-8")
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("old-control-token"))

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'auth-rotation.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)

    async def override_get_session():
        async with factory() as session:
            yield session

    monkeypatch.setitem(api.app.dependency_overrides, api.get_session, override_get_session)
    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        rejected = await client.get(
            "/portfolio", headers={"Authorization": "Bearer wrong-control-token"}
        )
        before_rotation = await client.get(
            "/portfolio", headers={"Authorization": "Bearer old-control-token"}
        )
        env_file.write_text("API_CONTROL_TOKEN=new-control-token\n", encoding="utf-8")
        old_after_rotation = await client.get(
            "/portfolio", headers={"Authorization": "Bearer old-control-token"}
        )
        new_after_rotation = await client.get(
            "/portfolio", headers={"Authorization": "Bearer new-control-token"}
        )

    assert rejected.status_code == 401
    assert before_rotation.status_code == 200
    assert old_after_rotation.status_code == 401
    assert new_after_rotation.status_code == 200
    await database.dispose()


@pytest.mark.asyncio
async def test_telegram_test_endpoint_returns_actionable_sanitized_delivery_failure(
    tmp_path, monkeypatch
) -> None:
    from pydantic import SecretStr

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver

    env_file = tmp_path / "telegram-api.env"
    env_file.write_text("API_CONTROL_TOKEN=local-test-control\n", encoding="utf-8")
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("local-test-control"))
    monkeypatch.setattr(api.settings, "telegram_bot_token", SecretStr("private-test-bot-token"))
    monkeypatch.setattr(api.settings, "telegram_allowed_chat_ids", "123456")

    class TelegramStub:
        async def test_delivery(self):
            return {
                "delivered": False,
                "stage": "sendMessage",
                "failures": [
                    {
                        "http_status": 403,
                        "telegram_error_code": 403,
                        "reason": "The configured chat ID identifies the bot itself.",
                    }
                ],
            }

    monkeypatch.setattr(api, "telegram", TelegramStub())
    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/configuration/telegram/test",
            headers={"Authorization": "Bearer local-test-control"},
        )

    assert response.status_code == 502
    detail = response.json()["detail"]
    assert detail["stage"] == "sendMessage"
    assert detail["failures"][0]["http_status"] == 403
    assert "chat ID identifies the bot itself" in detail["failures"][0]["reason"]
    assert "private-test-bot-token" not in response.text


@pytest.mark.asyncio
async def test_missed_opportunity_route_parses_allowed_numeric_horizon_values(
    tmp_path, monkeypatch
):
    from pydantic import SecretStr
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver
    from haise_hunter.models import Base

    env_file = tmp_path / "missed-route.env"
    env_file.write_text("API_CONTROL_TOKEN=missed-route-control\n", encoding="utf-8")
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("missed-route-control"))
    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'missed-route.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)

    async def override_get_session():
        async with factory() as session:
            yield session

    monkeypatch.setitem(api.app.dependency_overrides, api.get_session, override_get_session)
    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        valid = await client.get(
            "/research/missed-opportunities?horizon_minutes=60",
            headers={"Authorization": "Bearer missed-route-control"},
        )
        invalid = await client.get(
            "/research/missed-opportunities?horizon_minutes=2",
            headers={"Authorization": "Bearer missed-route-control"},
        )

    assert valid.status_code == 200
    assert valid.json()["horizon_minutes"] == 60
    assert invalid.status_code == 422
    await database.dispose()


@pytest.mark.asyncio
async def test_telegram_notification_preferences_save_validated_local_settings(
    tmp_path, monkeypatch
):
    from pydantic import SecretStr

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=preferences-control\n", encoding="utf-8")
    monkeypatch.setattr(api, "_project_root", tmp_path)
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("preferences-control"))
    monkeypatch.delenv("TELEGRAM_NOTIFICATION_CATEGORIES", raising=False)
    monkeypatch.delenv("TELEGRAM_QUIET_HOURS", raising=False)
    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        saved = await client.post(
            "/configuration/telegram/preferences",
            headers={"Authorization": "Bearer preferences-control"},
            json={
                "categories": "research-watchlist,provider-warning",
                "quiet_hours": "22:00-07:00",
            },
        )
        invalid = await client.post(
            "/configuration/telegram/preferences",
            headers={"Authorization": "Bearer preferences-control"},
            json={"categories": "unknown-category", "quiet_hours": "not-a-time"},
        )

    assert saved.status_code == 200
    assert saved.json()["categories"] == "provider-warning,research-watchlist"
    assert saved.json()["quiet_hours"] == "22:00-07:00"
    assert saved.json()["restart_required"] is False
    saved_env = env_file.read_text()
    assert 'TELEGRAM_NOTIFICATION_CATEGORIES="provider-warning,research-watchlist"' in saved_env
    assert 'TELEGRAM_QUIET_HOURS="22:00-07:00"' in saved_env
    assert invalid.status_code == 422


@pytest.mark.asyncio
async def test_authenticated_shutdown_pauses_and_preserves_sqlite_state_after_restart(
    tmp_path, monkeypatch
) -> None:
    import asyncio
    import signal

    from pydantic import SecretStr
    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api, control
    from haise_hunter.control_auth import ControlTokenResolver
    from haise_hunter.models import Base, Position

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=shutdown-control-token\n", encoding="utf-8")
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("shutdown-control-token"))

    database_path = tmp_path / "shutdown-restart.db"
    database = create_async_engine(f"sqlite+aiosqlite:///{database_path.as_posix()}")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", factory)
    await control.initialize_controls()
    async with factory() as session:
        session.add(
            Position(
                mint="persisted-paper-mint",
                mode="paper",
                state="open",
                entry_cost_sol=0.02,
                token_amount=1000,
            )
        )
        await session.commit()

    raised_signals = []
    monkeypatch.setattr(api.signal, "raise_signal", lambda value: raised_signals.append(value))
    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        unauthorized = await client.post(
            "/control/shutdown", headers={"Authorization": "Bearer stale-token"}
        )
        shutdown = await client.post(
            "/control/shutdown",
            headers={"Authorization": "Bearer shutdown-control-token"},
        )
        await asyncio.sleep(0.3)

    assert unauthorized.status_code == 401
    assert shutdown.status_code == 200
    assert shutdown.json() == {"shutdown_requested": True, "paused": True}
    assert raised_signals == [signal.SIGINT]
    assert await control.get_flag("paused") is True

    await database.dispose()
    restarted_database = create_async_engine(f"sqlite+aiosqlite:///{database_path.as_posix()}")
    restarted_factory = async_sessionmaker(restarted_database, expire_on_commit=False)
    monkeypatch.setattr(control, "SessionFactory", restarted_factory)
    await control.initialize_controls()
    assert await control.get_flag("paused") is True
    async with restarted_factory() as session:
        position = await session.scalar(
            select(Position).where(Position.mint == "persisted-paper-mint")
        )
        assert position is not None
        assert position.entry_cost_sol == 0.02
    await restarted_database.dispose()


@pytest.mark.asyncio
async def test_market_windows_aggregate_persisted_receipt_time_events(tmp_path) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base, ChainEvent

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'market-windows.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime.now(UTC)
    async with factory() as session:
        session.add_all(
            [
                ChainEvent(
                    fingerprint="window-buy",
                    mint="window-mint",
                    event_type="buy",
                    observed_at=now - timedelta(seconds=10),
                    payload={"solAmount": 0.2, "traderPublicKey": "buyer"},
                ),
                ChainEvent(
                    fingerprint="window-sell",
                    mint="window-mint",
                    event_type="sell",
                    observed_at=now - timedelta(seconds=700),
                    payload={"solAmount": 0.1, "traderPublicKey": "seller"},
                ),
            ]
        )
        await session.commit()
        result = await api.token_market_windows("window-mint", 24, session)

    assert result["windows"]["1m"]["trade_count"] == 1
    assert result["windows"]["5m"]["volume_sol"] == 0.2
    assert result["windows"]["15m"]["trade_count"] == 2
    assert result["windows"]["requested_24h"]["trade_count"] == 2
    assert result["overall_completeness"].startswith("unknown")
    await engine.dispose()


@pytest.mark.asyncio
async def test_market_windows_distinguish_dex_provider_windows_from_unavailable_windows(
    tmp_path,
) -> None:
    from datetime import UTC, datetime

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base, TokenObservation

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'provider-windows.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    async with factory() as session:
        session.add(
            TokenObservation(
                mint="window-provider-mint",
                event_fingerprint="provider-window-snapshot",
                source="DexScreener tokens API",
                event_type="market_snapshot",
                observed_at=datetime.now(UTC),
                observed_values={
                    "status": "observed",
                    "volume": {"m5": {"usd": 0}, "h1": {"usd": 100}},
                    "transactions": {
                        "m5": {"buys": 0, "sells": 0},
                        "h1": {"buys": 3, "sells": 2},
                    },
                    "price_change_fraction": {"m5": 0, "h1": 0.05},
                },
            )
        )
        await session.commit()
        result = await api.token_market_windows("window-provider-mint", 24, session)

    assert result["provider_windows"]["1m"]["status"] == "not_provided_by_source"
    assert result["provider_windows"]["15m"]["transaction_count"] is None
    assert result["provider_windows"]["5m"]["transaction_count"] == 0
    assert result["provider_windows"]["5m"]["volume_usd"] == 0
    assert result["provider_windows"]["1h"]["transaction_count"] == 5
    assert result["provider_windows"]["1h"]["unique_buyers"] is None
    await database.dispose()


@pytest.mark.asyncio
async def test_recent_token_list_excludes_old_events_and_orders_by_recency(tmp_path) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base, Token

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'recent-tokens.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    now = datetime.now(UTC)
    async with factory() as session:
        session.add_all(
            [
                Token(mint="newest-token", last_event_at=now),
                Token(mint="older-token", last_event_at=now - timedelta(hours=2)),
                Token(mint="stale-token", last_event_at=now - timedelta(days=2)),
            ]
        )
        await session.commit()
        result = await api.tokens(10, 24, None, session)

    assert [row["mint"] for row in result] == ["newest-token", "older-token"]
    await database.dispose()


@pytest.mark.asyncio
async def test_opportunity_api_returns_explainable_score_and_unknown_risk(tmp_path) -> None:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base, Token

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'opportunities.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        session.add(
            Token(
                mint="opportunity-mint",
                risk_state="blocked",
                risk_evidence={
                    "verified": False,
                    "risk_classification": "UNKNOWN",
                    "risk_score": 100,
                    "blockers": ["Holder data unavailable"],
                },
            )
        )
        await session.commit()
        result = await api.opportunities(10, session)

    assert result[0]["token"]["mint"] == "opportunity-mint"
    assert 0 <= result[0]["opportunity"]["score"] <= 100
    assert result[0]["opportunity"]["risk_score"] == 100
    assert not result[0]["opportunity"]["entry_eligible"]
    assert "verified_risk_evidence" in result[0]["opportunity"]["missing_evidence"]
    await engine.dispose()


@pytest.mark.asyncio
async def test_dashboard_page_contains_no_private_data_and_is_served() -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/")
        script_match = re.search(r'<script[^>]+src="([^"]+\.js)"', response.text)
        style_match = re.search(r'<link[^>]+href="([^"]+\.css)"', response.text)
        assert script_match is not None
        assert style_match is not None
        script_response = await client.get(script_match.group(1))
        style_response = await client.get(style_match.group(1))
    assert response.status_code == 200
    assert "localStorage" not in response.text
    assert "live execution locked" in response.text.lower()
    assert script_response.status_code == 200
    assert style_response.status_code == 200
    assert "PAPER ONLY" in script_response.text
    assert (
        "Live trading, signing and transaction broadcasting are disabled." in script_response.text
    )
    assert "Emergency stop" in script_response.text
    assert "LIVE_TRADING_ENABLED=false" in script_response.text
    assert "BEGIN PRIVATE KEY" not in script_response.text
    assert "PRIVATE_KEY=" not in script_response.text


@pytest.mark.asyncio
async def test_backtest_endpoint_uses_persisted_observations_only(tmp_path) -> None:
    from datetime import UTC, datetime

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base, TokenObservation

    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'backtest.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        session.add(
            TokenObservation(
                mint="backtest-mint",
                event_fingerprint="backtest-fingerprint",
                source="fixture source record",
                event_type="buy",
                observed_at=datetime.now(UTC),
                observed_values={"solAmount": "0.1", "tokenAmount": "1000"},
                derived_metrics={"data_age_seconds": 0},
            )
        )
        await session.commit()
        result = await api.strategy_backtest(24, session)

    assert result["observations"] == 1
    assert result["price_observation_count"] == 1
    assert result["sample_status"] == "insufficient_sample"
    assert set(result["strategies"]) == set(api.engine.strategy_engine.STRATEGIES)
    await engine.dispose()


@pytest.mark.asyncio
async def test_dashboard_token_detail_and_audit_surfaces_include_evidence(tmp_path) -> None:
    from datetime import UTC, datetime

    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base, KillReviewAudit, Token, TokenObservation

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'dashboard-evidence.db').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        session.add(Token(mint="detail-mint", risk_state="blocked"))
        session.add(
            TokenObservation(
                mint="detail-mint",
                event_fingerprint="detail-event",
                source="test evidence source",
                event_type="create",
                observed_at=datetime.now(UTC),
                observed_values={"name": "Evidence token"},
                derived_metrics={"data_age_seconds": None},
            )
        )
        session.add(
            KillReviewAudit(
                entity_id=4,
                action="reviewed",
                previous_status="pending",
                new_status="false_positive",
                reviewer="test-admin",
                note="Evidence disproved the initial attribution.",
            )
        )
        await session.commit()
        detail = await api.token_detail("detail-mint", session)
        audit = await api.audit_log(10, session)

    assert detail["latest_observation"]["observed_values"]["name"] == "Evidence token"
    assert detail["latest_observation"]["source"] == "test evidence source"
    assert audit[0]["new_status"] == "false_positive"
    assert "disproved" in audit[0]["note"]
    await engine.dispose()


@pytest.mark.asyncio
async def test_configuration_api_only_exposes_secret_presence(monkeypatch) -> None:
    from pydantic import SecretStr

    from haise_hunter import api
    from haise_hunter.config import Settings

    secret_settings = Settings(
        _env_file=None,
        api_control_token=SecretStr("control-secret-value"),
        pumpportal_api_key=SecretStr("pumpportal-secret-value"),
        solana_rpc_url=SecretStr("https://rpc.example/?api-key=rpc-secret-value"),
        telegram_bot_token=SecretStr("telegram-secret-value"),
        token_risk_provider_api_key=SecretStr("risk-secret-value"),
        jupiter_api_key=SecretStr("jupiter-secret-value"),
    )
    monkeypatch.setattr(api, "settings", secret_settings)
    result = await api.safe_configuration()
    rendered = str(result)
    for secret in (
        "control-secret-value",
        "pumpportal-secret-value",
        "rpc-secret-value",
        "telegram-secret-value",
        "risk-secret-value",
        "jupiter-secret-value",
    ):
        assert secret not in rendered
    assert result["mode"]["live_trading_enabled"] is False
    assert result["data_sources"]["pumpportal_trade_stream_enabled"] is False
    assert result["data_sources"]["rugcheck_enabled"] is False


@pytest.mark.asyncio
async def test_kill_list_review_persists_audit_history(tmp_path) -> None:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from haise_hunter import api
    from haise_hunter.models import Base

    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'kill-audit.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        created = await api.add_kill_entry(
            api.KillEntryInput(
                entity_type="wallet",
                entity_value="public-wallet-address",
                reason="Observed confirmed drain with on-chain signature.",
                evidence=[{"signature": "public-signature", "event": "drain"}],
                confidence=0.95,
                source="manual chain review",
            ),
            session,
        )
        await api.review_kill_entry(
            created["id"],
            api.KillReviewInput(
                review_status="false_positive",
                review_note="Attribution was contradicted by transaction evidence.",
            ),
            session,
        )
        audit = await api.kill_list_audit(created["id"], session)
        assert [record["action"] for record in audit] == ["created", "reviewed"]
        assert audit[0]["new_status"] == "pending"
        assert audit[1]["previous_status"] == "pending"
        assert audit[1]["new_status"] == "false_positive"
        assert "contradicted" in audit[1]["note"]
    await engine.dispose()
