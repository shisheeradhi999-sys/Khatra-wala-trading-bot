from datetime import UTC, datetime, timedelta, timezone

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.models import (
    Base,
    PortfolioLedger,
    Position,
    PositionFill,
    ShadowResearchEpisode,
    ShadowResearchMark,
    Token,
    TokenObservation,
    TrackedWallet,
    TradeOrder,
)


@pytest.mark.asyncio
async def test_telegram_alerts_confirm_delivery_and_bound_critical_risk_noise(monkeypatch):
    import httpx

    import haise_hunter.telegram as telegram_module
    from haise_hunter.config import Settings
    from haise_hunter.telegram import TelegramControl

    delivered = []
    stored = {}

    async def get_value(key, default=None):
        return stored.get(key, default)

    async def set_value(key, value):
        stored[key] = value

    def handler(request):
        import json

        payload = json.loads(request.content)
        delivered.append(payload["text"])
        return httpx.Response(
            200,
            json={"ok": True, "result": {"message_id": 12, "chat": {"id": 42}}},
        )

    monkeypatch.setattr(telegram_module, "get_value", get_value)
    monkeypatch.setattr(telegram_module, "set_value", set_value)
    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="42",
        ),
        transport=httpx.MockTransport(handler),
    )

    assert await controller.notify("confirmed critical evidence", "critical-risk:mint-a")
    assert not await controller.notify("another blocked token", "critical-risk:mint-b")
    assert delivered == ["confirmed critical evidence"]
    assert any(key == "telegram_notify_category:critical-risk" for key in stored)


@pytest.mark.asyncio
async def test_telegram_trader_intelligence_commands_report_persisted_evidence_only(
    tmp_path, monkeypatch
):
    import haise_hunter.telegram as telegram_module
    from haise_hunter.config import Settings
    from haise_hunter.professional_research import seed_professional_knowledge
    from haise_hunter.telegram import TelegramControl

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'telegram-intelligence.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(telegram_module, "SessionFactory", factory)
    async with factory() as session:
        await seed_professional_knowledge(session)
        session.add(
            TrackedWallet(
                address="11111111111111111111111111111111",
                buy_count=2,
                sell_count=1,
                closed_trades=[],
            )
        )
        session.add(
            TokenObservation(
                mint="AyiwmjmSC3LoEgYfvRqFWccPsuRXbgTBgYyuDsAGpump",
                event_fingerprint="telegram-chart-snapshot",
                source="GeckoTerminal public API v2",
                event_type="technical_analysis_snapshot",
                observed_at=datetime.now(UTC),
                source_timestamp=datetime.now(UTC),
                observed_values={"timeframe": "1m"},
                field_status={"source_bars": 5},
                derived_metrics={
                    "timeframe": "1m",
                    "pattern_checks": {"doji": {"state": "detected"}},
                },
            )
        )
        await session.commit()

    class Client:
        def __init__(self):
            self.sent: list[str] = []

        async def post(self, _url, **kwargs):
            self.sent.append(kwargs["json"]["text"])

    controller = TelegramControl(Settings(_env_file=None, telegram_allowed_chat_ids="42"))
    client = Client()
    for command in ("/knowledge", "/smartmoney", "/charts", "/patterns", "/research"):
        await controller._handle_update(
            client,
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": 42, "type": "private"},
                    "from": {"id": 42},
                    "text": command,
                }
            },
        )
    assert "John Bollinger" in client.sent[0]
    assert "No wallet is ranked as profitable" in client.sent[1]
    assert "verified swap classifications=0" in client.sent[1]
    assert "realized P/L remain unavailable" in client.sent[1]
    assert "timeframe=1m bars=5" in client.sent[2]
    assert "doji" in client.sent[3]
    assert "completed_OHLCV_bars=0" in client.sent[4]
    await database.dispose()


@pytest.mark.asyncio
async def test_telegram_narrative_commands_dispatch_to_research_provider() -> None:
    from haise_hunter.config import Settings
    from haise_hunter.telegram import TelegramControl

    class Client:
        def __init__(self):
            self.sent: list[str] = []

        async def post(self, _url, **kwargs):
            self.sent.append(kwargs["json"]["text"])

    controller = TelegramControl(Settings(_env_file=None, telegram_allowed_chat_ids="42"))
    commands: list[str] = []

    async def provider(command: str) -> str:
        commands.append(command)
        return f"read-only narrative report for {command}"

    controller.narrative_command_provider = provider
    client = Client()
    for command in ("/narratives", "/catalysts", "/trending", "/narrativeedge", "/socialstatus"):
        await controller._handle_update(
            client,
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": 42, "type": "private"},
                    "from": {"id": 42},
                    "text": command,
                }
            },
        )
    assert commands == [
        "/narratives",
        "/catalysts",
        "/trending",
        "/narrativeedge",
        "/socialstatus",
    ]
    assert client.sent == [f"read-only narrative report for {command}" for command in commands]


@pytest.mark.asyncio
async def test_telegram_delivery_remains_confirmed_if_cooldown_persistence_fails(monkeypatch):
    import httpx

    import haise_hunter.telegram as telegram_module
    from haise_hunter.config import Settings
    from haise_hunter.telegram import TelegramControl

    delivered = []

    async def get_value(_key, default=None):
        return default

    async def set_value(_key, _value):
        raise RuntimeError("database unavailable")

    def handler(request):
        import json

        delivered.append(json.loads(request.content)["text"])
        return httpx.Response(
            200,
            json={"ok": True, "result": {"message_id": 13, "chat": {"id": 42}}},
        )

    monkeypatch.setattr(telegram_module, "get_value", get_value)
    monkeypatch.setattr(telegram_module, "set_value", set_value)
    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="42",
        ),
        transport=httpx.MockTransport(handler),
    )

    assert await controller.notify("confirmed critical evidence", "critical-risk:mint-a")
    assert not await controller.notify("another blocked token", "critical-risk:mint-b")
    assert delivered == ["confirmed critical evidence"]


@pytest.mark.asyncio
async def test_telegram_categories_and_quiet_hours_filter_routine_alerts(monkeypatch):
    import httpx

    import haise_hunter.telegram as telegram_module
    from haise_hunter.config import Settings
    from haise_hunter.telegram import TelegramControl

    delivered = []

    def handler(request):
        import json

        payload = json.loads(request.content)
        delivered.append(payload["text"])
        return httpx.Response(
            200,
            json={"ok": True, "result": {"message_id": 14, "chat": {"id": 42}}},
        )

    monkeypatch.setattr(telegram_module, "_is_telegram_quiet_time", lambda _hours: True)

    async def no_saved_cooldown(_key, default=""):
        return default

    async def ignore_saved_cooldown(_key, _value):
        return None

    monkeypatch.setattr(telegram_module, "get_value", no_saved_cooldown)
    monkeypatch.setattr(telegram_module, "set_value", ignore_saved_cooldown)
    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="42",
            telegram_notification_categories="research-watchlist",
            telegram_quiet_hours="22:00-07:00",
        ),
        transport=httpx.MockTransport(handler),
    )

    assert not await controller.notify("quiet research", "research-watchlist:mint-a")
    assert not await controller.notify("disabled summary", "hourly-paper-summary:hour")
    assert await controller.notify("urgent provider warning", "provider-warning:helius")
    monkeypatch.setattr(telegram_module, "_is_telegram_quiet_time", lambda _hours: False)
    assert await controller.notify("research alert", "research-watchlist:mint-b")
    assert delivered == ["urgent provider warning", "research alert"]


@pytest.mark.asyncio
async def test_daily_paper_summary_reconciles_realized_fills_and_separates_open_pnl(tmp_path):
    from haise_hunter import api

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'daily-summary.sqlite3').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    zone = timezone(timedelta(hours=11))
    now = datetime(2026, 11, 24, 12, 0, tzinfo=zone)
    today = now.replace(hour=8).astimezone(UTC)
    yesterday = today - timedelta(days=1)

    async with factory() as session:
        session.add_all(
            [
                PositionFill(
                    order_id="today-fill",
                    position_id="today-position",
                    mint="today-mint",
                    quantity=10,
                    proceeds_sol=0.03,
                    allocated_cost_basis_sol=0.015,
                    realized_pnl_sol=0.014,
                    fees_sol=0.001,
                    occurred_at=today,
                ),
                Position(
                    id="today-position",
                    mint="today-mint",
                    mode="paper",
                    state="closed",
                    entry_cost_sol=0.015,
                    realized_pnl_sol=0.014,
                    opened_at=today,
                    closed_at=today,
                ),
                Position(
                    id="earlier-loss-position",
                    mint="earlier-loss-mint",
                    mode="paper",
                    state="closed",
                    entry_cost_sol=0.02,
                    realized_pnl_sol=-0.02,
                    opened_at=yesterday - timedelta(hours=1),
                    closed_at=yesterday,
                ),
                PositionFill(
                    order_id="yesterday-fill",
                    position_id="old-position",
                    mint="old-mint",
                    quantity=5,
                    proceeds_sol=0.2,
                    allocated_cost_basis_sol=0.1,
                    realized_pnl_sol=0.1,
                    fees_sol=0.0,
                    occurred_at=yesterday,
                ),
                TradeOrder(
                    id="failed-today",
                    mint="failed-mint",
                    side="buy",
                    mode="paper",
                    status="paper_failed",
                    amount="0.01",
                    requested_at=today,
                ),
                PortfolioLedger(
                    mode="paper",
                    event_type="failed_transaction_fee",
                    amount_sol=-0.0002,
                    occurred_at=today,
                    details={"modeled": True},
                ),
                Position(
                    id="open-position",
                    mint="open-mint",
                    mode="paper",
                    state="open",
                    entry_cost_sol=0.03,
                    remaining_cost_basis_sol=0.02,
                    token_amount=100,
                    remaining_token_amount=75,
                    realized_pnl_sol=0.5,
                    unrealized_pnl_sol=1.0,
                    opened_at=today,
                ),
            ]
        )
        await session.commit()

    summary = await api.collect_daily_paper_summary(now=now, session_factory=factory)
    assert summary["local_date"] == "2026-11-24"
    assert summary["realized_pnl_sol"] == pytest.approx(0.014)
    assert summary["fill_fees_sol"] == pytest.approx(0.001)
    assert summary["failed_order_count"] == 1
    assert summary["modeled_failed_transaction_costs_sol"] == pytest.approx(0.0002)
    assert summary["open_position_count"] == 1
    assert summary["open_exposure_sol"] == pytest.approx(0.02)
    assert summary["unrealized_pnl_included"] is False
    assert summary["paper_order_count"] == 1
    assert summary["no_trade_reason"].startswith("Paper orders are recorded")
    assert summary["strict_performance"]["maximum_realized_drawdown_sol"] == pytest.approx(0.02)
    assert summary["strict_performance"]["maximum_realized_drawdown_fraction"] == pytest.approx(
        0.02
    )
    await engine.dispose()


def test_daily_paper_summary_time_uses_the_next_local_0900():
    from haise_hunter.api import next_local_paper_summary_time

    zone = timezone(timedelta(hours=11))
    before = datetime(2026, 11, 24, 8, 59, tzinfo=zone)
    after = datetime(2026, 11, 24, 9, 0, tzinfo=zone)

    assert next_local_paper_summary_time(before) == datetime(2026, 11, 24, 9, 0, tzinfo=zone)
    assert next_local_paper_summary_time(after) == datetime(2026, 11, 25, 9, 0, tzinfo=zone)


def test_hourly_paper_summary_time_uses_the_next_local_hour():
    from haise_hunter.api import next_local_hourly_summary_time

    zone = timezone(timedelta(hours=11))
    before = datetime(2026, 11, 24, 8, 59, tzinfo=zone)
    after = datetime(2026, 11, 24, 9, 0, tzinfo=zone)

    assert next_local_hourly_summary_time(before) == datetime(2026, 11, 24, 9, 0, tzinfo=zone)
    assert next_local_hourly_summary_time(after) == datetime(2026, 11, 24, 10, 0, tzinfo=zone)


@pytest.mark.asyncio
async def test_hourly_summary_reports_independent_balances_and_live_status_without_orders(
    tmp_path, monkeypatch
):
    from haise_hunter import api
    from haise_hunter.research_portfolios import initialize_research_portfolios

    engine = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'hourly-summary.sqlite3').as_posix()}"
    )
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    now = datetime(2026, 11, 24, 10, 34, tzinfo=timezone(timedelta(hours=11)))
    previous_hour_start = datetime(2026, 11, 23, 22, 0, tzinfo=UTC)
    async with factory() as session:
        await initialize_research_portfolios(session, api.settings)
        session.add(
            Token(
                mint="hourly-blocked-token",
                risk_state="blocked",
                last_event_at=previous_hour_start + timedelta(minutes=30),
            )
        )
        session.add(
            Token(
                mint="new-hour-blocked-token",
                risk_state="blocked",
                last_event_at=now.astimezone(UTC),
            )
        )
        episode = ShadowResearchEpisode(
            fingerprint="prior-completed-hour-signal",
            mint="hourly-research-mint",
            strategy_id="migration_momentum",
            episode_kind="strategy_signal",
            observation_mode="forward_live",
            discovered_at=previous_hour_start,
            signal_at=previous_hour_start,
            strategy_signal=True,
            strict_entry_eligible=False,
            created_at=previous_hour_start + timedelta(minutes=25),
        )
        session.add(episode)
        await session.flush()
        session.add(
            ShadowResearchMark(
                fingerprint="prior-hour-market-mark",
                episode_id=episode.id,
                source="controlled test fixture",
                observed_at=previous_hour_start + timedelta(minutes=45),
                price_sol=0.001,
            )
        )
        await session.commit()

    async def no_flag(_key, default=False):
        return default

    monkeypatch.setattr(api, "get_flag", no_flag)
    summary = await api.collect_hourly_paper_summary(now=now, session_factory=factory)
    assert summary["paper_only"] is True
    assert summary["live_trading_enabled"] is False
    assert [row["starting_balance_sol"] for row in summary["portfolio_books"]] == [
        0.3,
        0.6,
        1.0,
        1.0,
    ]
    assert all(row["open_positions"] == 0 for row in summary["portfolio_books"])
    assert summary["strict_paper"]["closed_trade_count"] == 0
    assert summary["research_episodes_last_hour"] == 1
    assert summary["strategy_signals_last_hour"] == 1
    assert summary["research_marks_last_hour"] == 1
    assert summary["research_episodes_sampled_last_hour"] == 1
    assert summary["blocked_tokens_updated_last_hour"] == 1
    assert summary["research_window_start"] == previous_hour_start.isoformat()
    assert summary["research_window_end"] == (previous_hour_start + timedelta(hours=1)).isoformat()
    await engine.dispose()


@pytest.mark.asyncio
async def test_provider_alert_monitor_notifies_only_on_state_transitions(monkeypatch):
    import asyncio

    from haise_hunter import api

    states = [
        {"helius": "unhealthy"},
        {"helius": "unhealthy"},
        {},
        {},
        {"helius": "unhealthy"},
    ]
    sent = []
    sent_three = asyncio.Event()

    def current_states():
        return states.pop(0) if states else {"helius": "unhealthy"}

    async def notify(message, dedupe_key):
        sent.append((message, dedupe_key))
        if len(sent) >= 3:
            sent_three.set()
        return True

    monkeypatch.setattr(api, "provider_alert_states", current_states)
    monkeypatch.setattr(api.telegram, "notify", notify)
    task = asyncio.create_task(api.telegram_provider_alert_monitor(interval_s=0.005))
    try:
        await asyncio.wait_for(sent_three.wait(), timeout=1.0)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert [key for _message, key in sent] == [
        "provider-warning:helius:unhealthy",
        "provider-recovery:helius:unhealthy",
        "provider-warning:helius:unhealthy",
    ]
    assert "no live trading is enabled" in sent[0][0].lower()
    assert "paper-only mode remains active" in sent[1][0].lower()
