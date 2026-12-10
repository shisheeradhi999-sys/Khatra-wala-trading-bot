import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from haise_hunter.config import Settings
from haise_hunter.telegram import TelegramControl


def test_live_execution_remains_off_by_default() -> None:
    settings = Settings(_env_file=None)
    assert settings.live_trading_enabled is False
    assert settings.paper_trading is True
    assert settings.solana_keypair_json is None


def test_default_sqlite_path_is_absolute_and_anchored_to_project_root(monkeypatch) -> None:
    from pathlib import Path

    from sqlalchemy.engine import make_url

    monkeypatch.delenv("DATABASE_URL", raising=False)
    settings = Settings(_env_file=None)
    database_path = Path(make_url(settings.database_url).database)

    assert database_path.is_absolute()
    assert database_path == Path(__file__).resolve().parents[1] / "haise.db"


def test_live_execution_cannot_be_enabled_in_development_release() -> None:
    with pytest.raises(ValidationError, match="locked off"):
        Settings(_env_file=None, live_trading_enabled=True, paper_trading=False)


def test_risk_provider_transport_requires_https_and_probe_fits_trade_size() -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, token_risk_provider_url="http://risk.example/check")
    with pytest.raises(ValidationError):
        Settings(_env_file=None, risk_probe_amount_sol=0.1, max_position_sol=0.05)


def test_control_token_matching_requires_bearer_and_constant_time_value_check() -> None:
    from haise_hunter.api import control_token_matches

    assert control_token_matches("secret", "Bearer secret")
    assert control_token_matches("secret", "bearer secret")
    assert not control_token_matches("secret", "secret")
    assert not control_token_matches("secret", "Bearer wrong")
    assert not control_token_matches("secret", None)


def test_telegram_requires_allowed_private_chat_owner_by_default() -> None:
    controller = TelegramControl(Settings(_env_file=None, telegram_allowed_chat_ids="42"))
    assert controller.authorized("42", "42", "private")
    assert not controller.authorized("42", "99", "private")
    assert not controller.authorized("-100", "42", "group")


def test_telegram_group_requires_explicit_sender_allowlist() -> None:
    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_allowed_chat_ids="-1001",
            telegram_allowed_user_ids="7,8",
        )
    )
    assert controller.authorized("-1001", "7", "group")
    assert not controller.authorized("-1001", "9", "group")
    assert not controller.authorized("-1002", "7", "group")


def test_unauthorized_telegram_sender_cannot_run_control_command() -> None:
    controller = TelegramControl(
        Settings(_env_file=None, telegram_allowed_chat_ids="-1001", telegram_allowed_user_ids="7")
    )

    class Client:
        sent = []

        async def post(self, *_args, **_kwargs):
            self.sent.append(_kwargs.get("json"))

    client = Client()
    asyncio.run(
        controller._handle_update(
            client,
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": -1001, "type": "group"},
                    "from": {"id": 99},
                    "text": "/kill CONFIRM",
                }
            },
        )
    )
    assert client.sent == []
    assert controller.last_authorized_command is None


def test_authorized_telegram_kill_command_sets_both_guards(monkeypatch) -> None:
    import haise_hunter.telegram as telegram_module

    controller = TelegramControl(
        Settings(_env_file=None, telegram_allowed_chat_ids="-1001", telegram_allowed_user_ids="7")
    )
    changed = []

    async def set_flag(key: str, value: bool) -> None:
        changed.append((key, value))

    async def set_paused(value: bool, _reason: str) -> None:
        changed.append(("paused", value))

    monkeypatch.setattr(telegram_module, "set_flag", set_flag)
    monkeypatch.setattr(telegram_module, "set_paused", set_paused)

    class Client:
        sent = []

        async def post(self, *_args, **kwargs):
            self.sent.append(kwargs["json"])

    client = Client()
    asyncio.run(
        controller._handle_update(
            client,
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": -1001, "type": "group"},
                    "from": {"id": 7},
                    "text": "/kill CONFIRM",
                }
            },
        )
    )
    assert changed == [("paused", True), ("killed", True)]
    assert client.sent == [{"chat_id": "-1001", "text": "Emergency trading kill switch is active."}]
    assert controller.last_authorized_command == "/kill"
    assert controller.last_authorized_command_at is not None


def test_authorized_telegram_panic_alias_sets_both_guards(monkeypatch) -> None:
    import haise_hunter.telegram as telegram_module

    controller = TelegramControl(
        Settings(_env_file=None, telegram_allowed_chat_ids="42", telegram_allowed_user_ids="7")
    )
    changed = []

    async def set_flag(key: str, value: bool) -> None:
        changed.append((key, value))

    async def set_paused(value: bool, _reason: str) -> None:
        changed.append(("paused", value))

    monkeypatch.setattr(telegram_module, "set_flag", set_flag)
    monkeypatch.setattr(telegram_module, "set_paused", set_paused)

    class Client:
        async def post(self, *_args, **_kwargs):
            return None

    asyncio.run(
        controller._handle_update(
            Client(),
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": 42, "type": "private"},
                    "from": {"id": 7},
                    "text": "/panic@HunterBot CONFIRM",
                }
            },
        )
    )
    assert changed == [("paused", True), ("killed", True)]


def test_state_changing_telegram_commands_require_explicit_confirmation(monkeypatch) -> None:
    import haise_hunter.telegram as telegram_module

    controller = TelegramControl(
        Settings(_env_file=None, telegram_allowed_chat_ids="42", telegram_allowed_user_ids="7")
    )
    changed = []

    async def set_flag(key: str, value: bool) -> None:
        changed.append((key, value))

    async def set_paused(value: bool, _reason: str) -> None:
        changed.append(("paused", value))

    monkeypatch.setattr(telegram_module, "set_flag", set_flag)
    monkeypatch.setattr(telegram_module, "set_paused", set_paused)

    class Client:
        sent = []

        async def post(self, *_args, **kwargs):
            self.sent.append(kwargs["json"]["text"])

    client = Client()
    asyncio.run(
        controller._handle_update(
            client,
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": 42, "type": "private"},
                    "from": {"id": 7},
                    "text": "/panic",
                }
            },
        )
    )
    assert changed == []
    assert "/panic CONFIRM" in client.sent[0]
    asyncio.run(
        controller._handle_update(
            client,
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": 42, "type": "private"},
                    "from": {"id": 7},
                    "text": "/stop CONFIRM",
                }
            },
        )
    )
    assert changed == [("paused", True), ("killed", True)]


def test_telegram_resume_preserves_loss_history_and_respects_active_global_guard(
    monkeypatch,
) -> None:
    import haise_hunter.telegram as telegram_module

    flags = {"killed": False, "reconcile_required": False, "consecutive_loss_shutdown": False}
    changes = []
    controller = TelegramControl(
        Settings(_env_file=None, telegram_allowed_chat_ids="42", telegram_allowed_user_ids="7")
    )

    async def get_flag(key: str, default: bool = False) -> bool:
        return flags.get(key, default)

    async def set_flag(*_args, **_kwargs) -> None:
        raise AssertionError("resume must not clear loss shutdown state or counters")

    async def set_paused(value: bool, reason: str) -> None:
        changes.append((value, reason))

    monkeypatch.setattr(telegram_module, "get_flag", get_flag)
    monkeypatch.setattr(telegram_module, "set_flag", set_flag)
    monkeypatch.setattr(telegram_module, "set_paused", set_paused)

    class Client:
        sent = []

        async def post(self, *_args, **kwargs):
            self.sent.append(kwargs["json"]["text"])

    client = Client()

    async def command():
        await controller._handle_update(
            client,
            "https://telegram.invalid/botTOKEN",
            {
                "message": {
                    "chat": {"id": 42, "type": "private"},
                    "from": {"id": 7},
                    "text": "/resume CONFIRM",
                }
            },
        )

    import asyncio

    asyncio.run(command())
    assert changes == [(False, "authorized_telegram_resume")]
    assert client.sent[-1] == "Trading resumed."

    flags["consecutive_loss_shutdown"] = True
    asyncio.run(command())
    assert changes == [(False, "authorized_telegram_resume")]
    assert "consecutive-loss guard" in client.sent[-1]


def test_telegram_read_commands_return_paper_only_data(monkeypatch, tmp_path) -> None:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    import haise_hunter.telegram as telegram_module
    from haise_hunter.models import Base, Position, Token

    async def run() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'telegram.db').as_posix()}")
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        monkeypatch.setattr(telegram_module, "SessionFactory", factory)
        async with factory() as session:
            session.add_all(
                [
                    Token(
                        mint="verified-mint-public",
                        symbol="VERIFIED",
                        score=88,
                        risk_state="verified",
                        status="candidate",
                    ),
                    Position(
                        mint="open-mint-public",
                        mode="paper",
                        state="open",
                        entry_cost_sol=0.01,
                        unrealized_pnl_sol=-0.001,
                    ),
                ]
            )
            await session.commit()
        controller = TelegramControl(
            Settings(_env_file=None, initial_portfolio_sol=1, telegram_allowed_chat_ids="42")
        )

        async def provider_status():
            return {
                "providers": [{"name": "pumpportal", "health_state": "healthy"}],
                "rpc": {"providers": [{"provider": "primary", "healthy": True}]},
            }

        controller.provider_status = provider_status

        class Client:
            sent = []

            async def post(self, *_args, **kwargs):
                self.sent.append(kwargs["json"]["text"])

        client = Client()
        update = {
            "message": {
                "chat": {"id": 42, "type": "private"},
                "from": {"id": 42},
                "text": "/opportunities",
            }
        }
        await controller._handle_update(client, "https://telegram.invalid/botTOKEN", update)
        update["message"]["text"] = "/positions"
        await controller._handle_update(client, "https://telegram.invalid/botTOKEN", update)
        update["message"]["text"] = "/balance"
        await controller._handle_update(client, "https://telegram.invalid/botTOKEN", update)
        update["message"]["text"] = "/providers"
        await controller._handle_update(client, "https://telegram.invalid/botTOKEN", update)
        update["message"]["text"] = "/settings"
        await controller._handle_update(client, "https://telegram.invalid/botTOKEN", update)
        controller._command_times.clear()
        update["message"]["text"] = "/alerts"
        await controller._handle_update(client, "https://telegram.invalid/botTOKEN", update)
        assert "No fresh timestamped research candidates" in client.sent[0]
        assert "open-mint" in client.sent[1]
        assert "Independent virtual research books" in client.sent[2]
        assert "no wallet queried" in client.sent[2]
        assert "pumpportal: healthy" in client.sent[3]
        assert "live trading=False" in client.sent[4]
        assert "configured recipients=1" in client.sent[5]
        assert "categories=*" in client.sent[5]
        assert "quiet hours=disabled" in client.sent[5]
        await engine.dispose()

    asyncio.run(run())


def test_telegram_polling_restores_persisted_update_offset(monkeypatch) -> None:
    import haise_hunter.telegram as telegram_module

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="42",
        )
    )
    seen = {}

    async def get_value(_key: str, default: str | None = None) -> str:
        return "91"

    async def set_value(key: str, value: str) -> None:
        seen[key] = value

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {"result": []}

    class Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def get(self, _url, params):
            seen["requested_offset"] = params["offset"]
            controller.running = False
            return Response()

    monkeypatch.setattr(telegram_module, "get_value", get_value)
    monkeypatch.setattr(telegram_module, "set_value", set_value)
    monkeypatch.setattr(telegram_module.httpx, "AsyncClient", lambda **_kwargs: Client())
    asyncio.run(controller.run())
    assert seen["requested_offset"] == 91


def test_telegram_polling_exposes_safe_conflict_diagnostics(monkeypatch) -> None:
    import asyncio

    import httpx

    import haise_hunter.telegram as telegram_module

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="fake-sensitive-token-value",
            telegram_allowed_chat_ids="42",
        ),
        transport=httpx.MockTransport(
            lambda _request: httpx.Response(
                409,
                json={
                    "ok": False,
                    "error_code": 409,
                    "description": "Conflict: terminated by another getUpdates request",
                },
            )
        ),
    )

    async def get_value(_key: str, default: str | None = None) -> str:
        return default or "0"

    async def stop_after_failure(_seconds: float) -> None:
        controller.running = False

    monkeypatch.setattr(telegram_module, "get_value", get_value)
    monkeypatch.setattr(telegram_module.asyncio, "sleep", stop_after_failure)
    asyncio.run(controller.run())

    assert controller.last_poll_http_status == 409
    assert controller.last_poll_api_error_code == 409
    reason = controller.last_poll_error_reason or ""
    assert "another active getupdates poller" in reason.lower()
    assert "fake-sensitive-token-value" not in reason


@pytest.mark.asyncio
async def test_telegram_alerts_send_only_to_configured_chats_and_are_rate_limited(
    monkeypatch,
) -> None:
    import json

    import httpx

    requests = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        body = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "ok": True,
                "result": {"message_id": 12, "chat": {"id": body["chat_id"]}},
            },
        )

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="20,10",
            telegram_alerts_enabled=True,
        ),
        transport=httpx.MockTransport(handler),
    )

    async def no_saved_cooldown(_key, default=""):
        return default

    async def ignore_saved_cooldown(_key, _value):
        return None

    monkeypatch.setattr("haise_hunter.telegram.get_value", no_saved_cooldown)
    monkeypatch.setattr("haise_hunter.telegram.set_value", ignore_saved_cooldown)
    assert await controller.notify("read-only paper alert", "research-watchlist:mint")
    assert not await controller.notify("duplicate alert", "research-watchlist:mint")
    assert len(requests) == 2
    assert all(request.url.path.endswith("/sendMessage") for request in requests)
    assert {json.loads(request.content)["chat_id"] for request in requests} == {"10", "20"}
    assert controller.last_delivery_at is not None
    assert controller.last_notify_status == "suppressed_in_memory_cooldown"
    assert (
        controller.notification_status("research-watchlist:mint") == "suppressed_in_memory_cooldown"
    )


@pytest.mark.asyncio
async def test_first_long_cooldown_telegram_alert_is_not_blocked_by_low_process_uptime(
    monkeypatch,
) -> None:
    import json

    import httpx

    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        return httpx.Response(
            200,
            json={"ok": True, "result": {"message_id": 1, "chat": {"id": body["chat_id"]}}},
        )

    async def no_saved_cooldown(_key, default=""):
        return default

    async def ignore_saved_cooldown(_key, _value):
        return None

    monkeypatch.setattr("haise_hunter.telegram.time.monotonic", lambda: 10.0)
    monkeypatch.setattr("haise_hunter.telegram.get_value", no_saved_cooldown)
    monkeypatch.setattr("haise_hunter.telegram.set_value", ignore_saved_cooldown)
    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="42",
            telegram_alerts_enabled=True,
        ),
        transport=httpx.MockTransport(handler),
    )

    assert await controller.notify("paper-only training update", "training:first-alert")
    assert controller.notification_status("training:first-alert") == "delivered"


@pytest.mark.asyncio
async def test_telegram_alert_requires_upstream_destination_confirmation() -> None:
    import httpx

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="42",
            telegram_alerts_enabled=True,
        ),
        transport=httpx.MockTransport(
            lambda _request: httpx.Response(200, json={"ok": True, "result": {"message_id": 9}})
        ),
    )
    assert not await controller.notify(
        "paper alert", "research-watchlist:missing-chat-confirmation"
    )
    assert controller.last_delivery_at is None
    assert controller.last_notify_status == "destination_unconfirmed"
    assert (
        controller.notification_status("research-watchlist:missing-chat-confirmation")
        == "destination_unconfirmed"
    )


@pytest.mark.asyncio
async def test_telegram_alert_is_not_marked_delivered_when_bot_api_returns_ok_false() -> None:
    import httpx

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_allowed_chat_ids="42",
            telegram_alerts_enabled=True,
        ),
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, json={"ok": False})),
    )
    assert not await controller.notify(
        "read-only test alert", "research-watchlist:delivery-failure-case"
    )
    assert controller.last_notify_status == "upstream_unconfirmed"


@pytest.mark.asyncio
async def test_telegram_test_validates_getme_and_confirms_sendmessage_chat() -> None:
    import json

    import httpx

    requests = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("/getMe"):
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "result": {"id": 999, "is_bot": True, "username": "safe_test_bot"},
                },
            )
        body = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "ok": True,
                "result": {
                    "message_id": 77,
                    "chat": {"id": body["chat_id"], "type": "private"},
                },
            },
        )

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="telegram-test-secret",
            telegram_allowed_chat_ids="42",
            telegram_allowed_user_ids="42",
        ),
        transport=httpx.MockTransport(handler),
    )
    result = await controller.test_delivery()

    assert result["delivered"] is True
    assert result["recipient_count"] == result["delivered_count"] == 1
    assert result["bot_username"] == "safe_test_bot"
    assert [request.url.path.rsplit("/", 1)[-1] for request in requests] == [
        "getMe",
        "sendMessage",
    ]
    assert "telegram-test-secret" not in repr(result)
    assert "42" not in repr(result)


@pytest.mark.asyncio
async def test_telegram_test_reports_bot_self_chat_as_actionable_and_sanitized() -> None:
    import httpx

    requests = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={"ok": True, "result": {"id": 999, "is_bot": True, "username": "safe_test_bot"}},
        )

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="telegram-test-secret",
            telegram_allowed_chat_ids="999",
            telegram_allowed_user_ids="42",
        ),
        transport=httpx.MockTransport(handler),
    )
    result = await controller.test_delivery()

    assert result["delivered"] is False
    assert result["stage"] == "sendMessage"
    assert "bot's own ID" in result["reason"]
    assert len(requests) == 1
    assert "telegram-test-secret" not in repr(result)


@pytest.mark.asyncio
async def test_telegram_test_maps_send_failure_without_echoing_raw_api_text() -> None:
    import httpx

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/getMe"):
            return httpx.Response(
                200, json={"ok": True, "result": {"id": 999, "username": "safe_bot"}}
            )
        return httpx.Response(
            403,
            json={
                "ok": False,
                "error_code": 403,
                "description": "Forbidden: the bot can't send messages to the bot",
            },
        )

    controller = TelegramControl(
        Settings(
            _env_file=None,
            telegram_bot_token="telegram-test-secret",
            telegram_allowed_chat_ids="42",
        ),
        transport=httpx.MockTransport(handler),
    )
    result = await controller.test_delivery()

    assert result["delivered"] is False
    assert result["failures"][0]["telegram_error_code"] == 403
    assert "bot itself" in result["failures"][0]["reason"]
    assert "Forbidden" not in repr(result)
    assert "telegram-test-secret" not in repr(result)


def test_telegram_scanner_risks_strategies_wallets_top_and_portfolio(tmp_path, monkeypatch) -> None:
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    import haise_hunter.telegram as telegram_module
    from haise_hunter.models import (
        Base,
        ResearchPortfolioAccount,
        ResearchPortfolioPosition,
        ShadowResearchEpisode,
        Token,
        TokenObservation,
        TrackedWallet,
    )
    from haise_hunter.research_portfolios import initialize_research_portfolios

    async def run() -> None:
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{(tmp_path / 'telegram-extended.db').as_posix()}"
        )
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        monkeypatch.setattr(telegram_module, "SessionFactory", factory)
        research_snapshot_at = datetime.now(UTC)
        async with factory() as session:
            await initialize_research_portfolios(session, Settings(_env_file=None))
            session.add_all(
                [
                    Token(
                        mint="top-mint-address",
                        symbol="TOP",
                        score=91,
                        risk_state="verified",
                        risk_evidence={"risk_classification": "LOW"},
                        status="candidate",
                    ),
                    Token(
                        mint="risk-mint-address",
                        symbol="RISK",
                        risk_state="blocked",
                        risk_evidence={
                            "risk_classification": "UNKNOWN",
                            "blockers": ["Holder data unavailable"],
                        },
                        status="blocked",
                    ),
                    TokenObservation(
                        mint="top-mint-address",
                        event_fingerprint="telegram-strategy-event",
                        source="PumpPortal WebSocket",
                        event_type="buy",
                        derived_metrics={
                            "strategies": {"volume_acceleration": {"signal_detected": True}}
                        },
                    ),
                    ShadowResearchEpisode(
                        fingerprint="telegram-strategy-evaluation",
                        mint="top-mint-address",
                        strategy_id="volume_acceleration",
                        episode_kind="strategy_evaluation",
                        observation_mode="forward_live",
                        discovered_at=datetime.now(UTC),
                        signal_at=datetime.now(UTC),
                        strategy_signal=False,
                    ),
                    ShadowResearchEpisode(
                        fingerprint="telegram-research-shortlist",
                        mint="top-mint-address",
                        strategy_id="discovery_baseline",
                        episode_kind="discovery_baseline",
                        observation_mode="forward_live",
                        discovered_at=research_snapshot_at,
                        anchor_at=research_snapshot_at,
                        anchor_price_sol=0.001,
                        strict_blockers=["mandatory sellability evidence unavailable"],
                        features={
                            "opportunity_score": 91.0,
                            "ranking_confidence": 0.8,
                            "ranking_score_kind": "deterministic evidence rank",
                            "feature_timestamp": research_snapshot_at.isoformat(),
                            "ranking_missing_evidence": ["sellability"],
                            "risk_classification": "UNKNOWN",
                        },
                    ),
                    TrackedWallet(address="tracked-wallet-address"),
                ]
            )
            account_a = await session.get(ResearchPortfolioAccount, "A")
            account_b = await session.get(ResearchPortfolioAccount, "B")
            assert account_a is not None and account_b is not None
            account_a.available_balance_sol = 0.32
            account_a.realized_pnl_sol = 0.02
            account_b.available_balance_sol = 0.57
            account_b.reserved_balance_sol = 0.03
            account_b.unrealized_pnl_sol = 0.0028
            session.add_all(
                [
                    ResearchPortfolioPosition(
                        id="telegram-closed-research-position",
                        portfolio_id="A",
                        source_position_id="telegram-closed-source",
                        mint="closed-research-mint",
                        strategy_id="volume_acceleration",
                        state="closed",
                        principal_sol=0.015,
                        remaining_principal_sol=0.0,
                        entry_fees_sol=0.0001,
                        entry_price_sol=0.001,
                        quantity=15.0,
                        remaining_quantity=0.0,
                        cost_basis_sol=0.0151,
                        remaining_cost_basis_sol=0.0,
                        realized_pnl_sol=0.02,
                        opened_at=research_snapshot_at - timedelta(minutes=2),
                        closed_at=research_snapshot_at - timedelta(minutes=1),
                    ),
                    ResearchPortfolioPosition(
                        id="telegram-open-research-position",
                        portfolio_id="B",
                        source_position_id="telegram-open-source",
                        mint="open-research-mint",
                        strategy_id="volume_acceleration",
                        state="open",
                        principal_sol=0.03,
                        remaining_principal_sol=0.03,
                        entry_fees_sol=0.0002,
                        entry_price_sol=0.001,
                        quantity=30.0,
                        remaining_quantity=30.0,
                        cost_basis_sol=0.0302,
                        remaining_cost_basis_sol=0.0302,
                        mark_price_sol=0.0011,
                        mark_liquidation_value_sol=0.033,
                        entry_liquidity_sol=20.0,
                        peak_price_sol=0.0011,
                        opened_at=research_snapshot_at,
                        evidence={"sellability_verified": False},
                    ),
                ]
            )
            await session.commit()
        controller = TelegramControl(Settings(_env_file=None, telegram_allowed_chat_ids="42"))

        async def scanner_status():
            return {
                "connected": False,
                "queued_events": 2,
                "subscriptions": 4,
                "trade_stream_enabled": False,
            }

        controller.scanner_status = scanner_status

        class Client:
            def __init__(self):
                self.sent = []

            async def post(self, _url, **kwargs):
                self.sent.append(kwargs["json"])

        async def send(ctrl, client, command: str) -> None:
            await ctrl._handle_update(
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

        client = Client()
        for command in ("/scanner", "/risks", "/strategies", "/wallets", "/top"):
            await send(controller, client, command)
        assert "queued=2" in client.sent[0]["text"]
        assert "UNKNOWN" in client.sent[1]["text"]
        assert "volume_acceleration: evaluations=1, signals=0" in client.sent[2]["text"]
        assert "insufficient evidence" in client.sent[2]["text"]
        assert "tracked-wa" in client.sent[3]["text"]
        assert "top-mint-add" in client.sent[4]["text"]
        assert "score=91.0/100" in client.sent[4]["text"]
        assert "not trade-qualified" in client.sent[4]["text"]
        controller._command_times.clear()
        await send(controller, client, "/missed")
        assert "No integrity-checked 60m discovery marks" in client.sent[5]["text"]
        for command in ("/positions", "/profit", "/strategies", "/report"):
            controller._command_times.clear()
            await send(controller, client, command)
        assert "Experimental shadow" in client.sent[6]["text"]
        assert "sellability=unverified" in client.sent[6]["text"]
        assert "Experimental shadow books (hypothetical)" in client.sent[7]["text"]
        assert "A equity=0.32000 SOL" in client.sent[7]["text"]
        assert "volume_acceleration" in client.sent[8]["text"]
        assert "closed=1" in client.sent[8]["text"]
        assert "Experimental shadow books: open=1, closed=1" in client.sent[9]["text"]
        assert "hypothetical" in client.sent[9]["text"]

        menu_controller = TelegramControl(Settings(_env_file=None, telegram_allowed_chat_ids="42"))
        menu_client = Client()
        await send(menu_controller, menu_client, "/start")
        assert menu_client.sent[-1]["reply_markup"]["keyboard"][0][0]["text"] == "/status"
        assert "/missed" in [
            button["text"]
            for row in menu_client.sent[-1]["reply_markup"]["keyboard"]
            for button in row
        ]
        assert {
            "/smartmoney",
            "/charts",
            "/patterns",
            "/knowledge",
            "/research",
        }.issubset(
            {
                button["text"]
                for row in menu_client.sent[-1]["reply_markup"]["keyboard"]
                for button in row
            }
        )
        assert menu_client.sent[-1]["reply_markup"]["keyboard"][-1][-1]["text"] == "/stop CONFIRM"

        portfolio_controller = TelegramControl(
            Settings(_env_file=None, telegram_allowed_chat_ids="42")
        )
        portfolio_client = Client()
        await send(portfolio_controller, portfolio_client, "/portfolio")
        assert "Independent virtual research books" in portfolio_client.sent[0]["text"]
        assert "no wallet queried" in portfolio_client.sent[0]["text"]
        await engine.dispose()

    asyncio.run(run())
