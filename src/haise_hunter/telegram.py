from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import httpx
from sqlalchemy import desc, func, select

from haise_hunter.config import Settings
from haise_hunter.control import (
    ambiguous_live_orders,
    get_flag,
    get_value,
    record_reconciliation,
    set_flag,
    set_paused,
    set_value,
)
from haise_hunter.database import SessionFactory
from haise_hunter.models import (
    ChainEvent,
    KillEntity,
    Position,
    PositionFill,
    ResearchPortfolioLedger,
    ShadowResearchEpisode,
    ShadowResearchOutcome,
    SystemState,
    Token,
    TokenObservation,
    TrackedWallet,
    TradeOrder,
)

logger = logging.getLogger(__name__)


class TelegramControl:
    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.settings = settings
        self.offset = 0
        self.running = True
        self.transport = transport
        self._last_alert_at: dict[str, float] = {}
        self._pending_alert_keys: set[str] = set()
        self._alert_times: deque[float] = deque()
        self._notify_status_by_key: dict[str, str] = {}
        self._command_times: dict[str, deque[float]] = {}
        self.last_delivery_at: datetime | None = None
        # Safe, low-cardinality diagnostics for suppressed or failed notifications.
        # Never include destination IDs, message content, tokens, or upstream bodies.
        self.last_notify_status = "idle"
        self.last_poll_at: datetime | None = None
        self.last_poll_error_type: str | None = None
        self.last_poll_http_status: int | None = None
        self.last_poll_api_error_code: int | None = None
        self.last_poll_error_reason: str | None = None
        self.last_authorized_command: str | None = None
        self.last_authorized_command_at: datetime | None = None
        self.scanner_status: Callable[[], Awaitable[dict[str, Any]]] | None = None
        self.provider_status: Callable[[], Awaitable[dict[str, Any]]] | None = None
        self.narrative_command_provider: Callable[[str], Awaitable[str]] | None = None

    def notification_status(self, dedupe_key: str) -> str:
        """Return a bounded, sanitized result for one alert's dedupe key."""
        return self._notify_status_by_key.get(dedupe_key, "unavailable")

    def _record_notify_status(self, dedupe_key: str, status: str) -> None:
        if dedupe_key not in self._notify_status_by_key and len(self._notify_status_by_key) >= 256:
            oldest = next(iter(self._notify_status_by_key))
            self._notify_status_by_key.pop(oldest, None)
        self._notify_status_by_key[dedupe_key] = status
        self.last_notify_status = status

    async def run(self) -> None:
        if not self.settings.telegram_bot_token or not self.settings.telegram_chat_ids:
            return
        saved_offset = await get_value("telegram_update_offset", "0")
        try:
            self.offset = max(0, int(saved_offset or 0))
        except ValueError:
            logger.error("Persisted Telegram update offset is invalid; polling from zero")
            self.offset = 0
        base = f"https://api.telegram.org/bot{self.settings.telegram_bot_token.get_secret_value()}"
        async with httpx.AsyncClient(timeout=35.0, transport=self.transport) as client:
            while self.running:
                try:
                    response = await client.get(
                        f"{base}/getUpdates",
                        params={
                            "offset": self.offset,
                            "timeout": 25,
                            "allowed_updates": '["message"]',
                        },
                    )
                    response.raise_for_status()
                    result = response.json()
                    if not isinstance(result, dict) or result.get("ok") is not True:
                        raise ValueError("Telegram getUpdates response was not successful")
                    if not isinstance(result.get("result"), list):
                        raise ValueError("Telegram getUpdates response omitted the update list")
                    self.last_poll_at = datetime.now(UTC)
                    self.last_poll_error_type = None
                    self.last_poll_http_status = None
                    self.last_poll_api_error_code = None
                    self.last_poll_error_reason = None
                    for update in result.get("result", []):
                        await self._handle_update(client, base, update)
                        self.offset = max(self.offset, int(update.get("update_id", 0)) + 1)
                        await set_value("telegram_update_offset", str(self.offset))
                except asyncio.CancelledError:
                    raise
                except httpx.HTTPStatusError as exc:
                    response = exc.response
                    payload = _telegram_json(response)
                    self.last_poll_error_type = type(exc).__name__
                    self.last_poll_http_status = response.status_code
                    self.last_poll_api_error_code = _telegram_error_code(payload)
                    self.last_poll_error_reason = _telegram_api_error(
                        "getUpdates",
                        response.status_code,
                        payload,
                        self.settings.telegram_bot_token.get_secret_value(),
                    )
                    logger.warning(
                        "Telegram polling rejected (HTTP %s; API error %s)",
                        response.status_code,
                        self.last_poll_api_error_code or "unavailable",
                    )
                    await asyncio.sleep(5)
                except (httpx.HTTPError, ValueError, TypeError) as exc:
                    self.last_poll_error_type = type(exc).__name__
                    self.last_poll_http_status = None
                    self.last_poll_api_error_code = None
                    self.last_poll_error_reason = (
                        _telegram_network_error(exc)
                        if isinstance(exc, httpx.RequestError)
                        else "Telegram returned an invalid polling response."
                    )
                    logger.warning("Telegram polling failed (%s)", type(exc).__name__)
                    await asyncio.sleep(5)

    async def stop(self) -> None:
        self.running = False

    async def notify(self, message: str, dedupe_key: str) -> bool:
        """Send a bounded, rate-limited alert only to configured allowlisted chats."""
        self._record_notify_status(dedupe_key, "checking")
        if (
            not self.settings.telegram_alerts_enabled
            or not self.settings.telegram_bot_token
            or not self.settings.telegram_chat_ids
        ):
            self._record_notify_status(dedupe_key, "suppressed_configuration")
            return False
        now = time.monotonic()
        wall_now = time.time()
        cooldown = _alert_cooldown_seconds(dedupe_key)
        alert_category = dedupe_key.split(":", maxsplit=1)[0]
        urgent_categories = {
            "critical-risk",
            "critical-system",
            "paper-entry",
            "paper-exit",
            "position-monitor",
            "provider-warning",
        }
        if (
            alert_category not in self.settings.telegram_notification_category_ids
            and alert_category not in urgent_categories
        ):
            self._record_notify_status(dedupe_key, "suppressed_category")
            return False
        if alert_category not in urgent_categories and _is_telegram_quiet_time(
            self.settings.telegram_quiet_hours
        ):
            self._record_notify_status(dedupe_key, "suppressed_quiet_hours")
            return False
        rate_key = "critical-risk:category" if alert_category == "critical-risk" else dedupe_key
        persistent_key = None
        if cooldown >= 600:
            persistent_key = (
                "telegram_notify_category:critical-risk"
                if alert_category == "critical-risk"
                else "telegram_notify_dedupe:" + hashlib.sha256(dedupe_key.encode()).hexdigest()
            )
        if persistent_key is not None:
            try:
                previous = float(await get_value(persistent_key, "0") or 0)
            except (TypeError, ValueError):
                previous = 0.0
            except Exception as exc:
                logger.warning("Telegram alert cooldown lookup failed (%s)", type(exc).__name__)
                previous = 0.0
            if wall_now - previous < cooldown:
                self._record_notify_status(dedupe_key, "suppressed_persistent_dedupe")
                return False
        while self._alert_times and now - self._alert_times[0] >= 60:
            self._alert_times.popleft()
        if len(self._last_alert_at) > 10_000:
            self._last_alert_at = {
                key: sent_at for key, sent_at in self._last_alert_at.items() if now - sent_at < 30
            }
        if rate_key in self._pending_alert_keys:
            self._record_notify_status(dedupe_key, "suppressed_duplicate_pending")
            return False
        previous_attempt = self._last_alert_at.get(rate_key)
        if previous_attempt is not None and now - previous_attempt < cooldown:
            self._record_notify_status(dedupe_key, "suppressed_in_memory_cooldown")
            return False
        if len(self._alert_times) >= 10:
            self._record_notify_status(dedupe_key, "suppressed_rate_limit")
            return False
        self._last_alert_at[rate_key] = now
        self._pending_alert_keys.add(rate_key)
        self._alert_times.append(now)
        base = f"https://api.telegram.org/bot{self.settings.telegram_bot_token.get_secret_value()}"
        text = message[:3500]
        delivered = False
        try:
            async with httpx.AsyncClient(timeout=8.0, transport=self.transport) as client:
                for chat_id in sorted(self.settings.telegram_chat_ids):
                    response = await client.post(
                        f"{base}/sendMessage", json={"chat_id": chat_id, "text": text}
                    )
                    response.raise_for_status()
                    payload = response.json()
                    if not isinstance(payload, dict) or payload.get("ok") is not True:
                        self._record_notify_status(dedupe_key, "upstream_unconfirmed")
                        return False
                    result = payload.get("result")
                    result = result if isinstance(result, dict) else {}
                    chat = result.get("chat")
                    returned_chat_id = (
                        str(chat.get("id"))
                        if isinstance(chat, dict) and chat.get("id") is not None
                        else None
                    )
                    if not isinstance(result.get("message_id"), int) or returned_chat_id != chat_id:
                        self._record_notify_status(dedupe_key, "destination_unconfirmed")
                        return False
            self.last_delivery_at = datetime.now(UTC)
            delivered = True
            self._record_notify_status(dedupe_key, "delivered")
            if persistent_key is not None:
                try:
                    await set_value(persistent_key, str(wall_now))
                except Exception as exc:
                    logger.warning(
                        "Telegram alert cooldown persistence failed (%s)", type(exc).__name__
                    )
            return True
        except (httpx.HTTPError, ValueError, TypeError) as exc:
            logger.warning("Telegram alert delivery failed (%s)", type(exc).__name__)
            self._record_notify_status(dedupe_key, "upstream_error")
            return False
        finally:
            self._pending_alert_keys.discard(rate_key)
            if not delivered:
                self._last_alert_at.pop(rate_key, None)

    async def test_delivery(self) -> dict[str, Any]:
        """Validate the bot token and each configured destination with a test message.

        Results intentionally omit the bot token, numeric chat/user identifiers, request URL,
        and raw upstream response body.
        """
        if not self.settings.telegram_bot_token:
            return {
                "delivered": False,
                "stage": "configuration",
                "reason": "No Telegram bot token is loaded. Save it in Provider and alert setup, then restart.",
            }
        if not self.settings.telegram_chat_ids:
            return {
                "delivered": False,
                "stage": "configuration",
                "reason": "No Telegram recipient chat ID is loaded. Configure the private chat or group ID, then restart.",
            }

        base = f"https://api.telegram.org/bot{self.settings.telegram_bot_token.get_secret_value()}"
        try:
            async with httpx.AsyncClient(timeout=8.0, transport=self.transport) as client:
                try:
                    me_response = await client.get(f"{base}/getMe")
                except httpx.TimeoutException:
                    return _telegram_failure(
                        "getMe", "Telegram API timed out while validating the bot token."
                    )
                except httpx.RequestError as exc:
                    return _telegram_failure(
                        "getMe",
                        _telegram_network_error(exc),
                    )

                me_payload = _telegram_json(me_response)
                if (
                    me_response.status_code >= 400
                    or not me_payload
                    or me_payload.get("ok") is not True
                ):
                    return _telegram_failure(
                        "getMe",
                        _telegram_api_error(
                            "getMe",
                            me_response.status_code,
                            me_payload,
                            self.settings.telegram_bot_token.get_secret_value(),
                        ),
                        http_status=me_response.status_code,
                        telegram_error_code=_telegram_error_code(me_payload),
                    )

                bot = me_payload.get("result")
                bot = bot if isinstance(bot, dict) else {}
                bot_id = str(bot.get("id", ""))
                if bot_id and bot_id in self.settings.telegram_chat_ids:
                    return _telegram_failure(
                        "sendMessage",
                        "The configured chat ID is the bot's own ID. Use your private conversation's numeric chat ID (send /start to the bot first), not the bot ID.",
                        bot_username=bot.get("username")
                        if isinstance(bot.get("username"), str)
                        else None,
                    )

                failures: list[dict[str, Any]] = []
                delivered = 0
                for chat_id in sorted(self.settings.telegram_chat_ids):
                    try:
                        response = await client.post(
                            f"{base}/sendMessage",
                            json={
                                "chat_id": chat_id,
                                "text": "HAISE AI HUNTER PRO test alert. Paper mode only; no transaction was made.",
                            },
                        )
                    except httpx.TimeoutException:
                        failures.append(
                            {
                                "stage": "sendMessage",
                                "reason": "Telegram API timed out while sending the test alert.",
                            }
                        )
                        continue
                    except httpx.RequestError as exc:
                        failures.append(
                            {"stage": "sendMessage", "reason": _telegram_network_error(exc)}
                        )
                        continue
                    payload = _telegram_json(response)
                    if response.status_code >= 400 or not payload or payload.get("ok") is not True:
                        failures.append(
                            {
                                "stage": "sendMessage",
                                "http_status": response.status_code,
                                "telegram_error_code": _telegram_error_code(payload),
                                "reason": _telegram_api_error(
                                    "sendMessage",
                                    response.status_code,
                                    payload,
                                    self.settings.telegram_bot_token.get_secret_value(),
                                ),
                            }
                        )
                    else:
                        message = payload.get("result")
                        message = message if isinstance(message, dict) else {}
                        chat = message.get("chat")
                        returned_chat_id = (
                            str(chat.get("id"))
                            if isinstance(chat, dict) and chat.get("id") is not None
                            else None
                        )
                        if (
                            not isinstance(message.get("message_id"), int)
                            or returned_chat_id != chat_id
                        ):
                            failures.append(
                                {
                                    "stage": "sendMessage",
                                    "reason": "Telegram did not confirm the expected destination and message ID.",
                                }
                            )
                        else:
                            delivered += 1

                result: dict[str, Any] = {
                    "delivered": delivered == len(self.settings.telegram_chat_ids),
                    "recipient_count": len(self.settings.telegram_chat_ids),
                    "delivered_count": delivered,
                    "bot_username": bot.get("username")
                    if isinstance(bot.get("username"), str)
                    else None,
                }
                if failures:
                    result["failures"] = failures
                if result["delivered"]:
                    self.last_delivery_at = datetime.now(UTC)
                return result
        except httpx.TimeoutException:
            return _telegram_failure("getMe", "Telegram API timed out.")
        except httpx.RequestError as exc:
            return _telegram_failure("getMe", _telegram_network_error(exc))

    async def _handle_update(
        self, client: httpx.AsyncClient, base: str, update: dict[str, Any]
    ) -> None:
        message = update.get("message") or {}
        chat = message.get("chat") or {}
        chat_id = str(chat.get("id", ""))
        sender = message.get("from") or {}
        user_id = str(sender.get("id", ""))
        chat_type = str(chat.get("type", ""))
        if not self.authorized(chat_id, user_id, chat_type):
            return
        command_key = f"{chat_id}:{user_id}"
        now_mono = time.monotonic()
        history = self._command_times.setdefault(command_key, deque())
        while history and now_mono - history[0] >= 10:
            history.popleft()
        if len(history) >= 5:
            return
        history.append(now_mono)
        if len(self._command_times) > 2_000:
            self._command_times = {
                key: values for key, values in self._command_times.items() if values
            }
        full_text = str(message.get("text") or "").strip()
        parts = full_text.split(maxsplit=1)
        text = parts[0].split("@", maxsplit=1)[0].lower() if parts else ""
        self.last_authorized_command = text or None
        self.last_authorized_command_at = datetime.now(UTC)
        arguments = parts[1].strip() if len(parts) > 1 else ""
        confirmable = {"/pause", "/resume", "/panic", "/stop", "/kill", "/unkill"}
        if text in confirmable and arguments.upper() != "CONFIRM":
            verb = "activate" if text in {"/panic", "/kill"} else "change"
            await client.post(
                f"{base}/sendMessage",
                json={
                    "chat_id": chat_id,
                    "text": f"This control can {verb} paper evaluation state. Confirm explicitly with {text} CONFIRM.",
                },
            )
            return
        if arguments and text != "/reconcile" and text not in confirmable:
            await client.post(
                f"{base}/sendMessage",
                json={"chat_id": chat_id, "text": "This command does not accept arguments."},
            )
            return
        if text in {"/start", "/help"}:
            reply = (
                "HAISE AI HUNTER PRO (paper mode): /status /scanner /top /missed /risks /positions "
                "/portfolio /profit /trades /performance /strategies /wallets /killlist "
                "/smartmoney /charts /patterns /knowledge /research /risk /providers /report /settings /alerts /datasets /training /models /edge "
                "/narratives /catalysts /trending /narrativeedge /socialstatus. Confirm controls with "
                "/pause CONFIRM, /resume CONFIRM, /stop CONFIRM or /unkill CONFIRM. "
                "Operator command: /reconcile <note>."
            )
        elif text in {"/datasets", "/training", "/models", "/edge"}:
            from haise_hunter import ml_runtime

            reply = ml_runtime.message(text, await asyncio.to_thread(ml_runtime.status))
        elif text in {"/narratives", "/catalysts", "/trending", "/narrativeedge", "/socialstatus"}:
            if self.narrative_command_provider is None:
                reply = "Narrative research is not available in this application instance."
            else:
                reply = await self.narrative_command_provider(text)
        elif text == "/knowledge":
            from haise_hunter.professional_research import read_professional_knowledge

            async with SessionFactory() as session:
                sources = await read_professional_knowledge(session)
            reply = (
                "Persisted trader and quantitative references (source claims are not HAISE results):\n"
                + "\n".join(
                    f"{item.get('author', 'Unknown')}: {item.get('title', 'Untitled')} "
                    f"[{item.get('review_status', 'unknown')}]"
                    for item in sources[:8]
                )
                if sources
                else "No curated public research sources are persisted yet."
            )
        elif text == "/smartmoney":
            async with SessionFactory() as session:
                rows = (
                    (
                        await session.execute(
                            select(TrackedWallet)
                            .where(TrackedWallet.watch_enabled.is_(True))
                            .order_by(desc(TrackedWallet.added_at))
                            .limit(10)
                        )
                    )
                    .scalars()
                    .all()
                )
                source_counts = (
                    await session.execute(
                        select(TrackedWallet.discovery_source, func.count())
                        .where(TrackedWallet.watch_enabled.is_(True))
                        .group_by(TrackedWallet.discovery_source)
                    )
                ).all()
                activity_payloads = (
                    (
                        await session.execute(
                            select(ChainEvent.payload)
                            .where(
                                ChainEvent.event_type.in_(
                                    ("wallet_activity", "confirmed_pump_trade")
                                )
                            )
                            .order_by(desc(ChainEvent.observed_at), desc(ChainEvent.id))
                            .limit(1_000)
                        )
                    )
                    .scalars()
                    .all()
                )
            details = []
            for row in rows:
                trades = [item for item in (row.closed_trades or []) if isinstance(item, dict)]
                complete = sum(
                    1
                    for trade in trades
                    if all(
                        trade.get(field) is not None
                        for field in (
                            "mint",
                            "cost_basis_sol",
                            "proceeds_sol",
                            "fee_sol",
                            "closed_at",
                        )
                    )
                )
                details.append(
                    f"{row.address[:10]}… source={row.discovery_source or 'manual'} "
                    f"last_polled={row.last_polled_at.isoformat() if row.last_polled_at else 'unknown'} "
                    f"observed_buys={row.buy_count} sells={row.sell_count} "
                    f"closed_records={len(trades)} complete_cost_fields={complete}"
                )
            discovery_summary = (
                ", ".join(f"{source or 'manual'}={count}" for source, count in source_counts)
                or "none"
            )
            classified_activity = sum(
                1
                for payload in activity_payloads
                if isinstance(payload, dict) and payload.get("classification") == "verified_swap"
            )
            curve_actors = {
                (p.get("signature"), p.get("wallet_address")): p
                for p in activity_payloads
                if isinstance(p, dict) and p.get("classification") == "verified_swap"
            }
            native_receipts = [
                p
                for p in curve_actors.values()
                if isinstance(p.get("event_native_swap_lamports"), int)
            ]
            native_flow = (
                ", ".join(
                    f"{side} {sum(p['event_native_swap_lamports'] for p in native_receipts if p.get('trade_direction') == side) / 1e9:.4f} SOL"
                    for side in ("buy", "sell")
                )
                if native_receipts
                else "amounts unavailable"
            )
            reply = (
                "Public-wallet observations (not copy signals or skill rankings):\n"
                + "\n".join(details)
                + f"\nEnabled watchlist discovery sources: {discovery_summary}."
                + f"\nRecent sampled RPC activity: {len(activity_payloads)} events; verified swap classifications={classified_activity}."
                + f" Distinct verified buys={sum(p.get('trade_direction') == 'buy' for p in curve_actors.values())}, sells={sum(p.get('trade_direction') == 'sell' for p in curve_actors.values())}."
                + f"\nSampled native volume ({len(native_receipts)} sized receipts): {native_flow}."
                + "\nPump trade directions require a reconciled receipt. With incomplete history, cost basis and verified realized P/L remain unavailable."
                + " No wallet is ranked as profitable without complete historical cost and proceeds evidence."
                if details
                else "No public wallets are currently enabled for monitoring."
            )
        elif text in {"/charts", "/patterns"}:
            async with SessionFactory() as session:
                records = (
                    (
                        await session.execute(
                            select(TokenObservation)
                            .where(TokenObservation.event_type == "technical_analysis_snapshot")
                            .order_by(desc(TokenObservation.observed_at), desc(TokenObservation.id))
                            .limit(12)
                        )
                    )
                    .scalars()
                    .all()
                )
            if text == "/charts":
                reply = (
                    "Latest persisted completed OHLCV technical snapshots (descriptive only):\n"
                    + "\n".join(
                        f"{row.mint[:10]}… timeframe={((row.observed_values or {}).get('timeframe', 'unknown'))} "
                        f"bars={(row.field_status or {}).get('source_bars', 'unknown')} "
                        f"source_time={row.source_timestamp.isoformat() if row.source_timestamp else 'unknown'}"
                        for row in records[:5]
                    )
                    if records
                    else "No completed DEX OHLCV analysis has been persisted yet; Pump.fun curve snapshots are not candles."
                )
            else:
                detected = []
                for row in records:
                    values = row.derived_metrics if isinstance(row.derived_metrics, dict) else {}
                    checks = (
                        values.get("pattern_checks")
                        if isinstance(values.get("pattern_checks"), dict)
                        else {}
                    )
                    timeframe = values.get(
                        "timeframe", (row.observed_values or {}).get("timeframe", "unknown")
                    )
                    for name, check in checks.items():
                        if isinstance(check, dict) and check.get("state") == "detected":
                            detected.append(
                                f"{row.mint[:10]}… {name} ({timeframe}, source bar {row.source_timestamp.isoformat() if row.source_timestamp else 'unknown'})"
                            )
                            if len(detected) >= 8:
                                break
                    if len(detected) >= 8:
                        break
                reply = (
                    "Recently detected chart heuristics; no predictive value is implied:\n"
                    + "\n".join(detected)
                    if detected
                    else "No supported candle pattern has been detected in persisted completed bars. Insufficient history remains unknown."
                )
        elif text == "/research":
            from haise_hunter.mature_research import STATUS as mature_status
            from haise_hunter.professional_research import KNOWLEDGE_KEY

            async with SessionFactory() as session:
                sources = await session.get(SystemState, KNOWLEDGE_KEY)
                candle_count = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(TokenObservation)
                        .where(TokenObservation.event_type == "market_candle")
                    )
                    or 0
                )
                summary_count = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(TokenObservation)
                        .where(TokenObservation.event_type == "technical_analysis_snapshot")
                    )
                    or 0
                )
            try:
                parsed_sources = json.loads(sources.value) if sources else []
            except (TypeError, json.JSONDecodeError):
                parsed_sources = []
            source_count = len(parsed_sources) if isinstance(parsed_sources, list) else 0
            reply = (
                "Research activity (persisted): "
                f"curated_sources={source_count}, completed_OHLCV_bars={candle_count}, "
                f"technical_snapshots={summary_count}. Public market candle collection is bounded to two migrated pools per five-minute cycle."
                f"\nPost-migration feasibility: {mature_status.get('state')}; "
                f"active cohort={mature_status.get('selected_active', 0)}, "
                f"complete 7-day histories={mature_status.get('history_complete', 0)}. "
                "Measurement only: new observed holders are not verified independent buyers; no entries or profitability qualification."
            )
        elif text == "/status":
            paused = await get_flag("paused")
            killed = await get_flag("killed")
            reconcile = await get_flag("reconcile_required")
            loss_stop = await get_flag("consecutive_loss_shutdown")
            scanner = await self.scanner_status() if self.scanner_status else {}
            reply = (
                f"mode={'paper' if self.settings.paper_trading else 'live'} "
                f"live_trading_enabled={self.settings.live_trading_enabled} "
                f"paper_strategy={self.settings.paper_entry_strategy} paused={paused} "
                f"killed={killed} reconcile_required={reconcile} "
                f"consecutive_loss_shutdown={loss_stop} "
                f"crawler_connected={scanner.get('connected', 'unknown')} "
                f"crawler_state={scanner.get('state', 'unknown')} "
                f"persisted_events={scanner.get('persisted_token_event_count', 'unknown')}"
            )
        elif text == "/scanner":
            if self.scanner_status is None:
                reply = "Scanner health details are not connected to the Telegram adapter."
            else:
                state = await self.scanner_status()
                reply = (
                    f"Scanner connected={state.get('connected', 'unknown')} "
                    f"queued={state.get('queued_events', 'unknown')} "
                    f"subscriptions={state.get('subscriptions', 'unknown')} "
                    f"trade_stream_enabled={state.get('trade_stream_enabled', False)}. "
                    "Trade event completeness is not assumed."
                )
        elif text in {"/opportunities", "/top"}:
            from haise_hunter.research import research_shortlist

            async with SessionFactory() as session:
                shortlist = await research_shortlist(session, limit=5, mode="forward_live")
            rows = shortlist.get("entries") or []
            reply = (
                "Fresh evidence-ranked research watchlist (not trade-qualified):\n"
                + "\n".join(
                    f"{row['mint'][:12]} score={row['opportunity_score']:.1f}/100 "
                    f"risk={row['risk_classification']} "
                    f"missing={'; '.join(str(x) for x in row.get('missing_evidence', [])[:2]) or 'none reported'} "
                    f"blocked={'; '.join(str(x) for x in row.get('strict_blockers', [])[:2]) or 'strict gate not verified'}"
                    for row in rows
                )
                if rows
                else "No fresh timestamped research candidates are currently available."
            )
            reply += "\nScores are relative evidence ranks, not profit probabilities or sellability proof."
        elif text == "/missed":
            from haise_hunter.research import research_missed_opportunities

            async with SessionFactory() as session:
                missed = await research_missed_opportunities(
                    session,
                    observation_mode="forward_live",
                    horizon_minutes=60,
                    minimum_gross_return_fraction=1.0,
                    limit=5,
                )
            rows = missed.get("entries") or []
            reply = (
                "Retrospective high-upside marks (60m, PAPER RESEARCH ONLY):\n"
                + "\n".join(
                    f"{row['mint'][:12]} gross={row['gross_return_fraction']:+.1%} "
                    f"net estimate={_format_fraction(row.get('estimated_net_return_fraction'))} "
                    f"drawdown={_format_fraction(row.get('max_drawdown_fraction'))} "
                    f"sellability={'verified' if row['sellability_verified'] else 'unverified'}"
                    for row in rows
                )
                if rows
                else "No integrity-checked 60m discovery marks at or above 2× are available yet."
            )
            reply += "\nRetrospective marks do not prove executable entry, liquidity, or exits."
        elif text == "/positions":
            from haise_hunter.research_portfolios import portfolio_dashboard

            async with SessionFactory() as session:
                rows = (
                    (
                        await session.execute(
                            select(Position)
                            .where(Position.state == "open")
                            .order_by(desc(Position.opened_at))
                            .limit(10)
                        )
                    )
                    .scalars()
                    .all()
                )
                books = await portfolio_dashboard(
                    session, max_market_data_age_s=self.settings.max_market_data_age_s
                )
            strict_text = (
                "Open positions:\n"
                + "\n".join(
                    f"{row.mint[:10]}… {row.mode} unrealized={row.unrealized_pnl_sol:+.5f} SOL"
                    for row in rows
                )
                if rows
                else "No open positions."
            )
            shadow_lines = []
            for book in books.get("portfolios", []):
                for position in book.get("positions", []):
                    if position.get("mark_stale"):
                        mark = (
                            "STALE/unavailable"
                            if position.get("last_observed_mark_liquidation_value_sol") is None
                            else "STALE/unavailable; last observed liquidation mark="
                            f"{position['last_observed_mark_liquidation_value_sol']:.6f} SOL"
                        )
                    else:
                        mark = f"{position['mark_liquidation_value_sol']:.6f} SOL"
                    age = position.get("mark_age_seconds")
                    age_text = f"age={age:.0f}s" if isinstance(age, int | float) else "age=unknown"
                    unavailable = position.get("last_exit_unavailable_reason")
                    shadow_lines.append(
                        f"{book['portfolio_id']} {position['strategy_id']} {position['mint'][:10]}… "
                        f"basis={position['remaining_cost_basis_sol']:.4f} SOL mark_liquidation={mark} "
                        f"{age_text} liquidity={position.get('last_liquidity_sol') or 'unavailable'} SOL "
                        f"exit_block={unavailable or 'none'} sellability=unverified"
                    )
            reply = (
                strict_text
                + "\n\nExperimental shadow positions (hypothetical, not orders):\n"
                + ("\n".join(shadow_lines) if shadow_lines else "No open experimental positions.")
            )
        elif text == "/risks":
            async with SessionFactory() as session:
                rows = (
                    (
                        await session.execute(
                            select(Token).order_by(desc(Token.last_event_at)).limit(50)
                        )
                    )
                    .scalars()
                    .all()
                )
            flagged = [
                row
                for row in rows
                if (row.risk_evidence or {}).get("risk_classification")
                in {"HIGH", "CRITICAL", "UNKNOWN"}
            ][:10]
            reply = (
                "Recent elevated/unknown risk findings:\n"
                + "\n".join(
                    f"{(row.symbol or row.mint)[:14]} "
                    f"{(row.risk_evidence or {}).get('risk_classification', 'UNKNOWN')}: "
                    f"{str(((row.risk_evidence or {}).get('blockers') or ['evidence unavailable'])[0])[:100]}"
                    for row in flagged
                )
                if flagged
                else "No recent elevated/unknown risk records in the latest 50 tokens."
            )
        elif text == "/risk":
            async with SessionFactory() as session:
                count = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(Token)
                        .where(Token.risk_state == "verified")
                    )
                    or 0
                )
                unknown = int(
                    await session.scalar(
                        select(func.count()).select_from(Token).where(Token.risk_state == "unknown")
                    )
                    or 0
                )
                critical = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(Token)
                        .where(Token.risk_state == "rejected")
                    )
                    or 0
                )
            reply = (
                f"Persisted token risk states: verified={count}, unknown={unknown}, "
                f"rejected={critical}. Missing evidence is not considered safe."
            )
        elif text in {"/balance", "/portfolio"}:
            from haise_hunter.research_portfolios import portfolio_dashboard

            async with SessionFactory() as session:
                books = await portfolio_dashboard(
                    session, max_market_data_age_s=self.settings.max_market_data_age_s
                )
                realized = float(
                    await session.scalar(
                        select(func.coalesce(func.sum(Position.realized_pnl_sol), 0)).where(
                            Position.mode == "paper"
                        )
                    )
                    or 0
                )
                exposure = float(
                    await session.scalar(
                        select(func.coalesce(func.sum(Position.remaining_cost_basis_sol), 0)).where(
                            Position.mode == "paper", Position.state == "open"
                        )
                    )
                    or 0
                )
            book_lines = [
                f"{book['portfolio_id']}: available={book['available_balance_sol']:.4f} "
                f"reserved={book['reserved_balance_sol']:.4f} "
                f"equity={_format_sol_or_unknown(book.get('equity_sol'), 4)} SOL "
                f"realized={book['realized_pnl_sol']:+.5f} positions={book['open_positions']}"
                for book in books.get("portfolios", [])
            ]
            reply = (
                "Independent virtual research books (no wallet queried):\n"
                + ("\n".join(book_lines) or "Research books are unavailable.")
                + f"\nStrict paper realized={realized:+.5f} SOL exposure={exposure:.5f} SOL. "
                "Experimental books are entered from independent research signals; they are not strict orders, live funds, or wallet balances."
            )
        elif text == "/profit":
            from haise_hunter.research_portfolios import portfolio_dashboard

            async with SessionFactory() as session:
                realized = float(
                    await session.scalar(
                        select(func.coalesce(func.sum(PositionFill.realized_pnl_sol), 0)).where(
                            PositionFill.position_id.in_(
                                select(Position.id).where(Position.mode == "paper")
                            )
                        )
                    )
                    or 0
                )
                fees = float(
                    await session.scalar(
                        select(func.coalesce(func.sum(PositionFill.fees_sol), 0)).where(
                            PositionFill.position_id.in_(
                                select(Position.id).where(Position.mode == "paper")
                            )
                        )
                    )
                    or 0
                )
                books = await portfolio_dashboard(
                    session, max_market_data_age_s=self.settings.max_market_data_age_s
                )
            experimental_realized = sum(
                float(book.get("realized_pnl_sol") or 0) for book in books.get("portfolios", [])
            )
            experimental_unrealized = sum(
                float(book.get("unrealized_pnl_sol") or 0) for book in books.get("portfolios", [])
            )
            experimental_unrealized_unknown = any(
                book.get("unrealized_pnl_sol") is None for book in books.get("portfolios", [])
            )
            experimental_open = sum(
                int(book.get("open_positions") or 0) for book in books.get("portfolios", [])
            )
            experimental_balances = (
                ", ".join(
                    f"{book['portfolio_id']} equity={_format_sol_or_unknown(book.get('equity_sol'), 5)} SOL"
                    if isinstance(book.get("equity_sol"), int | float)
                    else f"{book['portfolio_id']} equity=unavailable"
                    for book in books.get("portfolios", [])
                )
                or "unavailable"
            )
            reply = (
                f"Strict paper realized P/L={realized:+.6f} SOL · recorded fill fees={fees:.6f} SOL.\n"
                f"Experimental shadow books (hypothetical): realized={experimental_realized:+.6f} SOL, "
                f"unrealized={'unknown' if experimental_unrealized_unknown else f'{experimental_unrealized:+.6f} SOL'}, "
                f"open_positions={experimental_open}; {experimental_balances}.\n"
                "Shadow marks are fee/slippage-modelled estimates, not executable profit or wallet funds."
            )
        elif text == "/trades":
            async with SessionFactory() as session:
                rows = (
                    (
                        await session.execute(
                            select(TradeOrder)
                            .where(TradeOrder.mode == "paper")
                            .order_by(desc(TradeOrder.requested_at))
                            .limit(8)
                        )
                    )
                    .scalars()
                    .all()
                )
            reply = (
                "Recent paper orders (simulated):\n"
                + "\n".join(
                    f"{row.side} {row.mint[:10]} amount={row.amount} SOL status={row.status} "
                    f"at={row.requested_at.isoformat()}"
                    for row in rows
                )
                if rows
                else "No paper orders are recorded."
            )
        elif text == "/strategies":
            from haise_hunter.research import research_strategy_comparison
            from haise_hunter.research_portfolios import portfolio_dashboard

            async with SessionFactory() as session:
                comparison = await research_strategy_comparison(
                    session, observation_mode="forward_live"
                )
                books = await portfolio_dashboard(
                    session, max_market_data_age_s=self.settings.max_market_data_age_s
                )
            experimental_by_strategy: dict[str, dict[str, float]] = {}
            for book in books.get("portfolios", []):
                for strategy_id, metrics in book.get("strategy_performance", {}).items():
                    aggregate = experimental_by_strategy.setdefault(
                        strategy_id, {"closed": 0.0, "realized": 0.0, "wins": 0.0, "open": 0.0}
                    )
                    aggregate["closed"] += float(metrics.get("closed_positions", 0) or 0)
                    aggregate["realized"] += float(metrics.get("realized_pnl_sol", 0) or 0)
                    aggregate["wins"] += float(metrics.get("wins", 0) or 0)
                for position in book.get("positions", []):
                    aggregate = experimental_by_strategy.setdefault(
                        position["strategy_id"],
                        {"closed": 0.0, "realized": 0.0, "wins": 0.0, "open": 0.0},
                    )
                    aggregate["open"] += 1
            summaries = []
            for strategy_id, item in comparison.get("strategies", {}).items():
                horizon = next(
                    (row for row in item.get("horizons", []) if row.get("horizon_minutes") == 15),
                    None,
                )
                signal = (horizon or {}).get("strategy_signal") or {}
                baseline = (horizon or {}).get("matched_discovery_baseline") or {}
                signal_n = int(item.get("first_signal_episode_count", 0) or 0)
                net_n = int(signal.get("net_estimate_sample_count", 0) or 0)
                net_value = signal.get("median_estimated_net_return_fraction")
                median_text = (
                    f"median net={float(net_value):+.1%}"
                    if net_n and isinstance(net_value, int | float)
                    else "median net=insufficient evidence"
                )
                baseline_value = baseline.get("median_estimated_net_return_fraction")
                baseline_text = (
                    f"matched discovery={float(baseline_value):+.1%}"
                    if baseline.get("net_estimate_sample_count")
                    and isinstance(baseline_value, int | float)
                    else "matched discovery=insufficient evidence"
                )
                summaries.append(
                    f"{strategy_id}: evaluations={item.get('evaluation_episode_count', 0)}, "
                    f"signals={signal_n}, 15m {median_text} (n={net_n}), {baseline_text}; "
                    f"{(horizon or {}).get('comparison_state', 'unavailable')}; "
                    f"shadow portfolio closed={int(experimental_by_strategy.get(strategy_id, {}).get('closed', 0))}, "
                    f"open={int(experimental_by_strategy.get(strategy_id, {}).get('open', 0))}, "
                    f"realized={experimental_by_strategy.get(strategy_id, {}).get('realized', 0):+.5f} SOL"
                )
            reply = (
                "Forward strategy research leaderboard (15m, PAPER RESEARCH ONLY; separate experimental books):\n"
                + "\n".join(summaries)
                if summaries
                else "No forward strategy-specific evaluations are persisted yet. The discovery baseline is not a strategy leaderboard."
            )
            reply += "\nDescriptive medians are not evidence of profitability."
        elif text == "/wallets":
            async with SessionFactory() as session:
                rows = (
                    (
                        await session.execute(
                            select(TrackedWallet).order_by(desc(TrackedWallet.added_at)).limit(10)
                        )
                    )
                    .scalars()
                    .all()
                )
            reply = (
                "Observed tracked wallets:\n"
                + "\n".join(
                    f"{row.address[:10]} trades={row.buy_count + row.sell_count} "
                    f"realized_estimate={row.realized_pnl_sol:+.4f} SOL "
                    f"wins={row.wins} losses={row.losses}"
                    for row in rows
                )
                if rows
                else "No tracked-wallet activity has been recorded."
            )
        elif text == "/performance":
            async with SessionFactory() as session:
                closed = (
                    (
                        await session.execute(
                            select(Position)
                            .where(Position.state == "closed")
                            .order_by(desc(Position.closed_at))
                        )
                    )
                    .scalars()
                    .all()
                )
                failed = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(TradeOrder)
                        .where(TradeOrder.mode == "paper", TradeOrder.status == "paper_failed")
                    )
                    or 0
                )
                orders = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(TradeOrder)
                        .where(TradeOrder.mode == "paper")
                    )
                    or 0
                )
            values = [row.realized_pnl_sol for row in closed]
            wins = sum(value > 0 for value in values)
            gross_profit = sum(value for value in values if value > 0)
            gross_loss = -sum(value for value in values if value < 0)
            factor = f"{gross_profit / gross_loss:.2f}" if gross_loss else "unavailable"
            reply = (
                f"Paper positions closed={len(values)} win_rate={wins / len(values):.1%} "
                f"net_realized={sum(values):+.5f} SOL profit_factor={factor} "
                f"failed_orders={failed}/{orders}. Observed paper ledger only."
                if values
                else f"No closed paper positions. Failed simulated orders={failed}/{orders}."
            )
        elif text == "/providers":
            if self.provider_status is None:
                reply = "Provider health is not connected to the Telegram adapter."
            else:
                snapshot = await self.provider_status()
                providers = snapshot.get("providers") or []
                rpc = snapshot.get("rpc") or {}
                lines = [
                    f"{item.get('name')}: {item.get('health_state', 'unknown')}"
                    for item in providers
                ]
                lines.extend(
                    f"RPC {item.get('provider', 'unknown')}: "
                    f"{'healthy' if item.get('healthy') is True else 'unhealthy' if item.get('healthy') is False else 'unknown'}"
                    for item in rpc.get("providers", [])
                )
                reply = "Provider health (read-only):\n" + (
                    "\n".join(lines) or "No provider states."
                )
        elif text == "/report":
            from haise_hunter.research_portfolios import portfolio_dashboard

            async with SessionFactory() as session:
                episode_count = int(
                    await session.scalar(select(func.count()).select_from(ShadowResearchEpisode))
                    or 0
                )
                outcome_count = int(
                    await session.scalar(select(func.count()).select_from(ShadowResearchOutcome))
                    or 0
                )
                open_positions = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(Position)
                        .where(Position.mode == "paper", Position.state == "open")
                    )
                    or 0
                )
                book_ledger_rows = int(
                    await session.scalar(select(func.count()).select_from(ResearchPortfolioLedger))
                    or 0
                )
                books = await portfolio_dashboard(
                    session, max_market_data_age_s=self.settings.max_market_data_age_s
                )
                closed_paper = int(
                    await session.scalar(
                        select(func.count())
                        .select_from(Position)
                        .where(Position.mode == "paper", Position.state == "closed")
                    )
                    or 0
                )
                strict_realized = float(
                    await session.scalar(
                        select(func.coalesce(func.sum(Position.realized_pnl_sol), 0.0)).where(
                            Position.mode == "paper"
                        )
                    )
                    or 0.0
                )
            balances = (
                ", ".join(
                    f"{book['portfolio_id']}={_format_sol_or_unknown(book.get('equity_sol'), 4)} SOL"
                    for book in books.get("portfolios", [])
                )
                or "virtual books unavailable"
            )
            shadow_open = sum(
                int(book.get("open_positions") or 0) for book in books.get("portfolios", [])
            )
            shadow_closed = sum(
                int(book.get("closed_positions") or 0) for book in books.get("portfolios", [])
            )
            shadow_realized = sum(
                float(book.get("realized_pnl_sol") or 0) for book in books.get("portfolios", [])
            )
            shadow_unrealized = sum(
                float(book.get("unrealized_pnl_sol") or 0) for book in books.get("portfolios", [])
            )
            shadow_unrealized_unknown = any(
                book.get("unrealized_pnl_sol") is None for book in books.get("portfolios", [])
            )
            reply = (
                f"Research report: episodes={episode_count}, horizon records={outcome_count}, "
                f"strict open paper positions={open_positions}, strict closed={closed_paper}, "
                f"strict realized={strict_realized:+.5f} SOL, independent book ledger rows={book_ledger_rows}.\n"
                f"Experimental shadow books: open={shadow_open}, closed={shadow_closed}, "
                f"realized={shadow_realized:+.5f} SOL, "
                f"unrealized={'unknown' if shadow_unrealized_unknown else f'{shadow_unrealized:+.5f} SOL'}.\n"
                f"Experimental virtual book equity: {balances}.\n"
                "Experimental results are hypothetical, fee/slippage-modelled and separate from strict paper orders; they are not executable profits. Incomplete evidence remains unavailable."
            )
        elif text == "/settings":
            selected_strategy = await get_value(
                "paper_entry_strategy", self.settings.paper_entry_strategy
            )
            reply = (
                f"Paper settings: live trading={self.settings.live_trading_enabled}; "
                f"paper={self.settings.paper_trading}; reference={self.settings.initial_portfolio_sol:.3f} SOL; "
                f"max position={self.settings.max_position_sol:.4f} SOL; "
                f"max positions={self.settings.max_open_positions}; "
                f"exposure cap={self.settings.max_open_exposure_sol:.4f} SOL; "
                f"estimated swap fee={self.settings.estimated_swap_fee_bps} bps/side; "
                f"slippage assumption={self.settings.paper_slippage_bps} bps/side; "
                f"selected strategy={selected_strategy}. Secrets are not shown."
            )
        elif text == "/alerts":
            reply = (
                f"Telegram alerts enabled={self.settings.telegram_alerts_enabled}; "
                f"configured recipients={len(self.settings.telegram_chat_ids)}; "
                f"sender allowlist entries={len(self.settings.telegram_user_ids)}; "
                f"categories={self.settings.telegram_notification_categories}; "
                f"quiet hours={self.settings.telegram_quiet_hours or 'disabled'} (server local time); "
                "urgent risk/system and paper trade notices bypass routine filters; "
                "confirmed critical-risk notices are rate-limited to one per 15m, research watchlist for 1h, "
                "and repeated paper alerts are persisted across restart; identifiers and credentials are withheld."
            )
        elif text == "/killlist":
            async with SessionFactory() as session:
                rows = (
                    (
                        await session.execute(
                            select(KillEntity)
                            .where(KillEntity.review_status == "confirmed")
                            .order_by(desc(KillEntity.detected_at))
                            .limit(50)
                        )
                    )
                    .scalars()
                    .all()
                )
            now = datetime.now(UTC)
            rows = [
                row
                for row in rows
                if not row.manual_override
                and (
                    row.expires_at is None
                    or (
                        row.expires_at.replace(tzinfo=UTC)
                        if row.expires_at.tzinfo is None
                        else row.expires_at
                    )
                    > now
                )
            ]
            reply = (
                "Confirmed kill-list entries:\n"
                + "\n".join(
                    f"{row.entity_type} {row.entity_value[:12]}… confidence={row.confidence:.2f}"
                    for row in rows
                )
                if rows
                else "No confirmed active kill-list entries in the latest 50 records."
            )
        elif text == "/pause":
            await set_paused(True, "authorized_telegram_pause")
            reply = "Trading paused."
        elif text == "/resume":
            if (
                await get_flag("killed")
                or await get_flag("reconcile_required")
                or await get_flag("consecutive_loss_shutdown")
            ):
                reply = "A global kill, reconciliation, or consecutive-loss guard is active. Resolve it before resuming."
            else:
                await set_paused(False, "authorized_telegram_resume")
                reply = "Trading resumed."
        elif text in {"/kill", "/panic", "/stop"}:
            await set_paused(True, "authorized_telegram_emergency_kill")
            await set_flag("killed", True)
            reply = "Emergency trading kill switch is active."
        elif text == "/unkill":
            if await get_flag("reconcile_required") or await get_flag("consecutive_loss_shutdown"):
                reply = "Reconciliation or the consecutive-loss guard is active. Resolve the guard before resuming."
            else:
                await set_flag("killed", False)
                await set_paused(False, "authorized_telegram_unkill")
                reply = "Kill switch cleared; trading resumed."
        elif text == "/reconcile":
            note = parts[1].strip() if len(parts) > 1 else ""
            if len(note) < 8:
                reply = "After checking the wallet and ambiguous signature, use /reconcile <note> (at least 8 characters)."
            elif await ambiguous_live_orders():
                reply = "Use the authenticated API /control/reconcile with each order's filled/not_filled result from GET /orders."
            else:
                try:
                    await record_reconciliation(note[:1000])
                    reply = "Reconciliation recorded. Use /unkill separately when ready."
                except ValueError:
                    reply = "Reconciliation is still required for ambiguous orders."
        else:
            reply = "Unknown command. Use /start to see available commands."
        reply = _safe_plain_text(reply)
        payload = {"chat_id": chat_id, "text": reply}
        if text in {"/start", "/help"}:
            payload["reply_markup"] = {
                "keyboard": [
                    [{"text": "/status"}, {"text": "/balance"}, {"text": "/profit"}],
                    [{"text": "/opportunities"}, {"text": "/missed"}, {"text": "/strategies"}],
                    [{"text": "/positions"}, {"text": "/trades"}, {"text": "/wallets"}],
                    [{"text": "/smartmoney"}, {"text": "/charts"}, {"text": "/patterns"}],
                    [{"text": "/knowledge"}, {"text": "/research"}],
                    [{"text": "/risk"}, {"text": "/providers"}, {"text": "/report"}],
                    [
                        {"text": "/datasets"},
                        {"text": "/training"},
                        {"text": "/models"},
                        {"text": "/edge"},
                    ],
                    [
                        {"text": "/narratives"},
                        {"text": "/catalysts"},
                        {"text": "/trending"},
                    ],
                    [{"text": "/narrativeedge"}, {"text": "/socialstatus"}],
                    [
                        {"text": "/pause CONFIRM"},
                        {"text": "/resume CONFIRM"},
                        {"text": "/stop CONFIRM"},
                    ],
                ],
                "resize_keyboard": True,
                "is_persistent": True,
            }
        await client.post(f"{base}/sendMessage", json=payload)

    def authorized(self, chat_id: str, user_id: str, chat_type: str) -> bool:
        if chat_id not in self.settings.telegram_chat_ids or not user_id:
            return False
        if self.settings.telegram_user_ids:
            return user_id in self.settings.telegram_user_ids
        # Without an explicit user allowlist, accept only the private-chat owner.
        return chat_type == "private" and user_id == chat_id


def _alert_cooldown_seconds(dedupe_key: str) -> int:
    """Longer, restart-persistent cooldowns for noisy research and risk categories."""
    prefix = dedupe_key.split(":", maxsplit=1)[0]
    return {
        "critical-risk": 15 * 60,
        "research-watchlist": 60 * 60,
        "qualified-paper": 60 * 60,
        "provider-warning": 15 * 60,
        "provider-recovery": 15 * 60,
        "paper-entry": 24 * 60 * 60,
        "paper-exit": 24 * 60 * 60,
        "paper-position": 60 * 60,
        "daily-paper-summary": 24 * 60 * 60,
        "hourly-paper-summary": 60 * 60,
        "training": 24 * 60 * 60,
    }.get(prefix, 30)


def _is_telegram_quiet_time(quiet_hours: str) -> bool:
    if not quiet_hours:
        return False
    start, end = quiet_hours.split("-", maxsplit=1)
    current = datetime.now().astimezone().strftime("%H:%M")
    if start == end:
        return True
    if start < end:
        return start <= current < end
    return current >= start or current < end


def _safe_plain_text(value: str, max_length: int = 3800) -> str:
    safe = "".join(char for char in value if char in "\n\t" or ord(char) >= 32)
    return safe[:max_length]


def _format_sol_or_unknown(value: Any, precision: int = 6) -> str:
    return (
        f"{float(value):.{precision}f}"
        if isinstance(value, int | float)
        else "unavailable (stale mark)"
    )


def _format_fraction(value: Any) -> str:
    return f"{value:+.1%}" if isinstance(value, int | float) else "unavailable"


def _telegram_json(response: httpx.Response) -> dict[str, Any] | None:
    try:
        payload = response.json()
    except (ValueError, TypeError):
        return None
    return payload if isinstance(payload, dict) else None


def _telegram_error_code(payload: dict[str, Any] | None) -> int | None:
    value = payload.get("error_code") if payload else None
    return value if isinstance(value, int) else None


def _telegram_api_error(
    method: str,
    status_code: int,
    payload: dict[str, Any] | None,
    bot_token: str,
) -> str:
    description = payload.get("description", "") if payload else ""
    # The response body is untrusted and may echo request data. Use it only for static
    # classification; never include raw text or identifiers in the API response/logs.
    normalized = str(description).lower().replace(bot_token.lower(), "[redacted]")
    if method == "getUpdates" and status_code == 409:
        return "Telegram detected another active getUpdates poller for this bot token. Stop the duplicate polling instance."
    if status_code == 401:
        return "Telegram rejected the bot token. Recheck it with BotFather and save the corrected token."
    if method == "getMe" and status_code in {400, 401}:
        return "Telegram rejected the bot token. Recheck it with BotFather and save the corrected token."
    if (
        "can't send messages to the bot" in normalized
        or "cannot send messages to the bot" in normalized
    ):
        return "The configured chat ID identifies the bot itself. Use the intended private chat ID, not the bot ID."
    if "chat not found" in normalized:
        return "Telegram could not find the configured destination. Start the bot with /start and use that private chat ID, or add the bot to the intended group."
    if "bot was blocked by the user" in normalized or "bot is blocked by the user" in normalized:
        return (
            "The bot is blocked by the recipient. Unblock it and send /start before testing again."
        )
    if "not enough rights" in normalized or "not a member" in normalized:
        return "The bot lacks permission in the configured group or channel. Add it and grant permission to send messages."
    if status_code == 429:
        return "Telegram rate-limited this request. Wait for the provider retry interval and test again."
    return f"Telegram rejected {method} (HTTP {status_code}, API error {_telegram_error_code(payload) or 'unavailable'}). Check the token and configured destination."


def _telegram_network_error(exc: httpx.RequestError) -> str:
    if isinstance(exc, httpx.ConnectError):
        return "Could not connect to api.telegram.org. Check DNS, proxy, firewall, and outbound HTTPS access."
    return "A network error interrupted the Telegram API request. Check connectivity and retry."


def _telegram_failure(stage: str, reason: str, **extra: Any) -> dict[str, Any]:
    return {"delivered": False, "stage": stage, "reason": reason, **extra}
