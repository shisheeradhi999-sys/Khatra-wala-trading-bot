from __future__ import annotations

import asyncio
import json
import logging
import random
import socket
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import websockets

from haise_hunter.config import Settings
from haise_hunter.provider_health import provider_health
from haise_hunter.pump_rpc_discovery import SOURCE, run_pump_rpc_discovery

logger = logging.getLogger(__name__)
EventHandler = Callable[[dict[str, Any]], Awaitable[None]]


class PumpPortalCrawler:
    """One reconnecting PumpPortal socket with durable desired subscriptions."""

    def __init__(self, settings: Settings, on_event: EventHandler) -> None:
        self.settings = settings
        self.on_event = on_event
        self._tokens: dict[str, float] = {}
        self._pinned_tokens: set[str] = set()
        self._wallets = set(settings.wallet_addresses)
        self._socket: Any = None
        self._send_lock = asyncio.Lock()
        self._last_send_at = 0.0
        self._running = True
        self._stop_event = asyncio.Event()
        self._run_started_at: datetime | None = None
        self._connected_at: datetime | None = None
        self._last_persisted_received_at: datetime | None = None
        self._last_persisted_at: datetime | None = None
        self._persisted_token_event_count = 0
        self._connection_attempts = 0
        self._successful_connections = 0
        self._last_connection_attempt_at: datetime | None = None
        self._last_connected_at: datetime | None = None
        self._last_failure_at: datetime | None = None
        self._last_error_type: str | None = None
        self._last_http_status: int | None = None
        self._last_http_headers: dict[str, str] = {}
        self._last_retry_after_s: float | None = None
        self._next_retry_delay_s: float | None = None
        self._fallback_persisted_count = 0
        self._fallback_last_persisted: datetime | None = None

    @property
    def connected(self) -> bool:
        return self._socket is not None

    @property
    def ready(self) -> bool:
        """True only after this connection has delivered and persisted a token event."""
        return bool(
            self.connected
            and self._connected_at is not None
            and self._last_persisted_received_at is not None
            and self._last_persisted_received_at >= self._connected_at
        )

    @property
    def last_persisted_token_event_at(self) -> str | None:
        return self._last_persisted_at.isoformat() if self._last_persisted_at else None

    @property
    def persisted_token_event_count(self) -> int:
        return self._persisted_token_event_count

    def health(self) -> dict[str, Any]:
        return {
            "connected": self.connected,
            "ready": self.ready,
            "state": (
                "receiving_and_persisting"
                if self.ready
                else "connected_awaiting_persisted_event"
                if self.connected
                else "reconnecting"
            ),
            "connection_attempts": self._connection_attempts,
            "successful_connections": self._successful_connections,
            "last_connection_attempt_at": _iso(self._last_connection_attempt_at),
            "last_connected_at": _iso(self._last_connected_at),
            "last_failure_at": _iso(self._last_failure_at),
            "last_error_type": self._last_error_type,
            "last_http_status": self._last_http_status,
            "last_http_headers": dict(self._last_http_headers),
            "last_retry_after_s": self._last_retry_after_s,
            "next_retry_delay_s": self._next_retry_delay_s,
            "persisted_token_event_count": self._persisted_token_event_count,
            "last_event_received_at": _iso(self._last_persisted_received_at),
            "last_persisted_token_event_at": self.last_persisted_token_event_at,
            "solana_rpc_discovery": {
                "enabled": self.settings.pump_rpc_discovery_enabled,
                "persisted_token_event_count": self._fallback_persisted_count,
                "last_persisted_at": _iso(self._fallback_last_persisted),
            },
        }

    async def note_persisted_event(self, raw: dict[str, Any]) -> None:
        """Record a fresh PumpPortal token event after its database commit succeeds."""
        mint = raw.get("mint")
        event_type = str(raw.get("txType") or raw.get("type") or "").strip().lower()
        if not isinstance(mint, str) or not mint.strip() or event_type in {"status", "heartbeat"}:
            return
        if raw.get("_haise_source") == SOURCE:
            self._fallback_last_persisted = datetime.now(UTC)
            self._fallback_persisted_count += 1
            await provider_health.record(SOURCE, configured=True, healthy=True)
            return
        received = _received_at(raw)
        if (
            received is None
            or self._run_started_at is None
            or self._connected_at is None
            or received < self._run_started_at
            or received < self._connected_at
        ):
            return

        self._persisted_token_event_count += 1
        self._last_persisted_received_at = received
        self._last_persisted_at = datetime.now(UTC)
        self._last_error_type = None
        self._last_http_status = None
        self._last_http_headers = {}
        await provider_health.record("pumpportal", configured=True, healthy=True)
        logger.info(
            "PumpPortal token event persisted; connection_ready=%s persisted_count=%d",
            self.ready,
            self._persisted_token_event_count,
        )

    @property
    def token_subscriptions(self) -> set[str]:
        return set(self._tokens)

    async def add_token(self, mint: str, pin: bool = False) -> None:
        if not self.settings.pumpportal_subscribe_trades or not self.settings.pumpportal_api_key:
            return
        if pin:
            self._pinned_tokens.add(mint)
        if mint in self._tokens:
            return
        if self.settings.pumpportal_max_token_subscriptions == 0:
            return
        if len(self._tokens) >= self.settings.pumpportal_max_token_subscriptions:
            oldest = next((key for key in self._tokens if key not in self._pinned_tokens), None)
            if oldest is None:
                return
            del self._tokens[oldest]
            await self._send_keys("unsubscribeTokenTrade", [oldest])
        self._tokens[mint] = time.monotonic()
        await self._send_keys("subscribeTokenTrade", [mint])

    async def add_wallet(self, address: str) -> None:
        """Remember a public wallet; PumpPortal account streams remain opt-in and metered."""
        if address in self._wallets:
            return
        self._wallets.add(address)
        if (
            self._socket is not None
            and self.settings.pumpportal_api_key
            and self.settings.pumpportal_subscribe_trades
        ):
            await self._send_keys("subscribeAccountTrade", [address])

    async def remove_wallet(self, address: str) -> None:
        """Remove from the desired public-wallet set; metered account streams stay disabled."""
        self._wallets.discard(address)

    async def pin_token(self, mint: str) -> None:
        await self.add_token(mint, pin=True)

    def unpin_token(self, mint: str) -> None:
        self._pinned_tokens.discard(mint)

    async def run(self) -> None:
        if not self.settings.pump_rpc_discovery_enabled:
            await self._run_primary()
            return
        fallback = asyncio.create_task(self._run_fallback(), name="public-pump-rpc-discovery")
        try:
            await self._run_primary()
        finally:
            fallback.cancel()
            await asyncio.gather(fallback, return_exceptions=True)

    async def _run_fallback(self) -> None:
        await asyncio.sleep(12)
        await run_pump_rpc_discovery(self._primary_fresh, self.on_event)

    def _primary_fresh(self) -> bool:
        return bool(
            self.ready
            and self._last_persisted_at
            and (datetime.now(UTC) - self._last_persisted_at).total_seconds() <= 120
        )

    async def _run_primary(self) -> None:
        self._run_started_at = datetime.now(UTC)
        backoff = 1.0
        while self._running:
            try:
                query = {}
                if self.settings.pumpportal_api_key:
                    query["api-key"] = self.settings.pumpportal_api_key.get_secret_value()
                parsed_uri = urlsplit(self.settings.pumpportal_ws_url)
                merged_query = parse_qsl(parsed_uri.query, keep_blank_values=True)
                merged_query.extend(query.items())
                uri = urlunsplit(parsed_uri._replace(query=urlencode(merged_query)))
                self._connection_attempts += 1
                self._last_connection_attempt_at = datetime.now(UTC)
                async with websockets.connect(
                    uri,
                    open_timeout=self.settings.pumpportal_connect_timeout_s,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_size=2**20,
                ) as websocket:
                    self._socket = websocket
                    self._connected_at = datetime.now(UTC)
                    self._last_connected_at = self._connected_at
                    self._successful_connections += 1
                    self._next_retry_delay_s = None
                    await self._subscribe_desired()
                    logger.info(
                        "PumpPortal data websocket connected; connection_number=%d",
                        self._successful_connections,
                    )
                    backoff = 1.0
                    while self._running:
                        try:
                            raw = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                        except TimeoutError:
                            continue
                        try:
                            payload = json.loads(raw)
                        except (json.JSONDecodeError, TypeError):
                            logger.debug("Ignoring non-JSON PumpPortal frame")
                            continue
                        if isinstance(payload, dict):
                            try:
                                await self.on_event(payload)
                            except asyncio.CancelledError:
                                raise
                            except Exception as exc:
                                logger.error("Event processing failed (%s)", type(exc).__name__)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # The vendor documents normal reconnects during server rebalancing.
                if not self._running:
                    break
                status = _http_status(exc)
                retry_after = _retry_after_seconds(exc)
                self._last_failure_at = datetime.now(UTC)
                self._last_error_type = _safe_error_label(exc)
                self._last_http_status = status
                self._last_http_headers = _safe_response_headers(exc)
                self._last_retry_after_s = retry_after
                retry_delay = _retry_delay(
                    backoff,
                    status,
                    retry_after,
                    float(self.settings.pumpportal_retry_max_s),
                )
                self._next_retry_delay_s = retry_delay
                await provider_health.record(
                    "pumpportal",
                    configured=True,
                    healthy=False,
                    error=exc,
                    error_code=f"HTTP_{status}" if status is not None else self._last_error_type,
                )
                logger.warning(
                    "PumpPortal websocket failed (%s); retrying in %.1fs",
                    self._last_error_type,
                    retry_delay,
                )
                self._socket = None
                self._connected_at = None
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=retry_delay,
                    )
                except TimeoutError:
                    pass
                backoff = min(backoff * 2, float(self.settings.pumpportal_retry_max_s))
            finally:
                self._socket = None
                self._connected_at = None

    async def stop(self) -> None:
        self._running = False
        self._stop_event.set()
        if self._socket is not None:
            await self._socket.close()

    async def _subscribe_desired(self) -> None:
        socket = self._socket
        if socket is None:
            return
        await self._send({"method": "subscribeNewToken"})
        await self._send({"method": "subscribeMigration"})
        if self.settings.pumpportal_api_key and self.settings.pumpportal_subscribe_trades:
            wallets = sorted(self._wallets)
            for start in range(0, len(wallets), 5000):
                await self._send(
                    {"method": "subscribeAccountTrade", "keys": wallets[start : start + 5000]}
                )
            tokens = sorted(self._tokens)
            for start in range(0, len(tokens), 5000):
                await self._send(
                    {"method": "subscribeTokenTrade", "keys": tokens[start : start + 5000]}
                )

    async def _send_keys(self, method: str, keys: list[str]) -> None:
        if not self.settings.pumpportal_api_key or not self.settings.pumpportal_subscribe_trades:
            return
        if self._socket is None:
            return
        for start in range(0, len(keys), 5000):
            await self._send({"method": method, "keys": keys[start : start + 5000]})

    async def _send(self, message: dict[str, Any]) -> None:
        if self._socket is None:
            return
        async with self._send_lock:
            delay = 0.01 - (time.monotonic() - self._last_send_at)
            if delay > 0:
                await asyncio.sleep(delay)
            await self._socket.send(json.dumps(message, separators=(",", ":")))
            self._last_send_at = time.monotonic()


def _received_at(raw: dict[str, Any]) -> datetime | None:
    value = raw.get("_haise_received_at")
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _http_status(exc: Exception) -> int | None:
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        status = getattr(exc, "status_code", None)
    return int(status) if isinstance(status, int) else None


def _retry_after_seconds(exc: Exception) -> float | None:
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None)
    if headers is None:
        return None
    value = headers.get("Retry-After")
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        try:
            retry_at = parsedate_to_datetime(str(value))
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=UTC)
            return max(0.0, (retry_at.astimezone(UTC) - datetime.now(UTC)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return None


def _retry_delay(
    backoff: float,
    status: int | None,
    retry_after: float | None,
    maximum: float,
) -> float:
    delay = backoff
    if retry_after is not None:
        delay = max(delay, retry_after)
    if status in {401, 403}:
        delay = max(delay, 120.0)
    delay = min(delay, maximum)
    return min(maximum, delay * random.uniform(0.8, 1.2))


def _safe_error_label(exc: Exception) -> str:
    """Return useful connection diagnostics without exposing URLs or response bodies."""
    if isinstance(exc, websockets.exceptions.InvalidStatus):
        status = _http_status(exc)
        return f"HTTP {status}" if status is not None else "InvalidStatus"
    if isinstance(exc, socket.gaierror):
        return "DNS resolution failed"
    return type(exc).__name__


def _safe_response_headers(exc: Exception) -> dict[str, str]:
    """Keep only bounded, non-secret handshake provenance for gateway diagnosis."""
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None)
    if headers is None:
        return {}
    allowed = ("server", "via", "cf-ray", "x-request-id", "x-amzn-requestid", "x-cache", "date")
    try:
        normalized_headers = {str(name).lower(): value for name, value in headers.items()}
    except (AttributeError, TypeError):
        return {}
    safe: dict[str, str] = {}
    for name in allowed:
        value = normalized_headers.get(name)
        if not isinstance(value, str) or not value:
            continue
        normalized = "".join(character for character in value if character.isprintable()).strip()
        if normalized:
            safe[name] = normalized[:256]
    return safe
