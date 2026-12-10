"""Read-only client for the documented J7Tracker social Socket.IO feed."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import httpx

from haise_hunter.j7_session import (
    REFRESH_MARGIN,
    J7RetryLater,
    J7SessionError,
    J7SessionStore,
    refresh_j7_session,
)

HOSTS = ("https://nyc.j7tracker.io", "https://dfw.j7tracker.io")
PLATFORMS = {
    "TRUTH SOCIAL": "truth_social",
    "INSTAGRAM": "instagram",
    "TIKTOK": "tiktok",
    "YOUTUBE": "youtube",
    "BINANCE SQUARE": "binance_square",
}


async def run_j7_feed(
    token: str | None,
    on_live: Callable[[str, dict[str, Any], datetime], Awaitable[None]],
    on_status: Callable[[str, dict[str, Any]], Awaitable[None]],
    *,
    session_store: J7SessionStore | None = None,
    watched_handles: frozenset[str] = frozenset(),
) -> None:
    try:
        import socketio
    except ImportError:
        await on_status("dependency_missing", {})
        return

    retry_s = 5
    host_index = 0
    verified_token = None
    async with httpx.AsyncClient(timeout=12, trust_env=False) as client:
        while True:
            next_renewal = None
            if session_store:
                try:
                    session = session_store.load()
                    if session.refresh_pending:
                        raise J7SessionError("refresh_outcome_uncertain_new_session_required")
                    if (
                        not session.access
                        or session.expires_at / 1000 - time.time() <= REFRESH_MARGIN
                    ):
                        session = await refresh_j7_session(client, session_store)
                        await on_status(
                            "renewed", {"expires_at_unix_s": session.expires_at // 1000}
                        )
                except J7RetryLater:
                    await on_status("renewal_delayed", {})
                    await asyncio.sleep(60)
                    continue
                except J7SessionError as exc:
                    await on_status("renewal_needs_operator", {"reason": str(exc)})
                    return
                token = session.access
                next_renewal = session.expires_at / 1000 - REFRESH_MARGIN
            if not token:
                await on_status("needs_access_token", {})
                return
            if watched_handles and token != verified_token:
                await verify_watched_accounts(client, token, watched_handles, on_status)
                verified_token = token
            rejected = await _run_session(
                socketio.AsyncClient,
                HOSTS[host_index],
                token,
                on_live,
                on_status,
                renew_at=next_renewal,
            )
            if rejected:
                await on_status("authentication_rejected", {})
                return
            if next_renewal is not None and time.time() >= next_renewal:
                retry_s = 5
                continue
            await on_status("reconnecting", {})
            await asyncio.sleep(retry_s)
            retry_s = min(retry_s * 2, 300)
            host_index = (host_index + 1) % len(HOSTS)


async def verify_watched_accounts(
    client: httpx.AsyncClient,
    token: str,
    watched_handles: frozenset[str],
    on_status: Callable[[str, dict[str, Any]], Awaitable[None]],
) -> None:
    try:
        response = await client.get(
            "https://core.j7tracker.io/api/watched-accounts",
            headers={"Authorization": f"Bearer {token}"},
            follow_redirects=False,
        )
        response.raise_for_status()
        data = response.json()
        if data.get("success") is not True:
            raise ValueError
        hidden = {str(item).lower() for item in data.get("hidden", [])}
        watched = set()
        for key in ("x", "truth", "ig", "bsq", "tiktok", "youtube"):
            for item in (data.get(key) or {}).get("accounts", []):
                if isinstance(item, dict) and isinstance(item.get("handle"), str):
                    handle = item["handle"].lower().lstrip("@")
                    if key != "x" or handle not in hidden:
                        watched.add(handle)
        custom = data.get("custom") or {}
        for key in ("accounts", "availableAccounts"):
            watched.update(str(item).lower().lstrip("@") for item in custom.get(key, []))
        await on_status(
            "watchlist_checked",
            {
                "tracked_handles": sorted(watched & watched_handles),
                "hidden_handles": sorted(hidden & watched_handles),
                "not_in_account_sample": sorted(watched_handles - watched - hidden),
                "x_accounts_returned": len((data.get("x") or {}).get("accounts", [])),
            },
        )
    except (httpx.HTTPError, AttributeError, ValueError, TypeError):
        await on_status("watchlist_check_unavailable", {})


async def _run_session(
    socket_client: Callable[..., Any],
    host: str,
    token: str,
    on_live: Callable[[str, dict[str, Any], datetime], Awaitable[None]],
    on_status: Callable[[str, dict[str, Any]], Awaitable[None]],
    *,
    renew_at: float | None = None,
) -> bool:
    auth_errors = {"invalid token", "invalid session", "account disabled", "unknown user"}
    queue: asyncio.Queue[tuple[str, dict[str, Any], datetime]] = asyncio.Queue(128)
    session_ended = asyncio.Event()
    auth_rejected = False
    backlog_received = False
    dropped = 0
    received_frames = 0
    last_status_at = 0.0
    sio = socket_client(reconnection=False, logger=False, engineio_logger=False, request_timeout=8)

    @sio.event
    async def connect() -> None:
        await sio.emit("user_connected", token)

    @sio.event
    async def disconnect(*_: Any) -> None:
        session_ended.set()

    @sio.on("connect_error")
    @sio.on("auth_error")
    async def rejected(info: Any) -> None:
        nonlocal auth_rejected
        if isinstance(info, dict):
            info = info.get("error") or info.get("message")
        auth_rejected = isinstance(info, str) and info.strip().lower() in auth_errors
        session_ended.set()

    @sio.on("initialTweets")
    async def backlog(items: Any) -> None:
        nonlocal backlog_received
        if isinstance(items, list):
            backlog_received = True
            await on_status("authenticated_awaiting_live", {"backlog_count": len(items)})

    def enqueue(kind: str, data: Any) -> None:
        nonlocal dropped
        if backlog_received and isinstance(data, dict):
            try:
                queue.put_nowait((kind, data, datetime.now(UTC)))
            except asyncio.QueueFull:
                dropped += 1

    @sio.on("tweet")
    async def tweet(data: Any) -> None:
        enqueue("tweet", data)

    @sio.on("external_message")
    async def external_message(data: Any) -> None:
        enqueue("external_message", data)

    try:
        await on_status("connecting", {})
        await sio.connect(host, transports=["websocket"], auth={"token": token}, wait_timeout=10)
        auth_deadline = asyncio.get_running_loop().time() + 15
        while not session_ended.is_set():
            if renew_at is not None and time.time() >= renew_at:
                break
            if not backlog_received and asyncio.get_running_loop().time() > auth_deadline:
                break
            try:
                item = await asyncio.wait_for(queue.get(), 1)
            except TimeoutError:
                continue
            if dropped:
                await on_status("receiving_with_drops", {"dropped_frames": dropped})
                dropped = 0
            received_frames += 1
            loop_time = asyncio.get_running_loop().time()
            if received_frames == 1 or loop_time - last_status_at >= 15:
                await on_status(
                    "receiving_live_frames",
                    {
                        "live_frames_this_connection": received_frames,
                        "latest_live_receipt_at": item[2].isoformat(),
                    },
                )
                last_status_at = loop_time
            await on_live(*item)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        # Exceptions can contain the upstream payload. Expose only their class.
        if not auth_rejected:
            await on_status("disconnected", {"error_type": type(exc).__name__})
    finally:
        await sio.shutdown()
    return auth_rejected
