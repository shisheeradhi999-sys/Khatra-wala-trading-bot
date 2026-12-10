import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from haise_hunter.config import Settings
from haise_hunter.crawler import (
    PumpPortalCrawler,
    _http_status,
    _retry_after_seconds,
    _retry_delay,
    _safe_error_label,
    _safe_response_headers,
)


@pytest.mark.asyncio
async def test_stop_interrupts_reconnect_backoff_without_network(monkeypatch) -> None:
    observed_failure = asyncio.Event()

    class FailingConnection:
        async def __aenter__(self):
            raise OSError("simulated DNS failure")

        async def __aexit__(self, *_args) -> bool:
            return False

    async def record_failure(*_args, **_kwargs) -> None:
        observed_failure.set()

    monkeypatch.setattr(
        "haise_hunter.crawler.websockets.connect",
        lambda *_args, **_kwargs: FailingConnection(),
    )
    monkeypatch.setattr("haise_hunter.crawler.provider_health.record", record_failure)
    crawler = PumpPortalCrawler(Settings(_env_file=None), lambda _event: asyncio.sleep(0))
    task = asyncio.create_task(crawler.run())
    await asyncio.wait_for(observed_failure.wait(), timeout=1)

    await crawler.stop()
    await asyncio.wait_for(task, timeout=0.5)
    assert task.done()
    assert crawler.connected is False


@pytest.mark.asyncio
async def test_connection_is_not_healthy_until_fresh_token_event_is_persisted(monkeypatch) -> None:
    health_updates = []

    async def record_health(name, **kwargs) -> None:
        health_updates.append((name, kwargs))

    monkeypatch.setattr("haise_hunter.crawler.provider_health.record", record_health)
    crawler = PumpPortalCrawler(Settings(_env_file=None), lambda _event: asyncio.sleep(0))
    now = datetime.now(UTC)
    crawler._run_started_at = now - timedelta(seconds=2)
    crawler._connected_at = now
    crawler._socket = object()

    assert crawler.connected is True
    assert crawler.ready is False
    assert health_updates == []

    too_old = {
        "mint": "TokenMint",
        "txType": "create",
        "_haise_received_at": (now - timedelta(seconds=1)).isoformat(),
    }
    await crawler.note_persisted_event(too_old)
    assert crawler.ready is False
    assert crawler.persisted_token_event_count == 0
    assert health_updates == []

    fresh = {
        "mint": "TokenMint",
        "txType": "create",
        "_haise_received_at": (now + timedelta(milliseconds=1)).isoformat(),
    }
    await crawler.note_persisted_event(fresh)
    assert crawler.ready is True
    assert crawler.persisted_token_event_count == 1
    assert crawler.last_persisted_token_event_at is not None
    assert health_updates[0][0] == "pumpportal"
    assert health_updates[0][1]["healthy"] is True

    # A reconnect creates a new readiness window; an event from the old socket is stale.
    crawler._connected_at = now + timedelta(seconds=1)
    assert crawler.ready is False
    await crawler.note_persisted_event(fresh)
    assert crawler.ready is False
    assert crawler.persisted_token_event_count == 1


def test_websocket_handshake_status_and_retry_after_are_reported_without_secrets(
    monkeypatch,
) -> None:
    import websockets

    response = SimpleNamespace(
        status_code=502,
        headers={
            "Retry-After": "12",
            "Server": "edge-proxy",
            "Via": "gateway-3",
            "X-Request-Id": "request-123",
            "Set-Cookie": "private-session=do-not-retain",
        },
    )
    error = websockets.exceptions.InvalidStatus(response)
    monkeypatch.setattr("haise_hunter.crawler.random.uniform", lambda _low, _high: 1.0)

    assert _http_status(error) == 502
    assert _retry_after_seconds(error) == 12.0
    assert _safe_error_label(error) == "HTTP 502"
    assert _safe_response_headers(error) == {
        "server": "edge-proxy",
        "via": "gateway-3",
        "x-request-id": "request-123",
    }
    assert _retry_delay(2.0, 502, 12.0, 300.0) == 12.0
    assert _retry_delay(2.0, 429, 800.0, 300.0) == 300.0
    assert _retry_delay(2.0, 401, None, 300.0) == 120.0


@pytest.mark.asyncio
async def test_502_handshake_updates_crawler_health_and_stops_backoff(monkeypatch) -> None:
    import websockets

    response = SimpleNamespace(
        status_code=502,
        headers={"Retry-After": "12", "Server": "edge-proxy", "Set-Cookie": "ignored"},
    )
    failure = websockets.exceptions.InvalidStatus(response)
    observed_failure = asyncio.Event()

    class FailingConnection:
        async def __aenter__(self):
            raise failure

        async def __aexit__(self, *_args) -> bool:
            return False

    async def record_failure(*_args, **_kwargs) -> None:
        observed_failure.set()

    monkeypatch.setattr(
        "haise_hunter.crawler.websockets.connect", lambda *_args, **_kwargs: FailingConnection()
    )
    monkeypatch.setattr("haise_hunter.crawler.random.uniform", lambda _low, _high: 1.0)
    monkeypatch.setattr("haise_hunter.crawler.provider_health.record", record_failure)
    crawler = PumpPortalCrawler(
        Settings(_env_file=None, pumpportal_retry_max_s=30), lambda _event: asyncio.sleep(0)
    )
    task = asyncio.create_task(crawler.run())
    await asyncio.wait_for(observed_failure.wait(), timeout=1)

    diagnostics = crawler.health()
    assert diagnostics["last_http_status"] == 502
    assert diagnostics["last_http_headers"] == {"server": "edge-proxy"}
    assert diagnostics["last_retry_after_s"] == 12.0
    assert diagnostics["next_retry_delay_s"] == 12.0

    await crawler.stop()
    await asyncio.wait_for(task, timeout=0.5)
    assert task.done()
