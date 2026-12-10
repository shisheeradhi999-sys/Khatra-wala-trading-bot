from datetime import datetime, timedelta

import pytest

from haise_hunter.provider_health import ProviderHealthRegistry


@pytest.mark.asyncio
async def test_provider_registry_tracks_health_without_recording_error_secrets() -> None:
    registry = ProviderHealthRegistry()

    async def success() -> str:
        return "ok"

    assert await registry.measure("dexscreener", success) == "ok"
    first = registry.snapshot()[0]
    assert first["healthy"] is True
    assert first["consecutive_failures"] == 0

    async def failure() -> None:
        raise RuntimeError("request failed for https://provider.invalid/?key=private")

    with pytest.raises(RuntimeError):
        await registry.measure("dexscreener", failure)
    status = registry.snapshot()[0]
    assert status["healthy"] is False
    assert status["consecutive_failures"] == 1
    assert status["last_error_type"] == "RuntimeError"
    assert "private" not in str(status)


@pytest.mark.asyncio
async def test_provider_registry_downgrades_old_success_to_stale_without_mutating_it() -> None:
    registry = ProviderHealthRegistry()

    async def success() -> str:
        return "ok"

    await registry.measure("dexscreener", success)
    original = registry.snapshot()[0]
    last_success = datetime.fromisoformat(original["last_success_at"])

    aged = registry.snapshot(
        {"dexscreener": 620.0},
        now=last_success + timedelta(seconds=621),
    )[0]

    assert aged["healthy"] is None
    assert aged["last_result_healthy"] is True
    assert aged["health_state"] == "stale"
    assert aged["stale"] is True
    assert aged["last_success_age_seconds"] == 621.0
    assert registry.snapshot()[0]["healthy"] is True
