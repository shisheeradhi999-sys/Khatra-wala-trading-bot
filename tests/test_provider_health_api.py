from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from haise_hunter.provider_health import ProviderHealthRegistry


@pytest.mark.asyncio
async def test_provider_endpoint_does_not_show_stale_success_as_healthy(monkeypatch) -> None:
    from haise_hunter import api

    registry = ProviderHealthRegistry()
    await registry.record("dexscreener", healthy=True)
    await registry.record("pump_curve_rpc", healthy=True)
    registry._items["dexscreener"].last_success_at = (
        datetime.now(UTC) - timedelta(seconds=700)
    ).isoformat()
    monkeypatch.setattr(api, "provider_health", registry)
    monkeypatch.setattr(
        api,
        "crawler",
        SimpleNamespace(
            connected=True,
            ready=True,
            last_persisted_token_event_at="2026-11-24T00:00:00+00:00",
        ),
    )

    response = await api.providers_health()
    providers = {item["name"]: item for item in response["providers"]}

    assert providers["dexscreener"]["healthy"] is None
    assert providers["dexscreener"]["last_result_healthy"] is True
    assert providers["dexscreener"]["health_state"] == "stale"
    assert providers["pumpportal"]["healthy"] is True
    assert providers["pumpportal"]["health_state"] == "healthy"
    assert providers["pump_curve_rpc"]["health_state"] == "healthy"
    assert providers["geckoterminal"]["configured"] is True
    assert providers["geckoterminal"]["healthy"] is None
    assert providers["geckoterminal"]["health_state"] == "not_probed"
