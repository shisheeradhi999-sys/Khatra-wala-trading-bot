from datetime import UTC, datetime, timedelta

from haise_hunter import api


def test_rpc_health_view_downgrades_expired_success(monkeypatch) -> None:
    monkeypatch.setattr(api.settings, "rpc_health_interval_s", 30.0)
    monkeypatch.setattr(api.settings, "rpc_request_timeout_s", 8.0)
    now = datetime(2026, 11, 24, 5, 0, tzinfo=UTC)
    states = [
        {
            "provider": "primary",
            "healthy": True,
            "last_success_at": (now - timedelta(seconds=100)).isoformat(),
        }
    ]

    result = api._rpc_health_view(states, now=now)[0]

    assert result["healthy"] is None
    assert result["last_result_healthy"] is True
    assert result["health_state"] == "stale"
    assert result["stale"] is True
    assert result["last_success_age_seconds"] == 100.0
    assert states[0]["healthy"] is True


def test_rpc_health_view_keeps_recent_success_and_failure_states(monkeypatch) -> None:
    monkeypatch.setattr(api.settings, "rpc_health_interval_s", 30.0)
    monkeypatch.setattr(api.settings, "rpc_request_timeout_s", 8.0)
    now = datetime(2026, 11, 24, 5, 0, tzinfo=UTC)
    result = api._rpc_health_view(
        [
            {
                "provider": "primary",
                "healthy": True,
                "last_success_at": (now - timedelta(seconds=10)).isoformat(),
            },
            {"provider": "fallback_1", "healthy": False},
        ],
        now=now,
    )

    assert result[0]["healthy"] is True
    assert result[0]["health_state"] == "healthy"
    assert result[1]["healthy"] is False
    assert result[1]["health_state"] == "unhealthy"
