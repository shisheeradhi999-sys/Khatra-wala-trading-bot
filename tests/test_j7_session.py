import json
import os
import time

import httpx
import pytest

from haise_hunter.j7_session import (
    REFRESH_COOKIE,
    J7RetryLater,
    J7Session,
    J7SessionError,
    J7SessionStore,
    refresh_j7_session,
)

INITIAL = "disposable-initial-session-for-test"
ROTATED = "disposable-rotated-session-for-test"


@pytest.fixture
def store(tmp_path):
    if os.name != "nt":
        pytest.skip("Windows DPAPI integration test")
    storage = J7SessionStore(tmp_path / "fixture.dpapi")
    storage.save(J7Session(INITIAL))
    return storage


@pytest.mark.asyncio
async def test_refresh_persists_rotated_cookie_encrypted_before_return(store):
    def handler(request):
        assert store.load().refresh_pending is True
        assert request.url.host == "core.j7tracker.io"
        assert request.headers["Origin"] == "https://j7tracker.io"
        assert request.headers["X-J7-Auth"] == "1"
        assert request.headers["Cookie"] == f"{REFRESH_COOKIE}={INITIAL}"
        return httpx.Response(
            200,
            headers={"Set-Cookie": f"{REFRESH_COOKIE}={ROTATED}; Path=/; Secure; HttpOnly"},
            json={
                "success": True,
                "token": "header.claims.signature",
                "expiresAt": int(time.time() * 1000) + 43_200_000,
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await refresh_j7_session(client, store)
    assert store.load() == result
    assert result.refresh == ROTATED and not result.refresh_pending
    assert ROTATED.encode() not in store.path.read_bytes()
    assert INITIAL.encode() not in store.path.read_bytes()
    assert result.access.encode() not in store.path.read_bytes()
    assert ROTATED not in repr(result)


@pytest.mark.asyncio
async def test_ambiguous_outcome_never_resends_previous_cookie(store):
    requests = []

    def timeout(request):
        requests.append(request.url.path)
        raise httpx.ReadTimeout("simulated failure")

    async with httpx.AsyncClient(transport=httpx.MockTransport(timeout)) as client:
        for _ in range(2):
            with pytest.raises(J7SessionError, match="outcome_uncertain"):
                await refresh_j7_session(client, store)
    assert requests == ["/api/auth/refresh"]
    assert store.load().refresh_pending is True


@pytest.mark.asyncio
async def test_documented_503_restores_unrotated_state(store):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(503))
    ) as client:
        with pytest.raises(J7RetryLater):
            await refresh_j7_session(client, store)
    assert store.load() == J7Session(INITIAL)


@pytest.mark.asyncio
async def test_provider_validation_does_not_echo_invalid_credential():
    from haise_hunter.api import app

    fake_value = "disposable-test-field-" * 20
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.post(
            "/configuration/setup",
            content=json.dumps({"helius_api_key": fake_value})[:-1],
            headers={"Content-Type": "application/json"},
        )
    assert response.status_code == 422
    assert fake_value not in response.text
