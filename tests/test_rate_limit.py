import httpx
import pytest
from fastapi import FastAPI

from haise_hunter.rate_limit import InMemoryRateLimitMiddleware


@pytest.mark.asyncio
async def test_rate_limit_rejects_excess_requests_and_marks_control_budget() -> None:
    app = FastAPI()
    app.add_middleware(
        InMemoryRateLimitMiddleware,
        requests_per_minute=3,
        control_requests_per_minute=1,
    )

    @app.get("/health")
    async def health():
        return {"ok": True}

    @app.post("/control/pause")
    async def pause():
        return {"paused": True}

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        first = await client.get("/health")
        second = await client.get("/health")
        third = await client.get("/health")
        limited = await client.get("/health")
        control = await client.post("/control/pause")
        control_limited = await client.post("/control/pause")
    assert first.status_code == second.status_code == third.status_code == 200
    assert limited.status_code == 429
    assert limited.headers["X-RateLimit-Remaining"] == "0"
    assert control.status_code == 200
    assert control_limited.status_code == 429
