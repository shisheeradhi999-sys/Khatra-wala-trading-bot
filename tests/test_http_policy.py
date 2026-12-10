import httpx
import pytest

from haise_hunter.http_policy import ReadOnlyJsonGetPolicy


@pytest.mark.asyncio
async def test_read_only_policy_retries_429_then_caches_valid_json() -> None:
    requests = []
    waits = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(429, headers={"Retry-After": "0"}, request=request)
        return httpx.Response(200, json={"value": [1]}, request=request)

    policy = ReadOnlyJsonGetPolicy(
        min_interval_s=0,
        cache_ttl_s=30,
        attempts=3,
        sleep=sleep,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        first = await policy.get_json(client, "https://provider.invalid/data", params={"mint": "m"})
        first["value"].append(2)
        second = await policy.get_json(
            client, "https://provider.invalid/data", params={"mint": "m"}
        )

    assert len(requests) == 2
    assert waits == []
    assert second == {"value": [1]}


@pytest.mark.asyncio
async def test_read_only_policy_uses_exponential_backoff_and_timeout_retries() -> None:
    requests = []
    waits = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) < 3:
            return httpx.Response(503, request=request)
        return httpx.Response(200, json={"ok": True}, request=request)

    policy = ReadOnlyJsonGetPolicy(
        min_interval_s=0,
        cache_ttl_s=0,
        attempts=3,
        base_backoff_s=0.1,
        sleep=sleep,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await policy.get_json(client, "https://provider.invalid/data")
    assert result == {"ok": True}
    assert len(requests) == 3
    assert waits == [0.1, 0.2]


@pytest.mark.asyncio
async def test_read_only_policy_rejects_invalid_json_without_retry() -> None:
    requests = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, content=b"not-json", request=request)

    policy = ReadOnlyJsonGetPolicy(min_interval_s=0, cache_ttl_s=10, attempts=3)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ValueError, match="not valid JSON"):
            await policy.get_json(client, "https://provider.invalid/data")
    assert len(requests) == 1


@pytest.mark.asyncio
async def test_read_only_policy_bounds_streamed_response_size() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b'{"value":"too large"}', request=request)

    policy = ReadOnlyJsonGetPolicy(min_interval_s=0, cache_ttl_s=0, attempts=1)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ValueError, match="exceeds size limit"):
            await policy.get_json(
                client,
                "https://provider.invalid/data",
                max_response_bytes=8,
            )
