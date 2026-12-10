from __future__ import annotations

import asyncio
import copy
import email.utils
import hashlib
import json
import time
from collections import OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlencode

import httpx


class ReadOnlyJsonGetPolicy:
    """Bounded GET-only throttling, retry, and short-cache policy for public data APIs."""

    RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})

    def __init__(
        self,
        *,
        min_interval_s: float,
        cache_ttl_s: float,
        attempts: int = 3,
        base_backoff_s: float = 0.25,
        max_backoff_s: float = 4.0,
        max_cache_items: int = 512,
        sleep: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        self.min_interval_s = max(0.0, min_interval_s)
        self.cache_ttl_s = max(0.0, cache_ttl_s)
        self.attempts = max(1, min(5, attempts))
        self.base_backoff_s = max(0.0, base_backoff_s)
        self.max_backoff_s = max(self.base_backoff_s, max_backoff_s)
        self.max_cache_items = max(1, max_cache_items)
        self._sleep = sleep
        self._last_request_at = 0.0
        self._lock = asyncio.Lock()
        self._cache: OrderedDict[str, tuple[float, Any]] = OrderedDict()

    async def get_json(
        self,
        client: httpx.AsyncClient,
        url: str,
        *,
        params: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
        max_response_bytes: int | None = None,
    ) -> Any:
        if max_response_bytes is not None and max_response_bytes < 1:
            raise ValueError("max_response_bytes must be positive")
        cache_key = _cache_key(url, params or {})
        cached = self._get_cached(cache_key)
        if cached is not None:
            return cached
        async with self._lock:
            cached = self._get_cached(cache_key)
            if cached is not None:
                return cached
            last_error: BaseException | None = None
            for attempt in range(self.attempts):
                await self._pace()
                try:
                    if max_response_bytes is None:
                        response = await client.get(url, params=params, headers=headers)
                        status_code = response.status_code
                        response_headers = response.headers
                        body = response.content
                    else:
                        body_buffer = bytearray()
                        async with client.stream(
                            "GET", url, params=params, headers=headers
                        ) as response:
                            status_code = response.status_code
                            response_headers = response.headers
                            if status_code not in self.RETRYABLE_STATUS:
                                response.raise_for_status()
                                content_length = response_headers.get("Content-Length")
                                if content_length and int(content_length) > max_response_bytes:
                                    raise ValueError(
                                        "Read-only provider response exceeds size limit"
                                    )
                                async for chunk in response.aiter_bytes():
                                    body_buffer.extend(chunk)
                                    if len(body_buffer) > max_response_bytes:
                                        raise ValueError(
                                            "Read-only provider response exceeds size limit"
                                        )
                        body = bytes(body_buffer)
                    if status_code in self.RETRYABLE_STATUS:
                        last_error = httpx.HTTPStatusError(
                            "transient provider response",
                            request=response.request,
                            response=response,
                        )
                        if attempt + 1 < self.attempts:
                            await self._backoff(attempt, response_headers.get("Retry-After"))
                            continue
                    response.raise_for_status()
                    try:
                        payload = json.loads(body)
                    except (json.JSONDecodeError, ValueError):
                        raise ValueError("Read-only provider response was not valid JSON") from None
                    self._cache_json(cache_key, payload)
                    return copy.deepcopy(payload)
                except (httpx.TimeoutException, httpx.NetworkError) as exc:
                    last_error = exc
                    if attempt + 1 >= self.attempts:
                        raise
                    await self._backoff(attempt)
            if last_error is not None:
                raise last_error
            raise RuntimeError("Read-only provider request ended without a response")

    def _get_cached(self, key: str) -> Any | None:
        cached = self._cache.get(key)
        if cached is None:
            return None
        expires_at, value = cached
        if time.monotonic() >= expires_at:
            del self._cache[key]
            return None
        self._cache.move_to_end(key)
        return copy.deepcopy(value)

    def _cache_json(self, key: str, value: Any) -> None:
        if self.cache_ttl_s <= 0:
            return
        self._cache[key] = (time.monotonic() + self.cache_ttl_s, copy.deepcopy(value))
        self._cache.move_to_end(key)
        while len(self._cache) > self.max_cache_items:
            self._cache.popitem(last=False)

    async def _pace(self) -> None:
        delay = self.min_interval_s - (time.monotonic() - self._last_request_at)
        if delay > 0:
            await self._sleep(delay)
        self._last_request_at = time.monotonic()

    async def _backoff(self, attempt: int, retry_after: str | None = None) -> None:
        server_delay = _retry_after_seconds(retry_after)
        if server_delay is not None:
            delay = min(self.max_backoff_s, server_delay)
        else:
            delay = min(self.max_backoff_s, self.base_backoff_s * (2**attempt))
        if delay > 0:
            await self._sleep(delay)


def _cache_key(url: str, params: dict[str, str]) -> str:
    query = urlencode(sorted(params.items()))
    return hashlib.sha256(f"{url}?{query}".encode()).hexdigest()


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value)
        return max(0.0, seconds) if seconds < 86_400 else 86_400.0
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(value)
            if when.tzinfo is None:
                when = when.replace(tzinfo=UTC)
            return max(0.0, (when - datetime.now(UTC)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return None
