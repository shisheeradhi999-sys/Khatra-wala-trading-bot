from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any, TypeVar

import httpx

T = TypeVar("T")


@dataclass
class ProviderStatus:
    name: str
    configured: bool = True
    healthy: bool | None = None
    consecutive_failures: int = 0
    last_success_at: str | None = None
    last_failure_at: str | None = None
    last_latency_ms: float | None = None
    last_error_type: str | None = None
    last_error_code: str | None = None


class ProviderHealthRegistry:
    """Secret-safe, process-local provider health summary for dashboards and alerts."""

    def __init__(self) -> None:
        self._items: dict[str, ProviderStatus] = {}
        self._lock = asyncio.Lock()

    async def record(
        self,
        name: str,
        *,
        configured: bool = True,
        healthy: bool,
        latency_ms: float | None = None,
        error: BaseException | None = None,
        error_code: str | None = None,
    ) -> None:
        async with self._lock:
            item = self._items.setdefault(name, ProviderStatus(name=name))
            item.configured = configured
            item.healthy = healthy
            item.last_latency_ms = latency_ms
            now = datetime.now(UTC).isoformat()
            if healthy:
                item.consecutive_failures = 0
                item.last_success_at = now
                item.last_error_type = None
                item.last_error_code = None
            else:
                item.consecutive_failures += 1
                item.last_failure_at = now
                item.last_error_type = type(error).__name__ if error else "ProviderError"
                item.last_error_code = error_code

    async def measure(
        self,
        name: str,
        operation: Callable[[], Awaitable[T]],
        *,
        configured: bool = True,
    ) -> T:
        started = time.perf_counter()
        try:
            result = await operation()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if isinstance(exc, httpx.HTTPStatusError):
                code = f"HTTP_{exc.response.status_code}"
            elif isinstance(exc, httpx.TimeoutException):
                code = "TIMEOUT"
            elif isinstance(exc, ValueError) and "response exceeds" in str(exc).lower():
                code = "RESPONSE_SIZE_LIMIT"
            else:
                code = type(exc).__name__
            await self.record(
                name,
                configured=configured,
                healthy=False,
                latency_ms=(time.perf_counter() - started) * 1000,
                error=exc,
                error_code=code,
            )
            raise
        await self.record(
            name,
            configured=configured,
            healthy=True,
            latency_ms=(time.perf_counter() - started) * 1000,
        )
        return result

    def snapshot(
        self,
        stale_after_seconds: dict[str, float] | None = None,
        *,
        now: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Return provider results with age-aware health, without mutating registry state.

        ``healthy`` is the latest operation result. For providers with a configured
        freshness window, an old successful result is reported as ``healthy=None``
        and ``health_state='stale'`` while preserving ``last_result_healthy``.
        """
        checked_at = now or datetime.now(UTC)
        thresholds = stale_after_seconds or {}
        result: list[dict[str, Any]] = []
        for name in sorted(self._items):
            item = asdict(self._items[name])
            max_age = thresholds.get(name)
            item["stale_after_seconds"] = max_age
            item["last_success_age_seconds"] = None
            item["stale"] = False
            item["last_result_healthy"] = item["healthy"]
            if item["last_success_at"]:
                try:
                    last_success = datetime.fromisoformat(item["last_success_at"])
                    if last_success.tzinfo is None:
                        last_success = last_success.replace(tzinfo=UTC)
                    age = max(0.0, (checked_at - last_success.astimezone(UTC)).total_seconds())
                    item["last_success_age_seconds"] = round(age, 3)
                    if max_age is not None and age > max_age and item["healthy"] is True:
                        item["healthy"] = None
                        item["stale"] = True
                except (TypeError, ValueError, OverflowError):
                    item["stale"] = True
                    if item["healthy"] is True and max_age is not None:
                        item["healthy"] = None
            if not item["configured"]:
                item["health_state"] = "unconfigured"
            elif item["stale"]:
                item["health_state"] = "stale"
            elif item["healthy"] is True:
                item["health_state"] = "healthy"
            elif item["healthy"] is False:
                item["health_state"] = "unhealthy"
            else:
                item["health_state"] = "not_probed"
            result.append(item)
        return result


provider_health = ProviderHealthRegistry()
