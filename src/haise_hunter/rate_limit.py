from __future__ import annotations

import asyncio
import math
import time
from collections import deque

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response


class InMemoryRateLimitMiddleware(BaseHTTPMiddleware):
    """Per-process IP request limits; do not trust forwarded headers by default."""

    WINDOW_SECONDS = 60.0

    def __init__(
        self,
        app,
        requests_per_minute: int = 120,
        control_requests_per_minute: int = 20,
    ) -> None:
        super().__init__(app)
        self.requests_per_minute = requests_per_minute
        self.control_requests_per_minute = control_requests_per_minute
        self._requests: dict[str, deque[float]] = {}
        self._lock = asyncio.Lock()
        self._last_cleanup = time.monotonic()

    async def dispatch(self, request: Request, call_next) -> Response:
        host = request.client.host if request.client else "unknown"
        control_request = _is_control_request(request)
        limit = self.control_requests_per_minute if control_request else self.requests_per_minute
        bucket = f"{host}:control" if control_request else f"{host}:general"
        now = time.monotonic()
        async with self._lock:
            if now - self._last_cleanup >= self.WINDOW_SECONDS:
                self._requests = {
                    key: times
                    for key, times in self._requests.items()
                    if times and now - times[-1] < self.WINDOW_SECONDS
                }
                self._last_cleanup = now
            times = self._requests.setdefault(bucket, deque())
            while times and now - times[0] >= self.WINDOW_SECONDS:
                times.popleft()
            if len(times) >= limit:
                retry_after = max(1, math.ceil(self.WINDOW_SECONDS - (now - times[0])))
                return JSONResponse(
                    {"detail": "Request rate limit exceeded"},
                    status_code=429,
                    headers={
                        "Retry-After": str(retry_after),
                        "X-RateLimit-Limit": str(limit),
                        "X-RateLimit-Remaining": "0",
                    },
                )
            times.append(now)
            remaining = max(0, limit - len(times))
        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return response


def _is_control_request(request: Request) -> bool:
    path = request.url.path
    method = request.method.upper()
    return path.startswith("/control/") or (
        method == "POST" and (path.startswith("/kill-list") or path.startswith("/developers/"))
    )
