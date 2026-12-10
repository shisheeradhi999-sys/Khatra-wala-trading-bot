"""Read-only OHLCV adapter for the public GeckoTerminal API."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import httpx

from haise_hunter.candles import SUPPORTED_TIMEFRAMES
from haise_hunter.http_policy import ReadOnlyJsonGetPolicy
from haise_hunter.provider_health import provider_health


class GeckoTerminalClient:
    """Fetch public pool candles with one shared, conservative process rate cap."""

    BASE_URL = "https://api.geckoterminal.com/api/v2"
    MAX_LIMIT = 1000
    MAX_RESPONSE_BYTES = 2_000_000

    def __init__(
        self,
        transport: httpx.AsyncBaseTransport | None = None,
        policy: ReadOnlyJsonGetPolicy | None = None,
    ) -> None:
        self.transport = transport
        # GeckoTerminal's public docs describe a low, variable request budget.
        # One shared client instance spaces all calls to at most 10/minute;
        # one retry is still paced and successful responses are cached for 60s.
        self.policy = policy or ReadOnlyJsonGetPolicy(
            min_interval_s=6.0,
            cache_ttl_s=60.0,
            attempts=2,
            base_backoff_s=1.0,
            max_backoff_s=6.0,
            max_cache_items=128,
        )

    async def pool_ohlcv(
        self,
        pool_address: str,
        *,
        timeframe: str,
        token_side: str = "base",
        limit: int = 100,
    ) -> dict[str, Any]:
        if timeframe not in SUPPORTED_TIMEFRAMES:
            raise ValueError("Unsupported GeckoTerminal candle timeframe")
        if token_side not in {"base", "quote"}:
            raise ValueError("Token side must be base or quote")
        if not 1 <= limit <= self.MAX_LIMIT:
            raise ValueError("Candle request limit is outside the supported range")
        if not _valid_address(pool_address):
            raise ValueError("Pool address is invalid")
        spec = SUPPORTED_TIMEFRAMES[timeframe]
        url = f"{self.BASE_URL}/networks/solana/pools/{pool_address}/ohlcv/{spec.provider_unit}"
        params = {
            "aggregate": str(spec.aggregate),
            "limit": str(limit),
            "currency": "usd",
            "token": token_side,
        }
        return await provider_health.measure(
            "geckoterminal",
            lambda: self._request(url, params, timeframe),
        )

    async def _request(self, url: str, params: dict[str, str], timeframe: str) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=12.0, transport=self.transport) as client:
            payload = await self.policy.get_json(
                client,
                url,
                params=params,
                headers={"Accept": "application/json"},
                max_response_bytes=self.MAX_RESPONSE_BYTES,
            )
        if not isinstance(payload, dict):
            raise ValueError("GeckoTerminal OHLCV response must be a JSON object")
        data = payload.get("data")
        attributes = data.get("attributes") if isinstance(data, dict) else None
        bars = attributes.get("ohlcv_list") if isinstance(attributes, dict) else None
        if not isinstance(bars, list):
            raise ValueError("GeckoTerminal response omitted OHLCV records")
        return {
            "source": "GeckoTerminal public API v2",
            "source_url": "https://api.geckoterminal.com/docs/index.html",
            "observed_at": datetime.now(UTC).isoformat(),
            "timeframe": timeframe,
            "currency": params["currency"],
            "token_side": params["token"],
            "ohlcv_list": bars,
        }


def _valid_address(value: str) -> bool:
    return (
        isinstance(value, str)
        and 32 <= len(value) <= 44
        and all(
            char in "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz" for char in value
        )
    )
