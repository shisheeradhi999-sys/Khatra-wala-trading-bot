from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

import httpx

from haise_hunter.config import Settings

logger = logging.getLogger(__name__)

READ_ONLY_METHODS = frozenset(
    {
        "getAccountInfo",
        "getBalance",
        "getBlockTime",
        "getEpochInfo",
        "getHealth",
        "getLatestBlockhash",
        "getMultipleAccounts",
        "getProgramAccounts",
        "getSignatureStatuses",
        "getSignaturesForAddress",
        "getSlot",
        "getTokenAccountsByOwner",
        "getTokenLargestAccounts",
        "getTokenSupply",
        "getTransaction",
        "getTransactionsForAddress",
        "getVersion",
    }
)
CACHEABLE_METHODS = frozenset(
    {
        "getAccountInfo",
        "getBalance",
        "getMultipleAccounts",
        "getTokenAccountsByOwner",
        "getTokenLargestAccounts",
        "getTokenSupply",
    }
)
TRANSIENT_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})


class RpcError(RuntimeError):
    """Sanitized RPC failure; provider URLs, which may contain API keys, are never included."""

    def __init__(
        self,
        method: str,
        reason: str,
        status_code: int | None = None,
        retry_after_s: float | None = None,
        rpc_error_code: int | None = None,
    ) -> None:
        self.method = method
        self.reason = reason
        self.status_code = status_code
        self.retry_after_s = retry_after_s
        self.rpc_error_code = rpc_error_code
        suffix = f" (HTTP {status_code})" if status_code is not None else ""
        super().__init__(f"Solana RPC {method} failed: {reason}{suffix}")


@dataclass
class ProviderHealth:
    name: str
    healthy: bool | None = None
    latency_ms: float | None = None
    consecutive_failures: int = 0
    last_success_at: str | None = None
    last_error_at: str | None = None
    last_error: str | None = None
    last_error_method: str | None = None
    cooldown_until: float = 0.0
    _failure_count: int = field(default=0, repr=False)

    def public_view(self) -> dict[str, Any]:
        return {
            "provider": self.name,
            "healthy": self.healthy,
            "latency_ms": self.latency_ms,
            "consecutive_failures": self.consecutive_failures,
            "last_success_at": self.last_success_at,
            "last_error_at": self.last_error_at,
            "last_error": self.last_error,
            "last_error_method": self.last_error_method,
        }


class SolanaRpcPool:
    """Failover pool for idempotent Solana JSON-RPC reads only.

    Transaction submission is intentionally outside this pool, so a failed send can never be
    replayed against a fallback endpoint by this class.
    """

    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None) -> None:
        self.settings = settings
        self._endpoints: list[tuple[str, str]] = []
        if settings.primary_rpc_url:
            self._endpoints.append(
                (
                    "helius" if settings.helius_api_key else "primary",
                    settings.primary_rpc_url.get_secret_value(),
                )
            )
        for index, url in enumerate(settings.rpc_fallback_urls, start=1):
            host = urlsplit(url).hostname
            provider_name = (
                "ankr"
                if host == "rpc.ankr.com"
                else "solana_public"
                if host == "api.mainnet.solana.com"
                else "publicnode"
                if host == "solana-rpc.publicnode.com"
                else f"fallback_{index}"
            )
            self._endpoints.append((provider_name, url))
        self._health = {name: ProviderHealth(name) for name, _ in self._endpoints}
        self._endpoint_locks = {name: asyncio.Lock() for name, _ in self._endpoints}
        self._last_request_at = {name: 0.0 for name, _ in self._endpoints}
        self._minimum_interval_s = {
            name: max(
                settings.rpc_min_interval_s,
                1.0
                if urlsplit(url).hostname in {"api.mainnet.solana.com", "solana-rpc.publicnode.com"}
                else 0.0,
            )
            for name, url in self._endpoints
        }
        self._client = client
        self._owns_client = client is None
        self._id_lock = asyncio.Lock()
        self._next_id = 0
        self._semaphore = asyncio.Semaphore(16)
        self._cache: dict[str, tuple[float, Any, dict[str, Any]]] = {}

    @property
    def configured(self) -> bool:
        return bool(self._endpoints)

    def health(self) -> list[dict[str, Any]]:
        return [state.public_view() for state in self._health.values()]

    async def call_readonly(self, method: str, params: list[Any]) -> Any:
        result, _metadata = await self.call_readonly_with_metadata(method, params)
        return result

    async def call_readonly_with_metadata(
        self, method: str, params: list[Any]
    ) -> tuple[Any, dict[str, Any]]:
        if method not in READ_ONLY_METHODS:
            raise ValueError(f"RPC method is not permitted by read-only client: {method}")
        if not self._endpoints:
            raise RpcError(method, "no provider is configured")

        cache_key = self._cache_key(method, params)
        ttl = self.settings.rpc_cache_ttl_s if method in CACHEABLE_METHODS else 0
        if ttl > 0:
            cached = self._cache.get(cache_key)
            if cached and cached[0] > time.monotonic():
                return cached[1], {**cached[2], "cache_hit": True}
            self._cache.pop(cache_key, None)

        now = time.monotonic()
        available = [
            endpoint
            for endpoint in self._endpoints
            if self._health[endpoint[0]].cooldown_until <= now
        ]
        if not available:
            # When every provider is cooling down, make one bounded probe against the provider
            # whose cooldown expires first instead of treating the outage as a healthy result.
            available = [
                min(self._endpoints, key=lambda item: self._health[item[0]].cooldown_until)
            ]

        errors: list[RpcError] = []
        for name, endpoint in available:
            state = self._health[name]
            for attempt in range(self.settings.rpc_retry_max_attempts + 1):
                try:
                    result = await self._request(name, endpoint, method, params)
                except RpcError as exc:
                    errors.append(exc)
                    retryable = exc.status_code in TRANSIENT_STATUS or exc.reason in {
                        "network error",
                        "timeout",
                        "invalid JSON response",
                        "invalid JSON-RPC envelope",
                    }
                    if exc.status_code is not None or retryable:
                        self._mark_failure(state, exc)
                    elif exc.rpc_error_code is not None or exc.reason.startswith("JSON-RPC error"):
                        self._mark_failure(state, exc)
                    if not retryable:
                        break
                    if name in {"solana_public", "publicnode"} and exc.status_code in {
                        403,
                        429,
                    }:
                        # A shared public endpoint should not be hammered after it
                        # explicitly rate-limits this client. Cool it down and fail closed.
                        break
                    if attempt < self.settings.rpc_retry_max_attempts:
                        delay = self._retry_delay(exc.retry_after_s, attempt)
                        await asyncio.sleep(delay)
                        continue
                    break
                else:
                    metadata = {
                        "provider": name,
                        "observed_at": datetime.now(UTC).isoformat(),
                        "latency_ms": self._health[name].latency_ms,
                        "cache_hit": False,
                    }
                    if ttl > 0:
                        self._cache[cache_key] = (time.monotonic() + ttl, result, metadata)
                        if len(self._cache) > 2048:
                            self._prune_cache()
                    return result, metadata

        if errors:
            final = errors[-1]
            raise RpcError(
                method,
                final.reason,
                final.status_code,
                retry_after_s=final.retry_after_s,
                rpc_error_code=final.rpc_error_code,
            ) from None
        raise RpcError(method, "no healthy provider available")

    async def probe_all(self) -> list[dict[str, Any]]:
        """Probe each configured endpoint directly with documented `getHealth` RPC."""
        for name, endpoint in self._endpoints:
            try:
                await self._request(name, endpoint, "getHealth", [])
            except RpcError as exc:
                self._mark_failure(self._health[name], exc)
                logger.warning("Solana RPC provider %s health probe failed: %s", name, exc.reason)
            else:
                logger.debug("Solana RPC provider %s health probe succeeded", name)
        return self.health()

    async def aclose(self) -> None:
        self._cache.clear()
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _request(self, name: str, endpoint: str, method: str, params: list[Any]) -> Any:
        async with self._id_lock:
            self._next_id += 1
            request_id = self._next_id
        async with self._endpoint_locks[name]:
            delay = self._minimum_interval_s[name] - (
                time.monotonic() - self._last_request_at[name]
            )
            if delay > 0:
                await asyncio.sleep(delay)
            started = time.monotonic()
            try:
                async with self._semaphore:
                    async with self._http_client().stream(
                        "POST",
                        endpoint,
                        json={
                            "jsonrpc": "2.0",
                            "id": request_id,
                            "method": method,
                            "params": params,
                        },
                        timeout=self.settings.rpc_request_timeout_s,
                    ) as response:
                        if response.status_code in TRANSIENT_STATUS:
                            raise RpcError(
                                method,
                                "provider temporarily unavailable",
                                response.status_code,
                                _retry_after(response.headers.get("Retry-After")),
                            )
                        if response.is_error:
                            error_body = bytearray()
                            async for chunk in response.aiter_bytes():
                                remaining = 4096 - len(error_body)
                                if remaining <= 0:
                                    break
                                error_body.extend(chunk[:remaining])
                                if len(chunk) > remaining:
                                    break
                            raise RpcError(
                                method,
                                _provider_http_error_reason(
                                    name, response.status_code, bytes(error_body)
                                ),
                                response.status_code,
                            )
                        content_length = response.headers.get("Content-Length")
                        if content_length and int(content_length) > 5_000_000:
                            raise RpcError(method, "response exceeded the 5 MB safety limit")
                        response_content = bytearray()
                        async for chunk in response.aiter_bytes():
                            response_content.extend(chunk)
                            if len(response_content) > 5_000_000:
                                raise RpcError(method, "response exceeded the 5 MB safety limit")
            except httpx.TimeoutException:
                self._last_request_at[name] = time.monotonic()
                raise RpcError(method, "timeout") from None
            except httpx.RequestError:
                self._last_request_at[name] = time.monotonic()
                raise RpcError(method, "network error") from None
            self._last_request_at[name] = time.monotonic()
        try:
            body = json.loads(response_content)
        except ValueError:
            raise RpcError(method, "invalid JSON response") from None
        if (
            not isinstance(body, dict)
            or body.get("jsonrpc") != "2.0"
            or body.get("id") != request_id
            or ("result" not in body and "error" not in body)
        ):
            raise RpcError(method, "invalid JSON-RPC envelope")
        if body.get("error") is not None:
            # Error details from upstream are not copied to user-visible errors because they
            # can contain provider-specific content or sensitive request values.
            upstream_error = body.get("error")
            code = upstream_error.get("code") if isinstance(upstream_error, dict) else None
            safe_code = code if type(code) is int else None
            reason = "JSON-RPC error" + (f" (code {safe_code})" if safe_code is not None else "")
            raise RpcError(method, reason, rpc_error_code=safe_code)
        state = self._health[name]
        state.healthy = True
        state.latency_ms = round((time.monotonic() - started) * 1000, 2)
        state.consecutive_failures = 0
        state._failure_count = 0
        state.cooldown_until = 0.0
        state.last_success_at = datetime.now(UTC).isoformat()
        state.last_error = None
        state.last_error_method = None
        return body["result"]

    def _http_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.settings.rpc_request_timeout_s)
        return self._client

    @staticmethod
    def _retry_delay(retry_after_s: float | None, attempt: int) -> float:
        # Retry-After is honored when present; bounded exponential backoff otherwise.
        if retry_after_s is not None:
            return min(10.0, max(0.0, retry_after_s))
        return min(3.0, 0.25 * (2**attempt))

    @staticmethod
    def _mark_failure(state: ProviderHealth, error: RpcError) -> None:
        state.healthy = False
        state.consecutive_failures += 1
        state._failure_count += 1
        state.last_error_at = datetime.now(UTC).isoformat()
        state.last_error = error.reason + (
            f" (HTTP {error.status_code})" if error.status_code is not None else ""
        )
        state.last_error_method = error.method
        cooldown = min(60.0, 2.0 ** min(state._failure_count, 6))
        state.cooldown_until = time.monotonic() + cooldown

    @staticmethod
    def _cache_key(method: str, params: list[Any]) -> str:
        encoded = json.dumps([method, params], sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(encoded.encode()).hexdigest()

    def _prune_cache(self) -> None:
        now = time.monotonic()
        self._cache = {key: value for key, value in self._cache.items() if value[0] > now}


class SolanaHistoryReader:
    """Bounded, provenance-preserving address history reader using standard Solana RPC."""

    def __init__(self, rpc: SolanaRpcPool) -> None:
        self.rpc = rpc

    async def recent_transactions(
        self,
        address: str,
        limit: int = 100,
        before: str | None = None,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        if not 1 <= limit <= 100:
            raise ValueError("history limit must be between 1 and 100")
        if self.rpc.settings.solana_rpc_history_mode == "helius":
            return await self._helius_transactions(address, limit, cursor)
        signatures: list[dict[str, Any]] = []
        cursor = before
        while len(signatures) < limit:
            page_size = min(1000, limit - len(signatures))
            options: dict[str, Any] = {"limit": page_size, "commitment": "confirmed"}
            if cursor:
                options["before"] = cursor
            page = await self.rpc.call_readonly("getSignaturesForAddress", [address, options])
            if not isinstance(page, list):
                raise RpcError("getSignaturesForAddress", "invalid result shape")
            if not page:
                break
            signatures.extend(row for row in page if isinstance(row, dict))
            cursor = str(page[-1].get("signature") or "") or None
            if len(page) < page_size or cursor is None:
                break
        observations = []
        for row in signatures[:limit]:
            signature = row.get("signature")
            if not isinstance(signature, str) or not signature:
                continue
            transaction = await self.rpc.call_readonly(
                "getTransaction",
                [
                    signature,
                    {
                        "encoding": "jsonParsed",
                        "commitment": "confirmed",
                        "maxSupportedTransactionVersion": 1,
                    },
                ],
            )
            observations.append(
                {
                    "signature": signature,
                    "slot": row.get("slot"),
                    "block_time": row.get("blockTime"),
                    "confirmation_status": row.get("confirmationStatus"),
                    "failed": bool(row.get("err")),
                    "transaction": transaction,
                    "source": "Solana JSON-RPC getSignaturesForAddress/getTransaction",
                    "retrieved_at": datetime.now(UTC).isoformat(),
                }
            )
        return {
            "address": address,
            "transactions": observations,
            "requested_limit": limit,
            "complete_history": False,
            "interpretation": "Bounded confirmed-RPC window; this is not complete wallet PnL or funding attribution.",
        }

    async def _helius_transactions(
        self, address: str, limit: int, cursor: str | None
    ) -> dict[str, Any]:
        options: dict[str, Any] = {
            "transactionDetails": "full",
            "limit": limit,
            "sortOrder": "desc",
            "filters": {"tokenAccounts": "balanceChanged"},
        }
        if cursor:
            options["paginationToken"] = cursor
        result = await self.rpc.call_readonly("getTransactionsForAddress", [address, options])
        if not isinstance(result, dict) or not isinstance(result.get("data"), list):
            raise RpcError("getTransactionsForAddress", "invalid result shape")
        observed_at = datetime.now(UTC).isoformat()
        observations = []
        for row in result["data"][:limit]:
            if not isinstance(row, dict):
                continue
            observations.append(
                {
                    **row,
                    "source": "Helius getTransactionsForAddress",
                    "retrieved_at": observed_at,
                }
            )
        return {
            "address": address,
            "transactions": observations,
            "requested_limit": limit,
            "next_cursor": result.get("paginationToken"),
            "complete_history": False,
            "interpretation": "Helius paginated confirmed history; bounded page, not complete wallet PnL or funding attribution.",
        }


def _retry_after(value: str | None) -> float | None:
    try:
        parsed = float(value or "")
        return parsed if parsed >= 0 else None
    except ValueError:
        return None


def _provider_http_error_reason(provider: str, status_code: int, body: bytes) -> str:
    """Return actionable, credential-free explanations for known provider failures."""
    if provider == "ankr" and status_code == 403:
        body_text = body.decode("utf-8", errors="ignore").lower()
        if "-32052" in body_text or "not allowed to access blockchain" in body_text:
            return (
                "Ankr key is not entitled to Solana (-32052); enable Solana in the Ankr project settings "
                "or use a free plan that includes it. Do not upgrade to a paid plan without approval."
            )
        if "-32054" in body_text or "not allowed to access from this ip" in body_text:
            return "Ankr rejected this machine's IP; check the API key's IP allowlist."
        if "-32053" in body_text or "not allowed to access method" in body_text:
            return "Ankr key is not entitled to this Solana RPC method; check its project method access."
        if "-32051" in body_text or "api key disabled" in body_text:
            return "Ankr API key is disabled; re-enable it in the Ankr project settings."
        return "Ankr denied access (HTTP 403); check key status, Solana chain access, method access, and IP allowlist."
    if status_code == 401:
        return "RPC provider authentication failed; verify the configured credential."
    if status_code == 403:
        return "RPC provider denied access; verify key entitlement, method access, and IP restrictions."
    return "provider rejected request"
