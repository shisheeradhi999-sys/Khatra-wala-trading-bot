from __future__ import annotations

import asyncio
import json
import math
import re
import time
from datetime import UTC, datetime
from typing import Any

import httpx

from haise_hunter.config import Settings
from haise_hunter.http_policy import ReadOnlyJsonGetPolicy
from haise_hunter.provider_health import provider_health

WSOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


class DexScreenerClient:
    """Read-only market/pool observations from the documented DexScreener API."""

    BASE_URL = "https://api.dexscreener.com"

    def __init__(
        self,
        transport: httpx.AsyncBaseTransport | None = None,
        policy: ReadOnlyJsonGetPolicy | None = None,
    ) -> None:
        self.transport = transport
        self.policy = policy or ReadOnlyJsonGetPolicy(
            min_interval_s=0.25,
            cache_ttl_s=10.0,
            attempts=3,
        )

    async def token_market(self, mint: str) -> dict[str, Any] | None:
        return await provider_health.measure("dexscreener", lambda: self._token_market(mint))

    async def token_markets(self, mints: list[str]) -> dict[str, dict[str, Any]]:
        """Fetch one bounded batch of up to 30 Solana token pair snapshots.

        This uses DexScreener's documented public tokens endpoint. A returned
        ``no_indexed_pool`` record means the endpoint answered successfully but
        did not return an indexed pair; it is not evidence of zero trading.
        """
        unique = list(dict.fromkeys(mints))
        if not unique:
            return {}
        if len(unique) > 30:
            raise ValueError("DexScreener token batch is limited to 30 mints")
        if any(not _valid_solana_mint(mint) for mint in unique):
            raise ValueError("DexScreener token batch contains an invalid mint")
        return await provider_health.measure("dexscreener", lambda: self._token_markets(unique))

    async def _token_markets(self, mints: list[str]) -> dict[str, dict[str, Any]]:
        address_list = ",".join(mints)
        async with httpx.AsyncClient(timeout=8.0, transport=self.transport) as client:
            pairs = await self.policy.get_json(
                client, f"{self.BASE_URL}/tokens/v1/solana/{address_list}"
            )
            if not isinstance(pairs, list) or any(not isinstance(pair, dict) for pair in pairs):
                raise ValueError("DexScreener token batch response must be a list of pairs")
            requested = set(mints)
            by_mint: dict[str, list[tuple[dict[str, Any], str]]] = {mint: [] for mint in mints}
            for pair in pairs:
                base_address = (pair.get("baseToken") or {}).get("address")
                quote_address = (pair.get("quoteToken") or {}).get("address")
                if pair.get("chainId") != "solana":
                    continue
                if base_address in requested:
                    by_mint[base_address].append((pair, "base"))
                if quote_address in requested and quote_address != base_address:
                    by_mint[quote_address].append((pair, "quote"))
            sol_usd = await self._sol_price_usd(client) if pairs else None

        observed_at = datetime.now(UTC).isoformat()
        results: dict[str, dict[str, Any]] = {}
        for mint, mint_pairs in by_mint.items():
            if not mint_pairs:
                results[mint] = {
                    "source": "DexScreener tokens API",
                    "observed_at": observed_at,
                    "mint": mint,
                    "status": "no_indexed_pool",
                    "pair_count": len(mint_pairs),
                    "interpretation": "No indexed Solana pair was returned; this is not proof of no trading or no pool.",
                }
                continue
            pair, orientation = max(
                mint_pairs,
                key=lambda row: (
                    _nonnegative_number((row[0].get("liquidity") or {}).get("usd")) or 0
                ),
            )
            results[mint] = _dex_pair_snapshot(
                pair, mint, sol_usd, observed_at, orientation=orientation
            )
        return results

    async def _token_market(self, mint: str) -> dict[str, Any] | None:
        async with httpx.AsyncClient(timeout=8.0, transport=self.transport) as client:
            pairs = await self.policy.get_json(
                client, f"{self.BASE_URL}/token-pairs/v1/solana/{mint}"
            )
            if not isinstance(pairs, list):
                raise ValueError("DexScreener token-pairs response must be a list")
            matching = [
                pair
                for pair in pairs
                if isinstance(pair, dict)
                and pair.get("chainId") == "solana"
                and mint
                in {
                    (pair.get("baseToken") or {}).get("address"),
                    (pair.get("quoteToken") or {}).get("address"),
                }
                and _positive((pair.get("liquidity") or {}).get("usd"))
            ]
            if not matching:
                return None
            pair = max(
                matching, key=lambda row: _positive((row.get("liquidity") or {}).get("usd")) or 0
            )
            sol_usd = await self._sol_price_usd(client)
        liquidity_usd = _positive((pair.get("liquidity") or {}).get("usd"))
        base_token = pair.get("baseToken") or {}
        price_usd = _positive(pair.get("priceUsd")) if base_token.get("address") == mint else None
        return {
            "source": "DexScreener token-pairs API",
            "observed_at": datetime.now(UTC).isoformat(),
            "mint": mint,
            "pair_address": pair.get("pairAddress"),
            "dex_id": pair.get("dexId"),
            "base_token": base_token,
            "quote_token": pair.get("quoteToken"),
            "liquidity_usd": liquidity_usd,
            "liquidity_sol_estimate": liquidity_usd / sol_usd
            if liquidity_usd and sol_usd
            else None,
            "sol_price_usd": sol_usd,
            "volume_h24_usd": _positive((pair.get("volume") or {}).get("h24")),
            "price_usd": price_usd,
            "price_sol_estimate": price_usd / sol_usd
            if price_usd and sol_usd and sol_usd > 0
            else None,
            "fdv_usd": _positive(pair.get("fdv")),
            "pair_created_at_ms": pair.get("pairCreatedAt"),
            "pair_url": pair.get("url"),
        }

    async def _sol_price_usd(self, client: httpx.AsyncClient) -> float | None:
        pairs = await self.policy.get_json(client, f"{self.BASE_URL}/tokens/v1/solana/{WSOL_MINT}")
        if not isinstance(pairs, list):
            raise ValueError("DexScreener wrapped-SOL response must be a list")
        matching = [
            pair
            for pair in pairs
            if isinstance(pair, dict)
            and pair.get("chainId") == "solana"
            and WSOL_MINT
            in {
                (pair.get("baseToken") or {}).get("address"),
                (pair.get("quoteToken") or {}).get("address"),
            }
            and _positive((pair.get("liquidity") or {}).get("usd"))
            and _sol_price_usd_from_pair(pair)
        ]
        if not matching:
            return None
        best = max(
            matching, key=lambda row: _positive((row.get("liquidity") or {}).get("usd")) or 0
        )
        return _sol_price_usd_from_pair(best)


class JupiterQuoteClient:
    """Read-only Jupiter Swap API v2 quote requests; this class never builds or sends swaps."""

    BASE_URL = "https://api.jup.ag/swap/v2"

    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
        policy: ReadOnlyJsonGetPolicy | None = None,
    ) -> None:
        self.settings = settings
        self.transport = transport
        self.policy = policy or ReadOnlyJsonGetPolicy(
            min_interval_s=1.05 if settings.jupiter_api_key else 2.05,
            cache_ttl_s=1.0,
            attempts=3,
        )
        # Keyless Jupiter requests are documented at 0.5 RPS. Keep this
        # limiter separate even when the ordinary configured client has a key.
        self.keyless_policy = ReadOnlyJsonGetPolicy(
            min_interval_s=2.05, cache_ttl_s=1.0, attempts=2
        )

    async def round_trip(self, mint: str) -> dict[str, Any]:
        return await provider_health.measure("jupiter", lambda: self._round_trip(mint))

    async def round_trip_for_size(
        self, mint: str, amount_sol: float, *, keyless: bool = False
    ) -> dict[str, Any]:
        """Read-only, size-specific round-trip quotes; never builds a transaction.

        A pair of routes is only quote evidence. It does not prove that a token
        can be sold by an on-chain transaction or that a later fill will match.
        """
        if not _valid_solana_mint(mint):
            raise ValueError("Jupiter quote mint is invalid")
        if not math.isfinite(amount_sol) or not 0 < amount_sol <= 1.0:
            raise ValueError("Jupiter quote notional must be greater than zero and at most 1 SOL")
        return await provider_health.measure(
            "jupiter", lambda: self._round_trip_for_size(mint, amount_sol, keyless=keyless)
        )

    async def _round_trip_for_size(
        self, mint: str, amount_sol: float, *, keyless: bool
    ) -> dict[str, Any]:
        amount_lamports = int(amount_sol * 1_000_000_000)
        buy = await self._quote(WSOL_MINT, mint, amount_lamports, keyless=keyless)
        try:
            bought_amount = int(str(buy.get("outAmount") or "0"))
        except (TypeError, ValueError):
            bought_amount = 0
        if bought_amount <= 0:
            return {
                "status": "buy_route_unavailable",
                "quote_observed_at": datetime.now(UTC).isoformat(),
                "mint": mint,
                "notional_sol": amount_sol,
                "buy": _quote_summary(buy),
                "sell": None,
                "sell_route_available": False,
                "sellability_verified": False,
            }
        sell = await self._quote(mint, WSOL_MINT, bought_amount, keyless=keyless)
        try:
            sell_amount = int(str(sell.get("outAmount") or "0"))
        except (TypeError, ValueError):
            sell_amount = 0
        return {
            "status": "two_routes_quoted" if sell_amount > 0 else "sell_route_unavailable",
            "source": "Jupiter Swap API v2 GET /order without taker; quote only",
            "quote_observed_at": datetime.now(UTC).isoformat(),
            "mint": mint,
            "notional_sol": amount_sol,
            "buy": _quote_summary(buy),
            "sell": _quote_summary(sell),
            "sell_route_available": sell_amount > 0,
            "sellability_verified": False,
            "interpretation": "Read-only quote evidence only; no taker, transaction construction, signing, submission, or broadcast.",
        }

    async def _round_trip(self, mint: str) -> dict[str, Any]:
        amount_lamports = int(self.settings.risk_probe_amount_sol * 1_000_000_000)
        if amount_lamports <= 0:
            raise ValueError("risk probe size is below one lamport")
        buy = await self._quote(WSOL_MINT, mint, amount_lamports)
        try:
            bought_amount = int(str(buy.get("outAmount") or "0"))
        except ValueError:
            bought_amount = 0
        if bought_amount <= 0:
            return {"buy": _quote_summary(buy), "sell": None, "sell_route_available": False}
        sell = await self._quote(mint, WSOL_MINT, bought_amount)
        return {
            "source": "Jupiter Swap API v2 GET /order, quote-only (no taker, signing, or execution)",
            "observed_at": datetime.now(UTC).isoformat(),
            "probe_amount_sol": self.settings.risk_probe_amount_sol,
            "buy": _quote_summary(buy),
            "sell": _quote_summary(sell),
            "sell_route_available": bool(_positive(sell.get("outAmount"))),
            "interpretation": "A route quote is not an on-chain sellability simulation.",
        }

    async def _quote(
        self, input_mint: str, output_mint: str, amount: int, *, keyless: bool = False
    ) -> dict[str, Any]:
        headers = {}
        if self.settings.jupiter_api_key and not keyless:
            headers["x-api-key"] = self.settings.jupiter_api_key.get_secret_value()
        policy = self.keyless_policy if keyless else self.policy
        async with httpx.AsyncClient(timeout=10.0, transport=self.transport) as client:
            quote = await policy.get_json(
                client,
                f"{self.BASE_URL}/order",
                params={
                    "inputMint": input_mint,
                    "outputMint": output_mint,
                    "amount": str(amount),
                },
                headers=headers,
            )
        if not isinstance(quote, dict):
            raise ValueError("Jupiter order response must be an object")
        return quote


class TokenRiskProviderClient:
    """Transport for the configured risk-evidence contract; not a risk oracle itself."""

    MAX_RESPONSE_BYTES = 2_000_000

    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.settings = settings
        self._transport = transport

    async def inspect(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await provider_health.measure(
            "token_risk_provider",
            lambda: self._inspect(payload),
            configured=bool(self.settings.token_risk_provider_url),
        )

    async def _inspect(self, payload: dict[str, Any]) -> dict[str, Any]:
        url = self.settings.token_risk_provider_url
        if not url:
            raise ValueError("risk provider URL is not configured")
        headers = {}
        if self.settings.token_risk_provider_api_key:
            headers["Authorization"] = (
                f"Bearer {self.settings.token_risk_provider_api_key.get_secret_value()}"
            )
        chunks = bytearray()
        async with httpx.AsyncClient(timeout=8.0, transport=self._transport) as client:
            async with client.stream("POST", url, headers=headers, json=payload) as response:
                response.raise_for_status()
                content_length = response.headers.get("Content-Length")
                if content_length and int(content_length) > self.MAX_RESPONSE_BYTES:
                    raise ValueError("risk provider response exceeds 2 MB limit")
                async for chunk in response.aiter_bytes():
                    chunks.extend(chunk)
                    if len(chunks) > self.MAX_RESPONSE_BYTES:
                        raise ValueError("risk provider response exceeds 2 MB limit")
        try:
            evidence = json.loads(chunks)
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise ValueError("risk provider response is not valid JSON") from None
        if not isinstance(evidence, dict):
            raise ValueError("risk provider response must be an object")
        return evidence


class HeliusDasClient:
    """Bounded read-only Helius DAS adapter for public-wallet token holdings."""

    BASE_URL = "https://mainnet.helius-rpc.com/"
    MAX_RESPONSE_BYTES = 2_000_000

    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
        *,
        page_limit: int = 100,
        min_interval_s: float = 0.55,
    ) -> None:
        self.settings = settings
        self.transport = transport
        self.page_limit = page_limit
        self.min_interval_s = min_interval_s
        self._request_lock = asyncio.Lock()
        self._last_request_at = 0.0

    async def assets_by_owner(self, owner: str) -> dict[str, Any]:
        return await provider_health.measure(
            "helius_das",
            lambda: self._assets_by_owner(owner),
            configured=bool(self.settings.helius_api_key),
        )

    async def asset_by_mint(self, mint: str) -> dict[str, Any]:
        if not self.settings.helius_api_key or not _valid_solana_mint(mint):
            raise ValueError("Valid mint and configured Helius credentials required")
        result = await self._das_request("getAsset", {"id": mint})
        if result.get("id") != mint:
            raise ValueError("Helius asset does not match the requested mint")
        return result

    async def token_accounts_page(self, mint: str, cursor: str | None = None) -> dict:
        """One documented, rate-limited DAS mint inventory page with indexed-slot provenance."""
        if not self.settings.helius_api_key or not _valid_solana_mint(mint):
            raise ValueError("Valid mint and configured Helius credentials required")
        params = {"mint": mint, "limit": 1000, "options": {"showZeroBalance": False}}
        if cursor:
            params["cursor"] = cursor
        result = await self._das_request("getTokenAccounts", params)
        rows = result.get("token_accounts")
        if (
            not isinstance(rows, list)
            or len(rows) > 1000
            or type(result.get("last_indexed_slot")) is not int
        ):
            raise ValueError("Invalid token inventory or missing indexed slot")
        seen = set()
        for row in rows:
            if (
                not isinstance(row, dict)
                or row.get("mint") != mint
                or not _valid_solana_mint(row.get("owner", ""))
                or not _valid_solana_mint(row.get("address", ""))
                or type(row.get("amount")) is not int
                or row["amount"] < 0
                or row["address"] in seen
            ):
                raise ValueError("Invalid or duplicated indexed token account")
            seen.add(row["address"])
        cursor_value = result.get("cursor")
        if cursor_value is not None and not isinstance(cursor_value, str):
            raise ValueError("Invalid pagination cursor")
        return {"rows": rows, "cursor": cursor_value, "slot": result["last_indexed_slot"]}

    async def _das_request(self, method: str, params: dict) -> dict:
        async with self._request_lock:
            delay = self.min_interval_s - (time.monotonic() - self._last_request_at)
            if delay > 0:
                await asyncio.sleep(delay)
            try:
                async with httpx.AsyncClient(timeout=10.0, transport=self.transport) as client:
                    async with client.stream(
                        "POST",
                        self.BASE_URL,
                        params={"api-key": self.settings.helius_api_key.get_secret_value()},
                        headers={"content-type": "application/json"},
                        json={
                            "jsonrpc": "2.0",
                            "id": "haise-wallet-assets",
                            "method": method,
                            "params": params,
                        },
                    ) as response:
                        response.raise_for_status()
                        length = response.headers.get("Content-Length")
                        if length and int(length) > self.MAX_RESPONSE_BYTES:
                            raise ValueError("Helius DAS response exceeds the 2 MB safety limit")
                        content = bytearray()
                        async for chunk in response.aiter_bytes():
                            content.extend(chunk)
                            if len(content) > self.MAX_RESPONSE_BYTES:
                                raise ValueError(
                                    "Helius DAS response exceeds the 2 MB safety limit"
                                )
            except httpx.HTTPStatusError as exc:
                # Do not include request URLs: Helius API keys are query parameters.
                raise ValueError(f"Helius DAS returned HTTP {exc.response.status_code}") from None
            finally:
                self._last_request_at = time.monotonic()
        try:
            payload = json.loads(content)
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise ValueError("Helius DAS returned invalid JSON") from None
        if (
            not isinstance(payload, dict)
            or payload.get("jsonrpc") != "2.0"
            or payload.get("id") != "haise-wallet-assets"
        ):
            raise ValueError("Helius DAS returned an invalid JSON-RPC envelope")
        if payload.get("error") is not None:
            raise ValueError("Helius DAS returned a JSON-RPC error")
        result = payload.get("result")
        if not isinstance(result, dict):
            raise ValueError("Invalid DAS result")
        return result

    async def _assets_by_owner(self, owner: str) -> dict[str, Any]:
        if not self.settings.helius_api_key:
            raise ValueError("Helius API key is not configured")
        if not _valid_solana_mint(owner):
            raise ValueError("Wallet address is invalid")
        result = await self._das_request(
            "getAssetsByOwner",
            {
                "ownerAddress": owner,
                "page": 1,
                "limit": self.page_limit,
                "displayOptions": {"showFungible": True},
            },
        )
        items = result.get("items") if isinstance(result, dict) else None
        if not isinstance(items, list):
            raise ValueError("Helius DAS getAssetsByOwner result has an invalid shape")
        assets = []
        for item in items[: self.page_limit]:
            if not isinstance(item, dict):
                continue
            token = item.get("token_info") if isinstance(item.get("token_info"), dict) else {}
            content_data = item.get("content") if isinstance(item.get("content"), dict) else {}
            metadata = content_data.get("metadata") if isinstance(content_data, dict) else {}
            metadata = metadata if isinstance(metadata, dict) else {}
            price_info = (
                token.get("price_info") if isinstance(token.get("price_info"), dict) else {}
            )
            assets.append(
                {
                    "mint": item.get("id"),
                    "name": metadata.get("name"),
                    "symbol": metadata.get("symbol"),
                    "raw_balance": token.get("balance"),
                    "decimals": token.get("decimals"),
                    "price_usd": price_info.get("price_per_token"),
                    "token_program": token.get("token_program"),
                }
            )
        total = result.get("total") if isinstance(result, dict) else None
        return {
            "source": "Helius DAS getAssetsByOwner",
            "observed_at": datetime.now(UTC).isoformat(),
            "owner": owner,
            "assets": assets,
            "page": 1,
            "page_limit": self.page_limit,
            "reported_total": total if isinstance(total, int) else None,
            "complete": isinstance(total, int) and total <= self.page_limit,
            "interpretation": "Indexed present-day holdings only; not full transfer history, realized P/L, or proof of wallet control.",
        }


class RugCheckClient:
    """Read-only adapter for RugCheck's documented cached single-token report API."""

    BASE_URL = "https://api.rugcheck.xyz/v1/tokens"
    # Established assets can return cached reports over 2 MB.
    MAX_RESPONSE_BYTES = 4_000_000

    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
        policy: ReadOnlyJsonGetPolicy | None = None,
    ) -> None:
        self.settings = settings
        self.transport = transport
        self.policy = policy or ReadOnlyJsonGetPolicy(
            min_interval_s=settings.rugcheck_min_interval_s,
            cache_ttl_s=settings.rugcheck_cache_ttl_s,
            attempts=2,
        )

    async def inspect(self, mint: str) -> dict[str, Any]:
        return await provider_health.measure(
            "rugcheck",
            lambda: self._inspect(mint),
            configured=self.settings.rugcheck_enabled,
        )

    async def _inspect(self, mint: str) -> dict[str, Any]:
        if not self.settings.rugcheck_enabled:
            raise ValueError("RugCheck integration is disabled")
        if not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", mint or ""):
            raise ValueError("RugCheck mint identifier is invalid")
        url = f"{self.BASE_URL}/{mint}/report"
        async with httpx.AsyncClient(timeout=8.0, transport=self.transport) as client:
            report = await self.policy.get_json(
                client,
                url,
                headers={"accept": "application/json"},
                max_response_bytes=self.MAX_RESPONSE_BYTES,
            )
        if not isinstance(report, dict) or report.get("mint") != mint:
            raise ValueError("RugCheck report is invalid or belongs to a different mint")
        if len(json.dumps(report, separators=(",", ":")).encode("utf-8")) > self.MAX_RESPONSE_BYTES:
            raise ValueError("RugCheck report exceeds size limit")

        token = report.get("token") if isinstance(report.get("token"), dict) else {}
        raw_holders = report.get("topHolders")
        holders = []
        if isinstance(raw_holders, list):
            for holder in raw_holders[:100]:
                if not isinstance(holder, dict):
                    continue
                pct = _finite_number(holder.get("pct"))
                if pct is None:
                    continue
                holders.append(
                    {
                        "owner": _short_text(holder.get("owner"), 64),
                        "address": _short_text(holder.get("address"), 64),
                        "fraction": pct / 100.0,
                        "insider": holder.get("insider")
                        if isinstance(holder.get("insider"), bool)
                        else None,
                    }
                )
        raw_risks = report.get("risks")
        risks = []
        if isinstance(raw_risks, list):
            for risk in raw_risks[:100]:
                if not isinstance(risk, dict):
                    continue
                risks.append(
                    {
                        "name": _short_text(risk.get("name"), 160),
                        "level": _short_text(risk.get("level"), 32).lower(),
                        "description": _short_text(risk.get("description"), 500),
                        "score": _finite_number(risk.get("score")),
                    }
                )
        detected_at = report.get("detectedAt")
        return {
            "source": "RugCheck cached token report API",
            "mint": mint,
            "token_program": _short_text(report.get("tokenProgram"), 64),
            "creator": _short_text(report.get("creator"), 64),
            "creator_balance_lamports": _finite_number(report.get("creatorBalance")),
            "mint_authority": report.get("mintAuthority", token.get("mintAuthority")),
            "freeze_authority": report.get("freezeAuthority", token.get("freezeAuthority")),
            "supply": _finite_number(token.get("supply")),
            "decimals": _finite_number(token.get("decimals")),
            "top_holders": holders,
            "top_holders_reported": isinstance(raw_holders, list),
            "risk_flags": risks,
            "score": _finite_number(report.get("score")),
            "score_normalised": _finite_number(report.get("score_normalised")),
            "total_market_liquidity_usd": _finite_number(report.get("totalMarketLiquidity")),
            "total_holders": _finite_number(report.get("totalHolders")),
            "total_lp_providers": _finite_number(report.get("totalLPProviders")),
            "insider_accounts_detected": _finite_number(report.get("graphInsidersDetected")),
            "insider_networks_reported": isinstance(report.get("insiderNetworks"), list),
            "creator_tokens_reported": isinstance(report.get("creatorTokens"), list),
            "detected_at": _short_text(detected_at, 64),
            "data_freshness": "unknown; provider documents free reports as cached",
            "sellability_verified": False,
        }


def _quote_summary(quote: dict[str, Any]) -> dict[str, Any]:
    return {
        key: quote.get(key)
        for key in (
            "router",
            "inAmount",
            "outAmount",
            "priceImpact",
            "priceImpactPct",
            "feeBps",
            "feeMint",
        )
        if key in quote
    }


def _positive(value: Any) -> float | None:
    try:
        number = float(value)
        return number if number > 0 and number < float("inf") else None
    except (TypeError, ValueError):
        return None


def _nonnegative_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if 0 <= number < float("inf") else None
    except (TypeError, ValueError):
        return None


def _valid_solana_mint(value: str) -> bool:
    return bool(re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", value or ""))


def _dex_pair_snapshot(
    pair: dict[str, Any],
    mint: str,
    sol_usd: float | None,
    observed_at: str,
    *,
    orientation: str = "base",
) -> dict[str, Any]:
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    token = base if orientation == "base" else quote
    liquidity_usd = _nonnegative_number((pair.get("liquidity") or {}).get("usd"))
    base_price_usd = _positive(pair.get("priceUsd"))
    price_native = _positive(pair.get("priceNative"))
    price_usd = (
        base_price_usd / price_native
        if orientation == "quote" and base_price_usd and price_native
        else base_price_usd
    )
    native_quote_price = None
    if price_native is not None:
        if orientation == "base" and quote.get("address") == WSOL_MINT:
            native_quote_price = price_native
        elif orientation == "quote" and base.get("address") == WSOL_MINT:
            native_quote_price = 1 / price_native
    price_sol = native_quote_price
    if price_sol is None and price_usd is not None and sol_usd is not None and sol_usd > 0:
        price_sol = price_usd / sol_usd
    price_source_validation = "insufficient_price_fields"
    if price_sol is not None and price_usd is not None and sol_usd is not None and sol_usd > 0:
        usd_derived = price_usd / sol_usd
        relative_error = abs(price_sol - usd_derived) / usd_derived
        price_source_validation = (
            "inconsistent" if relative_error > 0.05 else "usd_sol_conversion_consistent"
        )
        if native_quote_price is not None and relative_error <= 0.05:
            price_source_validation = "native_quote_and_usd_sol_crosscheck_consistent"
        elif native_quote_price is not None and relative_error > 0.05:
            price_source_validation = "inconsistent"
            price_sol = None
    elif native_quote_price is not None:
        price_source_validation = "native_quote_observed"
    volume = pair.get("volume") if isinstance(pair.get("volume"), dict) else {}
    txns = pair.get("txns") if isinstance(pair.get("txns"), dict) else {}
    price_change = pair.get("priceChange") if isinstance(pair.get("priceChange"), dict) else {}
    volume_windows: dict[str, dict[str, float | None]] = {}
    transaction_windows: dict[str, dict[str, int | None]] = {}
    for window in ("m5", "h1", "h6", "h24"):
        volume_usd = _nonnegative_number(volume.get(window))
        counts = txns.get(window) if isinstance(txns.get(window), dict) else {}
        volume_windows[window] = {
            "usd": volume_usd,
            "sol_estimate": volume_usd / sol_usd
            if volume_usd is not None and sol_usd is not None and sol_usd > 0
            else None,
        }
        buys = _nonnegative_int(counts.get("buys"))
        sells = _nonnegative_int(counts.get("sells"))
        transaction_windows[window] = (
            {"buys": buys, "sells": sells}
            if orientation == "base"
            else {"buys": sells, "sells": buys}
        )
    price_changes: dict[str, float | None] = {}
    for key, value in price_change.items():
        if key not in {"m5", "h1", "h6", "h24"}:
            continue
        percent = _finite_signed(value)
        if percent is None:
            price_changes[key] = None
        elif orientation == "base":
            price_changes[key] = percent / 100.0
        else:
            multiplier = 1 + percent / 100.0
            price_changes[key] = 1 / multiplier - 1 if multiplier > 0 else None
    return {
        "source": "DexScreener tokens API",
        "observed_at": observed_at,
        "mint": mint,
        "status": "observed",
        "pair_address": _short_text(pair.get("pairAddress"), 64),
        "dex_id": _short_text(pair.get("dexId"), 64),
        "pair_url": _short_text(pair.get("url"), 512),
        "pair_created_at_ms": _finite_number(pair.get("pairCreatedAt")),
        "pair_orientation": orientation,
        "base_token_address": base.get("address"),
        "quote_token_address": quote.get("address"),
        "price_native": price_native,
        "token_name": _short_text(token.get("name"), 128),
        "token_symbol": _short_text(token.get("symbol"), 32),
        "price_usd": price_usd,
        "price_sol_estimate": price_sol,
        "price_source_validation": price_source_validation,
        "market_cap_usd": _nonnegative_number(pair.get("marketCap"))
        if orientation == "base"
        else None,
        "fdv_usd": _nonnegative_number(pair.get("fdv")) if orientation == "base" else None,
        "liquidity_usd": liquidity_usd,
        "liquidity_sol_estimate": liquidity_usd / sol_usd
        if liquidity_usd is not None and sol_usd is not None and sol_usd > 0
        else None,
        "sol_price_usd": sol_usd,
        "volume": volume_windows,
        "transactions": transaction_windows,
        "price_change_fraction": price_changes,
        "unique_buyers": None,
        "unique_sellers": None,
        "interpretation": "DEX-indexer pair snapshot. Transaction counts and volume are indexed window aggregates; unique traders are not provided.",
    }


def _nonnegative_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = int(value)
        return parsed if parsed >= 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _finite_signed(value: Any) -> float | None:
    try:
        number = float(value)
        return number if number == number and abs(number) < float("inf") else None
    except (TypeError, ValueError):
        return None


def _finite_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if 0 <= number < float("inf") else None
    except (TypeError, ValueError):
        return None


def _short_text(value: Any, max_length: int) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned[:max_length] or None


def _sol_price_usd_from_pair(pair: dict[str, Any]) -> float | None:
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    if base.get("address") == WSOL_MINT:
        return _positive(pair.get("priceUsd"))
    if quote.get("address") == WSOL_MINT:
        base_price_usd = _positive(pair.get("priceUsd"))
        base_price_sol = _positive(pair.get("priceNative"))
        if base_price_usd and base_price_sol:
            return base_price_usd / base_price_sol
    return None
