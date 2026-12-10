import asyncio

import httpx
import pytest

from haise_hunter.config import Settings
from haise_hunter.http_policy import ReadOnlyJsonGetPolicy
from haise_hunter.providers import (
    WSOL_MINT,
    DexScreenerClient,
    TokenRiskProviderClient,
    _dex_pair_snapshot,
    _sol_price_usd_from_pair,
)


def test_wrapped_sol_usd_price_is_derived_from_base_quote_orientation() -> None:
    pair = {
        "baseToken": {"address": "USDC"},
        "quoteToken": {"address": WSOL_MINT},
        "priceUsd": "1",
        "priceNative": "0.01",
    }
    assert _sol_price_usd_from_pair(pair) == 100


def test_wrapped_sol_price_is_unknown_when_quote_pair_lacks_native_ratio() -> None:
    pair = {
        "baseToken": {"address": "USDC"},
        "quoteToken": {"address": WSOL_MINT},
        "priceUsd": "1",
    }
    assert _sol_price_usd_from_pair(pair) is None


def test_dex_native_price_must_agree_with_usd_and_sol_conversion() -> None:
    consistent = _dex_pair_snapshot(
        {
            "baseToken": {"address": "token-mint"},
            "quoteToken": {"address": WSOL_MINT},
            "priceUsd": "1",
            "priceNative": "0.01",
            "liquidity": {"usd": 1000},
        },
        "token-mint",
        100,
        "2026-01-01T00:00:00+00:00",
    )
    inconsistent = _dex_pair_snapshot(
        {
            "baseToken": {"address": "token-mint"},
            "quoteToken": {"address": WSOL_MINT},
            "priceUsd": "1",
            "priceNative": "0.02",
            "liquidity": {"usd": 1000},
        },
        "token-mint",
        100,
        "2026-01-01T00:00:00+00:00",
    )

    assert consistent["price_sol_estimate"] == pytest.approx(0.01)
    assert consistent["price_source_validation"] == (
        "native_quote_and_usd_sol_crosscheck_consistent"
    )
    assert inconsistent["price_sol_estimate"] is None
    assert inconsistent["price_source_validation"] == "inconsistent"


def test_dexscreener_batch_normalizes_real_documented_pair_fields() -> None:
    mint = "11111111111111111111111111111111"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(f"/tokens/v1/solana/{mint}"):
            return httpx.Response(
                200,
                json=[
                    {
                        "chainId": "solana",
                        "dexId": "pumpswap",
                        "pairAddress": "pair-address",
                        "url": "https://dexscreener.com/solana/pair-address",
                        "baseToken": {"address": mint, "name": "Example", "symbol": "EX"},
                        "quoteToken": {"address": WSOL_MINT},
                        "priceNative": "0.02",
                        "priceUsd": "3.00",
                        "marketCap": 300000,
                        "fdv": 450000,
                        "pairCreatedAt": 1_700_000_000_000,
                        "liquidity": {"usd": 15000},
                        "volume": {"m5": 1200, "h1": 5000, "h24": 25000},
                        "txns": {"m5": {"buys": 12, "sells": 4}, "h1": {"buys": 25, "sells": 10}},
                        "priceChange": {"m5": 12.5, "h1": -2.5},
                    }
                ],
            )
        if request.url.path.endswith(f"/tokens/v1/solana/{WSOL_MINT}"):
            return httpx.Response(
                200,
                json=[
                    {
                        "chainId": "solana",
                        "baseToken": {"address": WSOL_MINT},
                        "quoteToken": {"address": "USD"},
                        "priceUsd": "150",
                        "liquidity": {"usd": 100000},
                    }
                ],
            )
        raise AssertionError("Unexpected DexScreener route")

    client = DexScreenerClient(
        transport=httpx.MockTransport(handler),
        policy=ReadOnlyJsonGetPolicy(min_interval_s=0, cache_ttl_s=0, attempts=1),
    )
    result = asyncio.run(client.token_markets([mint]))[mint]

    assert result["status"] == "observed"
    assert result["token_name"] == "Example"
    assert result["price_sol_estimate"] == 0.02
    assert result["market_cap_usd"] == 300000
    assert result["liquidity_sol_estimate"] == 100
    assert result["volume"]["m5"]["sol_estimate"] == 8
    assert result["transactions"]["m5"] == {"buys": 12, "sells": 4}
    assert result["price_change_fraction"]["m5"] == 0.125
    assert result["unique_buyers"] is None


def test_dexscreener_batch_distinguishes_unindexed_from_zero_activity() -> None:
    mint = "11111111111111111111111111111111"
    client = DexScreenerClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, json=[])),
        policy=ReadOnlyJsonGetPolicy(min_interval_s=0, cache_ttl_s=0, attempts=1),
    )

    result = asyncio.run(client.token_markets([mint]))[mint]

    assert result["status"] == "no_indexed_pool"
    assert "not proof of no trading" in result["interpretation"]


def test_dexscreener_preserves_observed_zero_volume_and_zero_liquidity() -> None:
    mint = "11111111111111111111111111111111"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(f"/tokens/v1/solana/{mint}"):
            return httpx.Response(
                200,
                json=[
                    {
                        "chainId": "solana",
                        "baseToken": {"address": mint},
                        "quoteToken": {"address": WSOL_MINT},
                        "priceNative": "0.001",
                        "liquidity": {"usd": 0},
                        "volume": {"m5": 0},
                        "txns": {"m5": {"buys": 0, "sells": 0}},
                    }
                ],
            )
        return httpx.Response(
            200,
            json=[
                {
                    "chainId": "solana",
                    "baseToken": {"address": WSOL_MINT},
                    "quoteToken": {"address": "USD"},
                    "priceUsd": "150",
                    "liquidity": {"usd": 100000},
                }
            ],
        )

    client = DexScreenerClient(
        transport=httpx.MockTransport(handler),
        policy=ReadOnlyJsonGetPolicy(min_interval_s=0, cache_ttl_s=0, attempts=1),
    )
    snapshot = asyncio.run(client.token_markets([mint]))[mint]

    assert snapshot["status"] == "observed"
    assert snapshot["liquidity_usd"] == 0
    assert snapshot["volume"]["m5"]["usd"] == 0
    assert snapshot["transactions"]["m5"] == {"buys": 0, "sells": 0}


def test_dexscreener_quote_side_pair_does_not_misattribute_base_market_cap() -> None:
    mint = "11111111111111111111111111111111"
    base_mint = "21111111111111111111111111111111"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(f"/tokens/v1/solana/{mint}"):
            return httpx.Response(
                200,
                json=[
                    {
                        "chainId": "solana",
                        "baseToken": {"address": base_mint, "name": "Base", "symbol": "BASE"},
                        "quoteToken": {"address": mint, "name": "Quote", "symbol": "QUOTE"},
                        "priceNative": "2",
                        "priceUsd": "20",
                        "marketCap": 500000,
                        "fdv": 900000,
                        "liquidity": {"usd": 10000},
                        "volume": {"m5": 100},
                        "txns": {"m5": {"buys": 4, "sells": 9}},
                    }
                ],
            )
        return httpx.Response(200, json=[])

    client = DexScreenerClient(
        transport=httpx.MockTransport(handler),
        policy=ReadOnlyJsonGetPolicy(min_interval_s=0, cache_ttl_s=0, attempts=1),
    )
    snapshot = asyncio.run(client.token_markets([mint]))[mint]

    assert snapshot["pair_orientation"] == "quote"
    assert snapshot["token_name"] == "Quote"
    assert snapshot["price_usd"] == 10
    assert snapshot["market_cap_usd"] is None
    assert snapshot["fdv_usd"] is None
    assert snapshot["transactions"]["m5"] == {"buys": 9, "sells": 4}


def test_dexscreener_batch_is_bounded_and_rejects_invalid_mints() -> None:
    client = DexScreenerClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, json=[]))
    )
    with pytest.raises(ValueError, match="limited to 30"):
        asyncio.run(
            client.token_markets(
                [character + "1" * 31 for character in "123456789ABCDEFGHJKLMNPQRSTUVWXYZ"]
            )
        )
    with pytest.raises(ValueError, match="invalid mint"):
        asyncio.run(client.token_markets(["not-a-solana-mint"]))


def test_risk_provider_transport_sends_contract_request_and_limits_response() -> None:
    captured = {}
    transport = httpx.MockTransport(lambda request: _capture_risk_request(request, captured))
    settings = Settings(
        _env_file=None,
        token_risk_provider_url="https://risk.example/check",
        token_risk_provider_api_key="provider-secret",
    )
    provider = TokenRiskProviderClient(settings, transport=transport)
    request_body = {"mint": "mint-value", "probe_amount_sol": 0.05, "max_slippage_bps": 500}

    result = asyncio.run(provider.inspect(request_body))

    assert result["sellable"] is True
    assert captured["body"] == request_body
    assert captured["authorization"] == "Bearer provider-secret"
    assert captured["url"] == "https://risk.example/check"


def _capture_risk_request(request: httpx.Request, captured: dict) -> httpx.Response:
    import json

    captured["body"] = json.loads(request.content)
    captured["authorization"] = request.headers.get("authorization")
    captured["url"] = str(request.url)
    return httpx.Response(200, json={"checked_at": "2026-11-23T00:00:00Z", "sellable": True})


def test_risk_provider_transport_rejects_oversized_response() -> None:
    transport = httpx.MockTransport(
        lambda _request: httpx.Response(
            200,
            headers={"Content-Length": "2000001"},
            content=b"{}",
        )
    )
    provider = TokenRiskProviderClient(
        Settings(_env_file=None, token_risk_provider_url="https://risk.example/check"),
        transport=transport,
    )

    with pytest.raises(ValueError, match="exceeds 2 MB"):
        asyncio.run(provider.inspect({"mint": "mint-value"}))
