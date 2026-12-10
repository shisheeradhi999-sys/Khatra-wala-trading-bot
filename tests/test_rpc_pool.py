import asyncio
import json

import httpx
import pytest
from pydantic import ValidationError

from haise_hunter.config import Settings
from haise_hunter.rpc import RpcError, SolanaHistoryReader, SolanaRpcPool


def _response(request: httpx.Request, result: object) -> httpx.Response:
    request_body = json.loads(request.content)
    return httpx.Response(
        200,
        json={"jsonrpc": "2.0", "id": request_body["id"], "result": result},
    )


def test_rpc_provider_url_validation_rejects_http_and_embedded_credentials() -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, solana_rpc_url="http://rpc.example")
    with pytest.raises(ValidationError):
        Settings(_env_file=None, solana_rpc_url="https://user:pass@rpc.example")


def test_rpc_failover_retries_rate_limit_and_reports_no_endpoint_secrets() -> None:
    calls = {"primary": 0, "fallback": 0}

    async def handler(request: httpx.Request) -> httpx.Response:
        if "primary" in str(request.url):
            calls["primary"] += 1
            return httpx.Response(429, headers={"Retry-After": "0"})
        calls["fallback"] += 1
        return _response(request, {"value": 123})

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        settings = Settings(
            _env_file=None,
            solana_rpc_url="https://rpc.example/primary-secret",
            solana_rpc_fallback_urls="https://rpc.example/fallback-secret",
            rpc_retry_max_attempts=1,
            rpc_cache_ttl_s=0,
        )
        pool = SolanaRpcPool(settings, client=client)
        result = await pool.call_readonly("getBalance", ["address"])
        assert result == {"value": 123}
        assert calls == {"primary": 2, "fallback": 1}
        health = pool.health()
        assert health[0]["healthy"] is False
        assert health[1]["healthy"] is True
        assert "secret" not in str(health)
        await client.aclose()

    asyncio.run(run())


def test_rpc_cache_is_short_lived_and_transaction_methods_are_not_callable() -> None:
    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return _response(request, {"value": 9})

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        settings = Settings(
            _env_file=None,
            solana_rpc_url="https://rpc.example/key",
            rpc_cache_ttl_s=2,
        )
        pool = SolanaRpcPool(settings, client=client)
        assert await pool.call_readonly("getBalance", ["address"]) == {"value": 9}
        assert await pool.call_readonly("getBalance", ["address"]) == {"value": 9}
        assert calls == 1
        value, metadata = await pool.call_readonly_with_metadata("getBalance", ["address"])
        assert value == {"value": 9}
        assert metadata["provider"] == "primary"
        assert metadata["cache_hit"] is True
        assert metadata["observed_at"]
        with pytest.raises(ValueError, match="not permitted"):
            await pool.call_readonly("sendTransaction", ["signed-transaction"])
        await client.aclose()

    asyncio.run(run())


def test_rpc_rejects_malformed_json_rpc_response() -> None:
    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": -1, "result": {"value": 1}})

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        pool = SolanaRpcPool(
            Settings(
                _env_file=None,
                solana_rpc_url="https://rpc.example/key",
                rpc_retry_max_attempts=0,
            ),
            client=client,
        )
        with pytest.raises(RpcError, match="invalid JSON-RPC envelope"):
            await pool.call_readonly("getBalance", ["address"])
        await client.aclose()

    asyncio.run(run())


def test_ankr_solana_entitlement_failure_is_actionable_without_exposing_key() -> None:
    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            json={
                "error": "message: API key is not allowed to access blockchain, json-rpc code: -32052, rest code: 403"
            },
        )

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        pool = SolanaRpcPool(
            Settings(_env_file=None, ankr_api_key="ankr-secret-test", rpc_retry_max_attempts=0),
            client=client,
        )
        with pytest.raises(RpcError, match="not entitled to Solana") as caught:
            await pool.call_readonly("getHealth", [])
        assert "enable Solana in the Ankr project settings" in caught.value.reason
        assert "ankr-secret-test" not in str(caught.value)
        assert "ankr-secret-test" not in repr(pool.health())
        assert "Ankr key is not entitled to Solana" in pool.health()[0]["last_error"]
        await client.aclose()

    asyncio.run(run())


def test_public_solana_rpc_is_identified_and_strictly_throttled() -> None:
    settings = Settings(
        _env_file=None,
        solana_rpc_url="https://rpc.primary.example",
        solana_rpc_fallback_urls="https://solana-rpc.publicnode.com",
        rpc_min_interval_s=0.25,
    )
    pool = SolanaRpcPool(settings)

    assert [name for name, _url in pool._endpoints] == ["primary", "publicnode"]
    assert pool._minimum_interval_s["primary"] == 0.25
    assert pool._minimum_interval_s["publicnode"] == 1.0


def test_shared_public_rpc_429_is_not_retried_repeatedly() -> None:
    calls = {"primary": 0, "public": 0}

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.mainnet.solana.com":
            calls["public"] += 1
            return httpx.Response(429, headers={"Retry-After": "0"})
        calls["primary"] += 1
        return httpx.Response(503, headers={"Retry-After": "0"})

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        pool = SolanaRpcPool(
            Settings(
                _env_file=None,
                solana_rpc_url="https://rpc.primary.example",
                solana_rpc_fallback_urls="https://api.mainnet.solana.com",
                rpc_retry_max_attempts=2,
                rpc_cache_ttl_s=0,
            ),
            client=client,
        )
        with pytest.raises(RpcError) as caught:
            await pool.call_readonly("getTokenLargestAccounts", ["public-mint"])
        assert caught.value.status_code == 429
        assert calls == {"primary": 3, "public": 1}
        public_state = pool.health()[1]
        assert public_state["healthy"] is False
        assert public_state["last_error_method"] == "getTokenLargestAccounts"
        await client.aclose()

    asyncio.run(run())


def test_publicnode_access_denial_is_not_retried_repeatedly() -> None:
    calls = {"primary": 0, "publicnode": 0}

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "solana-rpc.publicnode.com":
            calls["publicnode"] += 1
            return httpx.Response(403)
        calls["primary"] += 1
        return httpx.Response(503, headers={"Retry-After": "0"})

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        pool = SolanaRpcPool(
            Settings(
                _env_file=None,
                solana_rpc_url="https://rpc.primary.example",
                solana_rpc_fallback_urls="https://solana-rpc.publicnode.com",
                rpc_retry_max_attempts=2,
                rpc_cache_ttl_s=0,
            ),
            client=client,
        )
        with pytest.raises(RpcError) as caught:
            await pool.call_readonly("getTokenSupply", ["public-mint"])
        assert caught.value.status_code == 403
        assert calls == {"primary": 3, "publicnode": 1}
        assert pool.health()[1]["healthy"] is False
        await client.aclose()

    asyncio.run(run())


def test_json_rpc_error_code_is_surfaced_without_upstream_message() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": body["id"],
                "error": {
                    "code": -32600,
                    "message": "invalid request with credential-bearing text",
                },
            },
        )

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        pool = SolanaRpcPool(
            Settings(_env_file=None, solana_rpc_url="https://rpc.example/key"),
            client=client,
        )
        with pytest.raises(RpcError) as caught:
            await pool.call_readonly("getTokenSupply", ["public-mint"])
        assert caught.value.rpc_error_code == -32600
        assert "code -32600" in str(caught.value)
        assert "credential-bearing" not in str(caught.value)
        await client.aclose()

    asyncio.run(run())


def test_history_reader_keeps_signatures_and_source_provenance() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        if body["method"] == "getSignaturesForAddress":
            return _response(
                request,
                [
                    {
                        "signature": "sig1",
                        "slot": 100,
                        "blockTime": 1234,
                        "confirmationStatus": "confirmed",
                        "err": None,
                    }
                ],
            )
        return _response(request, {"meta": {"err": None}, "transaction": {}})

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        pool = SolanaRpcPool(
            Settings(_env_file=None, solana_rpc_url="https://rpc.example/key"),
            client=client,
        )
        result = await SolanaHistoryReader(pool).recent_transactions("address", limit=1)
        assert result["complete_history"] is False
        assert result["transactions"][0]["signature"] == "sig1"
        assert result["transactions"][0]["block_time"] == 1234
        assert "getTransaction" in result["transactions"][0]["source"]
        await client.aclose()

    asyncio.run(run())


def test_helius_history_uses_documented_transaction_account_filter_and_cursor() -> None:
    captured = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        captured.update(body)
        return _response(
            request,
            {
                "data": [{"signature": "helius-sig", "slot": 55, "blockTime": 1234}],
                "paginationToken": "55:1",
            },
        )

    async def run() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        settings = Settings(
            _env_file=None,
            solana_rpc_url="https://mainnet.helius-rpc.com/?api-key=secret",
            solana_rpc_history_mode="helius",
        )
        pool = SolanaRpcPool(settings, client=client)
        page = await SolanaHistoryReader(pool).recent_transactions(
            "wallet-address", limit=5, cursor="54:9"
        )
        assert captured["method"] == "getTransactionsForAddress"
        options = captured["params"][1]
        assert options["filters"]["tokenAccounts"] == "balanceChanged"
        assert options["paginationToken"] == "54:9"
        assert page["next_cursor"] == "55:1"
        assert page["transactions"][0]["source"] == "Helius getTransactionsForAddress"
        assert page["complete_history"] is False
        await client.aclose()

    asyncio.run(run())
