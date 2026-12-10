import base64

import pytest
from base58 import b58encode
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.config import Settings
from haise_hunter.models import Base, Token
from haise_hunter.risk import (
    TOKEN_2022_PROGRAM,
    RiskEngine,
    _assess_token_2022_extensions,
)
from haise_hunter.rpc import RpcError


@pytest.mark.asyncio
async def test_creator_checks_run_even_when_largest_holder_endpoint_is_rate_limited(
    tmp_path,
) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'rpc-risk.db').as_posix()}")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    settings = Settings(_env_file=None, solana_rpc_url="https://rpc.example")
    risk = RiskEngine(settings)
    rpc_calls: list[str] = []

    async def no_external_market(_token: Token, result: dict) -> None:
        result["checks"]["sellability"] = "unknown"
        result["blockers"].append("No external sellability verifier is configured")

    async def rpc_response(_result: dict, method: str, _params: list):
        rpc_calls.append(method)
        if method == "getAccountInfo":
            return {
                "value": {
                    "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                    "data": {"parsed": {"info": {"mintAuthority": None, "freezeAuthority": None}}},
                }
            }
        if method == "getTokenLargestAccounts":
            raise RpcError(method, "provider temporarily unavailable", 429)
        if method == "getTokenSupply":
            return {"value": {"amount": "1000000", "decimals": 6}}
        if method == "getBalance":
            return {"value": 2_000_000_000}
        if method == "getTokenAccountsByOwner":
            return {"value": []}
        if method == "getProgramAccounts":
            raise RpcError(method, "provider temporarily unavailable", 429)
        if method == "getSignaturesForAddress":
            return []
        raise AssertionError(f"Unexpected RPC method: {method}")

    risk._external_market_checks = no_external_market
    risk._rpc_observed = rpc_response
    try:
        async with factory() as session:
            token = Token(
                mint="creator-check-mint",
                creator="creator-wallet",
                migrated=True,
                liquidity_sol=10,
                unique_buyers=20,
            )
            session.add(token)
            await session.flush()
            result = await risk.inspect(session, token)

        assert result["risk_classification"] == "UNKNOWN"
        assert result["verified"] is False
        assert result["checks"]["developer_balance_verified"] is True
        assert result["checks"]["developer_wallet_balance_sol"] == 2
        assert result["checks"]["developer_holdings_verified"] is True
        assert result["checks"]["developer_holding_fraction"] == 0
        assert result["checks"]["top_holder_fraction"] is None
        assert result["checks"]["holders_sampled"] == 0
        assert result["checks"]["largest_accounts"] == "error"
        assert "getBalance" in rpc_calls
        assert "getTokenAccountsByOwner" in rpc_calls
        assert "getMultipleAccounts" not in rpc_calls
        assert "getProgramAccounts" in rpc_calls
        assert "getSignaturesForAddress" in rpc_calls
    finally:
        await risk.rpc.aclose()
        await engine.dispose()


@pytest.mark.asyncio
async def test_full_holder_scan_aggregates_multiple_token_accounts_by_owner() -> None:
    risk = RiskEngine(Settings(_env_file=None, max_holder_scan_accounts=100))
    owner_a = bytes([7]) * 32
    owner_b = bytes([8]) * 32
    observed_methods = []

    def account(owner: bytes, amount: int) -> dict:
        raw = owner + amount.to_bytes(8, "little")
        return {"account": {"data": [base64.b64encode(raw).decode(), "base64"]}}

    async def rpc_observed(result, method, params):
        observed_methods.append(method)
        assert params[0] == "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        assert params[1]["filters"][1]["memcmp"]["bytes"] == "holder-test-mint"
        result["provenance"]["rpc"]["observations"].append(
            {"method": method, "status": "available", "provider": "primary", "observed_at": "now"}
        )
        return {
            "context": {"slot": 123},
            "value": [account(owner_a, 600), account(owner_a, 200), account(owner_b, 200)],
        }

    risk._rpc_observed = rpc_observed
    result = {"provenance": {"rpc": {"observations": []}}}
    snapshot = await risk._full_holder_distribution("holder-test-mint", 1000, result)

    assert observed_methods == ["getProgramAccounts"]
    assert snapshot["complete"] is True
    assert snapshot["context_slot"] == 123
    assert snapshot["owner_count"] == 2
    assert snapshot["top_wallets"][0]["owner"] == b58encode(owner_a).decode()
    assert snapshot["top_wallet_fraction"] == pytest.approx(0.8)
    assert snapshot["supply_fraction_accounted"] == pytest.approx(1.0)
    assert "classic SPL" in snapshot["interpretation"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rows",
    [
        [],
        [
            {
                "account": {
                    "data": [
                        base64.b64encode(bytes([7]) * 32 + (900).to_bytes(8, "little")).decode(),
                        "base64",
                    ]
                }
            }
        ],
    ],
)
async def test_full_holder_scan_rejects_unreconciled_or_empty_supply(rows) -> None:
    risk = RiskEngine(Settings(_env_file=None, max_holder_scan_accounts=100))

    async def rpc_observed(_result, method, _params):
        assert method == "getProgramAccounts"
        return {"context": {"slot": 123}, "value": rows}

    risk._rpc_observed = rpc_observed
    with pytest.raises(ValueError, match="no positive balances|do not reconcile"):
        await risk._full_holder_distribution(
            "holder-test-mint", 1000, {"provenance": {"rpc": {"observations": []}}}
        )


@pytest.mark.asyncio
async def test_token_2022_holder_scan_includes_extension_accounts_and_reconciles_supply() -> None:
    risk = RiskEngine(Settings(_env_file=None, max_holder_scan_accounts=100))
    owner = bytes([9]) * 32
    raw = owner + (1000).to_bytes(8, "little")

    async def rpc_observed(result, method, params):
        assert method == "getProgramAccounts"
        assert params[0] == TOKEN_2022_PROGRAM
        assert params[1]["filters"] == [{"memcmp": {"offset": 0, "bytes": "token-2022-mint"}}]
        assert "dataSize" not in params[1]["filters"][0]
        return {
            "context": {"slot": 456},
            "value": [{"account": {"data": [base64.b64encode(raw).decode(), "base64"]}}],
        }

    risk._rpc_observed = rpc_observed
    snapshot = await risk._full_holder_distribution(
        "token-2022-mint",
        1000,
        {"provenance": {"rpc": {"observations": []}}},
        token_program=TOKEN_2022_PROGRAM,
    )
    assert snapshot["complete"] is True
    assert snapshot["supply_fraction_accounted"] == pytest.approx(1)
    assert snapshot["context_slot"] == 456
    assert "Token-2022" in snapshot["interpretation"]


def test_token_2022_extension_gate_allows_only_metadata_and_blocks_transfer_extensions() -> None:
    allowed, allowed_blockers = _assess_token_2022_extensions(
        [{"extension": "metadataPointer"}, {"extension": "tokenMetadata"}], 310
    )
    blocked, blocked_reasons = _assess_token_2022_extensions(
        [{"extension": "metadataPointer"}, {"extension": "transferHook"}], 400
    )
    unknown, unknown_reasons = _assess_token_2022_extensions(None, 300)

    assert allowed["status"] == "observed"
    assert allowed_blockers == []
    assert blocked["unsupported_extensions"] == ["transferHook"]
    assert blocked_reasons
    assert unknown["status"] == "unavailable"
    assert unknown_reasons


@pytest.mark.asyncio
async def test_developer_funding_trace_is_bounded_and_non_accusatory() -> None:
    risk = RiskEngine(Settings(_env_file=None))
    creator = b58encode(bytes([11]) * 32).decode()
    funder = b58encode(bytes([12]) * 32).decode()
    signature = "sample-signature"
    calls = []

    async def rpc_observed(result, method, params):
        calls.append((method, params))
        if method == "getSignaturesForAddress":
            return [{"signature": signature, "slot": 99, "blockTime": 1_700_000_000, "err": None}]
        if method == "getTransaction":
            return {
                "transaction": {
                    "message": {
                        "accountKeys": [creator, funder],
                        "instructions": [
                            {
                                "program": "system",
                                "parsed": {
                                    "type": "transfer",
                                    "info": {
                                        "source": funder,
                                        "destination": creator,
                                        "lamports": 1_000_000_000,
                                    },
                                },
                            }
                        ],
                    }
                },
                "meta": {"innerInstructions": []},
            }
        raise AssertionError(method)

    risk._rpc_observed = rpc_observed
    result = {"provenance": {"rpc": {"observations": []}}}
    evidence = await risk._trace_recent_creator_funding(creator, result)

    assert [call[0] for call in calls] == ["getSignaturesForAddress", "getTransaction"]
    assert calls[0][1][1]["limit"] == 20
    assert calls[1][1][1]["maxSupportedTransactionVersion"] == 1
    assert evidence["status"] == "observed"
    assert evidence["funders"][0]["wallet"] == funder
    assert evidence["funders"][0]["lamports_observed"] == 1_000_000_000
    assert evidence["history_complete"] is False
    assert "not evidence of malicious intent" in evidence["interpretation"]


@pytest.mark.asyncio
async def test_developer_funding_does_not_infer_funder_from_net_balance_changes() -> None:
    risk = RiskEngine(Settings(_env_file=None))
    creator = b58encode(bytes([13]) * 32).decode()
    other = b58encode(bytes([14]) * 32).decode()

    async def rpc_observed(_result, method, _params):
        if method == "getSignaturesForAddress":
            return [{"signature": "net-change-only", "err": None}]
        if method == "getTransaction":
            return {
                "transaction": {"message": {"accountKeys": [creator, other], "instructions": []}},
                "meta": {
                    "preBalances": [0, 10_000],
                    "postBalances": [5_000, 5_000],
                    "innerInstructions": [],
                },
            }
        raise AssertionError(method)

    risk._rpc_observed = rpc_observed
    evidence = await risk._trace_recent_creator_funding(
        creator, {"provenance": {"rpc": {"observations": []}}}
    )
    assert evidence["transactions_checked"] == 1
    assert evidence["funders"] == []


@pytest.mark.asyncio
async def test_developer_funding_marks_failed_transaction_reads_partial() -> None:
    risk = RiskEngine(Settings(_env_file=None))

    async def rpc_observed(_result, method, _params):
        if method == "getSignaturesForAddress":
            return [{"signature": "unavailable", "err": None}]
        raise RpcError(method, "timeout")

    risk._rpc_observed = rpc_observed
    evidence = await risk._trace_recent_creator_funding(
        "creator-wallet", {"provenance": {"rpc": {"observations": []}}}
    )
    assert evidence["status"] == "partial"
    assert evidence["transactions_unavailable"] == 1
    assert evidence["funders"] == []
