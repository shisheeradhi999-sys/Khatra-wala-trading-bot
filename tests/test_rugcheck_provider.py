import asyncio

import httpx
import pytest

from haise_hunter.config import Settings
from haise_hunter.models import Token
from haise_hunter.providers import RugCheckClient
from haise_hunter.risk import RiskEngine

MINT = "So11111111111111111111111111111111111111112"


def test_rugcheck_client_reads_and_normalizes_documented_report_fields() -> None:
    captured = {}
    provider = RugCheckClient(
        Settings(_env_file=None, rugcheck_enabled=True, rugcheck_min_interval_s=0.25),
        transport=httpx.MockTransport(lambda request: _report_response(request, captured)),
    )

    report = asyncio.run(provider.inspect(MINT))

    assert captured["url"] == f"https://api.rugcheck.xyz/v1/tokens/{MINT}/report"
    assert captured["method"] == "GET"
    assert report["mint"] == MINT
    assert report["top_holders"][0]["fraction"] == pytest.approx(0.17)
    assert report["risk_flags"][0]["level"] == "danger"
    assert report["data_freshness"].startswith("unknown")
    assert report["sellability_verified"] is False


def _report_response(request: httpx.Request, captured: dict) -> httpx.Response:
    captured["url"] = str(request.url)
    captured["method"] = request.method
    return httpx.Response(
        200,
        json={
            "mint": MINT,
            "tokenProgram": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
            "token": {"mintAuthority": None, "freezeAuthority": None, "supply": 1000},
            "topHolders": [{"owner": "holder", "address": "account", "pct": 17, "insider": True}],
            "risks": [{"name": "Active authority", "level": "danger", "score": 5000}],
            "score_normalised": 80,
            "totalHolders": 42,
            "detectedAt": "2026-11-23T10:00:00Z",
        },
    )


def test_rugcheck_client_rejects_report_for_another_mint() -> None:
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, json={"mint": "other"}))
    provider = RugCheckClient(
        Settings(_env_file=None, rugcheck_enabled=True),
        transport=transport,
    )

    with pytest.raises(ValueError, match="different mint"):
        asyncio.run(provider.inspect(MINT))


def test_rugcheck_client_rejects_malformed_mint_before_request() -> None:
    provider = RugCheckClient(Settings(_env_file=None, rugcheck_enabled=True))

    with pytest.raises(ValueError, match="mint identifier is invalid"):
        asyncio.run(provider.inspect("mint/../../other-host"))


@pytest.mark.asyncio
async def test_rugcheck_danger_is_evidence_and_never_sellability_proof() -> None:
    risk = RiskEngine(Settings(_env_file=None, rugcheck_enabled=True))

    async def no_market(_mint: str):
        return None

    async def quote(_mint: str):
        return {
            "sell_route_available": True,
            "source": "Jupiter quote-only",
            "observed_at": "2026-11-23T10:00:00Z",
        }

    async def rugcheck(_mint: str):
        return {
            "source": "RugCheck cached token report API",
            "data_freshness": "unknown; provider documents free reports as cached",
            "risk_flags": [{"name": "Active authority", "level": "danger"}],
            "insider_accounts_detected": 0,
        }

    risk.dexscreener.token_market = no_market
    risk.jupiter.round_trip = quote
    risk.rugcheck.inspect = rugcheck
    token = Token(mint=MINT, creator="creator")
    result = {"checks": {}, "blockers": [], "warnings": [], "provenance": {}}

    await risk._external_market_checks(token, result)

    assert result["checks"]["sellability"] == "unknown"
    assert any("RugCheck reports danger" in blocker for blocker in result["blockers"])
    assert any("may be cached" in warning for warning in result["warnings"])
    assert not result["checks"]["rugcheck"].get("sellability_verified")
