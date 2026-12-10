from datetime import UTC, datetime

import pytest

from haise_hunter.config import Settings
from haise_hunter.models import Token
from haise_hunter.risk import RiskEngine


@pytest.mark.asyncio
async def test_risk_provider_contract_blocks_unverified_developer_and_funding_fields() -> None:
    settings = Settings(
        _env_file=None,
        token_risk_provider_url="https://risk.example/check",
        max_position_sol=0.05,
        risk_probe_amount_sol=0.05,
    )
    risk = RiskEngine(settings)

    async def market(_mint: str):
        return None

    async def quotes(_mint: str):
        return {"sell_route_available": False, "source": "Jupiter quote-only", "observed_at": "now"}

    async def provider(_payload: dict):
        return {
            "checked_at": datetime.now(UTC).isoformat(),
            "sellable": True,
            "sellability_verified": True,
            "migration_verified": True,
            "liquidity_sol": 20,
            "round_trip_price_impact_bps": 100,
            "developer_holding_fraction": 0.01,
            "insider_holding_fraction": 0.03,
            "liquidity_withdrawal_detected": False,
            "wallet_cluster_check_verified": True,
            "transaction_anomaly_check_verified": True,
            "developer_history_verified": True,
            "developer_balance_verified": True,
            "developer_wallet_balance_sol": 1,
            "developer_realized_performance_verified": False,
            "developer_realized_pnl_sol": 0,
            "wallet_funding_graph_verified": False,
            "liquidity_provider_verified": True,
            "liquidity_provider": "provider-wallet",
        }

    risk.dexscreener.token_market = market
    risk.jupiter.round_trip = quotes
    risk.risk_provider.inspect = provider
    token = Token(
        mint="contract-test-mint",
        creator="contract-test-creator",
        migrated=True,
        liquidity_sol=20,
    )
    result = {"checks": {}, "blockers": [], "warnings": [], "provenance": {}}

    await risk._external_market_checks(token, result)

    assert any(
        "developer realized performance is unverified" in item.lower()
        for item in result["blockers"]
    )
    assert any(
        "wallet funding relationships are unverified" in item.lower() for item in result["blockers"]
    )
    assert any(
        "developer-transfer monitoring is unverified" in item.lower() for item in result["blockers"]
    )
    assert any("Jupiter did not return" in item for item in result["blockers"])
    assert result["provenance"]["external_risk_provider"]["source_host"] == "risk.example"
