from haise_hunter.risk import RiskEngine


def test_risk_classifications_distinguish_verified_unknown_and_adverse_evidence() -> None:
    low = RiskEngine._classify_result(
        {"verified": True, "blockers": [], "warnings": [], "checks": {}, "provenance": {}}
    )
    assert low["risk_classification"] == "LOW"
    assert low["risk_score"] == 10
    assert low["findings"] == []

    unknown = RiskEngine._classify_result(
        {
            "verified": False,
            "blockers": ["Top-holder account data is unavailable from RPC"],
            "warnings": [],
            "checks": {"largest_accounts": "error"},
            "provenance": {},
        }
    )
    assert unknown["risk_classification"] == "UNKNOWN"
    finding = unknown["findings"][0]
    assert finding["severity"] == "unknown"
    assert finding["entry_impact"] == "block"
    assert finding["source"] == "configured_solana_rpc"
    assert "confidence" in finding and finding["confidence"] is None
    assert finding["observed_at"]

    adverse = RiskEngine._classify_result(
        {
            "verified": False,
            "blockers": ["Mint authority remains active"],
            "warnings": [],
            "checks": {"mint_authority": "authority-wallet"},
            "provenance": {},
        }
    )
    assert adverse["risk_classification"] == "CRITICAL"
    assert adverse["findings"][0]["severity"] == "critical"


def test_risk_warning_only_is_moderate_and_never_entry_blocking() -> None:
    result = RiskEngine._classify_result(
        {
            "verified": True,
            "blockers": [],
            "warnings": ["Holder sample covers only the 20 largest accounts"],
            "checks": {},
            "provenance": {},
        }
    )
    assert result["risk_classification"] == "MODERATE"
    assert result["findings"][0]["severity"] == "moderate"
    assert result["findings"][0]["entry_impact"] == "warning"
