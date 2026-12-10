from haise_hunter.readiness import build_readiness_report


def test_readiness_requires_explicit_evidence_and_reports_known_blockers() -> None:
    report = build_readiness_report(
        {
            "database_integrity_ok": True,
            "database_integrity_ok_detail": "SQLite quick_check returned ok.",
            "token_sellability_simulation_available": False,
        }
    )

    states = {item["name"]: item["status"] for item in report["items"]}
    assert states["Data integrity"] == "PASS"
    assert states["Sellability verification"] == "FAIL"
    assert states["Price accuracy"] == "INSUFFICIENT EVIDENCE"
    assert report["overall"] == "FAIL"
    assert report["live_trading_enabled"] is False


def test_readiness_does_not_equate_software_or_profitability_with_success() -> None:
    report = build_readiness_report(
        {
            "strict_entry_lifecycle_verified": True,
            "strict_exit_lifecycle_verified": True,
            "out_of_sample_profitability_established": None,
            "strategy_robustness_established": None,
        }
    )
    states = {item["name"]: item["status"] for item in report["items"]}
    assert states["Entry lifecycle"] == "PASS"
    assert states["Exit lifecycle"] == "PASS"
    assert states["Out-of-sample profitability"] == "INSUFFICIENT EVIDENCE"
    assert states["Strategy robustness"] == "INSUFFICIENT EVIDENCE"
    assert report["overall"] == "INSUFFICIENT EVIDENCE"
