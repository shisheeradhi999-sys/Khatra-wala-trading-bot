from haise_hunter.pump_curve import pump_create_curve_observation


def test_pumpportal_create_reserves_produce_unit_checked_price_not_sellability() -> None:
    # Field values copied from a persisted live PumpPortal create event; this
    # unit test validates the deterministic parser, not network connectivity.
    evidence = pump_create_curve_observation(
        {
            "txType": "create",
            "pool": "pump",
            "marketCapSol": 28.069557848389476,
            "solAmount": 0.059259258,
            "vSolInBondingCurve": 30.059259257999976,
            "vTokensInBondingCurve": 1_070_884_672.297204,
            "initialBuy": 2_115_327.702796,
        }
    )

    assert evidence["status"] == "observed"
    assert evidence["price_sol_estimate"] > 0
    assert evidence["market_cap_consistency_error_fraction"] < 0.001
    assert evidence["curve_real_quote_reserve_estimate_sol"] > 0
    assert evidence["liquidity_attestation"] is False
    assert evidence["sellability_verified"] is False


def test_pumpportal_curve_rejects_inconsistent_units_and_non_create_events() -> None:
    inconsistent = pump_create_curve_observation(
        {
            "txType": "create",
            "pool": "pump",
            "marketCapSol": 999,
            "solAmount": 0.1,
            "vSolInBondingCurve": 30.1,
            "vTokensInBondingCurve": 1_000_000_000,
        }
    )
    trade = pump_create_curve_observation(
        {
            "txType": "buy",
            "pool": "pump",
            "marketCapSol": 28,
            "vSolInBondingCurve": 30,
            "vTokensInBondingCurve": 1_073_000_000,
        }
    )

    assert inconsistent["status"] == "unavailable"
    assert "does not agree" in inconsistent["reason"]
    assert trade["status"] == "unavailable"
    assert trade["price_sol_estimate"] is None
