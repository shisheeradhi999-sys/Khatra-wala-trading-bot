from datetime import UTC, datetime

from haise_hunter.config import Settings
from haise_hunter.engine import _cooldown_remaining_seconds
from haise_hunter.market import MarketIntelligence, _float
from haise_hunter.models import Token
from haise_hunter.strategy import IndependentStrategyEngine, rank_opportunity


def test_zero_window_buyers_do_not_fall_back_to_all_time_buyers() -> None:
    token = Token(mint="mint", unique_buyers=100)
    rank = rank_opportunity(token, {"window_unique_buyers": 0}, Settings())
    assert rank["components"]["buyer_growth"] == 0


def test_invalid_momentum_numbers_are_bounded() -> None:
    token = Token(mint="mint")
    rank = rank_opportunity(
        token, {"buy_sell_ratio": float("nan"), "buy_velocity_per_min": float("inf")}, Settings()
    )
    assert 0 <= rank["score"] <= 100
    assert rank["components"]["buy_pressure"] == 0
    assert rank["components"]["trade_velocity"] == 0


def test_market_parser_rejects_non_finite_values() -> None:
    assert _float(float("nan")) == 0
    assert _float(float("inf")) == 0
    stats = MarketIntelligence().observe({"mint": "m", "txType": "buy", "solAmount": "NaN"})
    assert stats["window_buy_sol"] == 0


def test_market_keeps_one_hour_of_observed_trades_and_reports_named_windows() -> None:
    market = MarketIntelligence()
    now = datetime.now(UTC).timestamp()
    events = [
        (now - 10, "buy", 1.0, "buyer-1"),
        (now - 70, "sell", 0.5, "seller-1"),
        (now - 500, "buy", 2.0, "buyer-2"),
        (now - 1500, "sell", 1.5, "seller-2"),
    ]
    for timestamp, side, amount, wallet in events:
        stats = market.observe(
            {
                "mint": "windows-mint",
                "txType": side,
                "solAmount": amount,
                "traderPublicKey": wallet,
            },
            observed_at=timestamp,
        )
    stats = market.observe({"mint": "windows-mint", "type": "snapshot"}, observed_at=now)

    assert stats["window_seconds"] == 300
    assert stats["window_trade_count"] == 2
    assert stats["time_windows"]["1m"]["trade_count"] == 1
    assert stats["time_windows"]["5m"]["trade_count"] == 2
    assert stats["time_windows"]["15m"]["trade_count"] == 3
    assert stats["time_windows"]["1h"]["trade_count"] == 4
    assert stats["time_windows"]["1h"]["volume_sol"] == 5.0
    assert stats["trade_stream_completeness"] == "unknown_subscription_coverage"


def test_historical_market_ages_use_event_time_not_wall_clock() -> None:
    market = MarketIntelligence()
    market.observe(
        {
            "mint": "historical-time",
            "txType": "migration",
            "marketCapSol": 12,
            "liquiditySol": 9,
        },
        observed_at=100.0,
    )
    metrics = market.observe(
        {
            "mint": "historical-time",
            "txType": "buy",
            "solAmount": 1,
            "tokenAmount": 10,
        },
        observed_at=125.0,
    )

    assert metrics["data_age_seconds"] == 0
    assert metrics["migration_age_seconds"] == 25
    assert metrics["market_cap_data_age_seconds"] == 25
    assert metrics["liquidity_data_age_seconds"] == 25

    later = market.observe({"mint": "historical-time", "txType": "status"}, observed_at=126.0)
    assert later["data_age_seconds"] == 1


def test_buyer_growth_is_unavailable_when_trade_subscription_is_disabled() -> None:
    evaluation = IndependentStrategyEngine(Settings(_env_file=None)).evaluate_all(
        Token(mint="unsubscribed-mint"),
        {
            "data_age_seconds": 1,
            "trade_stream_data_age_seconds": None,
            "trade_stream_subscription_configured": False,
            "recent_unique_buyer_growth": 0,
            "trade_velocity_per_min": 0,
            "window_volume_sol": 0,
        },
    )["buyer_growth_acceleration"]

    assert evaluation["condition_states"]["buyer_growth_meets_minimum"] == "unavailable"
    assert evaluation["evidence"]["buyer_growth_observation_state"] == (
        "unavailable_trade_stream_not_configured_or_stale"
    )


def test_explicit_zero_liquidity_is_not_lost_to_truthiness_fallback() -> None:
    from haise_hunter.engine import _observed_liquidity

    assert _observed_liquidity({"liquiditySol": 0, "poolLiquiditySol": 18}) == 0
    assert _observed_liquidity({"liquiditySol": None, "poolLiquiditySol": 18}) == 18


def test_independent_strategies_do_not_combine_and_unknown_risk_blocks_paper_permission() -> None:
    engine = IndependentStrategyEngine(Settings(_env_file=None))
    results = engine.evaluate_all(
        Token(mint="strategy-mint", migrated=True),
        {
            "data_age_seconds": 1,
            "buy_sell_ratio": 2,
            "window_unique_buyers": 15,
            "liquidity_sol": 15,
            "volume_acceleration_ratio": 2,
            "volume_baseline_sol": 0.5,
            "recent_volume_sol": 1,
        },
    )
    assert set(results) == set(IndependentStrategyEngine.STRATEGIES)
    assert results["volume_acceleration"]["signal_detected"]
    assert not results["volume_acceleration"]["paper_entry_candidate"]
    assert results["volume_acceleration"]["risk_score"] == 100
    assert not results["early_launch_momentum"]["signal_detected"]
    assert results["early_launch_momentum"]["evidence"]["source_creation_age_seconds"] is None


def test_selected_strategy_needs_verified_global_risk_and_reports_costs() -> None:
    settings = Settings(_env_file=None, paper_entry_strategy="volume_acceleration")
    engine = IndependentStrategyEngine(settings)
    metrics = {
        "data_age_seconds": 1,
        "volume_acceleration_ratio": 2,
        "volume_baseline_sol": 0.5,
        "recent_volume_sol": 1,
    }
    result = engine.evaluate_all(
        Token(mint="strategy-mint"),
        metrics,
        {"verified": True, "blockers": [], "warnings": []},
    )["volume_acceleration"]
    assert result["signal_detected"]
    assert result["paper_entry_candidate"]
    assert result["selected_for_paper"]
    assert result["execution_costs"]["estimated_round_trip_cost_sol"] > 0


def test_research_signal_is_independent_of_strict_risk_gate_and_reports_missing_inputs() -> None:
    settings = Settings(_env_file=None, paper_entry_strategy="momentum_heuristic")
    result = IndependentStrategyEngine(settings).evaluate_all(
        Token(mint="research-signal", migrated=True),
        {
            "data_age_seconds": 10,
            "window_trade_count": 18,
            "buy_sell_ratio": 1.8,
            "price_change_fraction": 0.06,
            "liquidity_sol": 12,
        },
        risk_evidence={"verified": False, "blockers": ["holders unavailable"]},
        opportunity_score=0,
    )["momentum_heuristic"]

    assert result["signal_detected"] is True
    assert result["evaluation_status"] == "evaluable"
    assert result["paper_entry_candidate"] is False
    assert result["risk_evidence_verified"] is False

    missing = IndependentStrategyEngine(settings).evaluate_all(
        Token(mint="missing-features"), {}, risk_evidence=None
    )["momentum_heuristic"]
    assert missing["signal_detected"] is False
    assert missing["evaluation_status"] == "unavailable"
    assert set(missing["unavailable_conditions"]) == set(missing["conditions"])


def test_opportunity_score_explains_coverage_risk_and_entry_gate() -> None:
    settings = Settings(
        _env_file=None, paper_entry_strategy="momentum_heuristic", min_opportunity_score=60
    )
    token = Token(mint="scored-mint", migrated=True)
    metrics = {
        "source_creation_time_available": True,
        "source_creation_age_seconds": 20,
        "volume_acceleration_ratio": 2,
        "recent_unique_buyer_growth": 3,
        "buy_sell_ratio": 2,
        "liquidity_sol": 20,
        "price_change_fraction": 0.1,
        "data_age_seconds": 10,
    }
    risk = {
        "verified": True,
        "risk_classification": "LOW",
        "risk_score": 10,
        "risk_score_kind": "deterministic severity band",
        "blockers": [],
        "checks": {"top_holder_fraction": 0.1},
        "developer": {"score": 80, "evidence_count": 3},
    }
    strategies = {"momentum_heuristic": {"signal_detected": True}}
    ranked = rank_opportunity(token, metrics, settings, risk, strategies)
    assert 0 <= ranked["score"] <= 100
    assert ranked["score_kind"].startswith("evidence-weighted")
    assert ranked["confidence"] < 1
    assert "wallet_intelligence" in ranked["missing_evidence"]
    assert ranked["entry_eligible"]

    blocked = rank_opportunity(
        token,
        metrics,
        settings,
        {
            **risk,
            "verified": False,
            "risk_classification": "UNKNOWN",
            "risk_score": 100,
            "blockers": ["Holder data unavailable"],
        },
        strategies,
    )
    assert not blocked["entry_eligible"]
    assert "Holder data unavailable" in blocked["reasons_to_reject"]


def test_strategy_cooldowns_are_independent_and_handle_restart_timestamps() -> None:
    settings = Settings(_env_file=None)
    assert settings.strategy_cooldown_seconds("smart_money_confirmation") == 900
    assert settings.strategy_cooldown_seconds("buyer_growth_acceleration") == 300
    now = datetime.now(UTC)
    assert _cooldown_remaining_seconds(now, now, 300) == 300
    assert _cooldown_remaining_seconds(now.replace(tzinfo=None), now, 300) == 300
    assert _cooldown_remaining_seconds(now, now, 0) == 0


def test_momentum_continuation_is_independent_and_requires_multiple_windows() -> None:
    settings = Settings(_env_file=None, paper_entry_strategy="momentum_continuation")
    results = IndependentStrategyEngine(settings).evaluate_all(
        Token(mint="continuation-mint", migrated=True),
        {
            "data_age_seconds": 1,
            "time_windows": {
                "5m": {"trade_count": 12, "completeness": "unknown"},
                "15m": {"unique_buyers": 10, "completeness": "unknown"},
            },
            "price_change_fraction": 0.04,
            "buy_sell_ratio": 1.5,
        },
        {"verified": True, "risk_classification": "LOW", "blockers": [], "warnings": []},
        opportunity_score=80,
    )
    result = results["momentum_continuation"]
    assert result["signal_detected"]
    assert result["paper_entry_candidate"]
    assert result["cooldown_seconds"] == 600


def test_bonding_curve_and_pullback_strategies_require_verified_timestamped_evidence() -> None:
    curve_settings = Settings(_env_file=None, paper_entry_strategy="bonding_curve_progression")
    engine = IndependentStrategyEngine(curve_settings)
    risk = {"verified": True, "risk_classification": "LOW", "blockers": [], "warnings": []}
    curve = {
        "status": "observed",
        "account_owner_verified": True,
        "account_discriminator_verified": True,
        "mint_supply_crosscheck": "exact_match",
        "progress_fraction": 0.5,
        "real_sol_reserve_sol": 8.0,
        "complete": False,
        "slot": 123,
        "source": "Solana RPC",
    }
    token = Token(mint="curve-strategy", migrated=False)
    with_history = engine.evaluate_all(
        token,
        {"data_age_seconds": 5, "pump_curve": curve, "pump_curve_progress_delta_fraction": 0.02},
        risk,
        opportunity_score=80,
    )["bonding_curve_progression"]
    no_history = engine.evaluate_all(
        token,
        {"data_age_seconds": 5, "pump_curve": curve, "pump_curve_progress_delta_fraction": None},
        risk,
        opportunity_score=80,
    )["bonding_curve_progression"]
    assert with_history["signal_detected"]
    assert (
        with_history["paper_entry_candidate"] is False
    )  # the migration and system gates still apply
    assert not no_history["signal_detected"]

    recovery = IndependentStrategyEngine(
        Settings(_env_file=None, paper_entry_strategy="pullback_recovery")
    ).evaluate_all(
        Token(mint="recovery-strategy", migrated=True),
        {
            "data_age_seconds": 5,
            "price_trajectory": {
                "status": "observed",
                "timestamped": True,
                "observation_count": 4,
                "window_minutes": 10,
                "drawdown_from_peak_fraction": -0.15,
                "recovery_from_trough_fraction": 0.06,
                "source": "persisted DexScreener retrieval timestamps",
            },
        },
        risk,
        opportunity_score=80,
    )["pullback_recovery"]
    assert recovery["signal_detected"]


def test_bonding_curve_fee_is_separate_from_dex_cost_configuration():
    config = Settings(_env_file=None)
    assert config.pump_curve_swap_fee_bps_each_side == 125
    assert config.estimated_swap_fee_bps == 50
