from datetime import UTC, datetime, timedelta

from haise_hunter.config import Settings
from haise_hunter.market import MarketIntelligence
from haise_hunter.rug_detection import RugDetectionEngine


def test_market_window_tracks_two_sided_wallets_sellers_and_liquidity_drop() -> None:
    now = datetime.now(UTC)
    market = MarketIntelligence()
    market.observe({"mint": "mint-1", "liquiditySol": 10}, now)
    market.observe({"mint": "mint-1", "liquiditySol": 5}, now + timedelta(seconds=1))
    market.observe(
        {"mint": "mint-1", "txType": "buy", "traderPublicKey": "wallet-a", "solAmount": 0.1},
        now + timedelta(seconds=2),
    )
    for index in range(4):
        market.observe(
            {
                "mint": "mint-1",
                "txType": "sell",
                "traderPublicKey": "wallet-a" if index == 0 else f"wallet-{index}",
                "solAmount": 1,
            },
            now + timedelta(seconds=3 + index),
        )

    metrics = market.observe({"mint": "mint-1", "type": "market_event"}, now + timedelta(seconds=8))
    assert metrics["window_unique_buyers"] == 1
    assert metrics["window_unique_sellers"] == 4
    assert metrics["possible_round_trip_wallet_count"] == 1
    assert metrics["liquidity_change_fraction"] == -0.5
    result = RugDetectionEngine(Settings(_env_file=None)).evaluate(metrics)
    codes = {item["code"] for item in result["findings"]}
    assert "rapid_reported_liquidity_decline" in codes
    assert "high_short_window_sell_pressure" in codes
    assert result["blockers"]


def test_legitimate_wallet_round_trip_is_a_warning_not_a_malicious_label() -> None:
    engine = RugDetectionEngine(Settings(_env_file=None))
    metrics = {
        "data_age_seconds": 0,
        "window_trade_count": 2,
        "sell_pressure_fraction": 0.5,
        "possible_round_trip_activity": True,
        "possible_round_trip_wallet_count": 1,
    }
    result = engine.evaluate(metrics)
    assert result["blockers"] == []
    assert result["warnings"]
    assert all(item["code"] != "wash_trading" for item in result["findings"])
    assert "insufficient evidence" in str(result["findings"]).lower()


def test_stale_market_metrics_block_entry() -> None:
    result = RugDetectionEngine(Settings(_env_file=None)).evaluate(
        {"data_age_seconds": 91, "window_trade_count": 0}
    )
    assert "Recent market data is stale" in result["blockers"]


def test_dex_sell_counts_are_not_mislabeled_as_volume_and_upstream_age_stays_unknown() -> None:
    result = RugDetectionEngine(Settings(_env_file=None)).evaluate(
        {
            "risk_source": "DexScreener 5m pair aggregate",
            "observed_at": datetime.now(UTC).isoformat(),
            "data_age_seconds": 0,
            "upstream_source_timestamp_available": False,
            "window_trade_count": 10,
            "sell_transaction_fraction": 0.9,
            "liquidity_change_fraction": -0.5,
        }
    )

    codes = {finding["code"] for finding in result["findings"]}
    assert result["source"] == "DexScreener 5m pair aggregate"
    assert "upstream_market_freshness_unverified" in codes
    assert "high_short_window_sell_transaction_share" in codes
    assert "high_short_window_sell_pressure" not in codes
    assert any("do not measure sell volume" in blocker for blocker in result["blockers"])
    assert any(
        "upstream market-data timestamp is unavailable" in blocker for blocker in result["blockers"]
    )
