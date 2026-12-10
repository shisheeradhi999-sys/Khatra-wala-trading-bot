from __future__ import annotations

from datetime import UTC, datetime

import pytest

from haise_hunter.candles import (
    SUPPORTED_TIMEFRAMES,
    Candle,
    analyze_candles,
    parse_geckoterminal_candles,
)


def test_geckoterminal_parser_sorts_deduplicates_and_excludes_developing_future_and_bad_bars() -> (
    None
):
    now = datetime.fromtimestamp(1_799_999_980, UTC)
    payload = {
        "data": {
            "attributes": {
                "ohlcv_list": [
                    [1_799_999_880, 2, 3, 1, 2.5, 10],  # complete 1m
                    [1_799_999_940, 2.5, 3.5, 2, 3, 12],  # developing
                    [1_799_999_820, 1.5, 2.5, 1, 2, 9],  # complete, out of order
                    [1_799_999_760, 1, 0.5, 0.2, 0.8, 1],  # impossible high/low
                    [1_800_000_060, 3, 4, 2, 3.5, 5],  # future
                    [1_799_999_880, 2, 3, 1, 2.5, 10],  # duplicate
                ]
            }
        }
    }
    parsed = parse_geckoterminal_candles(payload, timeframe="1m", observed_at=now)
    assert [bar.timestamp for bar in parsed] == [1_799_999_820, 1_799_999_880]
    assert parsed[-1].close == 2.5


def test_provider_parser_requires_supported_timeframe_and_valid_shape() -> None:
    with pytest.raises(ValueError, match="Unsupported"):
        parse_geckoterminal_candles({}, timeframe="5s")
    with pytest.raises(ValueError, match="omitted candle"):
        parse_geckoterminal_candles({"data": {}}, timeframe="1m")
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_geckoterminal_candles(
            {"data": {"attributes": {"ohlcv_list": []}}},
            timeframe="1m",
            observed_at=datetime(2026, 1, 1),
        )


def test_indicator_history_gaps_remain_unknown_instead_of_becoming_zero() -> None:
    now = datetime.fromtimestamp(1_799_999_980, UTC)
    candles = [Candle(1_799_999_000 + i * 60, 1 + i, 2 + i, 0.5 + i, 1.5 + i, 0) for i in range(5)]
    result = analyze_candles(candles, timeframe="1m", observed_at=now)
    assert result["bar_count"] == 5
    assert result["indicators"]["ema_12"] is None
    assert result["indicators"]["rsi_14"] is None
    assert result["indicators"]["bollinger_20"] is None
    assert result["indicators"]["macd"] is None
    assert result["indicators"]["vwap"] is None
    assert result["pattern_checks"]["breakout_20"]["state"] == "insufficient_history"


def test_point_in_time_analysis_ignores_current_developing_bar() -> None:
    now = datetime.fromtimestamp(1_799_999_980, UTC)
    candles = [
        Candle(1_799_999_820, 1.0, 1.2, 0.9, 1.1, 10),
        Candle(1_799_999_940, 1.1, 99.0, 1.0, 98.0, 1_000),
    ]
    result = analyze_candles(candles, timeframe="1m", observed_at=now)
    assert result["bar_count"] == 1
    assert result["latest_candle_at"] == datetime.fromtimestamp(1_799_999_820, UTC).isoformat()


def test_known_basic_indicator_values_and_pattern_status() -> None:
    # Simple deterministic fixture for implementation correctness only; this is
    # not a historical performance or market integration claim.
    now = datetime.fromtimestamp(1_800_000_000, UTC)
    start = 1_799_998_000
    candles = [
        Candle(start + i * 60, float(i + 1), float(i + 2), float(i + 0.5), float(i + 1.5), 10)
        for i in range(25)
    ]
    result = analyze_candles(candles, timeframe="1m", observed_at=now)
    indicators = result["indicators"]
    assert indicators["sma_20"] == pytest.approx(16.0)
    assert indicators["rsi_2"] == 100.0
    assert indicators["rsi_14"] == 100.0
    assert indicators["ema_12"] is not None
    assert result["pattern_checks"]["double_top_candidate"]["state"] == "not_detected"


def test_only_documented_geckoterminal_granularity_is_advertised() -> None:
    assert set(SUPPORTED_TIMEFRAMES) == {"1m", "5m", "15m", "1h", "4h", "1d"}
