from __future__ import annotations

import pytest

from haise_hunter.candle_research import fee_adjusted_mark_return, research_signals
from haise_hunter.candles import Candle


def _candles(count: int, *, start: int = 1_799_998_000) -> list[Candle]:
    return [
        Candle(
            timestamp=start + index * 60,
            open=10.0,
            high=10.0,
            low=8.0,
            close=9.0,
            volume=1.0,
        )
        for index in range(count)
    ]


def test_research_rules_keep_insufficient_history_unknown() -> None:
    result = research_signals(_candles(5))

    assert result == {
        "breakout_20": None,
        "bollinger_upper_close_20_2": None,
        "rsi_2_oversold_10": False,
    }


def test_breakout_signal_uses_prior_completed_bars_only() -> None:
    candles = _candles(21)
    candles[-1] = Candle(
        timestamp=candles[-1].timestamp,
        open=10.0,
        high=12.0,
        low=9.5,
        close=11.0,
        volume=2.0,
    )

    result = research_signals(candles)

    assert result["breakout_20"] is True


def test_gap_resets_indicator_history_instead_of_bridging_empty_minutes() -> None:
    candles = _candles(20)
    candles.append(
        Candle(
            timestamp=candles[-1].timestamp + 120,
            open=9.0,
            high=9.5,
            low=8.5,
            close=9.2,
            volume=1.0,
        )
    )

    result = research_signals(candles)

    assert result["breakout_20"] is None
    assert result["bollinger_upper_close_20_2"] is None
    assert result["rsi_2_oversold_10"] is None


def test_duplicate_or_out_of_order_bars_are_rejected() -> None:
    candles = _candles(3)
    with pytest.raises(ValueError, match="chronological"):
        research_signals([candles[0], candles[2], candles[1]])


def test_fee_and_slippage_mark_formula_is_two_sided_and_requires_cost_evidence() -> None:
    result = fee_adjusted_mark_return(
        100.0,
        110.0,
        100.0,
        100.0,
        slippage_bps_per_side=250.0,
    )

    assert result == pytest.approx((110.0 * 0.965) / (100.0 * 1.035) - 1)
    assert fee_adjusted_mark_return(100.0, 110.0, None, 100.0) is None
    assert fee_adjusted_mark_return(100.0, 110.0, 100.0, 100.0, slippage_bps_per_side=-1) is None


def test_large_observed_price_marks_are_not_clamped() -> None:
    assert fee_adjusted_mark_return(1.0, 15.0, 0.0, 0.0) == pytest.approx(14.0)
