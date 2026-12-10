"""Validated public OHLCV ingestion and point-in-time technical summaries.

This module is deliberately deterministic: it contains no trading permissions,
network calls, or claims that chart patterns are predictive.  The caller must
provide timestamped source candles.  Developing, malformed, future, and
duplicate bars are excluded before indicators are calculated.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any


@dataclass(frozen=True, slots=True)
class Timeframe:
    provider_unit: str
    aggregate: int
    seconds: int


SUPPORTED_TIMEFRAMES: dict[str, Timeframe] = {
    "1m": Timeframe("minute", 1, 60),
    "5m": Timeframe("minute", 5, 300),
    "15m": Timeframe("minute", 15, 900),
    "1h": Timeframe("hour", 1, 3_600),
    "4h": Timeframe("hour", 4, 14_400),
    "1d": Timeframe("day", 1, 86_400),
}


@dataclass(frozen=True, slots=True)
class Candle:
    timestamp: int
    open: float
    high: float
    low: float
    close: float
    volume: float

    def as_dict(self, timeframe: str) -> dict[str, Any]:
        return {
            "time": self.timestamp,
            "timeframe": timeframe,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "completed": True,
        }


def parse_geckoterminal_candles(
    payload: Any,
    *,
    timeframe: str,
    observed_at: datetime | None = None,
) -> list[Candle]:
    """Validate and return only completed bars from GeckoTerminal's OHLCV shape."""
    spec = SUPPORTED_TIMEFRAMES.get(timeframe)
    if spec is None:
        raise ValueError("Unsupported candle timeframe")
    if observed_at is None:
        now_epoch = datetime.now(UTC).timestamp()
    else:
        if observed_at.tzinfo is None:
            raise ValueError("Observation timestamp must be timezone-aware")
        now_epoch = observed_at.astimezone(UTC).timestamp()

    try:
        rows = payload["data"]["attributes"]["ohlcv_list"]
    except (KeyError, TypeError):
        raise ValueError("OHLCV provider response omitted candle data") from None
    if not isinstance(rows, list):
        raise ValueError("OHLCV candle data must be a list")

    by_timestamp: dict[int, Candle] = {}
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue
        timestamp = _integer(row[0])
        values = [_finite_nonnegative(value) for value in row[1:6]]
        if timestamp is None or any(value is None for value in values):
            continue
        open_, high, low, close, volume = (float(value) for value in values)
        if min(open_, high, low, close) <= 0:
            continue
        if high < max(open_, close, low) or low > min(open_, close, high):
            continue
        # Provider bars are timestamped at their opening.  A bar is usable only
        # once its full interval has elapsed, preventing use of developing bars.
        if timestamp + spec.seconds > now_epoch or timestamp > now_epoch:
            continue
        by_timestamp[timestamp] = Candle(timestamp, open_, high, low, close, volume)
    return [by_timestamp[key] for key in sorted(by_timestamp)]


def analyze_candles(
    candles: list[Candle], *, timeframe: str, observed_at: datetime | None = None
) -> dict[str, Any]:
    """Calculate descriptive indicators over completed candles only.

    Values that lack enough history remain null with an explicit status.  These
    indicators are features for research, not a claim of tradeability.
    """
    spec = SUPPORTED_TIMEFRAMES.get(timeframe)
    if spec is None:
        raise ValueError("Unsupported candle timeframe")
    ordered = sorted({c.timestamp: c for c in candles}.values(), key=lambda c: c.timestamp)
    now = observed_at or datetime.now(UTC)
    if now.tzinfo is None:
        raise ValueError("Observation timestamp must be timezone-aware")
    now_epoch = now.astimezone(UTC).timestamp()
    ordered = [c for c in ordered if c.timestamp + spec.seconds <= now_epoch]
    if not ordered:
        return {
            "status": "insufficient_history",
            "timeframe": timeframe,
            "bar_count": 0,
            "latest_candle_at": None,
            "data_age_seconds": None,
            "stale": True,
            "indicators": {},
            "pattern_checks": {},
            "detected_patterns": [],
        }

    latest = ordered[-1]
    data_age = max(0.0, now_epoch - (latest.timestamp + spec.seconds))
    stale = data_age > spec.seconds * 2
    indicators = _indicators(ordered)
    patterns = _patterns(ordered, indicators)
    usable = len(ordered)
    return {
        "status": "stale" if stale else "observed",
        "timeframe": timeframe,
        "bar_count": usable,
        "latest_candle_at": datetime.fromtimestamp(latest.timestamp, UTC).isoformat(),
        "data_age_seconds": round(data_age, 3),
        "stale": stale,
        "price_currency": "USD",
        "indicators": indicators,
        "pattern_checks": patterns,
        "detected_patterns": [
            name for name, result in patterns.items() if result.get("state") == "detected"
        ],
        "interpretation": "Descriptive OHLCV evidence only; pattern validity and executable returns are unproven.",
    }


def _indicators(candles: list[Candle]) -> dict[str, Any]:
    close = [c.close for c in candles]
    high = [c.high for c in candles]
    low = [c.low for c in candles]
    volume = [c.volume for c in candles]
    result: dict[str, Any] = {
        "sma_20": _mean(close[-20:]) if len(close) >= 20 else None,
        "sma_50": _mean(close[-50:]) if len(close) >= 50 else None,
        "ema_12": _ema_last(close, 12),
        "ema_20": _ema_last(close, 20),
        "ema_26": _ema_last(close, 26),
        "ema_50": _ema_last(close, 50),
        "rsi_2": _rsi(close, 2),
        "rsi_14": _rsi(close, 14),
        "macd": None,
        "macd_signal": None,
        "macd_histogram": None,
        "vwap": _vwap(candles),
        "vwap_scope": "volume-weighted typical price across returned completed bars; not a session-anchored VWAP",
        "bollinger_20": None,
        "atr_14": _atr(candles, 14),
        "adx_14": _adx(candles, 14),
        "relative_volume_20": (
            volume[-1] / _mean(volume[-21:-1])
            if len(volume) >= 21 and _mean(volume[-21:-1]) > 0
            else None
        ),
        "roc_1": _roc(close, 1),
        "roc_3": _roc(close, 3),
        "roc_10": _roc(close, 10),
        "roc_20": _roc(close, 20),
        "support_20": min(low[-21:-1]) if len(low) >= 21 else None,
        "resistance_20": max(high[-21:-1]) if len(high) >= 21 else None,
        "volume_profile": None,
        "volume_profile_status": "unavailable_without_trade-level price-volume distribution",
        "volume_price_divergence": None,
        "volume_price_divergence_status": "not_computed",
    }
    if len(close) >= 26:
        macd_series = [
            _ema_at(close[: i + 1], 12) - _ema_at(close[: i + 1], 26) for i in range(25, len(close))
        ]
        signal = _ema_last(macd_series, 9)
        line = macd_series[-1]
        result["macd"] = line
        result["macd_signal"] = signal
        result["macd_histogram"] = line - signal if signal is not None else None
    if len(close) >= 20:
        window = close[-20:]
        middle = _mean(window)
        stddev = math.sqrt(sum((value - middle) ** 2 for value in window) / len(window))
        result["bollinger_20"] = {
            "middle": middle,
            "upper": middle + 2 * stddev,
            "lower": middle - 2 * stddev,
            "width_fraction": (4 * stddev / middle) if middle else None,
        }
    result["market_structure"] = _market_structure(candles)
    return result


def _patterns(candles: list[Candle], indicators: dict[str, Any]) -> dict[str, dict[str, Any]]:
    n = len(candles)
    checks: dict[str, dict[str, Any]] = {}

    def set_check(name: str, required: int, detected: bool, detail: str) -> None:
        checks[name] = {
            "state": "insufficient_history"
            if n < required
            else "detected"
            if detected
            else "not_detected",
            "minimum_bars": required,
            "detail": detail,
        }

    if n:
        c = candles[-1]
        body = abs(c.close - c.open)
        span = c.high - c.low
        lower_shadow = min(c.open, c.close) - c.low
        upper_shadow = c.high - max(c.open, c.close)
        set_check(
            "doji",
            1,
            span > 0 and body / span <= 0.10,
            "Last completed candle body is at most 10% of its range.",
        )
        set_check(
            "hammer",
            1,
            span > 0
            and lower_shadow >= max(body * 2, span * 0.50)
            and upper_shadow <= span * 0.15
            and c.close >= c.low + span * 0.65,
            "Single-candle lower-wick heuristic; context is not inferred.",
        )
        set_check(
            "shooting_star",
            1,
            span > 0
            and upper_shadow >= max(body * 2, span * 0.50)
            and lower_shadow <= span * 0.15
            and c.close <= c.low + span * 0.35,
            "Single-candle upper-wick heuristic; context is not inferred.",
        )
        set_check(
            "long_wick_rejection",
            1,
            span > 0 and max(lower_shadow, upper_shadow) / span >= 0.60,
            "Wick occupies at least 60% of candle range.",
        )
    else:
        for name in ("doji", "hammer", "shooting_star", "long_wick_rejection"):
            set_check(name, 1, False, "No completed candle.")

    if n >= 2:
        prev, cur = candles[-2:]
        bullish_engulfing = (
            prev.close < prev.open
            and cur.close > cur.open
            and cur.open <= prev.close
            and cur.close >= prev.open
        )
        bearish_engulfing = (
            prev.close > prev.open
            and cur.close < cur.open
            and cur.open >= prev.close
            and cur.close <= prev.open
        )
        inside = cur.high < prev.high and cur.low > prev.low
    else:
        bullish_engulfing = bearish_engulfing = inside = False
    set_check(
        "bullish_engulfing",
        2,
        bullish_engulfing,
        "Current bullish body engulfs the preceding bearish body.",
    )
    set_check(
        "bearish_engulfing",
        2,
        bearish_engulfing,
        "Current bearish body engulfs the preceding bullish body.",
    )
    set_check("inside_bar", 2, inside, "Current range is inside the preceding completed range.")

    morning = evening = False
    if n >= 3:
        first, middle, last = candles[-3:]
        first_body = abs(first.close - first.open)
        middle_body = abs(middle.close - middle.open)
        morning = (
            first.close < first.open
            and middle_body <= first_body * 0.5
            and last.close > last.open
            and last.close >= (first.open + first.close) / 2
        )
        evening = (
            first.close > first.open
            and middle_body <= first_body * 0.5
            and last.close < last.open
            and last.close <= (first.open + first.close) / 2
        )
    set_check(
        "morning_star",
        3,
        morning,
        "Three-candle body heuristic; crypto sessions have no overnight-gap requirement.",
    )
    set_check(
        "evening_star",
        3,
        evening,
        "Three-candle body heuristic; crypto sessions have no overnight-gap requirement.",
    )

    resistance = indicators.get("resistance_20")
    support = indicators.get("support_20")
    breakout = n >= 21 and resistance is not None and candles[-1].close > resistance
    breakdown = n >= 21 and support is not None and candles[-1].close < support
    sweep = (
        n >= 21 and resistance is not None and candles[-1].high > resistance >= candles[-1].close
    )
    set_check("breakout_20", 21, breakout, "Last close exceeds the prior 20 completed highs.")
    set_check("breakdown_20", 21, breakdown, "Last close is below the prior 20 completed lows.")
    set_check(
        "potential_high_sweep_20",
        21,
        sweep,
        "Last high pierced prior 20-bar resistance but closed at or below it; heuristic only.",
    )

    higher = (
        n >= 4
        and candles[-1].high > candles[-2].high > candles[-3].high
        and candles[-1].low > candles[-2].low > candles[-3].low
    )
    lower = (
        n >= 4
        and candles[-1].high < candles[-2].high < candles[-3].high
        and candles[-1].low < candles[-2].low < candles[-3].low
    )
    set_check(
        "higher_highs_higher_lows",
        4,
        higher,
        "Last three bars form strictly rising highs and lows.",
    )
    set_check(
        "lower_highs_lower_lows", 4, lower, "Last three bars form strictly falling highs and lows."
    )

    ranges = [c.high - c.low for c in candles]
    compression = n >= 40 and _mean(ranges[-5:]) < _mean(ranges[-40:-5]) * 0.75
    expansion = n >= 40 and _mean(ranges[-5:]) > _mean(ranges[-40:-5]) * 1.5
    set_check(
        "volatility_compression_5_vs_35",
        40,
        compression,
        "Mean last-five range is below 75% of the preceding 35-bar mean.",
    )
    set_check(
        "volatility_expansion_5_vs_35",
        40,
        expansion,
        "Mean last-five range is above 150% of the preceding 35-bar mean.",
    )
    breakout_retest = _breakout_retest(candles)
    checks["breakout_retest"] = {
        "state": "insufficient_history"
        if n < 31
        else "detected"
        if breakout_retest
        else "not_detected",
        "minimum_bars": 31,
        "detail": "A completed close above prior 20-bar resistance is followed within ten bars by a touch and close back above that level; heuristic only.",
    }
    double_top, double_bottom = _double_extrema(candles)
    checks["double_top_candidate"] = {
        "state": "insufficient_history" if n < 9 else "detected" if double_top else "not_detected",
        "minimum_bars": 9,
        "detail": "Two confirmed local highs within 1.5% with an intervening trough at least 2% lower; candidate shape only, no neckline break implied.",
    }
    checks["double_bottom_candidate"] = {
        "state": "insufficient_history"
        if n < 9
        else "detected"
        if double_bottom
        else "not_detected",
        "minimum_bars": 9,
        "detail": "Two confirmed local lows within 1.5% with an intervening peak at least 2% higher; candidate shape only, no neckline break implied.",
    }
    checks["accumulation_distribution"] = {
        "state": "unavailable",
        "minimum_bars": None,
        "detail": "Wyckoff market-phase interpretation is not inferred from this OHLCV snapshot.",
    }
    return checks


def _breakout_retest(candles: list[Candle]) -> bool:
    if len(candles) < 31:
        return False
    latest = len(candles) - 1
    start = max(20, latest - 10)
    for breakout_index in range(start, latest):
        resistance = max(c.high for c in candles[breakout_index - 20 : breakout_index])
        if candles[breakout_index].close <= resistance:
            continue
        for retest in candles[breakout_index + 1 : latest + 1]:
            if retest.low <= resistance * 1.01 and retest.close > resistance:
                return True
    return False


def _double_extrema(candles: list[Candle]) -> tuple[bool, bool]:
    if len(candles) < 9:
        return False, False
    highs: list[tuple[int, float]] = []
    lows: list[tuple[int, float]] = []
    for index in range(2, len(candles) - 2):
        window = candles[index - 2 : index + 3]
        center = candles[index]
        if (
            center.high == max(c.high for c in window)
            and sum(c.high == center.high for c in window) == 1
        ):
            highs.append((index, center.high))
        if (
            center.low == min(c.low for c in window)
            and sum(c.low == center.low for c in window) == 1
        ):
            lows.append((index, center.low))
    double_top = _similar_extrema(highs, candles, want_trough=True)
    double_bottom = _similar_extrema(lows, candles, want_trough=False)
    return double_top, double_bottom


def _similar_extrema(
    extrema: list[tuple[int, float]], candles: list[Candle], *, want_trough: bool
) -> bool:
    if len(extrema) < 2:
        return False
    for (left_index, left_value), (right_index, right_value) in zip(
        extrema[:-1], extrema[1:], strict=True
    ):
        if right_index - left_index < 4 or min(left_value, right_value) <= 0:
            continue
        difference = abs(left_value - right_value) / max(left_value, right_value)
        middle = candles[left_index + 1 : right_index]
        if difference > 0.015 or not middle:
            continue
        between = min(c.low for c in middle) if want_trough else max(c.high for c in middle)
        reference = min(left_value, right_value) if want_trough else max(left_value, right_value)
        retrace = (
            (reference - between) / reference if want_trough else (between - reference) / reference
        )
        if retrace >= 0.02:
            return True
    return False


def _market_structure(candles: list[Candle]) -> dict[str, Any]:
    if len(candles) < 4:
        return {"state": "insufficient_history", "lookback": 3}
    last = candles[-3:]
    if last[-1].high > last[-2].high > last[-3].high and last[-1].low > last[-2].low > last[-3].low:
        state = "higher_highs_and_higher_lows"
    elif (
        last[-1].high < last[-2].high < last[-3].high and last[-1].low < last[-2].low < last[-3].low
    ):
        state = "lower_highs_and_lower_lows"
    else:
        state = "mixed"
    return {"state": state, "lookback": 3, "based_on_completed_bars": True}


def _ema_last(values: list[float], period: int) -> float | None:
    if len(values) < period:
        return None
    return _ema_at(values, period)


def _ema_at(values: list[float], period: int) -> float:
    alpha = 2 / (period + 1)
    current = _mean(values[:period])
    for value in values[period:]:
        current += alpha * (value - current)
    return current


def _rsi(close: list[float], period: int) -> float | None:
    if len(close) < period + 1:
        return None
    changes = [close[index] - close[index - 1] for index in range(1, len(close))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]
    gain = sum(gains[:period]) / period
    loss = sum(losses[:period]) / period
    for current_gain, current_loss in zip(gains[period:], losses[period:], strict=True):
        gain = (gain * (period - 1) + current_gain) / period
        loss = (loss * (period - 1) + current_loss) / period
    if loss == 0:
        return 100.0 if gain > 0 else 50.0
    return 100 - 100 / (1 + gain / loss)


def _atr(candles: list[Candle], period: int) -> float | None:
    if len(candles) < period + 1:
        return None
    ranges = []
    for previous, current in zip(candles[-period - 1 : -1], candles[-period:], strict=True):
        ranges.append(
            max(
                current.high - current.low,
                abs(current.high - previous.close),
                abs(current.low - previous.close),
            )
        )
    return _mean(ranges)


def _adx(candles: list[Candle], period: int) -> float | None:
    if len(candles) < period * 2 + 1:
        return None
    plus_dm: list[float] = []
    minus_dm: list[float] = []
    tr: list[float] = []
    for previous, current in zip(candles[:-1], candles[1:], strict=True):
        up = current.high - previous.high
        down = previous.low - current.low
        plus_dm.append(up if up > down and up > 0 else 0.0)
        minus_dm.append(down if down > up and down > 0 else 0.0)
        tr.append(
            max(
                current.high - current.low,
                abs(current.high - previous.close),
                abs(current.low - previous.close),
            )
        )
    smoothed_tr = sum(tr[:period])
    smoothed_plus = sum(plus_dm[:period])
    smoothed_minus = sum(minus_dm[:period])
    dx = []
    for index in range(period - 1, len(tr)):
        if index >= period:
            smoothed_tr = smoothed_tr - smoothed_tr / period + tr[index]
            smoothed_plus = smoothed_plus - smoothed_plus / period + plus_dm[index]
            smoothed_minus = smoothed_minus - smoothed_minus / period + minus_dm[index]
        if smoothed_tr <= 0:
            continue
        plus = 100 * smoothed_plus / smoothed_tr
        minus = 100 * smoothed_minus / smoothed_tr
        denominator = plus + minus
        dx.append(100 * abs(plus - minus) / denominator if denominator else 0.0)
    if len(dx) < period:
        return None
    adx = _mean(dx[:period])
    for value in dx[period:]:
        adx = (adx * (period - 1) + value) / period
    return adx


def _vwap(candles: list[Candle]) -> float | None:
    total_volume = sum(c.volume for c in candles)
    if total_volume <= 0:
        return None
    return sum(((c.high + c.low + c.close) / 3) * c.volume for c in candles) / total_volume


def _roc(values: list[float], periods: int) -> float | None:
    if len(values) <= periods or values[-periods - 1] == 0:
        return None
    return values[-1] / values[-periods - 1] - 1


def _mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def _finite_nonnegative(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) and number >= 0 else None


def _integer(value: Any) -> int | None:
    number = _finite_nonnegative(value)
    if number is None or not number.is_integer():
        return None
    return int(number)
