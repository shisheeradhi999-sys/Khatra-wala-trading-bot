"""Point-in-time, mark-only research rules over verified one-minute candles."""

from __future__ import annotations

import math
from collections.abc import Sequence

from haise_hunter.candles import Candle, _indicators, _patterns

RESEARCH_RULE_VERSION = "candle-rules-v2"
RESEARCH_RULES = {
    "breakout_20": "Completed close above the prior 20 completed candle highs.",
    "bollinger_upper_close_20_2": "Completed close above the 20-close mean plus two population standard deviations.",
    "rsi_2_oversold_10": "Wilder RSI(2) at or below 10, using only candles available at the decision time.",
}
ONE_MINUTE_SECONDS = 60


def research_signals(candles: Sequence[Candle]) -> dict[str, bool | None]:
    """Return three fixed research signals for a strictly ordered candle prefix.

    ``None`` means the rule lacks enough consecutive bars; it never means the
    rule passed. Callers must pass only candles completed by the decision time.
    """
    rows = list(candles)
    if any(right.timestamp <= left.timestamp for left, right in zip(rows, rows[1:], strict=False)):
        raise ValueError("Research candles must be strictly chronological and unique")
    if not rows:
        return {name: None for name in RESEARCH_RULES}

    start = len(rows) - 1
    while start > 0 and rows[start].timestamp - rows[start - 1].timestamp == ONE_MINUTE_SECONDS:
        start -= 1
    segment = rows[start:]

    indicators = _indicators(segment)
    patterns = _patterns(segment, indicators)
    close = segment[-1].close
    bollinger = indicators.get("bollinger_20")
    rsi2 = indicators.get("rsi_2")
    return {
        "breakout_20": patterns["breakout_20"]["state"] == "detected"
        if len(segment) >= 21
        else None,
        "bollinger_upper_close_20_2": (
            close > float(bollinger["upper"])
            if len(segment) >= 20 and isinstance(bollinger, dict)
            else None
        ),
        "rsi_2_oversold_10": (
            float(rsi2) <= 10.0 if len(segment) >= 3 and rsi2 is not None else None
        ),
    }


def has_consecutive_tail(candles: Sequence[Candle], bars: int) -> bool:
    """Public helper used by replay code to enforce gap-free point-in-time windows."""
    return _consecutive_tail(candles, bars)


def fee_adjusted_mark_return(
    entry_price: float,
    exit_price: float,
    entry_fee_bps: float | None,
    exit_fee_bps: float | None,
    *,
    slippage_bps_per_side: float = 0.0,
) -> float | None:
    """Return a fee/slippage sensitivity mark, never an executable fill claim.

    Entry and exit prices are observed trade-price marks. Fee basis points and
    slippage are scenario inputs; missing costs return ``None``.
    """
    costs = (entry_fee_bps, exit_fee_bps)
    if any(value is None for value in costs):
        return None
    try:
        entry = float(entry_price)
        exit_ = float(exit_price)
        entry_fee = float(entry_fee_bps)  # type: ignore[arg-type]
        exit_fee = float(exit_fee_bps)  # type: ignore[arg-type]
        slippage = float(slippage_bps_per_side)
    except (TypeError, ValueError, OverflowError):
        return None
    numbers = (entry, exit_, entry_fee, exit_fee, slippage)
    if any(not math.isfinite(value) for value in numbers):
        return None
    if entry <= 0 or exit_ <= 0 or min(entry_fee, exit_fee, slippage) < 0:
        return None
    entry_cost = (entry_fee + slippage) / 10_000
    exit_cost = (exit_fee + slippage) / 10_000
    if entry_cost >= 1 or exit_cost >= 1:
        return None
    return (exit_ * (1 - exit_cost)) / (entry * (1 + entry_cost)) - 1


def _consecutive_tail(candles: Sequence[Candle], bars: int) -> bool:
    if bars < 1 or len(candles) < bars:
        return False
    tail = candles[-bars:]
    return all(
        right.timestamp - left.timestamp == ONE_MINUTE_SECONDS
        for left, right in zip(tail, tail[1:], strict=False)
    )
