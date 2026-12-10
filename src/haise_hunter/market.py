from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


@dataclass
class TokenWindow:
    trades: deque[tuple[float, str, float, str | None]] = field(default_factory=deque)
    liquidity: deque[tuple[float, float]] = field(default_factory=deque)
    prices: deque[tuple[float, float]] = field(default_factory=deque)
    last_seen: float = 0.0
    latest_market_cap: float | None = None
    market_cap_observed_at: float | None = None
    latest_liquidity: float | None = None
    liquidity_observed_at: float | None = None
    last_trade_at: float | None = None
    migration_seen: bool = False
    migration_at: float | None = None
    trade_history_truncated: bool = False


class MarketIntelligence:
    """Bounded five-minute market window; source observations remain separate from estimates."""

    WINDOW_SECONDS = 3600
    DISPLAY_WINDOW_SECONDS = 300
    COMPARISON_SECONDS = 60
    ROUND_TRIP_SECONDS = 120
    MAX_TOKEN_WINDOWS = 50_000
    MAX_TRADE_ROWS_PER_TOKEN = 20_000
    TIME_WINDOWS = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600}

    def __init__(self) -> None:
        self.windows: dict[str, TokenWindow] = {}

    def clear(self) -> None:
        """Clear volatile state before rebuilding it from persisted chain events."""
        self.windows.clear()

    def observe(
        self, event: dict[str, Any], observed_at: datetime | float | None = None
    ) -> dict[str, Any]:
        mint = str(event.get("mint") or "")
        if not mint:
            return {}
        if isinstance(observed_at, datetime):
            now = observed_at.timestamp()
        elif isinstance(observed_at, (int, float)) and math.isfinite(observed_at):
            now = float(observed_at)
        else:
            now = datetime.now(UTC).timestamp()
        window = self.windows.get(mint)
        if window is None:
            if len(self.windows) >= self.MAX_TOKEN_WINDOWS:
                cutoff = now - self.WINDOW_SECONDS
                self.windows = {
                    key: value for key, value in self.windows.items() if value.last_seen >= cutoff
                }
                if len(self.windows) >= self.MAX_TOKEN_WINDOWS:
                    oldest = min(self.windows, key=lambda key: self.windows[key].last_seen)
                    del self.windows[oldest]
            window = self.windows.setdefault(mint, TokenWindow())
        window.last_seen = max(window.last_seen, now)
        tx_type = str(event.get("txType") or event.get("type") or "").lower()
        side = "buy" if "buy" in tx_type else "sell" if "sell" in tx_type else ""
        sol_value = _optional_float(event.get("solAmount"))
        trader = event.get("traderPublicKey") or event.get("user")
        if side:
            window.trades.append(
                (
                    now,
                    side,
                    sol_value if sol_value is not None else 0.0,
                    str(trader) if trader else None,
                )
            )
            window.last_trade_at = max(window.last_trade_at or now, now)
            token_value = _optional_float(event.get("tokenAmount"))
            if sol_value and token_value:
                window.prices.append((now, sol_value / token_value))
            if len(window.trades) > self.MAX_TRADE_ROWS_PER_TOKEN:
                window.trades.popleft()
                window.trade_history_truncated = True

        market_cap = _optional_float(event.get("marketCapSol"))
        if market_cap is not None:
            window.latest_market_cap = market_cap
            window.market_cap_observed_at = now
        liquidity = _optional_float(event.get("liquiditySol"))
        if liquidity is None:
            liquidity = _optional_float(event.get("poolLiquiditySol"))
        if liquidity is not None:
            window.latest_liquidity = liquidity
            window.liquidity_observed_at = now
            window.liquidity.append((now, liquidity))
        if "migration" in tx_type or event.get("pool") in {"pump-amm", "raydium", "raydium-cpmm"}:
            if not window.migration_seen:
                window.migration_at = now
            window.migration_seen = True

        cutoff = now - self.WINDOW_SECONDS
        while window.trades and window.trades[0][0] < cutoff:
            window.trades.popleft()
        while window.liquidity and window.liquidity[0][0] < cutoff:
            window.liquidity.popleft()
        while window.prices and window.prices[0][0] < cutoff:
            window.prices.popleft()

        display_start = now - self.DISPLAY_WINDOW_SECONDS
        display_trades = [row for row in window.trades if row[0] >= display_start]
        buys = [row for row in display_trades if row[1] == "buy"]
        sells = [row for row in display_trades if row[1] == "sell"]
        buy_sol = sum(row[2] for row in buys)
        sell_sol = sum(row[2] for row in sells)
        total_sol = buy_sol + sell_sol
        ratio = buy_sol / sell_sol if sell_sol > 0 else None
        buyers = {row[3] for row in buys if row[3]}
        sellers = {row[3] for row in sells if row[3]}
        recent_start = now - self.COMPARISON_SECONDS
        previous_start = now - 2 * self.COMPARISON_SECONDS
        recent = [row for row in window.trades if row[0] >= recent_start]
        previous = [row for row in window.trades if previous_start <= row[0] < recent_start]
        recent_volume = sum(row[2] for row in recent)
        previous_volume = sum(row[2] for row in previous)
        recent_buyers = {row[3] for row in recent if row[1] == "buy" and row[3]}
        previous_buyers = {row[3] for row in previous if row[1] == "buy" and row[3]}
        recent_sellers = {row[3] for row in recent if row[1] == "sell" and row[3]}
        previous_sellers = {row[3] for row in previous if row[1] == "sell" and row[3]}
        round_trip_wallets = buyers.intersection(sellers)
        if len(display_trades) >= 2:
            oldest = min(display_trades, key=lambda row: row[0])[0]
        else:
            oldest = now
        elapsed_minutes = max((now - oldest) / 60, 1 / 60)
        liquidity_delta = _liquidity_change(window.liquidity, now)
        price_delta = _price_change(window.prices)
        trade_age = (
            max(0.0, now - window.last_trade_at) if window.last_trade_at is not None else None
        )

        return {
            "observed_at": datetime.fromtimestamp(now, UTC).isoformat(),
            "trade_observed_at": (
                datetime.fromtimestamp(window.last_trade_at, UTC).isoformat()
                if window.last_trade_at is not None
                else None
            ),
            "data_age_seconds": trade_age,
            "window_seconds": self.DISPLAY_WINDOW_SECONDS,
            "window_buys": len(buys),
            "window_sells": len(sells),
            "window_trade_count": len(display_trades),
            "window_buy_sol": buy_sol,
            "window_sell_sol": sell_sol,
            "window_volume_sol": total_sol,
            "buy_sell_ratio": ratio,
            "sell_pressure_fraction": sell_sol / total_sol if total_sol > 0 else None,
            "window_unique_buyers": len(buyers),
            "window_unique_sellers": len(sellers),
            "buy_velocity_per_min": len(buys) / elapsed_minutes,
            "trade_velocity_per_min": len(display_trades) / elapsed_minutes,
            "volume_acceleration_ratio": (
                recent_volume / previous_volume if previous_volume > 0 else None
            ),
            "volume_baseline_sol": previous_volume if previous else None,
            "recent_volume_sol": recent_volume,
            "recent_unique_buyer_growth": len(recent_buyers) - len(previous_buyers),
            "recent_unique_seller_growth": len(recent_sellers) - len(previous_sellers),
            "market_cap_sol": window.latest_market_cap,
            "liquidity_sol": window.latest_liquidity,
            "liquidity_observed_at": (
                datetime.fromtimestamp(window.liquidity_observed_at, UTC).isoformat()
                if window.liquidity_observed_at is not None
                else None
            ),
            "liquidity_change_fraction": liquidity_delta,
            "possible_round_trip_wallet_count": len(round_trip_wallets),
            "possible_round_trip_activity": bool(round_trip_wallets),
            "abnormal_sell_pressure": (
                len(display_trades) >= 5
                and sell_sol > 0
                and sell_sol / max(total_sol, 1e-12) >= 0.8
            ),
            "migration_seen": window.migration_seen,
            "migrated": window.migration_seen,
            "migration_age_seconds": (
                max(0.0, now - window.migration_at) if window.migration_at is not None else None
            ),
            "price_change_fraction": price_delta,
            "volume_is_observed_trade_notional": True,
            "market_cap_observed_at": (
                datetime.fromtimestamp(window.market_cap_observed_at, UTC).isoformat()
                if window.market_cap_observed_at is not None
                else None
            ),
            "market_cap_data_age_seconds": (
                max(0.0, now - window.market_cap_observed_at)
                if window.market_cap_observed_at is not None
                else None
            ),
            "liquidity_data_age_seconds": (
                max(0.0, now - window.liquidity_observed_at)
                if window.liquidity_observed_at is not None
                else None
            ),
            "time_windows": {
                label: _aggregate_window(window.trades, now - seconds)
                for label, seconds in self.TIME_WINDOWS.items()
            },
            "trade_history_truncated": window.trade_history_truncated,
            "trade_stream_completeness": (
                "incomplete_bounded_history"
                if window.trade_history_truncated
                else "unknown_subscription_coverage"
            ),
            "retained_history_seconds": self.WINDOW_SECONDS,
        }


def _optional_float(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) and number >= 0 else None
    except (TypeError, ValueError):
        return None


def _liquidity_change(points: deque[tuple[float, float]], now: float) -> float | None:
    """Compare the latest observation with a prior observation within one minute."""
    if len(points) < 2:
        return None
    current_time, current_value = points[-1]
    for previous_time, previous_value in reversed(list(points)[:-1]):
        age = current_time - previous_time
        if 0 < age <= MarketIntelligence.COMPARISON_SECONDS and previous_value > 0:
            return (current_value - previous_value) / previous_value
        if age > MarketIntelligence.COMPARISON_SECONDS:
            break
    return None


def _price_change(points: deque[tuple[float, float]]) -> float | None:
    if len(points) < 2:
        return None
    latest_time, latest_price = points[-1]
    for previous_time, previous_price in reversed(list(points)[:-1]):
        age = latest_time - previous_time
        if 0 < age <= MarketIntelligence.COMPARISON_SECONDS and previous_price > 0:
            return latest_price / previous_price - 1
        if age > MarketIntelligence.COMPARISON_SECONDS:
            break
    return None


def _aggregate_window(
    trades: deque[tuple[float, str, float, str | None]], start: float
) -> dict[str, Any]:
    rows = [row for row in trades if row[0] >= start]
    buys = [row for row in rows if row[1] == "buy"]
    sells = [row for row in rows if row[1] == "sell"]
    buy_volume = sum(row[2] for row in buys)
    sell_volume = sum(row[2] for row in sells)
    total_volume = buy_volume + sell_volume
    return {
        "status": "observed" if rows else "no_observed_trades",
        "trade_count": len(rows),
        "buy_count": len(buys),
        "sell_count": len(sells),
        "buy_volume_sol": buy_volume,
        "sell_volume_sol": sell_volume,
        "volume_sol": total_volume,
        "buy_sell_ratio": buy_volume / sell_volume if sell_volume > 0 else None,
        "unique_buyers": len({row[3] for row in buys if row[3]}),
        "unique_sellers": len({row[3] for row in sells if row[3]}),
        "source": "PumpPortal WebSocket observed events",
        "completeness": "unknown; provider subscription coverage is not independently verified",
    }


def aggregate_trade_events(
    rows: list[tuple[float, str, float, str | None]], window_seconds: int, now: float
) -> dict[str, Any]:
    """Aggregate persisted observed trade events without inferring missing stream coverage."""
    return _aggregate_window(deque(rows), now - window_seconds)


def _float(value: Any) -> float:
    """Compatibility helper retained for existing scoring/tests."""
    return _optional_float(value) or 0.0


market_intelligence = MarketIntelligence()
