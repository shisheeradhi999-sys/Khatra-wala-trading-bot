from __future__ import annotations

import hashlib
import math
from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

from haise_hunter.config import Settings
from haise_hunter.models import Token
from haise_hunter.pump_curve import pump_create_curve_observation
from haise_hunter.strategy import IndependentStrategyEngine


@dataclass(frozen=True)
class HistoricalSnapshot:
    """One point-in-time observation; the replay never consults later token state."""

    mint: str
    observed_at: datetime
    price_sol: float | None
    metrics: dict[str, Any]
    risk_evidence: dict[str, Any] | None = None
    migrated: bool = False
    failure_observed: bool = False


@dataclass
class _Position:
    mint: str
    strategy_id: str
    opened_at: datetime
    entry_price_sol: float
    peak_price_sol: float
    entry_liquidity_sol: float | None
    quantity: float
    cost_basis_sol: float
    realized_pnl_sol: float = 0.0
    partial_exit_done: bool = False


class HistoricalBacktester:
    """Chronological strategy replay using observed snapshots and explicit paper costs."""

    MIN_SAMPLE_SIZE = 20

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.strategy_engine = IndependentStrategyEngine(settings)

    def run(self, snapshots: Iterable[HistoricalSnapshot]) -> dict[str, Any]:
        source_rows = list(snapshots)
        ordered = all(
            _as_utc(source_rows[index - 1].observed_at) <= _as_utc(source_rows[index].observed_at)
            for index in range(1, len(source_rows))
        )
        rows = sorted(source_rows, key=lambda row: _as_utc(row.observed_at))
        first_seen_by_mint: dict[str, datetime] = {}
        point_in_time_rows: list[HistoricalSnapshot] = []
        for row in rows:
            observed_at = _as_utc(row.observed_at)
            first_seen = first_seen_by_mint.setdefault(row.mint, observed_at)
            metrics = dict(row.metrics)
            if _nonnegative(metrics.get("time_since_discovery_seconds")) is None:
                metrics["time_since_discovery_seconds"] = max(
                    0.0, (observed_at - first_seen).total_seconds()
                )
                metrics["time_since_discovery_basis"] = (
                    "earliest observation in this replay input; not on-chain creation time"
                )
            point_in_time_rows.append(replace(row, metrics=metrics))
        rows = point_in_time_rows
        # Sorting gives deterministic ingestion, but duplicate timestamps are retained as distinct
        # source observations. Invalid numeric prices remain present and cannot trigger an order.
        timestamps = sorted({_as_utc(row.observed_at) for row in rows})
        split_at = max(1, int(len(timestamps) * 0.7)) if timestamps else 0
        cutoff = timestamps[split_at] if split_at < len(timestamps) else None
        train = [row for row in rows if cutoff is not None and _as_utc(row.observed_at) < cutoff]
        test = [row for row in rows if cutoff is not None and _as_utc(row.observed_at) >= cutoff]
        strategy_reports: dict[str, Any] = {}
        for strategy_id in self.strategy_engine.STRATEGIES:
            all_metrics = self._simulate(strategy_id, rows)
            strategy_reports[strategy_id] = {
                "all_observations": all_metrics,
                "walk_forward": {
                    "training": self._simulate(strategy_id, train),
                    "out_of_sample": self._simulate(strategy_id, test),
                    "split_timestamp": cutoff.isoformat() if cutoff else None,
                    "interpretation": "Chronological 70/30 split; features are the source's recorded point-in-time metrics.",
                },
            }
        return {
            "mode": "offline paper replay",
            "live_trading_enabled": False,
            "observations": len(rows),
            "distinct_timestamps": len(timestamps),
            "chronological_input": ordered,
            "price_observation_count": sum(_positive(row.price_sol) is not None for row in rows),
            "minimum_sample_size": self.MIN_SAMPLE_SIZE,
            "sample_status": "sufficient_for_descriptive_replay_only"
            if len(rows) >= self.MIN_SAMPLE_SIZE
            else "insufficient_sample",
            "cost_model": {
                "slippage_bps_per_side": self.settings.paper_slippage_bps,
                "swap_fee_bps_per_side": self.settings.estimated_swap_fee_bps,
                "network_fee_sol_per_side": self.settings.estimated_network_fee_sol,
                "priority_fee_sol_per_side": self.settings.trade_priority_fee_sol,
                "failure_rate": self.settings.paper_failure_rate,
                "liquidity_impact": "constant-product reserve approximation from observed SOL liquidity; not a venue quote",
            },
            "strategies": strategy_reports,
            "limitations": [
                "Historical records may have incomplete subscription coverage and unverified source timestamps.",
                "Recorded risk evidence is used only on the observation where it was present and verified.",
                "Liquidity impact is a paper approximation; sellability and actual fills are not established.",
                "Configured failure probability is a deterministic seeded simulation, not historical execution evidence.",
                "Open positions at the end of a fold are excluded from realized-return statistics.",
                "This replay is not a profitability claim or a substitute for forward paper trading.",
            ],
        }

    def _simulate(self, strategy_id: str, rows: list[HistoricalSnapshot]) -> dict[str, Any]:
        positions: dict[str, _Position] = {}
        closed_pnls: list[float] = []
        failed_entries = 0
        failed_exits = 0
        entry_attempts = 0
        exit_attempts = 0
        fees_and_failed_costs = 0.0
        estimated_slippage_costs = 0.0
        last_entry: dict[str, datetime] = {}
        events = 0
        daily_realized: dict[str, float] = {}
        consecutive_losses = 0
        equity_realized = 0.0
        equity_peak = 0.0

        for row in rows:
            observed_at = _as_utc(row.observed_at)
            price = _positive(row.price_sol)
            metrics = dict(row.metrics)
            metrics["data_age_seconds"] = _nonnegative(metrics.get("data_age_seconds"))
            token = Token(
                mint=row.mint,
                migrated=row.migrated,
                liquidity_sol=_nonnegative(metrics.get("liquidity_sol")),
            )

            position = positions.get(row.mint)
            if position and price is not None and self._fresh(metrics):
                events += 1
                close_reason = self._exit_reason(position, row, price)
                if close_reason:
                    exit_attempts += 1
                    if self._fails(row, strategy_id, "sell"):
                        failed_exits += 1
                        fees_and_failed_costs += self._failed_cost()
                        continue
                    fraction = (
                        self.settings.partial_take_profit_size_fraction
                        if close_reason == "partial_take_profit"
                        else 1.0
                    )
                    sold_quantity = position.quantity * fraction
                    allocated_cost = position.cost_basis_sol * fraction
                    executable = self._exit_price(price, metrics, self._notional(position, price))
                    estimated_slippage_costs += sold_quantity * max(0.0, price - executable)
                    gross_proceeds = sold_quantity * executable
                    swap_fee = gross_proceeds * self.settings.estimated_swap_fee_bps / 10_000
                    proceeds = gross_proceeds - swap_fee
                    side_cost = self._fixed_transaction_cost()
                    realized = proceeds - allocated_cost - side_cost
                    position.realized_pnl_sol += realized
                    fees_and_failed_costs += swap_fee + side_cost
                    position.quantity -= sold_quantity
                    position.cost_basis_sol -= allocated_cost
                    if close_reason == "partial_take_profit":
                        position.partial_exit_done = True
                    else:
                        closed_pnls.append(position.realized_pnl_sol)
                        date_key = observed_at.date().isoformat()
                        daily_realized[date_key] = (
                            daily_realized.get(date_key, 0.0) + position.realized_pnl_sol
                        )
                        if position.realized_pnl_sol < 0:
                            consecutive_losses += 1
                        else:
                            consecutive_losses = 0
                        equity_realized += position.realized_pnl_sol
                        equity_peak = max(equity_peak, equity_realized)
                        del positions[row.mint]
                        continue

            if row.mint in positions or price is None or not self._fresh(metrics):
                continue
            if row.risk_evidence is None or row.risk_evidence.get("verified") is not True:
                continue
            if not row.migrated or not _positive(metrics.get("liquidity_sol")):
                continue
            if _nonnegative(metrics.get("market_cap_sol")) is None:
                continue
            available_book_count = self.settings.max_open_positions
            if len(positions) >= available_book_count:
                continue
            cooldown = self.settings.strategy_cooldown_seconds(strategy_id)
            previous = last_entry.get(row.mint)
            if previous and (observed_at - previous).total_seconds() < cooldown:
                continue
            open_exposure = sum(item.cost_basis_sol for item in positions.values())
            amount = min(
                self.settings.max_position_sol,
                self.settings.max_open_exposure_sol - open_exposure,
                self.settings.initial_portfolio_sol,
            )
            if amount <= 0:
                continue
            today_loss = min(0.0, daily_realized.get(observed_at.date().isoformat(), 0.0))
            if today_loss <= -self.settings.max_daily_loss_sol:
                continue
            if consecutive_losses >= self.settings.max_consecutive_losses:
                continue
            if equity_peak > 0 and (
                (equity_peak - equity_realized) / equity_peak >= self.settings.max_drawdown_fraction
            ):
                continue
            evaluations = self.strategy_engine.evaluate_all(
                token,
                metrics,
                risk_evidence=row.risk_evidence,
            )
            evaluation = evaluations[strategy_id]
            if evaluation.get("signal_detected") is not True:
                continue
            entry_attempts += 1
            last_entry[row.mint] = observed_at
            if self._fails(row, strategy_id, "buy"):
                failed_entries += 1
                fees_and_failed_costs += self._failed_cost()
                continue
            executable = self._entry_price(price, metrics, amount)
            estimated_slippage_costs += amount * max(0.0, executable / price - 1)
            quantity = amount * (1 - self.settings.estimated_swap_fee_bps / 10_000) / executable
            entry_swap_fee = amount * self.settings.estimated_swap_fee_bps / 10_000
            entry_fixed_cost = self._fixed_transaction_cost()
            basis = amount + entry_fixed_cost
            fees_and_failed_costs += entry_swap_fee + entry_fixed_cost
            positions[row.mint] = _Position(
                mint=row.mint,
                strategy_id=strategy_id,
                opened_at=observed_at,
                entry_price_sol=executable,
                peak_price_sol=price,
                entry_liquidity_sol=_positive(metrics.get("liquidity_sol")),
                quantity=quantity,
                cost_basis_sol=basis,
            )

        wins = [pnl for pnl in closed_pnls if pnl > 0]
        losses = [pnl for pnl in closed_pnls if pnl < 0]
        gross_loss = abs(sum(losses))
        equity = peak = max_drawdown = 0.0
        for pnl in closed_pnls:
            equity += pnl
            peak = max(peak, equity)
            max_drawdown = max(max_drawdown, peak - equity)
        n = len(rows)
        return {
            "status": "descriptive_only" if n >= self.MIN_SAMPLE_SIZE else "insufficient_sample",
            "observations": n,
            "closed_trades": len(closed_pnls),
            "open_positions_at_end": len(positions),
            "win_rate": len(wins) / len(closed_pnls) if closed_pnls else None,
            "net_realized_pnl_sol": sum(closed_pnls),
            "profit_factor": sum(wins) / gross_loss if gross_loss else None,
            "expectancy_sol_per_closed_trade": (
                sum(closed_pnls) / len(closed_pnls) if closed_pnls else None
            ),
            "maximum_realized_drawdown_sol": max_drawdown,
            "average_profit_sol": sum(wins) / len(wins) if wins else None,
            "average_loss_sol": sum(losses) / len(losses) if losses else None,
            "entry_attempts": entry_attempts,
            "failed_entries": failed_entries,
            "failed_exits": failed_exits,
            "failed_exit_rate": failed_exits / exit_attempts if exit_attempts else None,
            "modeled_fees_and_failed_costs_sol": fees_and_failed_costs,
            "estimated_slippage_and_impact_cost_sol": estimated_slippage_costs,
            "event_marks": events,
        }

    def _fresh(self, metrics: dict[str, Any]) -> bool:
        age = _nonnegative(metrics.get("data_age_seconds"))
        return age is not None and age <= self.settings.max_market_data_age_s

    def _exit_reason(
        self, position: _Position, row: HistoricalSnapshot, price: float
    ) -> str | None:
        metrics = row.metrics
        change = price / position.entry_price_sol - 1
        position.peak_price_sol = max(position.peak_price_sol, price)
        peak_change = price / max(position.peak_price_sol, 1e-15) - 1
        age = (_as_utc(row.observed_at) - position.opened_at).total_seconds()
        entry_liquidity = position.entry_liquidity_sol
        current_liquidity = _nonnegative(metrics.get("liquidity_sol"))
        liquidity_age = _nonnegative(metrics.get("liquidity_data_age_seconds"))
        if (
            entry_liquidity
            and current_liquidity is not None
            and liquidity_age is not None
            and liquidity_age <= self.settings.max_market_data_age_s
            and current_liquidity
            <= entry_liquidity * (1 - self.settings.max_liquidity_drop_fraction)
        ):
            return "liquidity_deterioration"
        if change <= -self.settings.stop_loss_fraction:
            return "stop_loss"
        if change >= self.settings.take_profit_fraction:
            return "take_profit"
        if peak_change <= -self.settings.trailing_drawdown_fraction and change > 0:
            return "trailing_stop"
        if age >= self.settings.max_holding_seconds:
            return "max_hold"
        if not position.partial_exit_done and change >= self.settings.partial_take_profit_fraction:
            return "partial_take_profit"
        return None

    def _entry_price(self, price: float, metrics: dict[str, Any], notional: float) -> float:
        impact = _impact_fraction(notional, metrics.get("liquidity_sol"))
        return price * (1 + self.settings.paper_slippage_bps / 10_000 + impact)

    def _exit_price(self, price: float, metrics: dict[str, Any], notional: float) -> float:
        impact = _impact_fraction(notional, metrics.get("liquidity_sol"))
        return max(0.0, price * (1 - self.settings.paper_slippage_bps / 10_000 - impact))

    def _notional(self, position: _Position, price: float) -> float:
        return position.quantity * price

    def _fixed_transaction_cost(self) -> float:
        return self.settings.estimated_network_fee_sol + self.settings.trade_priority_fee_sol

    def _failed_cost(self) -> float:
        return self.settings.estimated_network_fee_sol + self.settings.trade_priority_fee_sol

    def _fails(self, row: HistoricalSnapshot, strategy_id: str, side: str) -> bool:
        if row.failure_observed:
            return True
        rate = self.settings.paper_failure_rate
        if rate <= 0:
            return False
        if rate >= 1:
            return True
        identity = (
            f"{strategy_id}|{row.mint}|{_as_utc(row.observed_at).isoformat()}|{side}".encode()
        )
        value = int.from_bytes(hashlib.sha256(identity).digest()[:8], "big") / (2**64)
        return value < rate


def snapshots_from_observations(observations: Iterable[Any]) -> list[HistoricalSnapshot]:
    """Project persisted point-in-time market values without consulting current Token state.

    Market snapshots persist normalized price and liquidity in ``observed_values`` while
    older replay code only looked for raw trade ``solAmount``/``tokenAmount``. Preserve
    the source observation and its validation state when projecting those fields. Pump
    bonding-curve marks are validated against their reserve ratio and market cap, but
    their real quote reserve is kept distinct from DEX pool liquidity.
    """
    ordered = sorted(observations, key=lambda row: _as_utc(row.observed_at))
    result = []
    previous_dex_liquidity: dict[tuple[str, str], tuple[datetime, float]] = {}
    for observation in ordered:
        values = (
            observation.observed_values if isinstance(observation.observed_values, dict) else {}
        )
        metrics = dict(
            observation.derived_metrics if isinstance(observation.derived_metrics, dict) else {}
        )
        raw_field_status = getattr(observation, "field_status", None)
        field_status = raw_field_status if isinstance(raw_field_status, dict) else {}
        source = str(getattr(observation, "source", "unknown"))
        source_is_dex = source.lower().startswith("dexscreener")
        observed_at = _as_utc(observation.observed_at)
        source_at = _observation_source_time(observation, values) or observed_at
        age_seconds = (observed_at - source_at).total_seconds()
        age_seconds = age_seconds if age_seconds >= 0 else None

        # A provider observation can have a valid normalized SOL price without a raw
        # trade pair. Require the provider to mark the snapshot observed and the
        # normalized field available (when field status is present).
        price = None
        direct_price = _positive(values.get("price_sol_estimate"))
        price_status = field_status.get("price_sol_estimate")
        if (
            values.get("status") == "observed"
            and direct_price is not None
            and price_status != "unavailable"
        ):
            price = direct_price
            metrics.setdefault(
                "price_source_validation",
                values.get("price_source_validation") or "source_observed_normalized_sol_price",
            )

        # PumpPortal create events carry virtual reserves rather than tokenAmount.
        # Use them only when the dedicated unit and market-cap cross-check passes.
        curve_price = None
        if price is None and str(values.get("txType") or "").lower() == "create":
            curve = pump_create_curve_observation(values)
            if curve.get("status") == "observed":
                curve_price = _positive(curve.get("price_sol_estimate"))
                price = curve_price
                metrics["pump_curve_price_validation"] = curve.get("price_validation")
                metrics["price_source_validation"] = curve.get("price_validation")
                # Curve reserves do not establish post-migration pool depth. Keep this
                # explicit so the Strategy Studio simulator cannot mistake a derived
                # bonding-curve reserve for a DEX liquidity observation.
                metrics["research_liquidity_eligible"] = False

        try:
            sol_amount = float(values.get("solAmount"))
            token_amount = float(values.get("tokenAmount"))
            trade_price = sol_amount / token_amount if sol_amount > 0 and token_amount > 0 else None
        except (TypeError, ValueError, ZeroDivisionError):
            trade_price = None
        if price is None:
            price = _positive(trade_price)

        if age_seconds is not None:
            if _finite(metrics.get("data_age_seconds")) is None and price is not None:
                metrics["data_age_seconds"] = age_seconds
        if price is not None:
            metrics.setdefault("price_source", source)
            metrics.setdefault("price_observed_at", source_at.isoformat())

        market_cap = _positive(values.get("market_cap_sol_estimate"))
        if market_cap is not None and _finite(metrics.get("market_cap_sol")) is None:
            metrics["market_cap_sol"] = market_cap

        direct_liquidity = _positive(values.get("liquidity_sol_estimate"))
        liquidity_status = field_status.get("liquidity_sol_estimate")
        liquidity_kind = str(values.get("liquidity_kind") or "")
        if (
            values.get("status") == "observed"
            and direct_liquidity is not None
            and liquidity_status != "unavailable"
        ):
            metrics["liquidity_sol"] = direct_liquidity
            metrics["liquidity_evidence_source"] = source
            metrics["liquidity_evidence_kind"] = liquidity_kind or "indexed_dex_pool_liquidity"
            # Reserve-derived bonding-curve liquidity is useful descriptive evidence,
            # but the constant-product DEX pool simulator must not treat it as a pool.
            metrics["research_liquidity_eligible"] = (
                source_is_dex
                and liquidity_status != "unavailable"
                and not liquidity_kind.startswith("pump_curve_")
            )
            metrics.setdefault("liquidity_observed_at", source_at.isoformat())
            if (
                age_seconds is not None
                and _finite(metrics.get("liquidity_data_age_seconds")) is None
            ):
                metrics["liquidity_data_age_seconds"] = age_seconds

        # The provider layer cannot supply unique-wallet growth when the trade
        # subscription is disabled. Old zeroes from an empty in-memory window are
        # therefore not valid evidence; leave the feature unavailable.
        has_trusted_trade_metrics = source_is_dex or (
            source == "PumpPortal WebSocket"
            and metrics.get("trade_stream_subscription_configured") is True
        )
        if not has_trusted_trade_metrics:
            for key in (
                "window_buys",
                "window_sells",
                "window_trade_count",
                "window_buy_sol",
                "window_sell_sol",
                "window_volume_sol",
                "buy_sell_ratio",
                "sell_pressure_fraction",
                "window_unique_buyers",
                "window_unique_sellers",
                "buy_velocity_per_min",
                "trade_velocity_per_min",
                "volume_acceleration_ratio",
                "volume_baseline_sol",
                "recent_volume_sol",
                "recent_unique_buyer_growth",
                "recent_unique_seller_growth",
                "price_change_fraction",
            ):
                metrics[key] = None
        if not has_trusted_trade_metrics or not (
            source == "PumpPortal WebSocket"
            and metrics.get("trade_stream_subscription_configured") is True
        ):
            metrics["recent_unique_buyer_growth"] = None
            metrics["recent_unique_seller_growth"] = None
        # Only an indexed DEX pair snapshot is admitted as DEX liquidity evidence.
        # Pump curve reserves and copied token-state values can be retained for
        # inspection but cannot satisfy the replay's pool-depth eligibility check.
        metrics.setdefault("research_liquidity_eligible", False)

        # Reconstruct a liquidity delta only from earlier observations of the same
        # indexed pair, with a short bounded interval. This does not infer wallet
        # identity and never joins later state into an earlier row.
        pair = values.get("pair_address")
        if (
            source_is_dex
            and isinstance(pair, str)
            and pair
            and direct_liquidity is not None
            and metrics.get("liquidity_change_fraction") is None
        ):
            key = (str(observation.mint), pair)
            previous = previous_dex_liquidity.get(key)
            if previous is not None:
                previous_at, previous_liquidity = previous
                interval = (source_at - previous_at).total_seconds()
                if 0 < interval <= 900 and previous_liquidity > 0:
                    metrics["liquidity_change_fraction"] = direct_liquidity / previous_liquidity - 1
                    metrics["liquidity_change_basis"] = (
                        "same DexScreener pair; prior persisted retrieval only; local timestamps"
                    )
                    metrics["liquidity_change_interval_seconds"] = interval
            previous_dex_liquidity[key] = (source_at, direct_liquidity)

        event_type = str(
            values.get("txType") or values.get("type") or observation.event_type
        ).lower()
        pool = values.get("pool") or values.get("dex_id")
        migrated = bool(
            metrics.get("migrated") is True
            or "migrat" in event_type
            or pool in {"pump-amm", "raydium", "raydium-cpmm"}
            or (source == "DexScreener tokens API" and bool(values.get("pair_address")))
        )
        result.append(
            HistoricalSnapshot(
                mint=observation.mint,
                observed_at=observed_at,
                price_sol=price,
                metrics=metrics,
                risk_evidence=observation.risk_evidence
                if isinstance(observation.risk_evidence, dict)
                else None,
                migrated=migrated,
            )
        )
    return result


def _observation_source_time(observation: Any, values: dict[str, Any]) -> datetime | None:
    raw = values.get("observed_at")
    if raw is None:
        raw = getattr(observation, "source_timestamp", None)
    if isinstance(raw, datetime):
        return _as_utc(raw)
    if isinstance(raw, str) and raw:
        try:
            return _as_utc(datetime.fromisoformat(raw.replace("Z", "+00:00")))
        except ValueError:
            return None
    return None


def _positive(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number > 0 else None


def _nonnegative(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number >= 0 else None


def _finite(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None


def _impact_fraction(notional: float, liquidity: Any) -> float:
    depth = _positive(liquidity)
    if depth is None or notional <= 0:
        return 1.0
    # Simple x/(reserve+x) constant-product approximation using half of reported total liquidity
    # as the quote-side reserve. It is conservative only as a rough paper assumption.
    reserve = depth / 2
    return min(0.95, notional / (reserve + notional))


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)
