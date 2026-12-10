from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from haise_hunter.config import Settings


class RugDetectionEngine:
    """Explainable market-behavior checks; indicators are not proof of malicious intent."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def evaluate(self, metrics: dict[str, Any] | None) -> dict[str, Any]:
        findings: list[dict[str, Any]] = []
        blockers: list[str] = []
        warnings: list[str] = []
        source = (
            str(metrics.get("risk_source") or "PumpPortal observed event window")
            if isinstance(metrics, dict)
            else "PumpPortal observed event window"
        )
        if not isinstance(metrics, dict):
            return {
                "status": "unknown",
                "source": source,
                "findings": [],
                "blockers": ["Recent market-behavior metrics are unavailable"],
                "warnings": [],
            }

        is_dex_aggregate = source == "DexScreener 5m pair aggregate"
        if is_dex_aggregate and metrics.get("upstream_source_timestamp_available") is not True:
            findings.append(
                {
                    "code": "upstream_market_freshness_unverified",
                    "severity": "blocker",
                    "freshness_basis": metrics.get("freshness_basis"),
                }
            )
            blockers.append(
                "DexScreener local retrieval time is fresh, but its upstream market-data timestamp is unavailable"
            )

        age = _age_seconds(metrics)
        if age is None:
            findings.append({"code": "market_age_unknown", "severity": "blocker"})
            blockers.append("Market observation age is unavailable")
        elif age > self.settings.max_market_data_age_s:
            findings.append(
                {
                    "code": "stale_market_data",
                    "severity": "blocker",
                    "age_seconds": age,
                    "limit_seconds": self.settings.max_market_data_age_s,
                }
            )
            blockers.append("Recent market data is stale")

        trade_count = _finite_nonnegative(metrics.get("window_trade_count")) or 0
        sell_pressure = _bounded_fraction(metrics.get("sell_pressure_fraction"))
        sell_transaction_fraction = _bounded_fraction(metrics.get("sell_transaction_fraction"))
        if trade_count >= self.settings.market_behavior_min_trades and (
            sell_transaction_fraction is not None
            and sell_transaction_fraction >= self.settings.max_sell_pressure_fraction
            if is_dex_aggregate
            else sell_pressure is not None
            and sell_pressure >= self.settings.max_sell_pressure_fraction
        ):
            finding = (
                {
                    "code": "high_short_window_sell_transaction_share",
                    "severity": "blocker",
                    "trade_count": int(trade_count),
                    "sell_transaction_fraction": sell_transaction_fraction,
                }
                if is_dex_aggregate
                else {
                    "code": "high_short_window_sell_pressure",
                    "severity": "blocker",
                    "trade_count": int(trade_count),
                    "sell_pressure_fraction": sell_pressure,
                }
            )
            findings.append(finding)
            blockers.append(
                "Short-window sell activity exceeds the configured entry threshold; "
                + (
                    "DexScreener transaction counts do not measure sell volume or intent"
                    if is_dex_aggregate
                    else "this is a market condition, not rug attribution"
                )
            )

        liquidity_change = _finite_signed(metrics.get("liquidity_change_fraction"))
        if (
            liquidity_change is not None
            and liquidity_change <= -self.settings.max_liquidity_drop_fraction
        ):
            findings.append(
                {
                    "code": "rapid_reported_liquidity_decline",
                    "severity": "blocker",
                    "change_fraction": liquidity_change,
                    "limit_fraction": -self.settings.max_liquidity_drop_fraction,
                }
            )
            blockers.append(
                "Observed pool-liquidity value declined beyond the configured threshold; intent is unverified"
            )

        if metrics.get("possible_round_trip_activity") is True:
            count = _finite_nonnegative(metrics.get("possible_round_trip_wallet_count")) or 0
            findings.append(
                {
                    "code": "wallet_seen_on_both_trade_sides",
                    "severity": "warning",
                    "wallet_count": int(count),
                    "interpretation": "Possible round-trip activity; insufficient evidence to classify wash trading.",
                }
            )
            warnings.append(
                "At least one observed wallet traded on both sides in the window; this alone does not establish wash trading"
            )

        if metrics.get("abnormal_sell_pressure") is True and not any(
            finding["code"]
            in {"high_short_window_sell_pressure", "high_short_window_sell_transaction_share"}
            for finding in findings
        ):
            findings.append(
                {
                    "code": "abnormal_sell_pressure_flag",
                    "severity": "warning",
                    "interpretation": "Source event heuristic; underlying trades and intent are not independently classified.",
                }
            )
            warnings.append("Market feed flagged elevated short-window selling activity")

        return {
            "status": "blocked" if blockers else "observed",
            "source": source,
            "observed_at": metrics.get("observed_at"),
            "findings": findings,
            "blockers": blockers,
            "warnings": warnings,
            "metrics": {
                key: metrics.get(key)
                for key in (
                    "data_age_seconds",
                    "window_trade_count",
                    "window_buy_sol",
                    "window_sell_sol",
                    "window_volume_sol",
                    "window_unique_buyers",
                    "window_unique_sellers",
                    "volume_acceleration_ratio",
                    "liquidity_sol",
                    "liquidity_change_fraction",
                    "possible_round_trip_wallet_count",
                    "sell_transaction_fraction",
                    "upstream_source_timestamp_available",
                )
            },
        }


def _finite_nonnegative(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if 0 <= number < float("inf") else None


def _finite_signed(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if -float("inf") < number < float("inf") else None


def _bounded_fraction(value: Any) -> float | None:
    number = _finite_nonnegative(value)
    return number if number is not None and number <= 1 else None


def _age_seconds(metrics: dict[str, Any]) -> float | None:
    if "trade_observed_at" in metrics:
        raw_observed_at = metrics.get("trade_observed_at")
        if raw_observed_at is None:
            return None
    else:
        raw_observed_at = metrics.get("observed_at")
    if raw_observed_at is not None:
        try:
            observed_at = datetime.fromisoformat(str(raw_observed_at).replace("Z", "+00:00"))
            if observed_at.tzinfo is None:
                observed_at = observed_at.replace(tzinfo=UTC)
            age = (datetime.now(UTC) - observed_at.astimezone(UTC)).total_seconds()
            return age if age >= -10 else None
        except (TypeError, ValueError):
            return None
    return _finite_nonnegative(metrics.get("data_age_seconds"))
