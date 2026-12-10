"""Frozen, research-only protocols for the 2026 quantitative upgrade.

The protocol definitions are deliberately separate from live/strict paper
eligibility.  They describe experiments; they never create orders or change
portfolio state.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ResearchProtocol:
    protocol_id: str
    hypothesis: str
    data_requirements: tuple[str, ...]
    parameters: dict[str, Any]
    prohibited_inferences: tuple[str, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "protocol_id": self.protocol_id,
            "hypothesis": self.hypothesis,
            "data_requirements": list(self.data_requirements),
            "parameters": self.parameters,
            "prohibited_inferences": list(self.prohibited_inferences),
        }


PROTOCOL_VERSION = "haise-quant-hypotheses-v1"

PROTOCOLS: tuple[ResearchProtocol, ...] = (
    ResearchProtocol(
        protocol_id="H1_VOL_SCALED_LIQUID_MOMENTUM",
        hypothesis=(
            "A 30-day positive trend in BTC, ETH, or SOL, scaled to a 20% annualized "
            "volatility target and capped at 1x gross exposure, improves next-session "
            "net return over matched random dates after explicit costs."
        ),
        data_requirements=(
            "Checksummed Binance Vision 1d spot OHLCV for BTCUSDT, ETHUSDT, SOLUSDT",
            "At least 30 completed prior daily closes for features and next-day open/close for labels",
        ),
        parameters={
            "universe": ["BTCUSDT", "ETHUSDT", "SOLUSDT"],
            "signal": "close[t] / close[t-30] - 1 > 0",
            "volatility": "sample standard deviation of prior 30 daily close-to-close returns, through t close",
            "target_annualized_volatility": 0.20,
            "annualization_days": 365,
            "max_gross_exposure": 1.0,
            "capital_weight_per_asset": 1.0 / 3.0,
            "entry": "next calendar day's open",
            "exit": "same next calendar day's close",
            "all_in_fee_and_slippage_bps_per_side_base": 15,
            "all_in_fee_and_slippage_bps_per_side_sensitivity": [10, 25],
            "random_baseline": "same number of daily entries per symbol and UTC month, seeded SHA-256 selection from the same eligible dates",
            "chronology": "70% earliest unique dates for descriptive development; final 30% begins after a 30-calendar-day purge; no tuning on final block",
            "uncertainty": "14-day moving-block bootstrap over date-clustered portfolio returns, 2000 resamples",
        },
        prohibited_inferences=(
            "Binance Vision CC-BY-NC-SA-4.0 data and derivatives are research-only and are not eligible for operational or paper-order signals.",
            "Daily OHLCV does not verify intraday execution, order-book depth, venue fees for the account, or fills.",
        ),
    ),
    ResearchProtocol(
        protocol_id="H2_HEDGED_FUNDING_CARRY",
        hypothesis=(
            "Positive perpetual funding may offset hedge carry and round-trip costs for a "
            "delta-neutral spot-long/perpetual-short position."
        ),
        data_requirements=(
            "Timestamped public funding history for BTC, ETH, SOL",
            "Time-aligned spot and perpetual prices/basis, historically applicable fees, and executable depth for both legs",
        ),
        parameters={
            "universe": ["BTC", "ETH", "SOL"],
            "observation_window_days": 90,
            "signal": "enter only when the last settled funding rate is positive; otherwise remain flat",
            "hedge": "equal USD notional spot long and perpetual short; no leverage in the research account",
            "position_rebalance": "at each observed funding event; close on a non-positive rate",
            "costs": "must be computed from timestamped two-leg execution prices and actual historical fee schedule; do not impute if absent",
            "validation": "chronological, event-time aligned; no prediction from future funding observations",
        },
        prohibited_inferences=(
            "Funding receipts alone are not a hedged return; basis, fees, financing, and both legs' execution are required.",
            "No derivatives or live orders are permitted; this is a cash-flow research specification only.",
        ),
    ),
    ResearchProtocol(
        protocol_id="H3_SHORT_HORIZON_ORDER_FLOW_IMBALANCE",
        hypothesis=(
            "A positive first-minute SOL buy-flow imbalance predicts better five-minute "
            "reserve-constrained net curve marks than matched random launches."
        ),
        data_requirements=(
            "Point-in-time 0-60 second buy/sell flow, a 60-62 second entry reserve snapshot, and fresh five-minute curve/reserve observations",
            "Observed buy fee, explicitly labeled sell-fee proxy where no sell-side fee is observed, and source reserve coverage",
        ),
        parameters={
            "universe": "Pumpfun V2 launches in the pinned 2026-08-to-2026-11 sample",
            "feature": "(buy_volume_sol_60 - sell_volume_sol_60) / (buy_volume_sol_60 + sell_volume_sol_60)",
            "signal": "imbalance >= 0.20",
            "decision_time": "launch age 60 seconds",
            "entry_state_age_seconds": [60, 62],
            "hypothetical_stake_sol": 0.015,
            "entry_reserve_gate": "observed entry real SOL reserve >= 10x stake",
            "exit_horizon_seconds": 362,
            "fresh_exit_mark_age_seconds": 30,
            "exit_gate": "modeled net proceeds do not exceed observed real SOL reserve at exit",
            "sell_fee": "source transaction fee proxy plus 200 bps stress; not an observed sell fee",
            "random_baseline": "same UTC launch day and log2 entry-real-reserve band, seeded SHA-256 sampling",
            "chronology": "70% earliest launch timestamps for development; final 30% starts after a 362-second purge",
        },
        prohibited_inferences=(
            "Constant-product reserve marks and reserve sufficiency are not sellability or fill evidence.",
            "This sample covers a short, single market period and cannot establish independent forward profitability.",
        ),
    ),
    ResearchProtocol(
        protocol_id="H4_LAUNCH_SURVIVAL_CONCENTRATION_RISK",
        hypothesis=(
            "At a <=10-second point in time, higher creator-plus-bundle holder concentration "
            "is associated with a greater probability of a rug event in the next 300 seconds."
        ),
        data_requirements=(
            "Resolved, decoder-complete, classic SOL-quoted non-mayhem launches",
            "A sampled f10_insider_share with f10_age <= 10 seconds, plus timestamped rug outcome",
        ),
        parameters={
            "feature": "f10_insider_share (creator share plus observed bundle-wallet share)",
            "threshold": "75th percentile computed only on earliest 70% of launch days",
            "target": "rug_dt_s > f10_age and rug_dt_s <= f10_age + 300; require a settled non-null rugged outcome",
            "eligibility": "quote_asset=sol, mayhem=0, decoder_complete=1, not migrated or rugged before feature time",
            "chronology": "earliest 70% launch days for threshold; last 30% test after 3-day embargo",
            "baseline": "test-period unconditional rug-event rate; concentration feature treated as a rank, not a probability",
        },
        prohibited_inferences=(
            "A concentration association is not proof of insider intent, malicious behavior, or sellability.",
            "The source samples early features non-randomly and has a single recorder; results are conditional on coverage.",
        ),
    ),
    ResearchProtocol(
        protocol_id="H5_ESTABLISHED_SOLANA_LIQUIDITY_SHOCK_REVERSION",
        hypothesis=(
            "For established Solana DEX tokens, a verified 5-minute liquidity shock followed "
            "by a measured recovery may mean-revert after costs."
        ),
        data_requirements=(
            "Point-in-time pool-level liquidity, trades, reserves, token/pool identity, and executable depth for established Solana DEX assets",
            "Multiple independent market regimes and persistent pool coverage across the shock and recovery window",
        ),
        parameters={
            "universe": "non-new-launch Solana DEX pools with at least 30 days of observed history",
            "shock": "verified pool liquidity falls >= 15% over 5 minutes while USD liquidity before shock >= 100000",
            "entry": "first observation after liquidity recovers to >= 95% of pre-shock depth, no later than 30 minutes",
            "exit": "60 minutes after entry or a 5% adverse price move, whichever occurs first; gap-aware next observable trade",
            "costs": "actual venue fees plus depth-derived 0.5%, 1%, and 2% participation impact scenarios; missing depth means unavailable",
            "validation": "chronological by pool and date; matched same-pool no-shock windows and no-trade baseline",
        },
        prohibited_inferences=(
            "Aggregate DEX liquidity, candle marks, or new-token bonding curves cannot substitute for pool-level liquidity paths.",
            "No signal or trade should be generated until all point-in-time pool evidence exists.",
        ),
    ),
)


def protocol_payload() -> dict[str, Any]:
    return {
        "protocol_version": PROTOCOL_VERSION,
        "hypotheses": [item.as_dict() for item in PROTOCOLS],
    }


def protocol_sha256() -> str:
    serialized = json.dumps(protocol_payload(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def position_return_after_round_trip_cost(
    gross_price_ratio: float, all_in_cost_bps_per_side: float
) -> float:
    """Return for a fully-funded spot position, charging all-in cost on both legs."""
    if not (gross_price_ratio > 0 and all_in_cost_bps_per_side >= 0):
        raise ValueError("price ratio must be positive and per-side costs non-negative")
    cost_fraction = all_in_cost_bps_per_side / 10_000
    if cost_fraction >= 1:
        raise ValueError("per-side costs must be below 100%")
    return ((1 - cost_fraction) ** 2) * gross_price_ratio - 1


def launch_rug_target(
    *, rugged: int | None, rug_time_seconds: float | None, feature_age_seconds: float | None
) -> bool | None:
    """Classify a 300-second post-feature rug label without treating null as safe."""
    if rugged not in (0, 1) or feature_age_seconds is None:
        return None
    if not 0 <= feature_age_seconds <= 10:
        return None
    if rugged == 0:
        return False
    if rug_time_seconds is None or rug_time_seconds <= feature_age_seconds:
        return None
    return rug_time_seconds <= feature_age_seconds + 300


def order_flow_data_status(
    *,
    entry_state_count: int,
    buy_flow_count: int,
    sell_flow_count: int,
    both_flow_count: int,
) -> dict[str, Any]:
    """Require observed buy and sell flow; null sell-side data are not zero sells."""
    if min(entry_state_count, buy_flow_count, sell_flow_count, both_flow_count) < 0:
        raise ValueError("coverage counts must be non-negative")
    if (
        buy_flow_count > entry_state_count
        or sell_flow_count > entry_state_count
        or both_flow_count > min(buy_flow_count, sell_flow_count)
        or both_flow_count > entry_state_count
    ):
        raise ValueError("flow coverage counts are internally inconsistent")
    return {
        "entry_state_count": entry_state_count,
        "buy_flow_observed_count": buy_flow_count,
        "sell_flow_observed_count": sell_flow_count,
        "both_flow_observed_count": both_flow_count,
        "imbalance_evaluable_count": both_flow_count,
        "status": "available" if both_flow_count else "blocked_missing_buy_or_sell_flow",
    }
