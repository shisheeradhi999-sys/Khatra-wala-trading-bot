from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from haise_hunter.backtesting import (
    HistoricalBacktester,
    HistoricalSnapshot,
    snapshots_from_observations,
)
from haise_hunter.config import Settings


def snapshot(offset: int, price: float, *, verified: bool = True, signal: bool = True):
    metrics = {
        "data_age_seconds": 0,
        "liquidity_sol": 100,
        "liquidity_data_age_seconds": 0,
        "market_cap_sol": 100,
        "source_creation_time_available": True,
        "source_creation_age_seconds": 30,
        "buy_sell_ratio": 2 if signal else 0.5,
        "window_trade_count": 18 if signal else 0,
        "price_change_fraction": 0.06 if signal else 0.0,
        "recent_unique_buyer_growth": 5 if signal else 0,
        "migrated": True,
    }
    return HistoricalSnapshot(
        mint="history-mint",
        observed_at=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=offset),
        price_sol=price,
        metrics=metrics,
        risk_evidence={"verified": True, "blockers": []} if verified else None,
        migrated=True,
    )


def test_replay_uses_future_observations_only_after_their_timestamp_and_models_costs() -> None:
    settings = Settings(
        _env_file=None,
        paper_entry_strategy="early_launch_momentum",
        paper_failure_rate=0,
        paper_slippage_bps=100,
        estimated_swap_fee_bps=100,
        estimated_network_fee_sol=0.0001,
        trade_priority_fee_sol=0,
    )
    rows = [
        snapshot(0, 0.0001, verified=False),
        snapshot(10, 0.0001, verified=True),
        snapshot(20, 0.00028, verified=False, signal=False),
    ]
    result = HistoricalBacktester(settings).run(rows)
    replay = result["strategies"]["early_launch_momentum"]["all_observations"]

    assert result["live_trading_enabled"] is False
    assert replay["entry_attempts"] == 1
    assert replay["closed_trades"] == 1
    assert replay["net_realized_pnl_sol"] > 0
    assert replay["modeled_fees_and_failed_costs_sol"] > 0
    assert replay["status"] == "insufficient_sample"


def test_replay_rejects_missing_risk_and_models_failed_orders_without_fills() -> None:
    settings = Settings(
        _env_file=None,
        paper_entry_strategy="early_launch_momentum",
        paper_failure_rate=1,
    )
    result = HistoricalBacktester(settings).run([snapshot(0, 0.0001, verified=False)])
    replay = result["strategies"]["early_launch_momentum"]["all_observations"]

    assert replay["entry_attempts"] == 0
    assert replay["closed_trades"] == 0

    failed = HistoricalBacktester(settings).run([snapshot(0, 0.0001, verified=True)])
    failed_replay = failed["strategies"]["early_launch_momentum"]["all_observations"]
    assert failed_replay["entry_attempts"] == 1
    assert failed_replay["failed_entries"] == 1
    assert failed_replay["open_positions_at_end"] == 0


def test_observation_projection_uses_only_persisted_point_in_time_fields() -> None:
    row = SimpleNamespace(
        mint="projection-mint",
        observed_at=datetime(2026, 1, 1, tzinfo=UTC),
        observed_values={"solAmount": "0.5", "tokenAmount": "2500", "txType": "migration"},
        derived_metrics={"liquidity_sol": 10, "data_age_seconds": 0},
        risk_evidence=None,
        event_type="migration",
    )
    (projected,) = snapshots_from_observations([row])

    assert projected.price_sol == 0.0002
    assert projected.migrated is True
    assert projected.risk_evidence is None


def test_projection_uses_validated_market_snapshot_price_liquidity_and_prior_pair_change() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [
        SimpleNamespace(
            id=index + 1,
            mint="dex-mint",
            source="DexScreener tokens API",
            event_type="market_snapshot",
            observed_at=start + timedelta(seconds=index * 60),
            source_timestamp=start + timedelta(seconds=index * 60),
            verification="provider_observed",
            field_status={
                "price_sol_estimate": "available",
                "liquidity_sol_estimate": "available",
            },
            observed_values={
                "status": "observed",
                "observed_at": (start + timedelta(seconds=index * 60)).isoformat(),
                "price_sol_estimate": 1.0 + index * 0.1,
                "price_source_validation": "DexScreener pair price normalized to SOL",
                "liquidity_sol_estimate": 10.0 + index * 2,
                "liquidity_kind": "indexed_dex_pool_liquidity",
                "pair_address": "same-pair",
                "dex_id": "raydium",
            },
            derived_metrics={"trade_stream_subscription_configured": False},
            risk_evidence=None,
        )
        for index in range(2)
    ]

    projected = snapshots_from_observations(rows)

    assert [row.price_sol for row in projected] == [1.0, 1.1]
    assert projected[0].metrics["liquidity_sol"] == 10.0
    assert projected[0].metrics["liquidity_data_age_seconds"] == 0
    assert projected[0].metrics["research_liquidity_eligible"] is True
    assert projected[1].metrics["liquidity_change_fraction"] == pytest.approx(0.2)
    assert projected[1].metrics["liquidity_change_interval_seconds"] == 60
    assert projected[0].metrics["recent_unique_buyer_growth"] is None


def test_older_observation_without_optional_provenance_fields_remains_projectable() -> None:
    row = SimpleNamespace(
        mint="legacy-projection-mint",
        observed_at=datetime(2026, 1, 1, tzinfo=UTC),
        observed_values={"solAmount": "1", "tokenAmount": "2", "txType": "migration"},
        derived_metrics={"data_age_seconds": 0},
        risk_evidence=None,
        event_type="migration",
    )

    (projected,) = snapshots_from_observations([row])

    assert projected.price_sol == 0.5
    assert projected.migrated is True


def test_projection_validates_pump_curve_price_without_calling_curve_reserve_dex_liquidity() -> (
    None
):
    row = SimpleNamespace(
        mint="curve-mint",
        source="PumpPortal WebSocket",
        event_type="create",
        observed_at=datetime(2026, 1, 1, tzinfo=UTC),
        source_timestamp=None,
        field_status={},
        observed_values={
            "txType": "create",
            "pool": "pump",
            "vSolInBondingCurve": 30,
            "vTokensInBondingCurve": 1_073_000_000,
            "marketCapSol": 30 / 1_073_000_000 * 1_000_000_000,
            "solAmount": 0,
        },
        derived_metrics={
            "liquidity_sol": 0.1,
            "liquidity_data_age_seconds": 0,
            "trade_stream_subscription_configured": False,
        },
        risk_evidence=None,
    )

    (projected,) = snapshots_from_observations([row])

    assert projected.price_sol == pytest.approx(30 / 1_073_000_000)
    assert projected.metrics["pump_curve_price_validation"]
    assert projected.metrics["research_liquidity_eligible"] is False
    assert projected.metrics["recent_unique_buyer_growth"] is None


def test_projection_does_not_treat_non_dex_or_unsubscribed_metrics_as_trade_evidence() -> None:
    row = SimpleNamespace(
        mint="rpc-mint",
        source="Solana RPC getMultipleAccounts; official Pump bonding-curve PDA",
        event_type="market_snapshot",
        observed_at=datetime(2026, 1, 1, tzinfo=UTC),
        source_timestamp=None,
        field_status={},
        observed_values={"status": "observed", "observed_at": "2026-01-01T00:00:00+00:00"},
        derived_metrics={
            "data_age_seconds": 0,
            "liquidity_data_age_seconds": 0,
            "liquidity_sol": 20,
            "window_trade_count": 100,
            "buy_sell_ratio": 5,
            "price_change_fraction": 0.5,
            "trade_stream_subscription_configured": False,
        },
        risk_evidence=None,
    )

    (projected,) = snapshots_from_observations([row])

    assert projected.metrics["window_trade_count"] is None
    assert projected.metrics["buy_sell_ratio"] is None
    assert projected.metrics["price_change_fraction"] is None
    assert projected.metrics["research_liquidity_eligible"] is False
