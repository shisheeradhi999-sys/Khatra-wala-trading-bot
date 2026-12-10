from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from haise_hunter.analytics import paper_performance


def test_paper_analytics_uses_closed_realized_positions_and_separates_strategies() -> None:
    now = datetime.now(UTC)
    positions = [
        SimpleNamespace(
            mode="paper",
            state="closed",
            strategy_id="volume_acceleration",
            realized_pnl_sol=0.10,
            opened_at=now - timedelta(minutes=5),
            closed_at=now - timedelta(minutes=4),
        ),
        SimpleNamespace(
            mode="paper",
            state="closed",
            strategy_id="volume_acceleration",
            realized_pnl_sol=-0.05,
            opened_at=now - timedelta(minutes=3),
            closed_at=now - timedelta(minutes=2),
        ),
        SimpleNamespace(
            mode="paper",
            state="open",
            strategy_id="volume_acceleration",
            realized_pnl_sol=0,
            opened_at=now,
            closed_at=None,
        ),
        SimpleNamespace(
            mode="paper",
            state="closed",
            strategy_id="buyer_growth_acceleration",
            realized_pnl_sol=0.02,
            opened_at=now - timedelta(minutes=2),
            closed_at=now - timedelta(minutes=1),
        ),
    ]
    orders = [
        SimpleNamespace(
            mode="paper",
            side="buy",
            status="paper_filled",
            details={"strategy_id": "volume_acceleration"},
        ),
        SimpleNamespace(
            mode="paper",
            side="buy",
            status="paper_failed",
            details={"strategy_id": "volume_acceleration"},
        ),
        SimpleNamespace(
            mode="paper",
            side="sell",
            status="paper_filled",
            details={"strategy_id": "volume_acceleration"},
        ),
        SimpleNamespace(
            mode="paper",
            side="sell",
            status="paper_failed",
            details={"strategy_id": "volume_acceleration"},
        ),
    ]
    ledger = [
        SimpleNamespace(
            mode="paper", amount_sol=-0.0001, details={"strategy_id": "volume_acceleration"}
        )
    ]

    result = paper_performance(positions, orders, ledger)
    volume = result["by_strategy"]["volume_acceleration"]
    assert volume["closed_trades"] == 2
    assert volume["win_rate"] == 0.5
    assert volume["profit_factor"] == 2
    assert volume["expectancy_sol_per_closed_trade"] == 0.025
    assert volume["maximum_realized_drawdown_sol"] == 0.05
    assert volume["failed_entry_rate"] == 0.5
    assert volume["failed_exit_rate"] == 0.5
    assert volume["modeled_failed_transaction_costs_sol"] == 0.0001
    assert result["by_strategy"]["buyer_growth_acceleration"]["closed_trades"] == 1
    assert result["profitability_claim"] is False
