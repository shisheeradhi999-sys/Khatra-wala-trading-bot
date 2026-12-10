from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from haise_hunter.models import PortfolioLedger, Position, TradeOrder


def paper_performance(
    positions: Iterable[Position],
    orders: Iterable[TradeOrder],
    ledger: Iterable[PortfolioLedger],
) -> dict[str, Any]:
    """Summarize persisted paper results without treating unrealized gains as wins."""
    paper_positions = [
        item for item in positions if item.mode == "paper" and item.state == "closed"
    ]
    paper_orders = [item for item in orders if item.mode == "paper"]
    paper_ledger = [item for item in ledger if item.mode == "paper"]
    strategy_ids = {item.strategy_id or "unattributed" for item in paper_positions}
    strategy_ids.update(
        (item.details or {}).get("strategy_id") or "unattributed" for item in paper_orders
    )
    strategy_ids.discard(None)
    groups = {
        strategy_id: _one_strategy(
            strategy_id,
            [
                item
                for item in paper_positions
                if (item.strategy_id or "unattributed") == strategy_id
            ],
            [
                item
                for item in paper_orders
                if ((item.details or {}).get("strategy_id") or "unattributed") == strategy_id
            ],
            [
                item
                for item in paper_ledger
                if ((item.details or {}).get("strategy_id") or "unattributed") == strategy_id
            ],
        )
        for strategy_id in sorted(strategy_ids)
    }
    overall = _one_strategy("overall", paper_positions, paper_orders, paper_ledger)
    return {
        "mode": "paper",
        "overall": overall,
        "by_strategy": groups,
        "measurement": "Closed, fee/slippage-modelled positions only; open P/L is excluded from realized statistics.",
        "profitability_claim": False,
    }


def _one_strategy(
    strategy_id: str,
    positions: list[Position],
    orders: list[TradeOrder],
    ledger: list[PortfolioLedger],
) -> dict[str, Any]:
    closed = sorted(
        positions, key=lambda item: _as_utc(item.closed_at) or datetime.min.replace(tzinfo=UTC)
    )
    pnls = [float(item.realized_pnl_sol or 0.0) for item in closed]
    wins = [pnl for pnl in pnls if pnl > 0]
    losses = [pnl for pnl in pnls if pnl < 0]
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    equity = 0.0
    peak = 0.0
    max_drawdown = 0.0
    for pnl in pnls:
        equity += pnl
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)
    durations = []
    for position in closed:
        opened = _as_utc(position.opened_at)
        closed_at = _as_utc(position.closed_at)
        if opened and closed_at:
            durations.append(max(0.0, (closed_at - opened).total_seconds()))
    buy_orders = [item for item in orders if item.side == "buy"]
    sell_orders = [item for item in orders if item.side == "sell"]
    failed_entries = sum(item.status in {"paper_failed", "failed"} for item in buy_orders)
    failed_exits = sum(item.status in {"paper_failed", "failed"} for item in sell_orders)
    modeled_cost = sum(abs(float(item.amount_sol or 0)) for item in ledger)
    return {
        "strategy_id": strategy_id,
        "closed_trades": len(pnls),
        "win_rate": len(wins) / len(pnls) if pnls else None,
        "net_realized_pnl_sol": sum(pnls),
        "gross_profit_sol": gross_profit,
        "gross_loss_sol": gross_loss,
        "profit_factor": gross_profit / gross_loss if gross_loss else None,
        "expectancy_sol_per_closed_trade": sum(pnls) / len(pnls) if pnls else None,
        "average_profit_sol": sum(wins) / len(wins) if wins else None,
        "average_loss_sol": sum(losses) / len(losses) if losses else None,
        "maximum_realized_drawdown_sol": max_drawdown,
        "average_holding_seconds": sum(durations) / len(durations) if durations else None,
        "failed_entry_rate": failed_entries / len(buy_orders) if buy_orders else None,
        "failed_exit_rate": failed_exits / len(sell_orders) if sell_orders else None,
        "modeled_failed_transaction_costs_sol": modeled_cost,
        "fee_slippage_note": "Position P/L uses configured paper assumptions; this summary is not venue execution evidence.",
    }


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)
