import json
import math

from sqlalchemy import select

from haise_hunter.database import SessionFactory
from haise_hunter.models import Position, SystemState, TradeOrder, utcnow


async def get_flag(key: str, default: bool = False) -> bool:
    async with SessionFactory() as session:
        row = await session.get(SystemState, key)
        if not row:
            return default
        return row.value.lower() == "true"


async def get_value(key: str, default: str | None = None) -> str | None:
    async with SessionFactory() as session:
        row = await session.get(SystemState, key)
        return row.value if row else default


async def set_flag(key: str, value: bool) -> None:
    await set_value(key, "true" if value else "false")


async def set_paused(value: bool, reason: str) -> None:
    """Persist an attributed pause transition without changing other safety flags."""
    clean_reason = " ".join(str(reason).split())[:160] or "unspecified"
    now = utcnow()
    async with SessionFactory() as session:
        paused_row = await session.get(SystemState, "paused")
        if paused_row is None:
            paused_row = SystemState(key="paused", value="false")
            session.add(paused_row)
        reason_row = await session.get(SystemState, "pause_reason")
        previous_reason = reason_row.value if reason_row is not None else None
        transition = paused_row.value.lower() != str(bool(value)).lower()
        reason_changed = previous_reason != clean_reason
        paused_row.value = "true" if value else "false"
        if reason_row is None:
            reason_row = SystemState(key="pause_reason", value=clean_reason)
            session.add(reason_row)
        else:
            reason_row.value = clean_reason
        changed_at = await session.get(SystemState, "pause_changed_at")
        if changed_at is None:
            session.add(SystemState(key="pause_changed_at", value=now.isoformat()))
        else:
            changed_at.value = now.isoformat()
        history_row = await session.get(SystemState, "pause_history")
        try:
            history = json.loads(history_row.value) if history_row else []
        except (TypeError, json.JSONDecodeError):
            history = []
        if not isinstance(history, list):
            history = []
        if transition or reason_changed:
            history.append(
                {
                    "paused": value,
                    "reason": clean_reason,
                    "at": now.isoformat(),
                }
            )
        history = history[-100:]
        encoded_history = json.dumps(history, separators=(",", ":"))
        if history_row is None:
            session.add(SystemState(key="pause_history", value=encoded_history))
        else:
            history_row.value = encoded_history
        await session.commit()


async def set_value(key: str, value: str) -> None:
    async with SessionFactory() as session:
        row = await session.get(SystemState, key)
        if row:
            row.value = value
        else:
            session.add(SystemState(key=key, value=value))
        await session.commit()


async def initialize_controls() -> None:
    async with SessionFactory() as session:
        for key in (
            "paused",
            "killed",
            "reconcile_required",
            "consecutive_loss_shutdown",
        ):
            row = await session.get(SystemState, key)
            if not row:
                session.add(SystemState(key=key, value="false"))
        paused_row = await session.get(SystemState, "paused")
        if not await session.get(SystemState, "pause_reason"):
            session.add(
                SystemState(
                    key="pause_reason",
                    value=(
                        "legacy_pause_source_unrecorded"
                        if paused_row is not None and paused_row.value.lower() == "true"
                        else "not_paused"
                    ),
                )
            )
        if not await session.get(SystemState, "pause_changed_at"):
            initial_changed_at = getattr(paused_row, "updated_at", None) or utcnow()
            session.add(
                SystemState(
                    key="pause_changed_at",
                    value=initial_changed_at.isoformat(),
                )
            )
        if not await session.get(SystemState, "pause_history"):
            session.add(SystemState(key="pause_history", value="[]"))
        pending = (
            (
                await session.execute(
                    select(TradeOrder).where(
                        TradeOrder.mode == "live",
                        TradeOrder.status.in_(("submitting", "ambiguous")),
                    )
                )
            )
            .scalars()
            .all()
        )
        paper_pending = (
            (
                await session.execute(
                    select(TradeOrder).where(
                        TradeOrder.mode == "paper", TradeOrder.status == "submitting"
                    )
                )
            )
            .scalars()
            .all()
        )
        for order in paper_pending:
            order.status = "failed"
            order.error_type = "ProcessRestart"
            order.error_detail = "Service restarted before the paper fill was committed; no chain transaction was sent."
            order.completed_at = utcnow()
        if pending:
            for order in pending:
                was_submitting = order.status == "submitting"
                order.status = "ambiguous"
                if was_submitting:
                    order.error_type = "ProcessRestart"
                    order.error_detail = "Service restarted before the transaction result was committed; reconcile the wallet."
                    order.completed_at = utcnow()
            for key in ("paused", "killed", "reconcile_required"):
                row = await session.get(SystemState, key)
                if row:
                    row.value = "true"
        await session.commit()


async def record_reconciliation(note: str) -> None:
    async with SessionFactory() as session:
        submitting = await session.scalar(
            select(TradeOrder.id).where(
                TradeOrder.mode == "live", TradeOrder.status == "submitting"
            )
        )
        if submitting:
            raise ValueError("a live order is still submitting; wait for its final status")
        ambiguous = (
            (
                await session.execute(
                    select(TradeOrder).where(
                        TradeOrder.mode == "live", TradeOrder.status == "ambiguous"
                    )
                )
            )
            .scalars()
            .all()
        )
        if ambiguous:
            raise ValueError(
                "each ambiguous live order needs an explicit filled/not_filled outcome"
            )
        for key, value in (("reconciliation_note", note), ("reconcile_required", "false")):
            row = await session.get(SystemState, key)
            if row:
                row.value = value
            else:
                session.add(SystemState(key=key, value=value))
        await session.commit()


async def ambiguous_live_orders() -> list[dict[str, str | None]]:
    async with SessionFactory() as session:
        rows = (
            (
                await session.execute(
                    select(TradeOrder).where(
                        TradeOrder.mode == "live", TradeOrder.status == "ambiguous"
                    )
                )
            )
            .scalars()
            .all()
        )
        return [
            {"id": row.id, "mint": row.mint, "side": row.side, "signature": row.signature}
            for row in rows
        ]


async def resolve_reconciliation(note: str, outcomes: list[dict[str, object]]) -> None:
    async with SessionFactory() as session:
        submitting = await session.scalar(
            select(TradeOrder.id).where(
                TradeOrder.mode == "live", TradeOrder.status == "submitting"
            )
        )
        if submitting:
            raise ValueError("a live order is still submitting; wait for its final status")
        ambiguous = (
            (
                await session.execute(
                    select(TradeOrder).where(
                        TradeOrder.mode == "live", TradeOrder.status == "ambiguous"
                    )
                )
            )
            .scalars()
            .all()
        )
        by_id = {row.id: row for row in ambiguous}
        provided = {str(item.get("order_id")): item for item in outcomes}
        if len(provided) != len(outcomes) or set(provided) != set(by_id):
            raise ValueError("provide exactly one outcome for every ambiguous live order")
        for order_id, order in by_id.items():
            outcome = provided[order_id]
            result = outcome.get("outcome")
            details = dict(order.details or {})
            if result == "filled" and order.side == "buy":
                amount = _positive(outcome.get("cost_sol"))
                token_amount = _positive(outcome.get("token_amount"))
                if not amount or not token_amount:
                    raise ValueError("a filled buy requires actual cost_sol and token_amount")
                existing_position = await session.scalar(
                    select(Position.id).where(Position.mint == order.mint, Position.state == "open")
                )
                if existing_position:
                    raise ValueError(
                        "a live position already exists for this mint; reconcile it manually"
                    )
                position = Position(
                    mint=order.mint,
                    mode="live",
                    state="open",
                    entry_cost_sol=amount,
                    token_amount=token_amount,
                    remaining_token_amount=token_amount,
                    entry_price_sol=amount / token_amount,
                    mark_price_sol=amount / token_amount,
                    peak_price_sol=amount / token_amount,
                )
                session.add(position)
                await session.flush()
                details["reconciled_position_id"] = position.id
                order.status = "resolved_fill"
            elif result == "filled" and order.side == "sell":
                position_id = str(details.get("position_id") or "")
                position = await session.get(Position, position_id)
                pnl = _signed(outcome.get("realized_pnl_sol"))
                if not position or position.state != "open" or pnl is None:
                    raise ValueError(
                        "a filled sell requires its open position and actual realized_pnl_sol"
                    )
                position.state = "closed"
                position.realized_pnl_sol = pnl
                position.unrealized_pnl_sol = 0
                position.remaining_token_amount = 0
                position.closed_at = utcnow()
                position.exit_reason = "manual_reconciliation"
                order.status = "resolved_fill"
            elif result == "not_filled":
                order.status = "resolved_none"
            else:
                raise ValueError("outcome must be filled or not_filled")
            details["reconciliation_note"] = note
            details["reconciliation_outcome"] = result
            order.details = details
            order.error_detail = "Resolved by operator after wallet and transaction review."
            order.completed_at = utcnow()
        for key, value in (("reconciliation_note", note), ("reconcile_required", "false")):
            row = await session.get(SystemState, key)
            if row:
                row.value = value
            else:
                session.add(SystemState(key=key, value=value))
        await session.commit()


def _positive(value: object) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) and number > 0 else None
    except (TypeError, ValueError):
        return None


def _signed(value: object) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None
