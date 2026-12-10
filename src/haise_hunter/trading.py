from __future__ import annotations

import asyncio
import base64
import json
import logging
import random
from datetime import UTC, datetime, time
from typing import Any

import httpx
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from haise_hunter.config import Settings
from haise_hunter.control import get_flag, get_value, set_flag, set_paused, set_value
from haise_hunter.models import PortfolioLedger, Position, PositionFill, Token, TradeOrder

logger = logging.getLogger(__name__)
SYSTEM_PROGRAM_ID = "11111111111111111111111111111111"
LAMPORTS_PER_SOL = 1_000_000_000


class TransactionConfirmationTimeout(TimeoutError):
    def __init__(self, signature: str) -> None:
        super().__init__(f"Transaction {signature} was sent but confirmation timed out")
        self.signature = signature


class PaperExecutionFailure(RuntimeError):
    """A modeled paper-only route or transaction failure."""


class PaperExecutionModel:
    def __init__(self, failure_rate: float, rng: random.Random | None = None) -> None:
        self.failure_rate = failure_rate
        self.rng = rng or random.Random()

    def should_fail(self) -> bool:
        return self.rng.random() < self.failure_rate


class LocalTransactionExecutor:
    """Dormant PumpPortal signer path; constructor fails in the current development release."""

    def __init__(self, settings: Settings) -> None:
        if not settings.live_trading_enabled or settings.paper_trading:
            raise RuntimeError("Live transaction signing is disabled in this development release")
        self.settings = settings
        raw = (
            json.loads(settings.solana_keypair_json.get_secret_value())
            if settings.solana_keypair_json
            else []
        )
        self.keypair = Keypair.from_bytes(bytes(raw))

    async def balance_sol(self) -> float:
        async with httpx.AsyncClient(timeout=8.0) as client:
            response = await client.post(
                self.settings.solana_rpc_url.get_secret_value(),
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "getBalance",
                    "params": [str(self.keypair.pubkey()), {"commitment": "confirmed"}],
                },
            )
            response.raise_for_status()
            body = response.json()
        if body.get("error"):
            raise RuntimeError("Unable to verify live wallet SOL balance")
        return float((body.get("result") or {}).get("value") or 0) / LAMPORTS_PER_SOL

    async def trade(
        self, action: str, mint: str, amount: float | str, denominated_in_sol: bool
    ) -> str:
        request = {
            "publicKey": str(self.keypair.pubkey()),
            "action": action,
            "mint": mint,
            "amount": amount,
            "denominatedInSol": "true" if denominated_in_sol else "false",
            "slippage": self.settings.max_slippage_bps / 100,
            "priorityFee": self.settings.trade_priority_fee_sol,
            "pool": self.settings.trade_pool,
        }
        async with httpx.AsyncClient(timeout=15.0) as client:
            response = await client.post(self.settings.pumpportal_trade_local_url, json=request)
            response.raise_for_status()
            unsigned = VersionedTransaction.from_bytes(response.content)
            self._validate_transaction(unsigned)
            signed = VersionedTransaction(unsigned.message, [self.keypair])
            local_signature = str(signed.signatures[0])
            try:
                sent = await client.post(
                    self.settings.solana_rpc_url.get_secret_value(),
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "sendTransaction",
                        "params": [
                            base64.b64encode(bytes(signed)).decode("ascii"),
                            {
                                "encoding": "base64",
                                "skipPreflight": False,
                                "preflightCommitment": "confirmed",
                                "maxRetries": 3,
                            },
                        ],
                    },
                )
                sent.raise_for_status()
                body = sent.json()
            except (httpx.HTTPError, ValueError) as exc:
                raise TransactionConfirmationTimeout(local_signature) from exc
            if body.get("error") or not body.get("result"):
                raise RuntimeError("Solana RPC rejected the signed transaction")
            signature = str(body["result"])
            if signature != local_signature:
                raise TransactionConfirmationTimeout(local_signature)
            await self._confirm(client, signature)
            return signature

    def _validate_transaction(self, transaction: VersionedTransaction) -> None:
        message = transaction.message
        required_signers = int(message.header.num_required_signatures)
        account_keys = [str(key) for key in message.account_keys]
        if (
            required_signers != 1
            or not account_keys
            or account_keys[0] != str(self.keypair.pubkey())
        ):
            raise ValueError("Refusing transaction with an unexpected signer set")
        program_ids = {
            account_keys[instruction.program_id_index]
            for instruction in message.instructions
            if instruction.program_id_index < len(account_keys)
        }
        if SYSTEM_PROGRAM_ID in program_ids:
            raise ValueError("Refusing a transaction with a top-level System Program instruction")
        if not program_ids or not program_ids.issubset(self.settings.allowed_program_ids):
            raise ValueError(
                "Refusing transaction containing a program outside LIVE_ALLOWED_PROGRAM_IDS"
            )

    async def _confirm(self, client: httpx.AsyncClient, signature: str) -> None:
        for _ in range(12):
            await asyncio.sleep(1)
            response = await client.post(
                self.settings.solana_rpc_url.get_secret_value(),
                json={
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "getSignatureStatuses",
                    "params": [[signature], {"searchTransactionHistory": True}],
                },
            )
            response.raise_for_status()
            status = (response.json().get("result") or {}).get("value", [None])[0]
            if status and status.get("err"):
                raise RuntimeError("Transaction failed on chain")
            if status and status.get("confirmationStatus") in {"confirmed", "finalized"}:
                return
        raise TransactionConfirmationTimeout(signature)


class TradingEngine:
    def __init__(self, settings: Settings, paper_model: PaperExecutionModel | None = None) -> None:
        self.settings = settings
        self.live = (
            LocalTransactionExecutor(settings)
            if settings.live_trading_enabled and not settings.paper_trading
            else None
        )
        self.paper_model = paper_model or PaperExecutionModel(settings.paper_failure_rate)

    async def can_open(self, session: AsyncSession, amount_sol: float) -> tuple[bool, str]:
        if amount_sol > self.settings.max_position_sol:
            return False, "position exceeds per-trade cap"
        if await get_flag("consecutive_loss_shutdown"):
            return False, "consecutive-loss shutdown is active; operator resume is required"
        open_positions = await session.scalar(
            select(func.count()).select_from(Position).where(Position.state == "open")
        )
        if (open_positions or 0) >= self.settings.max_open_positions:
            return False, "open-position limit reached"
        exposure = float(
            await session.scalar(
                select(
                    func.coalesce(
                        func.sum(
                            func.coalesce(
                                func.nullif(Position.remaining_cost_basis_sol, 0),
                                Position.entry_cost_sol,
                            )
                        ),
                        0,
                    )
                ).where(Position.state == "open")
            )
            or 0
        )
        if exposure + amount_sol > self.settings.max_open_exposure_sol:
            return False, "portfolio exposure limit reached"
        today = datetime.now(UTC).date()
        midnight = datetime.combine(today, time.min, UTC)
        daily_pnl = await session.scalar(
            select(func.coalesce(func.sum(PositionFill.realized_pnl_sol), 0)).where(
                PositionFill.occurred_at >= midnight
            )
        )
        legacy_closed_pnl = await session.scalar(
            select(func.coalesce(func.sum(Position.realized_pnl_sol), 0)).where(
                Position.closed_at >= midnight,
                Position.id.not_in(select(PositionFill.position_id)),
            )
        )
        daily_paper_costs = await session.scalar(
            select(func.coalesce(func.sum(PortfolioLedger.amount_sol), 0)).where(
                PortfolioLedger.mode == "paper", PortfolioLedger.occurred_at >= midnight
            )
        )
        open_pnl = await session.scalar(
            select(func.coalesce(func.sum(Position.unrealized_pnl_sol), 0)).where(
                Position.state == "open"
            )
        )
        daily_total = (
            float(daily_pnl or 0) + float(legacy_closed_pnl or 0) + float(daily_paper_costs or 0)
        )
        if daily_total + min(0.0, float(open_pnl or 0)) <= -self.settings.max_daily_loss_sol:
            return False, "daily loss limit reached"
        lifetime_realized = await session.scalar(
            select(func.coalesce(func.sum(Position.realized_pnl_sol), 0))
        )
        lifetime_paper_costs = await session.scalar(
            select(func.coalesce(func.sum(PortfolioLedger.amount_sol), 0)).where(
                PortfolioLedger.mode == "paper"
            )
        )
        equity = (
            self.settings.initial_portfolio_sol
            + float(lifetime_realized or 0)
            + float(lifetime_paper_costs or 0)
            + float(open_pnl or 0)
        )
        if equity <= self.settings.initial_portfolio_sol * (
            1 - self.settings.max_drawdown_fraction
        ):
            return False, "portfolio drawdown limit reached"
        if self.live:
            try:
                balance = await self.live.balance_sol()
            except (httpx.HTTPError, RuntimeError, ValueError):
                return False, "live wallet balance could not be verified"
            if balance < amount_sol + self.settings.live_sol_reserve:
                return False, "live wallet balance is below the trade plus reserved SOL"
        return True, "risk budget available"

    async def open(
        self,
        session: AsyncSession,
        token: Token,
        amount_sol: float,
        strategy_id: str | None = None,
    ) -> Position:
        allowed, reason = await self.can_open(session, amount_sol)
        if not allowed:
            raise RuntimeError(reason)
        price = token.last_trade_price_sol
        if not price or price <= 0:
            raise RuntimeError("no observed trade price")
        mode = "live" if self.live else "paper"
        entry_price = (
            price * (1 + self.settings.paper_slippage_bps / 10_000) if not self.live else price
        )
        order = TradeOrder(
            mint=token.mint,
            side="buy",
            mode=mode,
            status="submitting",
            amount=str(amount_sol),
            details={
                "reference_price_sol": price,
                "assumed_slippage_bps": 0 if self.live else self.settings.paper_slippage_bps,
                "estimated_swap_fee_bps": self.settings.estimated_swap_fee_bps,
                "strategy_id": strategy_id,
            },
        )
        session.add(order)
        await session.commit()
        signature = None
        try:
            if self.live:
                signature = await self.live.trade("buy", token.mint, amount_sol, True)
            elif self.paper_model.should_fail():
                order.status = "paper_failed"
                order.error_type = "PaperExecutionFailure"
                order.error_detail = (
                    "Paper-only modeled route/transaction failure; no chain request was made."
                )
                order.details = {
                    **(order.details or {}),
                    "simulated_network_fee_sol": self._estimated_network_fee,
                    "simulated_failure": True,
                }
                order.completed_at = datetime.now(UTC)
                await session.commit()
                session.add(
                    PortfolioLedger(
                        mode="paper",
                        event_type="failed_transaction_fee",
                        amount_sol=-self._estimated_network_fee,
                        details={
                            "order_id": order.id,
                            "side": "buy",
                            "modeled": True,
                            "strategy_id": strategy_id,
                        },
                    )
                )
                await session.commit()
                raise PaperExecutionFailure("paper execution model simulated a failed transaction")
            order.signature = signature
            order.status = "confirmed" if self.live else "paper_filled"
            order.completed_at = datetime.now(UTC)
        except PaperExecutionFailure:
            raise
        except TimeoutError as exc:
            order.status = "ambiguous"
            order.signature = getattr(exc, "signature", None)
            order.error_type = type(exc).__name__
            order.error_detail = "Confirmation timed out; reconcile this signature before resuming."
            order.completed_at = datetime.now(UTC)
            await session.commit()
            await set_paused(True, "transaction_confirmation_timeout")
            await set_flag("killed", True)
            await set_flag("reconcile_required", True)
            raise
        except Exception as exc:
            order.status = "failed"
            order.error_type = type(exc).__name__
            order.error_detail = "Execution failed before a confirmed fill."
            order.completed_at = datetime.now(UTC)
            await session.commit()
            raise
        swap_fee_fraction = self.settings.estimated_swap_fee_bps / 10_000
        network_fee = self._estimated_network_fee
        quantity = amount_sol * (1 - swap_fee_fraction) / entry_price
        position = Position(
            mint=token.mint,
            mode=mode,
            state="open",
            entry_cost_sol=amount_sol + network_fee,
            remaining_cost_basis_sol=amount_sol + network_fee,
            token_amount=quantity,
            remaining_token_amount=quantity,
            entry_liquidity_sol=token.liquidity_sol,
            entry_price_sol=entry_price,
            mark_price_sol=price,
            peak_price_sol=price,
            strategy_id=strategy_id,
        )
        session.add(position)
        await session.commit()
        logger.info(
            "Opened %s position for %s%s", mode, token.mint, f" ({signature})" if signature else ""
        )
        return position

    async def mark_and_manage(
        self, session: AsyncSession, token: Token, price: float | None
    ) -> list[dict[str, Any]]:
        if not price or price <= 0:
            return []
        query = select(Position).where(Position.mint == token.mint, Position.state == "open")
        positions = list((await session.execute(query)).scalars().all())
        actions: list[dict[str, Any]] = []
        now = datetime.now(UTC)
        for position in positions:
            position.mark_price_sol = price
            position.peak_price_sol = max(position.peak_price_sol or price, price)
            remaining = position.remaining_token_amount
            fee_fraction = self.settings.estimated_swap_fee_bps / 10_000
            executable_exit_price = (
                price * (1 - self.settings.paper_slippage_bps / 10_000)
                if position.mode == "paper"
                else price
            )
            position.unrealized_pnl_sol = (
                remaining * executable_exit_price * (1 - fee_fraction)
                - (position.remaining_cost_basis_sol or position.entry_cost_sol)
                - self._estimated_network_fee
            )
            entry = position.entry_price_sol or price
            change = price / entry - 1
            peak_change = price / max(position.peak_price_sol or price, 1e-15) - 1
            opened_at = position.opened_at
            if opened_at.tzinfo is None:
                opened_at = opened_at.replace(tzinfo=UTC)
            age = (now - opened_at).total_seconds()
            close_reason = None
            liquidity_time = _as_utc_datetime(token.liquidity_observed_at)
            liquidity_fresh = (
                token.liquidity_sol is not None
                and liquidity_time is not None
                and (now - liquidity_time).total_seconds() <= self.settings.max_market_data_age_s
                and (position.entry_liquidity_sol or 0) > 0
                and liquidity_time >= opened_at
            )
            liquidity_deteriorated = liquidity_fresh and token.liquidity_sol <= (
                (position.entry_liquidity_sol or 0)
                * (1 - self.settings.max_liquidity_drop_fraction)
            )
            if liquidity_deteriorated:
                close_reason = "liquidity_deterioration"
            elif change <= -self.settings.stop_loss_fraction:
                close_reason = "stop_loss"
            elif change >= self.settings.take_profit_fraction:
                close_reason = "take_profit"
            elif peak_change <= -self.settings.trailing_drawdown_fraction and change > 0:
                close_reason = "trailing_stop"
            elif age >= self.settings.max_holding_seconds:
                close_reason = "max_hold"
            partial_exit = (
                close_reason is None
                and position.mode == "paper"
                and not position.partial_take_profit_done
                and change >= self.settings.partial_take_profit_fraction
            )
            if partial_exit:
                close_reason = "partial_take_profit"
            if not close_reason:
                continue
            if await get_flag("killed"):
                actions.append(
                    {
                        "mint": token.mint,
                        "action": "exit_suspended",
                        "reason": "emergency kill switch active",
                    }
                )
                continue
            if position.mode == "live" and await get_flag("reconcile_required"):
                actions.append(
                    {
                        "mint": token.mint,
                        "action": "exit_suspended",
                        "reason": "live order reconciliation required",
                    }
                )
                continue
            if position.mode == "live" and not self.live:
                await set_paused(True, "live_position_seen_while_live_execution_disabled")
                await set_flag("killed", True)
                await set_flag("reconcile_required", True)
                actions.append(
                    {"mint": token.mint, "action": "exit_unavailable", "reason": close_reason}
                )
                continue
            order = TradeOrder(
                mint=token.mint,
                side="sell",
                mode=position.mode,
                status="submitting",
                amount=(
                    f"{self.settings.partial_take_profit_size_fraction * 100:.4g}%"
                    if partial_exit
                    else "100%"
                ),
                details={
                    "position_id": position.id,
                    "strategy_id": position.strategy_id,
                    "reason": close_reason,
                },
            )
            session.add(order)
            await session.commit()
            if position.mode == "live":
                try:
                    signature = await self.live.trade("sell", token.mint, "100%", False)
                    order.signature = signature
                    order.status = "confirmed"
                    order.completed_at = datetime.now(UTC)
                except (httpx.HTTPError, RuntimeError, TimeoutError, ValueError) as exc:
                    logger.error("Live exit failed for %s (%s)", token.mint, type(exc).__name__)
                    order.status = "ambiguous" if isinstance(exc, TimeoutError) else "failed"
                    order.signature = getattr(exc, "signature", None)
                    order.error_type = type(exc).__name__
                    order.error_detail = (
                        "Confirmation timed out; reconcile this signature before resuming."
                        if isinstance(exc, TimeoutError)
                        else "Exit execution failed; position remains open."
                    )
                    order.completed_at = datetime.now(UTC)
                    if isinstance(exc, TimeoutError):
                        await set_paused(True, "live_exit_confirmation_timeout")
                        await set_flag("killed", True)
                        await set_flag("reconcile_required", True)
                    await session.commit()
                    actions.append(
                        {"mint": token.mint, "action": "exit_failed", "reason": close_reason}
                    )
                    continue
            else:
                signature = None
                if self.paper_model.should_fail():
                    order.status = "paper_failed"
                    order.error_type = "PaperExecutionFailure"
                    order.error_detail = "Paper-only modeled exit failure; position remains open and no chain request was made."
                    order.details = {
                        **(order.details or {}),
                        "assumed_slippage_bps": self.settings.paper_slippage_bps,
                        "simulated_network_fee_sol": self._estimated_network_fee,
                        "simulated_failure": True,
                    }
                    order.completed_at = datetime.now(UTC)
                    await session.commit()
                    session.add(
                        PortfolioLedger(
                            mode="paper",
                            event_type="failed_transaction_fee",
                            amount_sol=-self._estimated_network_fee,
                            details={
                                "order_id": order.id,
                                "side": "sell",
                                "position_id": position.id,
                                "modeled": True,
                                "strategy_id": position.strategy_id,
                            },
                        )
                    )
                    await session.commit()
                    actions.append(
                        {"mint": token.mint, "action": "exit_failed", "reason": close_reason}
                    )
                    continue
                order.status = "paper_filled"
                order.details = {
                    **(order.details or {}),
                    "assumed_slippage_bps": self.settings.paper_slippage_bps,
                    "estimated_swap_fee_bps": self.settings.estimated_swap_fee_bps,
                    "simulated_exit_price_sol": executable_exit_price,
                    "strategy_id": position.strategy_id,
                    "partial_exit": partial_exit,
                }
                order.completed_at = datetime.now(UTC)
            sell_fraction = self.settings.partial_take_profit_size_fraction if partial_exit else 1.0
            quantity_sold = remaining * sell_fraction
            cost_basis = position.remaining_cost_basis_sol or position.entry_cost_sol
            allocated_cost_basis = cost_basis * sell_fraction
            proceeds = quantity_sold * executable_exit_price * (1 - fee_fraction)
            realized = proceeds - allocated_cost_basis - self._estimated_network_fee
            if position.mode == "paper":
                session.add(
                    PositionFill(
                        order_id=order.id,
                        position_id=position.id,
                        mint=token.mint,
                        quantity=quantity_sold,
                        proceeds_sol=proceeds,
                        allocated_cost_basis_sol=allocated_cost_basis,
                        realized_pnl_sol=realized,
                        fees_sol=(quantity_sold * executable_exit_price * fee_fraction)
                        + self._estimated_network_fee,
                        occurred_at=now,
                    )
                )
            position.realized_pnl_sol += realized
            position.remaining_token_amount = max(0.0, remaining - quantity_sold)
            position.remaining_cost_basis_sol = max(0.0, cost_basis - allocated_cost_basis)
            if partial_exit:
                position.partial_take_profit_done = True
                position.unrealized_pnl_sol = (
                    position.remaining_token_amount * executable_exit_price * (1 - fee_fraction)
                    - position.remaining_cost_basis_sol
                    - self._estimated_network_fee
                )
            else:
                position.unrealized_pnl_sol = 0
                position.state = "closed"
                position.closed_at = now
                position.exit_reason = close_reason
                try:
                    loss_streak = int(await get_value("consecutive_loss_count", "0") or 0)
                except ValueError:
                    loss_streak = 0
                loss_streak = loss_streak + 1 if position.realized_pnl_sol < 0 else 0
                await set_value("consecutive_loss_count", str(loss_streak))
                if loss_streak >= self.settings.max_consecutive_losses:
                    await set_flag("consecutive_loss_shutdown", True)
                    await set_paused(True, "maximum_consecutive_paper_losses")
            actions.append(
                {
                    "mint": token.mint,
                    "action": "partially_closed" if partial_exit else "closed",
                    "reason": close_reason,
                    "pnl_sol": realized,
                    "position_realized_pnl_sol": position.realized_pnl_sol,
                    "remaining_token_amount": position.remaining_token_amount,
                    "signature": signature,
                }
            )
        await session.commit()
        return actions

    @property
    def _estimated_network_fee(self) -> float:
        return self.settings.estimated_network_fee_sol + self.settings.trade_priority_fee_sol


def _as_utc_datetime(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
