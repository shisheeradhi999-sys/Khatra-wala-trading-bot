from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, time, timedelta
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from haise_hunter.config import Settings
from haise_hunter.models import (
    Position,
    ResearchPortfolioAccount,
    ResearchPortfolioLedger,
    ResearchPortfolioPosition,
    ShadowResearchEpisode,
    SystemState,
    Token,
)

PORTFOLIO_STARTING_BALANCES = {"A": 0.3, "B": 0.6, "C": 1.0}
EXPERIMENTAL_COHORT_ID = "D"
EXPERIMENTAL_COHORT_NAME = "updated_strategy_forward_shadow_v1"
EXPERIMENTAL_COHORT_STARTING_BALANCE_SOL = 1.0
EXPERIMENTAL_COHORT_LIMITS = {
    "max_position_sol": 0.025,
    "max_open_positions": 2,
    "max_open_exposure_sol": 0.05,
    "max_daily_loss_sol": 0.05,
    "max_drawdown_fraction": 0.10,
    "max_consecutive_losses": 3,
    "cohort_id": EXPERIMENTAL_COHORT_NAME,
    "cohort_active": True,
    "research_only": True,
    "strategy_source": "forward strategy_signal episodes only",
}
_portfolio_monitor_lock = asyncio.Lock()


async def initialize_research_portfolios(
    session: AsyncSession, settings: Settings
) -> dict[str, Any]:
    """Idempotently create isolated virtual books; no balance is fetched from a wallet."""
    created = 0
    for portfolio_id, starting_balance in PORTFOLIO_STARTING_BALANCES.items():
        account = await session.get(ResearchPortfolioAccount, portfolio_id)
        if account is not None:
            continue
        scale = starting_balance / settings.initial_portfolio_sol
        limits = {
            "max_position_sol": min(settings.max_position_sol, starting_balance * 0.05),
            "max_open_positions": settings.max_open_positions,
            "max_open_exposure_sol": min(
                settings.max_open_exposure_sol * scale, starting_balance * 0.10
            ),
            "max_daily_loss_sol": min(settings.max_daily_loss_sol * scale, starting_balance * 0.05),
            "max_drawdown_fraction": settings.max_drawdown_fraction,
            "max_consecutive_losses": settings.max_consecutive_losses,
        }
        session.add(
            ResearchPortfolioAccount(
                portfolio_id=portfolio_id,
                starting_balance_sol=starting_balance,
                available_balance_sol=starting_balance,
                reserved_balance_sol=0.0,
                realized_pnl_sol=0.0,
                unrealized_pnl_sol=0.0,
                peak_equity_sol=starting_balance,
                max_drawdown_sol=0.0,
                consecutive_losses=0,
                limits=limits,
            )
        )
        session.add(
            ResearchPortfolioLedger(
                portfolio_id=portfolio_id,
                idempotency_key=f"initialize:{portfolio_id}:v1",
                event_type="virtual_starting_balance",
                amount_sol=starting_balance,
                occurred_at=datetime.now(UTC),
                details={
                    "paper_only": True,
                    "wallet_balance_queried": False,
                    "primary_reference": portfolio_id == "C",
                },
            )
        )
        created += 1
    cohort = await session.get(ResearchPortfolioAccount, EXPERIMENTAL_COHORT_ID)
    if cohort is None:
        starting_balance = EXPERIMENTAL_COHORT_STARTING_BALANCE_SOL
        session.add(
            ResearchPortfolioAccount(
                portfolio_id=EXPERIMENTAL_COHORT_ID,
                starting_balance_sol=starting_balance,
                available_balance_sol=starting_balance,
                reserved_balance_sol=0.0,
                realized_pnl_sol=0.0,
                unrealized_pnl_sol=0.0,
                peak_equity_sol=starting_balance,
                max_drawdown_sol=0.0,
                consecutive_losses=0,
                limits=dict(EXPERIMENTAL_COHORT_LIMITS),
            )
        )
        session.add(
            ResearchPortfolioLedger(
                portfolio_id=EXPERIMENTAL_COHORT_ID,
                idempotency_key=f"initialize:{EXPERIMENTAL_COHORT_ID}:v1",
                event_type="virtual_starting_balance",
                amount_sol=starting_balance,
                occurred_at=datetime.now(UTC),
                details={
                    "paper_only": True,
                    "wallet_balance_queried": False,
                    "cohort_id": EXPERIMENTAL_COHORT_NAME,
                    "research_only": True,
                    "strict_risk_gates_bypassed": False,
                    "portfolio_orders_created": False,
                },
            )
        )
        created += 1
    await session.flush()
    return {
        "created": created,
        "portfolio_ids": [*PORTFOLIO_STARTING_BALANCES, EXPERIMENTAL_COHORT_ID],
        "experimental_cohort_id": EXPERIMENTAL_COHORT_ID,
        "experimental_cohort_name": EXPERIMENTAL_COHORT_NAME,
    }


async def record_strict_paper_entry(
    session: AsyncSession,
    source_position: Position,
    token: Token,
    settings: Settings,
) -> dict[str, Any]:
    """Mirror a confirmed strict paper position into three smaller isolated research books."""
    if (
        settings.live_trading_enabled
        or source_position.mode != "paper"
        or source_position.state != "open"
        or not source_position.strategy_id
        or not source_position.id
    ):
        return {"status": "blocked", "reason": "source is not a confirmed strict paper position"}
    signal = await session.scalar(
        select(ShadowResearchEpisode)
        .where(
            ShadowResearchEpisode.mint == source_position.mint,
            ShadowResearchEpisode.strategy_id == source_position.strategy_id,
            ShadowResearchEpisode.episode_kind == "strategy_signal",
            ShadowResearchEpisode.observation_mode == "forward_live",
            ShadowResearchEpisode.strategy_signal.is_(True),
            ShadowResearchEpisode.strict_entry_eligible.is_(True),
        )
        .order_by(ShadowResearchEpisode.created_at.desc())
        .limit(1)
    )
    if signal is None or signal.signal_at is None:
        return {"status": "blocked", "reason": "no matching strict-eligible strategy evidence"}
    signal_at = _utc(signal.signal_at)
    opened_at = _utc(source_position.opened_at)
    if abs((opened_at - signal_at).total_seconds()) > settings.max_market_data_age_s * 2:
        return {"status": "blocked", "reason": "strategy evidence is stale relative to the fill"}
    reference_price = _positive(token.last_trade_price_sol)
    liquidity = _positive(token.liquidity_sol)
    liquidity_at = _as_utc_optional(token.liquidity_observed_at)
    if (
        reference_price is None
        or liquidity is None
        or liquidity_at is None
        or (opened_at - liquidity_at).total_seconds() > settings.max_market_data_age_s
    ):
        return {"status": "blocked", "reason": "fresh positive price and liquidity are required"}

    accounts = list(
        (
            await session.execute(
                select(ResearchPortfolioAccount)
                .where(ResearchPortfolioAccount.portfolio_id.in_(PORTFOLIO_STARTING_BALANCES))
                .order_by(ResearchPortfolioAccount.portfolio_id)
            )
        )
        .scalars()
        .all()
    )
    if len(accounts) != len(PORTFOLIO_STARTING_BALANCES):
        return {"status": "blocked", "reason": "research portfolios are not initialized"}
    opened: list[str] = []
    rejected: dict[str, str] = {}
    for account in accounts:
        already = await session.scalar(
            select(ResearchPortfolioPosition.id).where(
                ResearchPortfolioPosition.portfolio_id == account.portfolio_id,
                ResearchPortfolioPosition.source_position_id == source_position.id,
            )
        )
        if already:
            continue
        limits = account.limits if isinstance(account.limits, dict) else {}
        open_positions = int(
            await session.scalar(
                select(func.count())
                .select_from(ResearchPortfolioPosition)
                .where(
                    ResearchPortfolioPosition.portfolio_id == account.portfolio_id,
                    ResearchPortfolioPosition.state == "open",
                )
            )
            or 0
        )
        open_exposure = float(account.reserved_balance_sol or 0.0)
        amount = min(
            _positive(limits.get("max_position_sol")) or 0.0,
            account.starting_balance_sol * 0.05,
            max(0.0, account.available_balance_sol),
        )
        max_open_positions = int(limits.get("max_open_positions", 0) or 0)
        max_exposure = _positive(limits.get("max_open_exposure_sol")) or 0.0
        if open_positions >= max_open_positions:
            rejected[account.portfolio_id] = "maximum simultaneous positions reached"
            continue
        if amount <= 0 or open_exposure + amount > max_exposure:
            rejected[account.portfolio_id] = "position or exposure limit reached"
            continue
        side_depth = liquidity / 2
        if amount > side_depth:
            rejected[account.portfolio_id] = "buy impact model is outside observed-liquidity domain"
            continue
        entry_impact = amount / (side_depth + amount)
        slip_rate = settings.paper_slippage_bps / 10_000
        fee_rate = settings.estimated_swap_fee_bps / 10_000
        execution_price = reference_price * (1 + slip_rate + entry_impact)
        swap_fee = amount * fee_rate
        network_fee = settings.estimated_network_fee_sol + settings.trade_priority_fee_sol
        entry_fees = swap_fee + network_fee
        if amount + entry_fees > account.available_balance_sol:
            rejected[account.portfolio_id] = "available virtual balance is below principal and fees"
            continue
        daily_loss_limit = _positive(limits.get("max_daily_loss_sol")) or 0.0
        today_pnl = await _daily_realized_pnl(session, account.portfolio_id, opened_at)
        if today_pnl <= -daily_loss_limit:
            rejected[account.portfolio_id] = "daily simulated loss limit reached"
            continue
        drawdown_limit = _positive(limits.get("max_drawdown_fraction")) or 0.0
        current_equity = await _account_equity(session, account, settings.max_market_data_age_s)
        if current_equity is None:
            rejected[account.portfolio_id] = "fresh liquidation marks are unavailable"
            continue
        if (
            account.peak_equity_sol > 0
            and (account.peak_equity_sol - current_equity) / account.peak_equity_sol
            >= drawdown_limit
        ):
            rejected[account.portfolio_id] = "maximum simulated drawdown reached"
            continue
        if account.consecutive_losses >= int(limits.get("max_consecutive_losses", 0) or 0):
            rejected[account.portfolio_id] = "consecutive simulated loss limit reached"
            continue

        quantity = amount * (1 - fee_rate) / execution_price
        portfolio_position = ResearchPortfolioPosition(
            portfolio_id=account.portfolio_id,
            source_position_id=source_position.id,
            mint=source_position.mint,
            strategy_id=source_position.strategy_id,
            state="open",
            principal_sol=amount,
            remaining_principal_sol=amount,
            entry_fees_sol=entry_fees,
            entry_price_sol=execution_price,
            quantity=quantity,
            remaining_quantity=quantity,
            cost_basis_sol=amount + entry_fees,
            remaining_cost_basis_sol=amount + entry_fees,
            mark_price_sol=reference_price,
            entry_liquidity_sol=liquidity,
            peak_price_sol=reference_price,
            mark_liquidation_value_sol=(
                _estimate_sale(quantity, reference_price, liquidity, settings) or {}
            ).get("net_proceeds_sol"),
            opened_at=opened_at,
            evidence={
                "source_paper_position_id": source_position.id,
                "strict_signal_episode_id": signal.id,
                "risk_gate_passed_at_source": True,
                "buy_impact_model": "constant-product screen; half indexed aggregate liquidity as side depth",
                "sellability_verified": False,
                "portfolio_mode": "independent paper research; no order or wallet transaction",
                "last_market_observed_at": opened_at.isoformat(),
                "last_market_source": signal.anchor_source,
                "last_liquidity_sol": liquidity,
                "last_mark_sellability_verified": False,
            },
        )
        session.add(portfolio_position)
        account.available_balance_sol -= amount + entry_fees
        account.reserved_balance_sol += amount
        session.add(
            ResearchPortfolioLedger(
                portfolio_id=account.portfolio_id,
                idempotency_key=f"entry-principal:{source_position.id}",
                event_type="paper_entry_principal",
                amount_sol=-amount,
                occurred_at=opened_at,
                details={
                    "source_position_id": source_position.id,
                    "research_position_id": portfolio_position.id,
                    "mint": source_position.mint,
                    "strategy_id": source_position.strategy_id,
                    "position_size_sol": amount,
                },
            )
        )
        session.add(
            ResearchPortfolioLedger(
                portfolio_id=account.portfolio_id,
                idempotency_key=f"entry-costs:{source_position.id}",
                event_type="paper_entry_costs",
                amount_sol=-entry_fees,
                occurred_at=opened_at,
                details={
                    "swap_fee_sol": swap_fee,
                    "network_and_priority_fees_sol": network_fee,
                    "slippage_bps": settings.paper_slippage_bps,
                    "impact_fraction": entry_impact,
                },
            )
        )
        await session.flush()
        await _refresh_account(session, account.portfolio_id)
        opened.append(account.portfolio_id)
    return {"status": "opened" if opened else "rejected", "opened": opened, "rejected": rejected}


async def record_strategy_signal_entry(
    session: AsyncSession,
    episode: ShadowResearchEpisode,
    settings: Settings,
) -> dict[str, Any]:
    """Open a position only in the separately capped research-only D cohort.

    This writes no strict Position or TradeOrder rows. It ignores a manual strict
    paper pause so research can continue, but an emergency kill or unresolved
    reconciliation requirement blocks all new cohort entries.
    """
    if (
        settings.live_trading_enabled
        or episode.observation_mode != "forward_live"
        or episode.episode_kind != "strategy_signal"
        or episode.strategy_signal is not True
        or not episode.strategy_id
        or not episode.id
    ):
        return {"status": "blocked", "reason": "episode is not an eligible forward research signal"}

    reference_price = _positive(episode.anchor_price_sol)
    liquidity = _positive(episode.anchor_liquidity_sol)
    opened_at = _as_utc_optional(episode.anchor_at or episode.signal_at)
    signal_at = _as_utc_optional(episode.signal_at)
    now = datetime.now(UTC)
    if reference_price is None or liquidity is None or opened_at is None or signal_at is None:
        return {
            "status": "blocked",
            "reason": "fresh positive signal price and liquidity are required",
        }
    age = (now - signal_at).total_seconds()
    if age < -5 or age > settings.max_market_data_age_s:
        return {"status": "blocked", "reason": "strategy signal is stale or future-dated"}
    if abs((opened_at - signal_at).total_seconds()) > settings.max_market_data_age_s:
        return {"status": "blocked", "reason": "price anchor is stale relative to the signal"}

    for global_flag in ("killed", "reconcile_required"):
        control = await session.get(SystemState, global_flag)
        if control is not None and control.value.lower() == "true":
            return {"status": "blocked", "reason": f"global safety control {global_flag} is active"}

    account = await session.get(ResearchPortfolioAccount, EXPERIMENTAL_COHORT_ID)
    if account is None:
        return {"status": "blocked", "reason": "experimental cohort is not initialized"}
    limits = account.limits if isinstance(account.limits, dict) else {}
    if (
        limits.get("cohort_id") != EXPERIMENTAL_COHORT_NAME
        or limits.get("cohort_active") is not True
    ):
        return {"status": "blocked", "reason": "experimental cohort is not active"}

    source_id = str(uuid5(NAMESPACE_URL, f"haise-shadow-signal:{episode.id}"))
    already = await session.scalar(
        select(ResearchPortfolioPosition.id).where(
            ResearchPortfolioPosition.portfolio_id == account.portfolio_id,
            ResearchPortfolioPosition.source_position_id == source_id,
        )
    )
    if already:
        return {"status": "already_recorded", "opened": [], "rejected": {}}

    open_positions = int(
        await session.scalar(
            select(func.count())
            .select_from(ResearchPortfolioPosition)
            .where(
                ResearchPortfolioPosition.portfolio_id == account.portfolio_id,
                ResearchPortfolioPosition.state == "open",
            )
        )
        or 0
    )
    amount = min(
        _positive(limits.get("max_position_sol")) or 0.0,
        account.starting_balance_sol * 0.05,
        max(0.0, account.available_balance_sol),
    )
    max_positions = int(limits.get("max_open_positions", 0) or 0)
    max_exposure = _positive(limits.get("max_open_exposure_sol")) or 0.0
    rejection = None
    if open_positions >= max_positions:
        rejection = "maximum simultaneous positions reached"
    elif amount <= 0 or account.reserved_balance_sol + amount > max_exposure:
        rejection = "position or exposure limit reached"

    side_depth = liquidity / 2
    if rejection is None and amount > side_depth:
        rejection = "buy impact model is outside observed-liquidity domain"
    entry_impact = amount / (side_depth + amount) if amount > 0 else 0.0
    fee_rate = settings.estimated_swap_fee_bps / 10_000
    execution_price = reference_price * (1 + settings.paper_slippage_bps / 10_000 + entry_impact)
    swap_fee = amount * fee_rate
    network_fee = settings.estimated_network_fee_sol + settings.trade_priority_fee_sol
    entry_fees = swap_fee + network_fee
    if rejection is None and amount + entry_fees > account.available_balance_sol:
        rejection = "virtual balance is below principal and fees"
    daily_loss_limit = _positive(limits.get("max_daily_loss_sol")) or 0.0
    if (
        rejection is None
        and await _daily_realized_pnl(session, account.portfolio_id, opened_at) <= -daily_loss_limit
    ):
        rejection = "daily simulated loss limit reached"
    equity = (
        None
        if rejection
        else await _account_equity(session, account, settings.max_market_data_age_s)
    )
    if rejection is None and equity is None:
        rejection = "fresh liquidation marks are unavailable"
    drawdown_limit = _positive(limits.get("max_drawdown_fraction")) or 0.0
    if (
        rejection is None
        and account.peak_equity_sol > 0
        and (account.peak_equity_sol - float(equity)) / account.peak_equity_sol >= drawdown_limit
    ):
        rejection = "maximum simulated drawdown reached"
    max_losses = int(limits.get("max_consecutive_losses", 0) or 0)
    if rejection is None and max_losses and account.consecutive_losses >= max_losses:
        rejection = "consecutive simulated loss limit reached"
    if rejection is not None:
        return {"status": "rejected", "opened": [], "rejected": {account.portfolio_id: rejection}}

    quantity = amount * (1 - fee_rate) / execution_price
    sale_mark = _estimate_sale(quantity, reference_price, liquidity, settings)
    position_id = str(
        uuid5(NAMESPACE_URL, f"haise-shadow-position:{episode.id}:{account.portfolio_id}")
    )
    episode_features = episode.features if isinstance(episode.features, dict) else {}
    session.add(
        ResearchPortfolioPosition(
            id=position_id,
            portfolio_id=account.portfolio_id,
            source_position_id=source_id,
            mint=episode.mint,
            strategy_id=episode.strategy_id,
            state="open",
            principal_sol=amount,
            remaining_principal_sol=amount,
            entry_fees_sol=entry_fees,
            entry_price_sol=execution_price,
            quantity=quantity,
            remaining_quantity=quantity,
            cost_basis_sol=amount + entry_fees,
            remaining_cost_basis_sol=amount + entry_fees,
            mark_price_sol=reference_price,
            entry_liquidity_sol=liquidity,
            peak_price_sol=reference_price,
            mark_liquidation_value_sol=(sale_mark or {}).get("net_proceeds_sol"),
            opened_at=opened_at,
            evidence={
                "entry_origin": "independent_strategy_signal_hypothesis",
                "source_signal_episode_id": episode.id,
                "source_signal_at": signal_at.isoformat(),
                "research_evaluation_status": (
                    episode_features.get("strategy_evaluation") or {}
                ).get("evaluation_status"),
                "strict_entry_eligible": episode.strict_entry_eligible is True,
                "strict_blockers": episode.strict_blockers or [],
                "risk_gate_passed_at_source": False,
                "buy_impact_model": "constant-product screen; half indexed aggregate liquidity as side depth",
                "sellability_verified": False,
                "portfolio_mode": "experimental shadow strategy book; hypothetical marks only",
                "cohort_id": EXPERIMENTAL_COHORT_NAME,
                "cohort_limits": limits,
                "strict_paper_gates_remain_independent": True,
                "last_market_observed_at": opened_at.isoformat(),
                "last_market_source": episode.anchor_source,
                "last_liquidity_sol": liquidity,
                "last_mark_sellability_verified": False,
            },
        )
    )
    account.available_balance_sol -= amount + entry_fees
    account.reserved_balance_sol += amount
    session.add(
        ResearchPortfolioLedger(
            portfolio_id=account.portfolio_id,
            idempotency_key=f"shadow-entry-principal:{source_id}",
            event_type="shadow_entry_principal",
            amount_sol=-amount,
            occurred_at=opened_at,
            details={
                "source_signal_episode_id": episode.id,
                "research_position_id": position_id,
                "mint": episode.mint,
                "strategy_id": episode.strategy_id,
                "position_size_sol": amount,
                "swap_fee_sol": swap_fee,
                "network_and_priority_fees_sol": network_fee,
                "entry_price_sol": execution_price,
                "entry_liquidity_sol": liquidity,
                "cohort_id": EXPERIMENTAL_COHORT_NAME,
                "telegram_notification_type": "experimental_entry",
                "telegram_notification_state": "pending",
            },
        )
    )
    session.add(
        ResearchPortfolioLedger(
            portfolio_id=account.portfolio_id,
            idempotency_key=f"shadow-entry-costs:{source_id}",
            event_type="shadow_entry_costs",
            amount_sol=-entry_fees,
            occurred_at=opened_at,
            details={
                "swap_fee_sol": swap_fee,
                "network_and_priority_fees_sol": network_fee,
                "slippage_bps": settings.paper_slippage_bps,
                "impact_fraction": entry_impact,
                "sellability_verified": False,
                "cohort_id": EXPERIMENTAL_COHORT_NAME,
            },
        )
    )
    await session.flush()
    await _refresh_account(session, account.portfolio_id)
    return {"status": "opened", "opened": [account.portfolio_id], "rejected": {}}


async def apply_market_snapshot_to_research_portfolios(
    session: AsyncSession,
    snapshot: dict[str, Any],
    settings: Settings,
) -> dict[str, Any]:
    """Serialize competing monitor paths so a single mark cannot exit twice."""
    async with _portfolio_monitor_lock:
        return await _apply_market_snapshot_to_research_portfolios(session, snapshot, settings)


async def _apply_market_snapshot_to_research_portfolios(
    session: AsyncSession,
    snapshot: dict[str, Any],
    settings: Settings,
) -> dict[str, Any]:
    """Mark and manage only already-open virtual positions from fresh observed market data."""
    if settings.live_trading_enabled or not isinstance(snapshot, dict):
        return {"status": "disabled", "checked": 0, "closed": 0}
    mint = snapshot.get("mint")
    price = _positive(snapshot.get("price_sol_estimate"))
    liquidity = _positive(snapshot.get("liquidity_sol_estimate"))
    observed_at = _parse_time(snapshot.get("observed_at"))
    if snapshot.get("status") != "observed" or not mint or not price or not observed_at:
        return {"status": "unavailable_market_data", "checked": 0, "closed": 0}
    now = datetime.now(UTC)
    if (now - observed_at).total_seconds() < -5 or (
        now - observed_at
    ).total_seconds() > settings.max_market_data_age_s:
        return {"status": "stale_market_data", "checked": 0, "closed": 0}
    positions = list(
        (
            await session.execute(
                select(ResearchPortfolioPosition).where(
                    ResearchPortfolioPosition.mint == mint,
                    ResearchPortfolioPosition.state == "open",
                )
            )
        )
        .scalars()
        .all()
    )
    closed = 0
    for position in positions:
        position.mark_price_sol = price
        position.peak_price_sol = max(position.peak_price_sol or price, price)
        liquidation = (
            _estimate_sale(position.remaining_quantity, price, liquidity, settings)
            if liquidity
            else None
        )
        position.mark_liquidation_value_sol = (
            liquidation["net_proceeds_sol"] if liquidation else None
        )
        position.evidence = {
            **(position.evidence or {}),
            "last_market_source": snapshot.get("source"),
            "last_market_observed_at": observed_at.isoformat(),
            "last_liquidity_sol": liquidity,
            "last_mark_sellability_verified": False,
            "last_mark_exit_model": "hypothetical proceeds screen; no executable sell simulation",
        }
        age = max(0.0, (observed_at - _utc(position.opened_at)).total_seconds())
        price_change = price / position.entry_price_sol - 1 if position.entry_price_sol > 0 else 0
        peak_change = price / max(position.peak_price_sol or price, 1e-15) - 1
        liquidity_exit = (
            liquidity is not None
            and position.entry_liquidity_sol is not None
            and position.entry_liquidity_sol > 0
            and liquidity
            <= position.entry_liquidity_sol * (1 - settings.max_liquidity_drop_fraction)
        )
        exit_reason = None
        partial = False
        if liquidity_exit:
            exit_reason = "liquidity_deterioration"
        elif price_change <= -settings.stop_loss_fraction:
            exit_reason = "stop_loss"
        elif price_change >= settings.take_profit_fraction:
            exit_reason = "take_profit"
        elif peak_change <= -settings.trailing_drawdown_fraction and price_change > 0:
            exit_reason = "trailing_stop"
        elif age >= settings.max_holding_seconds:
            exit_reason = "max_hold"
        elif (
            not position.partial_exit_done and price_change >= settings.partial_take_profit_fraction
        ):
            exit_reason = "partial_take_profit"
            partial = True
        if not exit_reason:
            await _refresh_account(session, position.portfolio_id)
            continue
        fraction = settings.partial_take_profit_size_fraction if partial else 1.0
        sold_quantity = position.remaining_quantity * fraction
        sale = _estimate_sale(sold_quantity, price, liquidity, settings) if liquidity else None
        if sale is None:
            position.evidence = {
                **(position.evidence or {}),
                "last_exit_unavailable_reason": "positive fresh liquidity or in-domain impact estimate unavailable",
                "last_exit_reason": exit_reason,
            }
            # One durable warning per position/reason avoids a notification storm
            # while a stale or unpriced exit remains unresolved.
            key = _ledger_key("exit-unavailable", position.id, exit_reason)
            await _add_ledger_once(
                session,
                portfolio_id=position.portfolio_id,
                idempotency_key=key,
                event_type="research_exit_unavailable",
                amount_sol=0.0,
                occurred_at=observed_at,
                details={
                    "mint": mint,
                    "reason": exit_reason,
                    "position_id": position.id,
                    "strategy_id": position.strategy_id,
                    "observed_at": observed_at.isoformat(),
                    "research_position_id": position.id,
                    "unavailable_reason": "positive fresh liquidity or in-domain impact estimate unavailable",
                    "sellability_verified": False,
                    "telegram_notification_type": "exit_unavailable",
                    "telegram_notification_state": "pending",
                },
            )
            await _refresh_account(session, position.portfolio_id)
            continue
        allocated_principal = position.remaining_principal_sol * fraction
        allocated_basis = position.remaining_cost_basis_sol * fraction
        account = await session.get(ResearchPortfolioAccount, position.portfolio_id)
        if account is None:
            continue
        if account.available_balance_sol + sale["net_proceeds_sol"] < -1e-12:
            position.evidence = {
                **(position.evidence or {}),
                "last_exit_unavailable_reason": "exit fees would make simulated available balance negative",
            }
            await _refresh_account(session, position.portfolio_id)
            continue
        net_proceeds = sale["net_proceeds_sol"]
        realized = net_proceeds - allocated_basis
        account.available_balance_sol = max(0.0, account.available_balance_sol + net_proceeds)
        account.reserved_balance_sol = max(0.0, account.reserved_balance_sol - allocated_principal)
        account.realized_pnl_sol += realized
        position.realized_pnl_sol += realized
        position.remaining_quantity = max(0.0, position.remaining_quantity - sold_quantity)
        position.remaining_principal_sol = max(
            0.0, position.remaining_principal_sol - allocated_principal
        )
        position.remaining_cost_basis_sol = max(
            0.0, position.remaining_cost_basis_sol - allocated_basis
        )
        position.evidence = {
            **(position.evidence or {}),
            "last_exit_observed_at": observed_at.isoformat(),
            "last_exit_reason": exit_reason,
            "last_exit_gross_proceeds_sol": sale["gross_proceeds_sol"],
            "last_exit_fees_sol": sale["total_fees_sol"],
            "last_exit_impact_fraction": sale["impact_fraction"],
            "last_exit_sellability_verified": False,
        }
        if partial:
            position.partial_exit_done = True
        else:
            position.state = "closed"
            position.closed_at = observed_at
            position.exit_reason = exit_reason
            if position.realized_pnl_sol < 0:
                account.consecutive_losses += 1
            else:
                account.consecutive_losses = 0
        event_suffix = _ledger_key("exit", position.id, observed_at.isoformat())
        await _add_ledger_once(
            session,
            portfolio_id=position.portfolio_id,
            idempotency_key=f"{event_suffix}:proceeds",
            event_type="paper_exit_proceeds",
            amount_sol=sale["gross_proceeds_sol"],
            occurred_at=observed_at,
            details={
                "mint": mint,
                "reason": exit_reason,
                "partial": partial,
                "position_id": position.id,
                "strategy_id": position.strategy_id,
                "observed_at": observed_at.isoformat(),
                "gross_proceeds_sol": sale["gross_proceeds_sol"],
                "net_proceeds_sol": sale["net_proceeds_sol"],
                "total_fees_sol": sale["total_fees_sol"],
                "impact_fraction": sale["impact_fraction"],
                "sellability_verified": False,
            },
        )
        await _add_ledger_once(
            session,
            portfolio_id=position.portfolio_id,
            idempotency_key=f"{event_suffix}:fees",
            event_type="paper_exit_costs",
            amount_sol=-sale["total_fees_sol"],
            occurred_at=observed_at,
            details=sale | {"mint": mint, "reason": exit_reason, "partial": partial},
        )
        await _add_ledger_once(
            session,
            portfolio_id=position.portfolio_id,
            idempotency_key=f"{event_suffix}:pnl",
            event_type="simulated_realized_pnl",
            amount_sol=realized,
            occurred_at=observed_at,
            details={
                "mint": mint,
                "reason": exit_reason,
                "partial": partial,
                "position_id": position.id,
                "strategy_id": position.strategy_id,
                "observed_at": observed_at.isoformat(),
                "gross_proceeds_sol": sale["gross_proceeds_sol"],
                "net_proceeds_sol": sale["net_proceeds_sol"],
                "total_fees_sol": sale["total_fees_sol"],
                "impact_fraction": sale["impact_fraction"],
                "sellability_verified": False,
                "telegram_notification_type": "experimental_exit",
                "telegram_notification_state": "pending",
            },
        )
        if not partial:
            closed += 1
        await _refresh_account(session, position.portfolio_id)
    await session.flush()
    return {"status": "processed", "checked": len(positions), "closed": closed}


async def portfolio_dashboard(
    session: AsyncSession,
    *,
    max_market_data_age_s: float = 90.0,
    now: datetime | None = None,
) -> dict[str, Any]:
    if max_market_data_age_s <= 0:
        raise ValueError("maximum market-data age must be positive")
    observed_now = _utc(now or datetime.now(UTC))
    accounts = list(
        (
            await session.execute(
                select(ResearchPortfolioAccount).order_by(ResearchPortfolioAccount.portfolio_id)
            )
        )
        .scalars()
        .all()
    )
    results = []
    for account in accounts:
        limits = account.limits if isinstance(account.limits, dict) else {}
        positions = list(
            (
                await session.execute(
                    select(ResearchPortfolioPosition).where(
                        ResearchPortfolioPosition.portfolio_id == account.portfolio_id,
                        ResearchPortfolioPosition.state == "open",
                    )
                )
            )
            .scalars()
            .all()
        )
        position_marks: list[dict[str, Any]] = []
        for row in positions:
            evidence = row.evidence if isinstance(row.evidence, dict) else {}
            mark_at = _parse_time(evidence.get("last_market_observed_at"))
            mark_age = (observed_now - mark_at).total_seconds() if mark_at is not None else None
            mark_fresh = (
                mark_age is not None
                and 0 <= mark_age <= max_market_data_age_s
                and _positive(row.mark_price_sol) is not None
                and _positive(row.mark_liquidation_value_sol) is not None
            )
            position_marks.append(
                {
                    "row": row,
                    "evidence": evidence,
                    "mark_at": mark_at,
                    "mark_age_seconds": mark_age,
                    "mark_fresh": mark_fresh,
                }
            )
        equity_values = [
            item["row"].mark_liquidation_value_sol for item in position_marks if item["mark_fresh"]
        ]
        equity = (
            account.available_balance_sol + sum(float(value) for value in equity_values)
            if len(equity_values) == len(positions)
            else None
        )
        unrealized = (
            sum(
                float(item["row"].mark_liquidation_value_sol) - item["row"].remaining_cost_basis_sol
                for item in position_marks
            )
            if all(item["mark_fresh"] for item in position_marks)
            else None
        )
        closed_stats = (
            await session.execute(
                select(
                    ResearchPortfolioPosition.strategy_id,
                    func.count(ResearchPortfolioPosition.id),
                    func.coalesce(func.sum(ResearchPortfolioPosition.realized_pnl_sol), 0.0),
                    func.sum(case((ResearchPortfolioPosition.realized_pnl_sol > 0, 1), else_=0)),
                )
                .where(
                    ResearchPortfolioPosition.portfolio_id == account.portfolio_id,
                    ResearchPortfolioPosition.state == "closed",
                )
                .group_by(ResearchPortfolioPosition.strategy_id)
            )
        ).all()
        strategy_performance = {
            row[0]: {
                "closed_positions": int(row[1] or 0),
                "realized_pnl_sol": float(row[2] or 0.0),
                "wins": int(row[3] or 0),
            }
            for row in closed_stats
        }
        results.append(
            {
                "portfolio_id": account.portfolio_id,
                "primary_reference": account.portfolio_id == "C",
                "portfolio_role": (
                    "independent_updated_strategy_cohort"
                    if account.portfolio_id == EXPERIMENTAL_COHORT_ID
                    else "legacy_reference_portfolio"
                ),
                "cohort_id": limits.get("cohort_id"),
                "cohort_active": limits.get("cohort_active", False),
                "mode": "experimental_shadow_strategy_portfolio",
                "starting_balance_sol": account.starting_balance_sol,
                "available_balance_sol": account.available_balance_sol,
                "reserved_balance_sol": account.reserved_balance_sol,
                "realized_pnl_sol": account.realized_pnl_sol,
                "unrealized_pnl_sol": unrealized,
                "equity_sol": equity,
                "market_data_freshness": {
                    "max_age_seconds": max_market_data_age_s,
                    "open_positions_with_fresh_marks": sum(
                        bool(item["mark_fresh"]) for item in position_marks
                    ),
                    "open_positions_with_stale_or_missing_marks": sum(
                        not item["mark_fresh"] for item in position_marks
                    ),
                    "as_of": observed_now.isoformat(),
                },
                "max_drawdown_sol": account.max_drawdown_sol,
                "consecutive_losses": account.consecutive_losses,
                "open_positions": len(positions),
                "closed_positions": sum(
                    item["closed_positions"] for item in strategy_performance.values()
                ),
                "strategy_performance": strategy_performance,
                "limits": limits,
                "positions": [
                    {
                        "mint": item["row"].mint,
                        "strategy_id": item["row"].strategy_id,
                        "remaining_cost_basis_sol": item["row"].remaining_cost_basis_sol,
                        "remaining_quantity": item["row"].remaining_quantity,
                        "mark_price_sol": (
                            item["row"].mark_price_sol if item["mark_fresh"] else None
                        ),
                        "mark_liquidation_value_sol": (
                            item["row"].mark_liquidation_value_sol if item["mark_fresh"] else None
                        ),
                        "last_observed_mark_price_sol": item["row"].mark_price_sol,
                        "last_observed_mark_liquidation_value_sol": item[
                            "row"
                        ].mark_liquidation_value_sol,
                        "last_market_observed_at": (
                            item["mark_at"].isoformat() if item["mark_at"] else None
                        ),
                        "mark_age_seconds": item["mark_age_seconds"],
                        "mark_stale": not item["mark_fresh"],
                        "last_liquidity_sol": item["evidence"].get("last_liquidity_sol"),
                        "last_exit_unavailable_reason": item["evidence"].get(
                            "last_exit_unavailable_reason"
                        ),
                        "state": item["row"].state,
                        "exit_reason": item["row"].exit_reason,
                        "sellability_verified": False,
                    }
                    for item in position_marks
                ],
            }
        )
    return {
        "paper_only": True,
        "live_trading_enabled": False,
        "account_count": len(results),
        "portfolios": results,
        "interpretation": "Experimental portfolios are independent from strict paper orders. Signal-driven positions are hypothetical, fee/slippage-modelled marks and do not submit orders or prove executable sellability.",
    }


async def deliver_pending_portfolio_telegram_events(
    session_factory: async_sessionmaker[AsyncSession],
    notify: Callable[[str, str], Awaitable[bool]],
    *,
    now: datetime | None = None,
    limit: int = 200,
) -> dict[str, int]:
    """Deliver only newly-created experimental ledger events after commit.

    The ledger JSON acts as a small durable outbox, so a process restart does not
    erase pending notifications. Existing historical rows without an explicit
    pending marker are not replayed to Telegram.
    """
    if not 1 <= limit <= 1000:
        raise ValueError("portfolio notification batch must be between 1 and 1000")
    current = _utc(now or datetime.now(UTC))
    async with session_factory() as session:
        # Older deployments attached the exit notification marker to both the
        # proceeds and realized-P/L rows. If the P/L row is already confirmed,
        # close the redundant marker without sending a duplicate notification.
        pending_proceeds = list(
            (
                await session.execute(
                    select(ResearchPortfolioLedger)
                    .where(
                        ResearchPortfolioLedger.event_type == "paper_exit_proceeds",
                        ResearchPortfolioLedger.details["telegram_notification_state"].as_string()
                        == "pending",
                    )
                    .order_by(ResearchPortfolioLedger.id)
                    .limit(limit)
                )
            )
            .scalars()
            .all()
        )
        for proceeds in pending_proceeds:
            details = proceeds.details if isinstance(proceeds.details, dict) else {}
            position_id = str(details.get("position_id") or "")
            observed_at = str(details.get("observed_at") or "")
            if not position_id or not observed_at:
                continue
            realized_row = await session.scalar(
                select(ResearchPortfolioLedger)
                .where(
                    ResearchPortfolioLedger.event_type == "simulated_realized_pnl",
                    ResearchPortfolioLedger.details["position_id"].as_string() == position_id,
                    ResearchPortfolioLedger.details["observed_at"].as_string() == observed_at,
                    ResearchPortfolioLedger.details["telegram_notification_state"].as_string()
                    == "sent",
                )
                .limit(1)
            )
            if realized_row is not None:
                proceeds.details = {
                    **details,
                    "telegram_notification_state": "superseded_by_realized_pnl_notice",
                    "telegram_superseded_at": current.isoformat(),
                }
        if pending_proceeds:
            await session.commit()
        rows = list(
            (
                await session.execute(
                    select(ResearchPortfolioLedger)
                    .where(
                        ResearchPortfolioLedger.event_type.in_(
                            {
                                "shadow_entry_principal",
                                "simulated_realized_pnl",
                                "research_exit_unavailable",
                            }
                        ),
                        ResearchPortfolioLedger.details["telegram_notification_state"].as_string()
                        == "pending",
                    )
                    .order_by(ResearchPortfolioLedger.id)
                    .limit(limit)
                )
            )
            .scalars()
            .all()
        )
        pending: list[dict[str, Any]] = []
        for row in reversed(rows):
            details = row.details if isinstance(row.details, dict) else {}
            event_type = details.get("telegram_notification_type")
            if details.get("telegram_notification_state") != "pending" or event_type not in {
                "experimental_entry",
                "experimental_exit",
                "exit_unavailable",
            }:
                continue
            retry_at = _parse_time(details.get("telegram_next_attempt_at"))
            if retry_at is not None and retry_at > current:
                continue
            position_id = details.get("research_position_id") or details.get("position_id")
            position = (
                await session.get(ResearchPortfolioPosition, str(position_id))
                if position_id
                else None
            )
            mint = str(details.get("mint") or (position.mint if position else "unknown"))
            strategy = str(
                details.get("strategy_id") or (position.strategy_id if position else "unknown")
            )
            if event_type == "experimental_entry":
                fees = float(details.get("swap_fee_sol", 0.0) or 0.0) + float(
                    details.get("network_and_priority_fees_sol", 0.0) or 0.0
                )
                message = (
                    "[PAPER ONLY — EXPERIMENTAL SHADOW ENTRY]\n"
                    f"Book {row.portfolio_id} · strategy {strategy} · mint {mint}\n"
                    f"Hypothetical principal: {float(details.get('position_size_sol', 0.0) or 0.0):.6f} SOL; "
                    f"entry price: {float(details.get('entry_price_sol', position.entry_price_sol if position else 0.0) or 0.0):.12g} SOL/token; "
                    f"modeled entry fees: {fees:.6f} SOL; "
                    f"observed entry liquidity: {float(position.entry_liquidity_sol or 0.0) if position else 0.0:.4f} SOL.\n"
                    "No order was placed. Strict entry eligibility is not implied; sellability is unverified."
                )
                dedupe_key = f"paper-entry:experimental:{row.portfolio_id}:{position_id}"
            elif event_type == "experimental_exit":
                partial = bool(details.get("partial"))
                message = (
                    f"[PAPER ONLY — EXPERIMENTAL SHADOW {'PARTIAL ' if partial else ''}EXIT]\n"
                    f"Book {row.portfolio_id} · strategy {strategy} · mint {mint}\n"
                    f"Reason: {details.get('reason', 'unknown')}; simulated realized P/L: {row.amount_sol:+.6f} SOL; "
                    f"gross proceeds: {float(details.get('gross_proceeds_sol', 0.0) or 0.0):.6f} SOL; "
                    f"net proceeds: {float(details.get('net_proceeds_sol', 0.0) or 0.0):.6f} SOL; "
                    f"modeled exit fees: {float(details.get('total_fees_sol', 0.0) or 0.0):.6f} SOL.\n"
                    "Hypothetical ledger mark only; no order was placed and sellability is unverified."
                )
                dedupe_key = f"paper-exit:experimental:{row.portfolio_id}:{position_id}:{row.idempotency_key}"
            else:
                message = (
                    "[PAPER ONLY — EXPERIMENTAL EXIT UNAVAILABLE]\n"
                    f"Book {row.portfolio_id} · strategy {strategy} · mint {mint}\n"
                    f"Exit trigger: {details.get('reason', 'unknown')}; simulated exit not recorded: "
                    f"{details.get('unavailable_reason', 'required fresh liquidity or impact evidence unavailable')}.\n"
                    "Position remains open; realized P/L is unchanged and sellability is unverified."
                )
                dedupe_key = f"paper-exit:unavailable:{row.portfolio_id}:{position_id}:{details.get('reason', 'unknown')}"
            pending.append(
                {
                    "ledger_id": row.id,
                    "message": message,
                    "dedupe_key": dedupe_key,
                    "details": details,
                }
            )

    delivered_count = 0
    for item in pending:
        delivered = False
        try:
            delivered = await notify(item["message"], item["dedupe_key"])
        except Exception:
            delivered = False
        async with session_factory() as session:
            row = await session.get(ResearchPortfolioLedger, item["ledger_id"])
            if row is None:
                continue
            details = row.details if isinstance(row.details, dict) else {}
            if details.get("telegram_notification_state") != "pending":
                continue
            attempts = int(details.get("telegram_attempt_count", 0) or 0) + 1
            details = {
                **details,
                "telegram_attempt_count": attempts,
                "telegram_last_attempt_at": current.isoformat(),
            }
            if delivered:
                details.update(
                    {
                        "telegram_notification_state": "sent",
                        "telegram_delivered_at": datetime.now(UTC).isoformat(),
                        "telegram_next_attempt_at": None,
                    }
                )
                delivered_count += 1
            else:
                retry_seconds = min(900, 15 * (2 ** min(attempts - 1, 6)))
                details["telegram_next_attempt_at"] = (
                    current + timedelta(seconds=retry_seconds)
                ).isoformat()
            row.details = details
            await session.commit()
    return {"attempted": len(pending), "delivered": delivered_count}


async def _refresh_account(session: AsyncSession, portfolio_id: str) -> None:
    account = await session.get(ResearchPortfolioAccount, portfolio_id)
    if account is None:
        return
    positions = list(
        (
            await session.execute(
                select(ResearchPortfolioPosition).where(
                    ResearchPortfolioPosition.portfolio_id == portfolio_id,
                    ResearchPortfolioPosition.state == "open",
                )
            )
        )
        .scalars()
        .all()
    )
    if any(row.mark_liquidation_value_sol is None for row in positions):
        account.unrealized_pnl_sol = None
        return
    liquidation = sum(float(row.mark_liquidation_value_sol or 0.0) for row in positions)
    account.unrealized_pnl_sol = sum(
        float(row.mark_liquidation_value_sol or 0.0) - row.remaining_cost_basis_sol
        for row in positions
    )
    equity = account.available_balance_sol + liquidation
    account.peak_equity_sol = max(account.peak_equity_sol, equity)
    account.max_drawdown_sol = max(account.max_drawdown_sol, account.peak_equity_sol - equity)


async def _daily_realized_pnl(session: AsyncSession, portfolio_id: str, now: datetime) -> float:
    utc_now = _utc(now)
    start = datetime.combine(utc_now.date(), time.min, tzinfo=UTC)
    return float(
        await session.scalar(
            select(func.coalesce(func.sum(ResearchPortfolioLedger.amount_sol), 0.0)).where(
                ResearchPortfolioLedger.portfolio_id == portfolio_id,
                ResearchPortfolioLedger.event_type == "simulated_realized_pnl",
                ResearchPortfolioLedger.occurred_at >= start,
            )
        )
        or 0.0
    )


async def _account_equity(
    session: AsyncSession,
    account: ResearchPortfolioAccount,
    max_market_data_age_s: float,
    now: datetime | None = None,
) -> float | None:
    observed_now = _utc(now or datetime.now(UTC))
    positions = list(
        (
            await session.execute(
                select(ResearchPortfolioPosition).where(
                    ResearchPortfolioPosition.portfolio_id == account.portfolio_id,
                    ResearchPortfolioPosition.state == "open",
                )
            )
        )
        .scalars()
        .all()
    )
    for row in positions:
        evidence = row.evidence if isinstance(row.evidence, dict) else {}
        mark_at = _parse_time(evidence.get("last_market_observed_at"))
        if (
            mark_at is None
            or (observed_now - mark_at).total_seconds() < 0
            or (observed_now - mark_at).total_seconds() > max_market_data_age_s
            or _positive(row.mark_price_sol) is None
            or _positive(row.mark_liquidation_value_sol) is None
        ):
            return None
    return account.available_balance_sol + sum(
        float(row.mark_liquidation_value_sol or 0.0) for row in positions
    )


async def _add_ledger_once(
    session: AsyncSession,
    *,
    portfolio_id: str,
    idempotency_key: str,
    event_type: str,
    amount_sol: float,
    occurred_at: datetime,
    details: dict[str, Any],
) -> None:
    exists = await session.scalar(
        select(ResearchPortfolioLedger.id).where(
            ResearchPortfolioLedger.portfolio_id == portfolio_id,
            ResearchPortfolioLedger.idempotency_key == idempotency_key,
        )
    )
    if exists is None:
        session.add(
            ResearchPortfolioLedger(
                portfolio_id=portfolio_id,
                idempotency_key=idempotency_key,
                event_type=event_type,
                amount_sol=amount_sol,
                occurred_at=_utc(occurred_at),
                details=details,
            )
        )


def _estimate_sale(
    quantity: float, price: float, liquidity: float, settings: Settings
) -> dict[str, float] | None:
    if quantity <= 0 or price <= 0 or liquidity <= 0:
        return None
    notional = quantity * price
    side_depth = liquidity / 2
    if notional > side_depth:
        return None
    impact = notional / (side_depth + notional)
    gross = notional * (1 - impact) * (1 - settings.paper_slippage_bps / 10_000)
    swap_fee = gross * settings.estimated_swap_fee_bps / 10_000
    network_fee = settings.estimated_network_fee_sol + settings.trade_priority_fee_sol
    return {
        "gross_proceeds_sol": gross,
        "swap_fee_sol": swap_fee,
        "network_and_priority_fee_sol": network_fee,
        "total_fees_sol": swap_fee + network_fee,
        "net_proceeds_sol": gross - swap_fee - network_fee,
        "impact_fraction": impact,
        "slippage_bps": float(settings.paper_slippage_bps),
        "side_depth_sol": side_depth,
    }


def _ledger_key(*parts: str) -> str:
    material = "|".join(parts)
    return hashlib.sha256(material.encode()).hexdigest()


def _positive(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if number > 0 and number < float("inf") else None


def _parse_time(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _utc(value)
    if not isinstance(value, str):
        return None
    try:
        return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except ValueError:
        return None


def _as_utc_optional(value: datetime | None) -> datetime | None:
    return _utc(value) if isinstance(value, datetime) else None


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
