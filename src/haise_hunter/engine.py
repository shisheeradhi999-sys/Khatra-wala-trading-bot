from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from haise_hunter.bus import EventBus
from haise_hunter.config import Settings
from haise_hunter.control import get_flag, set_paused
from haise_hunter.database import SessionFactory
from haise_hunter.market import market_intelligence
from haise_hunter.models import (
    ChainEvent,
    DeveloperEvidence,
    Position,
    Token,
    TokenObservation,
    TrackedWallet,
    TradeOrder,
    WalletAssociation,
)
from haise_hunter.pump_curve import pump_create_curve_observation
from haise_hunter.pump_rpc_discovery import SOURCE as RPC_DISCOVERY_SOURCE
from haise_hunter.research import record_forward_research
from haise_hunter.risk import RiskEngine
from haise_hunter.strategy import IndependentStrategyEngine, rank_opportunity
from haise_hunter.trading import TradingEngine

logger = logging.getLogger(__name__)


class HunterEngine:
    def __init__(self, settings: Settings, bus: EventBus) -> None:
        self.settings = settings
        self.bus = bus
        self.risk = RiskEngine(settings)
        self.trader = TradingEngine(settings)
        self.strategy_engine = IndependentStrategyEngine(settings)
        self.subscribe_token = None
        self.pin_token = None
        self.unpin_token = None
        self.notify = None
        self.on_event_persisted = None
        self._pinned_mints: set[str] = set()
        self._last_risk_check: dict[str, float] = {}
        self._recent_wallets: dict[str, list[tuple[float, str, str, int | None]]] = {}
        self._last_runtime_cleanup_at = 0.0
        self.position_monitor_status: dict[str, Any] = {
            "enabled": settings.position_monitor_enabled,
            "healthy": None,
            "last_cycle_at": None,
            "last_success_at": None,
            "last_error_type": None,
            "consecutive_failures": 0,
            "positions_checked": 0,
            "last_cycle_failures": 0,
        }

    async def handle_event(self, raw: dict[str, Any]) -> None:
        self._cleanup_runtime_state()
        mint = _text(raw.get("mint"))
        event_type = _event_type(raw)
        pump_curve = pump_create_curve_observation(raw) if event_type == "create" else None
        trader_wallet = _text(raw.get("traderPublicKey") or raw.get("user"))
        if not mint and event_type not in {"status", "heartbeat"}:
            return
        fingerprint = _fingerprint(raw, event_type, mint)
        rpc_discovery = raw.get("_haise_source") == RPC_DISCOVERY_SOURCE
        momentum: dict[str, Any] = {}
        signal: dict[str, Any] = {}
        actions: list[dict[str, Any]] = []
        observation: TokenObservation | None = None
        observed_at = _ingested_at(raw)
        async with SessionFactory() as session:
            if await session.scalar(
                select(ChainEvent.id).where(ChainEvent.fingerprint == fingerprint)
            ):
                return
            if mint and event_type in {"create", "migration"} and raw.get("signature"):
                overlap = await session.scalar(
                    select(ChainEvent.id)
                    .where(
                        ChainEvent.mint == mint,
                        ChainEvent.event_type == event_type,
                        ChainEvent.signature == _text(raw["signature"]),
                    )
                    .limit(1)
                )
                if overlap:
                    return
            session.add(
                ChainEvent(
                    fingerprint=fingerprint,
                    mint=mint or None,
                    event_type=event_type,
                    signature=_text(raw.get("signature")) or None,
                    observed_at=observed_at,
                    payload=raw,
                )
            )
            token = None
            if mint:
                token = await session.scalar(select(Token).where(Token.mint == mint))
                is_new = token is None
                if is_new:
                    creator = _text(raw.get("creator") or raw.get("creatorPublicKey"))
                    if not creator and event_type == "create":
                        creator = trader_wallet
                    token = Token(
                        mint=mint,
                        created_at=observed_at,
                        creator=creator or None,
                        name=_text(raw.get("name")) or None,
                        symbol=_text(raw.get("symbol")) or None,
                        metadata_uri=_text(raw.get("uri")) or None,
                    )
                    session.add(token)
                    await session.flush()
                    if creator:
                        await self._record_repeat_launch(session, creator, mint)
                else:
                    token.name = _text(raw.get("name")) or token.name
                    token.symbol = _text(raw.get("symbol")) or token.symbol
                    token.metadata_uri = _text(raw.get("uri")) or token.metadata_uri
                token.creator = (
                    _text(raw.get("creator") or raw.get("creatorPublicKey")) or token.creator
                )
                pool = _text(raw.get("pool"))
                token.pool = pool or token.pool
                token.bonding_curve_address = (
                    _text(raw.get("bondingCurveKey") or raw.get("bondingCurve"))
                    or token.bonding_curve_address
                )
                token.pool_address = (
                    _text(raw.get("poolAddress") or raw.get("poolKey") or raw.get("amm"))
                    or token.pool_address
                )
                if event_type == "migration" or pool in {"pump-amm", "raydium", "raydium-cpmm"}:
                    if token.migration_observed_at is None:
                        token.migration_observed_at = observed_at
                    token.migrated = True
                direct_market_cap = _number(raw.get("marketCapSol"))
                if direct_market_cap is not None:
                    token.market_cap_sol = direct_market_cap
                    token.market_cap_observed_at = observed_at
                direct_liquidity = _observed_liquidity(raw)
                if direct_liquidity is not None:
                    token.liquidity_sol = direct_liquidity
                    token.liquidity_observed_at = observed_at
                tx_type = _text(raw.get("txType") or raw.get("type")).lower()
                if "buy" in tx_type:
                    token.buy_count += 1
                    wallets = set(token.buyer_wallets or [])
                    if trader_wallet:
                        wallets.add(trader_wallet)
                    token.buyer_wallets = sorted(wallets)
                    token.unique_buyers = len(wallets)
                elif "sell" in tx_type:
                    token.sell_count += 1
                token.last_event_at = observed_at
                sol_amount = _number(raw.get("solAmount"))
                token_amount = _number(raw.get("tokenAmount"))
                if sol_amount and token_amount:
                    token.last_trade_price_sol = sol_amount / token_amount
                momentum = market_intelligence.observe(
                    {**raw, "mint": mint, "txType": event_type}, observed_at=observed_at
                )
                trade_stream_enabled = bool(
                    self.settings.pumpportal_subscribe_trades and self.settings.pumpportal_api_key
                )
                momentum["trade_stream_subscription_configured"] = trade_stream_enabled
                momentum["trade_stream_data_age_seconds"] = (
                    momentum.get("data_age_seconds") if trade_stream_enabled else None
                )
                if not trade_stream_enabled:
                    # PumpPortal create/migration events do not establish that no
                    # trades or new buyers occurred. Suppress MarketIntelligence's
                    # empty-window zeroes until the trade stream is actually enabled.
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
                        momentum[key] = None
                    momentum["trade_stream_completeness"] = "subscription_disabled"
                    momentum["time_windows"] = {
                        label: {
                            "trade_count": None,
                            "unique_buyers": None,
                            "unique_sellers": None,
                            "volume_sol": None,
                            "completeness": "PumpPortal token-trade subscription is disabled",
                        }
                        for label in market_intelligence.TIME_WINDOWS
                    }
                source_creation_time = _source_creation_timestamp(raw, event_type)
                if (
                    event_type == "create"
                    and token.source_created_at is None
                    and source_creation_time is not None
                    and source_creation_time <= observed_at + timedelta(seconds=10)
                ):
                    token.source_created_at = source_creation_time
                discovery_at = _as_utc(token.created_at)
                discovery_age = (observed_at - discovery_at).total_seconds()
                # Creation age uses only the source timestamp persisted from a
                # create event; unrelated event timestamps are never relabelled
                # as token age.
                source_creation_time = token.source_created_at
                creation_age = (
                    (observed_at - source_creation_time).total_seconds()
                    if source_creation_time is not None
                    else None
                )
                momentum["source_creation_time_available"] = creation_age is not None
                momentum["source_creation_age_seconds"] = (
                    creation_age if creation_age is not None and creation_age >= -10 else None
                )
                momentum["time_since_discovery_seconds"] = (
                    discovery_age if discovery_age >= 0 else None
                )
                momentum["time_since_discovery_basis"] = (
                    "local first-observed token record timestamp"
                )
                momentum["migration_age_seconds"] = (
                    max(0.0, (observed_at - _as_utc(token.migration_observed_at)).total_seconds())
                    if token.migration_observed_at is not None
                    else None
                )
                momentum["migrated"] = token.migrated
                momentum_liquidity = _number(momentum.get("liquidity_sol"))
                if momentum_liquidity is not None and token.liquidity_sol is None:
                    token.liquidity_sol = momentum_liquidity
                    token.liquidity_observed_at = _datetime_from_iso(
                        momentum.get("liquidity_observed_at")
                    )
                    token.liquidity_observed_at = observed_at
                strategy_results = self.strategy_engine.evaluate_all(token, momentum)
                ranked = rank_opportunity(
                    token,
                    momentum,
                    self.settings,
                    strategy_compatibility=strategy_results,
                )
                momentum["opportunity_score"] = ranked["score"]
                token.score = ranked["score"]
                signal = {**ranked, "momentum": momentum, "strategies": strategy_results}
                source_timestamp, source_timestamp_field = _source_timestamp(raw)
                observation = TokenObservation(
                    mint=mint,
                    event_fingerprint=fingerprint,
                    source="Solana RPC confirmed Pump instruction"
                    if rpc_discovery
                    else "PumpPortal WebSocket",
                    event_type=event_type,
                    observed_at=observed_at,
                    source_timestamp=source_timestamp,
                    source_timestamp_field=source_timestamp_field,
                    verification="chain_confirmed" if rpc_discovery else "source_observed",
                    confidence=None,
                    confidence_basis=(
                        "Confirmed instruction proves discovery, not trading or liquidity."
                        if rpc_discovery
                        else "Payload receipt is recorded; field accuracy is not independently calibrated or chain-verified."
                    ),
                    field_status=_observation_field_status(raw, event_type),
                    observed_values=_observation_values(raw),
                    derived_metrics={
                        **momentum,
                        "opportunity": ranked,
                        "strategies": strategy_results,
                        **({"pump_curve": pump_curve} if pump_curve is not None else {}),
                    },
                )
                session.add(observation)
                await self._record_wallet_trade(session, raw, mint, trader_wallet)
                await self._record_wallet_associations(session, raw, mint, trader_wallet)
                await session.commit()
                if self.on_event_persisted:
                    try:
                        await self.on_event_persisted(raw)
                    except Exception as exc:
                        # The market event is already durable; readiness reporting is auxiliary.
                        logger.warning(
                            "Persisted-event readiness callback failed (%s)",
                            type(exc).__name__,
                        )

                actions = await self.trader.mark_and_manage(
                    session, token, token.last_trade_price_sol
                )
                if self.unpin_token:
                    for action in actions:
                        if action.get("action") == "closed":
                            self.unpin_token(mint)
                            self._pinned_mints.discard(mint)
                if self.subscribe_token and (is_new or event_type == "migration"):
                    await self.subscribe_token(mint)

                now = time.monotonic()
                # Migration is itself enough to justify a read-only safety review.
                # Requiring a high opportunity score here prevented all evidence
                # collection for low-scoring or trade-stream-degraded tokens.
                # This check does not create an order; every entry gate remains
                # independent and fail-closed below.
                risk_ready = token.migrated
                if risk_ready and now - self._last_risk_check.get(mint, 0) >= 60:
                    self._last_risk_check[mint] = now
                    evidence = await self.risk.inspect(session, token, market_metrics=momentum)
                    token.risk_evidence = evidence
                    token.risk_state = "verified" if evidence["verified"] else "blocked"
                    token.status = "candidate" if evidence["verified"] else "blocked"
                    strategy_results = self.strategy_engine.evaluate_all(
                        token,
                        momentum,
                        risk_evidence=evidence,
                        opportunity_score=token.score,
                    )
                    ranked = rank_opportunity(
                        token,
                        momentum,
                        self.settings,
                        risk_evidence=evidence,
                        strategy_compatibility=strategy_results,
                    )
                    token.score = ranked["score"]
                    signal = {
                        **ranked,
                        "momentum": momentum,
                        "strategies": strategy_results,
                        "risk": evidence,
                    }
                    if observation:
                        observation.risk_evidence = evidence
                        observation.derived_metrics = {
                            **momentum,
                            "opportunity": ranked,
                            "strategies": strategy_results,
                        }
                    await session.commit()
                    selected_id = self.settings.paper_entry_strategy
                    selected_result = strategy_results.get(selected_id)
                    if (
                        not rpc_discovery
                        and evidence["verified"]
                        and selected_result is not None
                        and selected_result.get("signal_detected") is True
                        and selected_result.get("paper_entry_candidate") is True
                        and selected_result.get("selected_for_paper") is True
                        and not await get_flag("paused")
                        and not await get_flag("killed")
                    ):
                        open_position = await session.scalar(
                            select(Position.id).where(
                                Position.mint == mint, Position.state == "open"
                            )
                        )
                        last_position = await session.scalar(
                            select(Position)
                            .where(Position.mint == mint)
                            .order_by(desc(Position.opened_at))
                            .limit(1)
                        )
                        last_buy_order = await session.scalar(
                            select(TradeOrder)
                            .where(
                                TradeOrder.mint == mint,
                                TradeOrder.mode == "paper",
                                TradeOrder.side == "buy",
                            )
                            .order_by(desc(TradeOrder.requested_at))
                            .limit(1)
                        )
                        last_entry_at = max(
                            (
                                _as_utc(value)
                                for value in (
                                    last_position.opened_at if last_position else None,
                                    last_buy_order.requested_at if last_buy_order else None,
                                )
                                if value is not None
                            ),
                            default=None,
                        )
                        cooldown_s = self.settings.strategy_cooldown_seconds(selected_id)
                        cooldown_remaining = _cooldown_remaining_seconds(
                            last_entry_at, datetime.now(UTC), cooldown_s
                        )
                        if open_position is None and cooldown_remaining == 0:
                            position_sol = min(
                                self.settings.max_position_sol,
                                self.settings.initial_portfolio_sol * 0.05,
                            )
                            try:
                                position = await self.trader.open(
                                    session, token, position_sol, strategy_id=selected_id
                                )
                                token.status = "position_open"
                                await session.commit()
                                if self.pin_token:
                                    await self.pin_token(mint)
                                    self._pinned_mints.add(mint)
                                actions.append(
                                    {
                                        "action": "opened",
                                        "position_id": position.id,
                                        "mode": position.mode,
                                        "strategy_id": selected_id,
                                    }
                                )
                            except (RuntimeError, ValueError) as exc:
                                logger.info("Entry skipped for %s: %s", mint, exc)

            if token is not None:
                recorded_strategies = signal.get("strategies")
                if not isinstance(recorded_strategies, dict):
                    recorded_strategies = {}
                research_metrics = {
                    **momentum,
                    "opportunity": signal,
                    "observed_at": observed_at.isoformat(),
                }
                if pump_curve is not None:
                    research_metrics["pump_curve"] = pump_curve
                research_price = token.last_trade_price_sol
                if (
                    event_type == "create"
                    and isinstance(pump_curve, dict)
                    and pump_curve.get("status") == "observed"
                ):
                    research_price = pump_curve.get("price_sol_estimate")
                await record_forward_research(
                    session,
                    token,
                    discovered_at=observed_at,
                    observed_at=observed_at,
                    event_type=event_type,
                    trade_price_sol=research_price,
                    liquidity_sol=token.liquidity_sol,
                    market_features=research_metrics,
                    strategies=recorded_strategies,
                    risk_evidence=token.risk_evidence
                    if isinstance(token.risk_evidence, dict)
                    else None,
                    selected_strategy=self.settings.paper_entry_strategy,
                    paused=await get_flag("paused"),
                    killed=await get_flag("killed"),
                    settings=self.settings,
                )
            await session.commit()
        outgoing = {
            "type": event_type,
            "mint": mint or None,
            "signature": raw.get("signature"),
            "observed_at": datetime.now(UTC).isoformat(),
            "token": token_view(token, self.settings.max_market_data_age_s) if token else None,
            "signal": signal,
            "actions": actions,
        }
        await self.bus.publish(outgoing)
        if self.notify:
            risk_evidence = signal.get("risk") if isinstance(signal.get("risk"), dict) else {}
            opened = next((action for action in actions if action.get("action") == "opened"), None)
            exited = next(
                (
                    action
                    for action in actions
                    if action.get("action") in {"closed", "partially_closed"}
                ),
                None,
            )
            if opened:
                category = "PAPER ENTRY"
                dedupe_key = f"paper-entry:{opened.get('position_id', mint)}"
            elif exited:
                category = "PAPER EXIT"
                dedupe_key = f"paper-exit:{exited.get('position_id', mint)}:{exited.get('action')}"
            elif (
                risk_evidence.get("verified") is True
                and risk_evidence.get("risk_classification") == "CRITICAL"
                and token is not None
                and token.risk_state == "blocked"
            ):
                category = "BLOCKED"
                dedupe_key = f"critical-risk:{mint}"
            elif signal.get("entry_eligible") is True:
                category = "QUALIFIED PAPER OPPORTUNITY"
                dedupe_key = f"qualified-paper:{mint}"
            elif signal.get("score", 0) >= self.settings.min_opportunity_score:
                category = "RESEARCH WATCHLIST"
                dedupe_key = f"research-watchlist:{mint}"
            else:
                category = ""
                dedupe_key = ""

            if category:
                reasons = signal.get("reasons_to_reject") or risk_evidence.get("blockers") or []
                missing = signal.get("missing_evidence") or []
                strategies = signal.get("strategies") or {}
                strategy_signals = [
                    name
                    for name, item in strategies.items()
                    if isinstance(item, dict) and item.get("signal_detected") is True
                ]
                confidence = signal.get("confidence")
                confidence_text = (
                    f"{float(confidence) * 100:.0f}% evidence coverage"
                    if isinstance(confidence, int | float)
                    else "evidence coverage unknown"
                )
                observed = (
                    observed_at.isoformat() if isinstance(observed_at, datetime) else "unknown"
                )
                name = token.name if token else None
                symbol = token.symbol if token else None
                token_label = (
                    " ".join(part for part in (name, f"({symbol})" if symbol else None) if part)
                    or "Unknown token"
                )
                mint_link = mint or "unknown"
                liquidity = token.liquidity_sol if token else None
                market_cap = token.market_cap_sol if token else None
                alert = (
                    f"[{category}] {'PAPER ONLY' if category in {'PAPER ENTRY', 'PAPER EXIT', 'QUALIFIED PAPER OPPORTUNITY'} else 'Research only'}\n"
                    f"{token_label}\nMint: {mint_link}\n"
                    f"Market cap: {market_cap:.3f} SOL"
                    if market_cap is not None
                    else f"[{category}] {'PAPER ONLY' if category in {'PAPER ENTRY', 'PAPER EXIT', 'QUALIFIED PAPER OPPORTUNITY'} else 'Research only'}\n"
                    f"{token_label}\nMint: {mint_link}\nMarket cap: unavailable"
                )
                alert += (
                    f"\nLiquidity: {liquidity:.3f} SOL"
                    if liquidity is not None
                    else "\nLiquidity: unavailable"
                )
                alert += (
                    f"\nOpportunity score: {signal.get('score', 'unknown')} · {confidence_text}"
                    f"\nRisk: {risk_evidence.get('risk_classification', token.risk_state if token else 'unknown')}"
                    f"\nStrategy signals: {', '.join(strategy_signals[:3]) or 'none'}"
                    f"\nReasons: {'; '.join(str(item) for item in reasons[:3]) or 'none recorded'}"
                    f"\nMissing evidence: {'; '.join(str(item) for item in missing[:3]) or 'none reported'}"
                    f"\nObserved: {observed}"
                    f"\nAxiom: https://axiom.trade/t/{mint_link}"
                    f"\nDexScreener: https://dexscreener.com/solana/{mint_link}"
                    f"\nSolscan: https://solscan.io/token/{mint_link}"
                )
                try:
                    await self.notify(alert, dedupe_key=dedupe_key)
                except Exception as exc:
                    # Alert delivery is auxiliary: a provider failure must not discard
                    # an already persisted market event or stop the event worker.
                    logger.warning("Telegram alert callback failed (%s)", type(exc).__name__)

    def _cleanup_runtime_state(self) -> None:
        now = time.monotonic()
        if now - self._last_runtime_cleanup_at < 60:
            return
        self._last_runtime_cleanup_at = now
        self._last_risk_check = {
            mint: observed_at
            for mint, observed_at in self._last_risk_check.items()
            if now - observed_at < 3600
        }
        active_wallets = {}
        wall_now = datetime.now(UTC).timestamp()
        for mint, rows in self._recent_wallets.items():
            recent = [row for row in rows if wall_now - row[0] <= 5]
            if recent:
                active_wallets[mint] = recent
        self._recent_wallets = active_wallets

    async def restore_open_position_subscriptions(self) -> None:
        if not self.pin_token:
            return
        async with SessionFactory() as session:
            mints = (
                (await session.execute(select(Position.mint).where(Position.state == "open")))
                .scalars()
                .all()
            )
        open_mints = set(mints)
        for mint in self._pinned_mints - open_mints:
            if self.unpin_token:
                self.unpin_token(mint)
        self._pinned_mints.intersection_update(open_mints)
        for mint in mints:
            if mint not in self._pinned_mints:
                await self.pin_token(mint)
                self._pinned_mints.add(mint)

    async def restore_market_windows(self, max_events: int = 20_000) -> int:
        """Rebuild recent momentum from durable source events after a restart."""
        market_intelligence.clear()
        cutoff = datetime.now(UTC) - timedelta(seconds=market_intelligence.WINDOW_SECONDS)
        async with SessionFactory() as session:
            events = (
                (
                    await session.execute(
                        select(ChainEvent)
                        .where(ChainEvent.mint.is_not(None), ChainEvent.observed_at >= cutoff)
                        .order_by(ChainEvent.observed_at.desc(), ChainEvent.id.desc())
                        .limit(max_events)
                    )
                )
                .scalars()
                .all()
            )
        events.reverse()
        for event in events:
            event_time = event.observed_at
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=UTC)
            market_intelligence.observe(
                {**(event.payload or {}), "mint": event.mint}, observed_at=event_time
            )
        return len(events)

    async def monitor_open_positions_once(self) -> dict[str, Any]:
        """Mark paper positions only from a matching, recent provider price observation."""
        now = datetime.now(UTC)
        cycle_failures = 0
        checked = 0
        actions: list[dict[str, Any]] = []
        if not self.settings.position_monitor_enabled:
            self.position_monitor_status.update(
                {"enabled": False, "healthy": None, "last_cycle_at": now.isoformat()}
            )
            return {"checked": 0, "failures": 0, "actions": []}

        async with SessionFactory() as session:
            positions = (
                (
                    await session.execute(
                        select(Position)
                        .where(Position.mode == "paper", Position.state == "open")
                        .order_by(Position.opened_at)
                        .limit(100)
                    )
                )
                .scalars()
                .all()
            )
            for position in positions:
                checked += 1
                try:
                    market = await self.risk.dexscreener.token_market(position.mint)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("Paper position price poll failed (%s)", type(exc).__name__)
                    cycle_failures += 1
                    continue
                valid_market = isinstance(market, dict)
                observed_at = (
                    _datetime_from_iso(market.get("observed_at")) if valid_market else None
                )
                age_seconds = (now - observed_at).total_seconds() if observed_at else None
                price = _number(market.get("price_sol_estimate")) if valid_market else None
                if (
                    not valid_market
                    or market.get("mint") != position.mint
                    or observed_at is None
                    or age_seconds is None
                    or age_seconds < -5
                    or age_seconds > self.settings.max_market_data_age_s
                    or price is None
                ):
                    cycle_failures += 1
                    continue

                token = await session.scalar(select(Token).where(Token.mint == position.mint))
                if token is None:
                    token = Token(mint=position.mint)
                liquidity = _observed_liquidity(
                    {"liquiditySol": market.get("liquidity_sol_estimate")}
                )
                if liquidity is not None:
                    token.liquidity_sol = liquidity
                    token.liquidity_observed_at = observed_at
                actions.extend(await self.trader.mark_and_manage(session, token, price))
                fingerprint = hashlib.sha256(
                    f"position-mark:{position.id}:{observed_at.isoformat()}:{price:.16g}".encode()
                ).hexdigest()
                session.add(
                    TokenObservation(
                        mint=position.mint,
                        event_fingerprint=fingerprint,
                        source="DexScreener position monitor",
                        event_type="position_mark",
                        observed_at=observed_at,
                        source_timestamp=None,
                        source_timestamp_field=None,
                        verification="provider_observed",
                        confidence=None,
                        confidence_basis=(
                            "Market snapshot received from provider; upstream snapshot timestamp and coverage are not supplied."
                        ),
                        field_status={
                            "price_sol_estimate": "available",
                            "liquidity_sol_estimate": (
                                "available" if liquidity is not None else "unavailable"
                            ),
                            "source_timestamp": "unavailable",
                        },
                        observed_values={
                            "price_sol_estimate": price,
                            "liquidity_sol_estimate": liquidity,
                            "pair_address": market.get("pair_address"),
                        },
                        derived_metrics={
                            "market_age_seconds_at_poll": max(0.0, age_seconds),
                            "price_semantics": "USD pair price converted to SOL estimate",
                            "upstream_source_timestamp_available": False,
                        },
                    )
                )
                await session.commit()

        previous_failures = int(self.position_monitor_status.get("consecutive_failures", 0))
        if cycle_failures:
            consecutive_failures = previous_failures + 1
            self.position_monitor_status.update(
                {
                    "healthy": False,
                    "last_cycle_at": now.isoformat(),
                    "last_error_type": "PositionMarketDataUnavailable",
                    "consecutive_failures": consecutive_failures,
                    "positions_checked": checked,
                    "last_cycle_failures": cycle_failures,
                }
            )
            if consecutive_failures >= 3:
                await set_paused(True, "position_monitor_three_consecutive_data_failures")
                if self.notify:
                    try:
                        await self.notify(
                            "Paper entries paused after three consecutive position-monitor data failures. Check DexScreener/provider health before manually resuming.",
                            dedupe_key="position-monitor:outage",
                        )
                    except Exception as exc:
                        logger.warning(
                            "Position monitor outage alert failed (%s)", type(exc).__name__
                        )
        else:
            self.position_monitor_status.update(
                {
                    "healthy": True,
                    "last_cycle_at": now.isoformat(),
                    "last_success_at": now.isoformat()
                    if checked
                    else self.position_monitor_status.get("last_success_at"),
                    "last_error_type": None,
                    "consecutive_failures": 0,
                    "positions_checked": checked,
                    "last_cycle_failures": 0,
                }
            )
        if self.notify:
            for action in actions:
                if action.get("action") in {"closed", "partially_closed", "exit_failed"}:
                    try:
                        await self.notify(
                            f"[PAPER ONLY — {'PAPER EXIT' if action.get('action') in {'closed', 'partially_closed'} else 'EXIT WARNING'}] {action.get('mint', 'unknown')} | reason={action.get('reason', 'unknown')} | realized P/L={action.get('pnl_sol', 'unknown')} SOL",
                            dedupe_key=f"paper-position:{action.get('position_id', action.get('mint'))}:{action.get('action')}:{action.get('reason')}",
                        )
                    except Exception as exc:
                        logger.warning("Paper position alert failed (%s)", type(exc).__name__)
        return {"checked": checked, "failures": cycle_failures, "actions": actions}

    async def _record_repeat_launch(self, session: AsyncSession, creator: str, mint: str) -> None:
        previous = await session.scalar(
            select(Token.id).where(Token.creator == creator, Token.mint != mint).limit(1)
        )
        if not previous:
            return
        session.add(
            DeveloperEvidence(
                creator=creator,
                evidence_key=f"observed-launch:{mint}",
                category="observed_pattern",
                summary="Creator address has at least one other observed token launch; this is not an adverse finding.",
                source="HAISE observed event database",
                confidence=0.99,
            )
        )

    async def _record_wallet_trade(
        self, session: AsyncSession, raw: dict[str, Any], mint: str, wallet: str
    ) -> None:
        if not wallet:
            return
        tracked = await session.get(TrackedWallet, wallet)
        if wallet not in self.settings.wallet_addresses and tracked is None:
            # Only configured or explicitly watched wallets get durable histories.
            return
        if not tracked:
            tracked = TrackedWallet(address=wallet)
            session.add(tracked)
            await session.flush()
        side = _text(raw.get("txType") or raw.get("type")).lower()
        token_amount = _number(raw.get("tokenAmount"))
        sol_amount = _number(raw.get("solAmount"))
        if not token_amount or not sol_amount:
            return
        lots = dict(tracked.open_lots or {})
        mint_lots = list(lots.get(mint, []))
        if "buy" in side:
            mint_lots.append(
                {
                    "tokens": token_amount,
                    "cost_sol": sol_amount,
                    "entry_market_cap_sol": _number(raw.get("marketCapSol")),
                    "time": datetime.now(UTC).isoformat(),
                }
            )
            tracked.buy_count += 1
        elif "sell" in side:
            tracked.sell_count += 1
            remain = token_amount
            basis = 0.0
            entry_market_cap_weighted = 0.0
            entry_market_cap_amount = 0.0
            opened_at = None
            while remain > 1e-12 and mint_lots:
                lot = mint_lots[0]
                available = float(lot["tokens"])
                matched = min(remain, available)
                fraction = matched / available
                basis += float(lot["cost_sol"]) * fraction
                if lot.get("entry_market_cap_sol") is not None:
                    entry_market_cap_weighted += float(lot["entry_market_cap_sol"]) * matched
                    entry_market_cap_amount += matched
                opened_at = opened_at or lot.get("time")
                remain -= matched
                lot["tokens"] = available - matched
                lot["cost_sol"] = float(lot["cost_sol"]) * (1 - fraction)
                if float(lot["tokens"]) <= 1e-12:
                    mint_lots.pop(0)
            matched = token_amount - remain
            if matched > 0:
                proceeds = sol_amount * matched / token_amount
                fee = (_number(raw.get("feeSol")) or 0.0) * matched / token_amount
                pnl = proceeds - basis - fee
                closed = list(tracked.closed_trades or [])
                entry_market_cap = (
                    entry_market_cap_weighted / entry_market_cap_amount
                    if entry_market_cap_amount
                    else None
                )
                hold_seconds = None
                if opened_at:
                    try:
                        opened = datetime.fromisoformat(opened_at)
                        hold_seconds = max(0.0, (datetime.now(UTC) - opened).total_seconds())
                    except ValueError:
                        pass
                closed.append(
                    {
                        "mint": mint,
                        "pnl_sol": pnl,
                        "cost_basis_sol": basis,
                        "gross_proceeds_sol": proceeds,
                        "fee_sol": fee if fee else None,
                        "entry_market_cap_sol": entry_market_cap,
                        "closed_at": datetime.now(UTC).isoformat(),
                        "entry_at": opened_at,
                    }
                )
                tracked.closed_trades = closed[-1000:]
                tracked.realized_pnl_sol += pnl
                tracked.estimated_fees_sol += fee
                tracked.realized_peak_sol = max(tracked.realized_peak_sol, tracked.realized_pnl_sol)
                tracked.observed_max_drawdown_sol = max(
                    tracked.observed_max_drawdown_sol,
                    tracked.realized_peak_sol - tracked.realized_pnl_sol,
                )
                if hold_seconds is not None:
                    tracked.total_holding_seconds += hold_seconds
                    tracked.holding_trade_count += 1
                if entry_market_cap is not None:
                    tracked.entry_market_cap_sum_sol += entry_market_cap
                    tracked.entry_market_cap_count += 1
                if pnl > 0:
                    tracked.wins += 1
                    tracked.gross_profit_sol += pnl
                else:
                    tracked.losses += 1
                    tracked.gross_loss_sol += abs(pnl)
        lots[mint] = mint_lots
        tracked.open_lots = lots

    async def _record_wallet_associations(
        self, session: AsyncSession, raw: dict[str, Any], mint: str, wallet: str
    ) -> None:
        side = _text(raw.get("txType") or raw.get("type")).lower()
        if not wallet or "buy" not in side:
            return
        now = datetime.now(UTC).timestamp()
        slot = _integer(raw.get("slot"))
        recent = self._recent_wallets.setdefault(mint, [])
        recent[:] = [row for row in recent if now - row[0] <= 5]
        for _, other_wallet, _, other_slot in recent:
            if other_wallet == wallet:
                continue
            a, b = sorted((wallet, other_wallet))
            association = await session.scalar(
                select(WalletAssociation).where(
                    WalletAssociation.wallet_a == a, WalletAssociation.wallet_b == b
                )
            )
            if not association:
                association = WalletAssociation(wallet_a=a, wallet_b=b)
                session.add(association)
                await session.flush()
            association.co_trade_count += 1
            shared = set(association.shared_mints or [])
            shared.add(mint)
            association.shared_mints = sorted(shared)
            if slot is not None and slot == other_slot:
                association.same_slot_count += 1
            association.last_observed_at = datetime.now(UTC)
            # Co-activity alone is weak evidence; cap this label well below an
            # adverse classification and never add it to the kill list.
            association.confidence = min(0.25, 0.05 + 0.02 * len(shared))
        recent.append((now, wallet, mint, slot))


def _event_type(raw: dict[str, Any]) -> str:
    tx_type = _text(raw.get("txType") or raw.get("type")).lower()
    if "migration" in tx_type or raw.get("oldPool") or raw.get("newPool"):
        return "migration"
    if "buy" in tx_type:
        return "buy"
    if "sell" in tx_type:
        return "sell"
    if raw.get("name") or raw.get("symbol") or raw.get("uri"):
        return "create"
    return tx_type or "market_event"


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _cooldown_remaining_seconds(
    last_entry_at: datetime | None, now: datetime, cooldown_seconds: int
) -> int:
    if last_entry_at is None or cooldown_seconds <= 0:
        return 0
    last_entry_at = _as_utc(last_entry_at)
    now = _as_utc(now) or datetime.now(UTC)
    elapsed = (now - last_entry_at).total_seconds()
    if elapsed < 0:
        return cooldown_seconds
    return max(0, math.ceil(cooldown_seconds - elapsed))


def _fingerprint(raw: dict[str, Any], event_type: str, mint: str) -> str:
    canonical = json.dumps(
        {key: value for key, value in raw.items() if key != "_haise_received_at"},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    signature = _text(raw.get("signature"))
    identity = "|".join(
        (
            signature,
            event_type,
            mint,
            _text(raw.get("traderPublicKey")),
            _text(raw.get("slot")),
            _text(raw.get("solAmount")),
            _text(raw.get("tokenAmount")),
        )
    )
    return hashlib.sha256((identity if signature else canonical).encode()).hexdigest()


def _ingested_at(raw: dict[str, Any]) -> datetime:
    received_at = raw.get("_haise_received_at")
    if received_at is not None:
        try:
            value = datetime.fromisoformat(str(received_at).replace("Z", "+00:00"))
            return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        except ValueError:
            pass
    return datetime.now(UTC)


def _text(value: Any) -> str:
    return str(value).strip() if value is not None else ""


def _number(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) and number > 0 else None
    except (TypeError, ValueError):
        return None


def _observed_liquidity(raw: dict[str, Any]) -> float | None:
    value = raw.get("liquiditySol")
    if value is None:
        value = raw.get("poolLiquiditySol")
    try:
        amount = float(value)
        return amount if math.isfinite(amount) and amount >= 0 else None
    except (TypeError, ValueError):
        return None


def _datetime_from_iso(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _integer(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _source_timestamp(raw: dict[str, Any]) -> tuple[datetime | None, str | None]:
    """Parse only explicit event-time fields; never substitute ingestion time."""
    for key in ("timestamp", "blockTime", "createdAt", "created_at", "creationTime"):
        value = raw.get(key)
        if value is None:
            continue
        parsed: datetime | None = None
        try:
            if isinstance(value, (int, float)) or str(value).strip().replace(".", "", 1).isdigit():
                seconds = float(value)
                if seconds > 1e12:
                    seconds /= 1000
                if seconds > 0:
                    parsed = datetime.fromtimestamp(seconds, UTC)
            else:
                parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=UTC)
                parsed = parsed.astimezone(UTC)
        except (ValueError, TypeError, OverflowError, OSError):
            continue
        if parsed is not None:
            return parsed, key
    return None, None


def _source_creation_timestamp(raw: dict[str, Any], event_type: str) -> datetime | None:
    keys = ["createdAt", "created_at", "creationTime"]
    if event_type == "create":
        keys.extend(("timestamp", "blockTime"))
    for key in keys:
        value = raw.get(key)
        if value is None:
            continue
        parsed: datetime | None = None
        try:
            numeric_string = str(value).strip().replace(".", "", 1).isdigit()
            if isinstance(value, (int, float)) or numeric_string:
                seconds = float(value)
                if seconds > 1e12:
                    seconds /= 1000
                if seconds > 0:
                    parsed = datetime.fromtimestamp(seconds, UTC)
            else:
                parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=UTC)
                parsed = parsed.astimezone(UTC)
        except (ValueError, TypeError, OverflowError, OSError):
            continue
        if parsed is not None:
            return parsed
    return None


def _observation_field_status(raw: dict[str, Any], event_type: str = "") -> dict[str, Any]:
    aliases: dict[str, tuple[str, ...]] = {
        "mint": ("mint",),
        "name": ("name",),
        "symbol": ("symbol",),
        "creator_wallet": ("creator", "creatorPublicKey"),
        "creation_time": (
            ("timestamp", "blockTime", "createdAt", "created_at", "creationTime")
            if event_type == "create"
            else ("createdAt", "created_at", "creationTime")
        ),
        "metadata_uri": ("uri",),
        "market_cap_sol": ("marketCapSol",),
        "liquidity_sol": ("liquiditySol", "poolLiquiditySol"),
        "pool": ("pool",),
        "pool_address": ("poolAddress", "poolKey", "amm"),
        "bonding_curve": ("bondingCurveKey", "bondingCurve"),
        "transaction_side": ("txType", "type"),
        "trader_wallet": ("traderPublicKey", "user"),
        "sol_amount": ("solAmount",),
        "token_amount": ("tokenAmount",),
        "signature": ("signature",),
        "slot": ("slot",),
        "virtual_curve_reserves": ("vSolInBondingCurve", "vTokensInBondingCurve"),
    }
    result = {}
    for field, keys in aliases.items():
        value = next(
            (raw[key] for key in keys if key in raw and raw[key] is not None and raw[key] != ""),
            None,
        )
        result[field] = {
            "status": "source_observed" if value is not None else "unavailable",
            "source": "PumpPortal WebSocket",
            "chain_verified": False,
        }
    return result


def _observation_values(raw: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "mint",
        "name",
        "symbol",
        "creator",
        "creatorPublicKey",
        "uri",
        "marketCapSol",
        "liquiditySol",
        "poolLiquiditySol",
        "pool",
        "poolAddress",
        "poolKey",
        "amm",
        "bondingCurveKey",
        "bondingCurve",
        "txType",
        "type",
        "traderPublicKey",
        "user",
        "solAmount",
        "tokenAmount",
        "signature",
        "slot",
        "timestamp",
        "blockTime",
        "createdAt",
        "created_at",
        "creationTime",
        "vSolInBondingCurve",
        "vTokensInBondingCurve",
        "initialBuy",
    )
    return {key: raw[key] for key in keys if key in raw}


def token_view(token: Token, stale_after_seconds: int = 90) -> dict[str, Any]:
    last_event_at = token.last_event_at
    if last_event_at.tzinfo is None:
        last_event_at = last_event_at.replace(tzinfo=UTC)
    event_age_seconds = max(0.0, (datetime.now(UTC) - last_event_at).total_seconds())
    risk_evidence = token.risk_evidence if isinstance(token.risk_evidence, dict) else {}
    return {
        "id": token.id,
        "mint": token.mint,
        "name": token.name,
        "symbol": token.symbol,
        "creator": token.creator,
        "record_created_at": token.created_at,
        "last_event_at": last_event_at,
        "event_age_seconds": event_age_seconds,
        "event_data_stale": event_age_seconds > stale_after_seconds,
        "bonding_curve_address": token.bonding_curve_address,
        "pool": token.pool,
        "pool_address": token.pool_address,
        "migrated": token.migrated,
        "market_cap_sol": token.market_cap_sol,
        "market_cap_observed_at": token.market_cap_observed_at,
        "liquidity_sol": token.liquidity_sol,
        "liquidity_observed_at": token.liquidity_observed_at,
        "buy_count": token.buy_count,
        "sell_count": token.sell_count,
        "unique_buyers": token.unique_buyers,
        "last_trade_price_sol": token.last_trade_price_sol,
        "score": token.score,
        "score_kind": "evidence-weighted deterministic ranking; not a probability or expected return",
        "risk_state": token.risk_state,
        "risk_classification": risk_evidence.get("risk_classification", "UNKNOWN"),
        "risk_score": risk_evidence.get("risk_score", 100),
        "risk_evidence": token.risk_evidence,
        "status": token.status,
    }
