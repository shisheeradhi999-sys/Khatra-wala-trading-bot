from __future__ import annotations

import asyncio
import copy
import hashlib
import hmac
import json
import logging
import math
import os
import re
import signal
import time
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import httpx
from fastapi import (
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import case, desc, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from haise_hunter import mature_research, ml_runtime
from haise_hunter.analytics import paper_performance
from haise_hunter.backtesting import HistoricalBacktester, snapshots_from_observations
from haise_hunter.bus import event_bus
from haise_hunter.candles import (
    analyze_candles,
    parse_geckoterminal_candles,
)
from haise_hunter.config import PUBLIC_SOLANA_RPC_URL, TELEGRAM_ALERT_CATEGORIES, get_settings
from haise_hunter.control import (
    get_flag,
    get_value,
    initialize_controls,
    resolve_reconciliation,
    set_flag,
    set_paused,
)
from haise_hunter.control_auth import ControlTokenResolver
from haise_hunter.crawler import PumpPortalCrawler
from haise_hunter.database import (
    SessionFactory,
    close_database,
    database_file_identity,
    database_instance_lock,
    get_session,
    initialize_database,
)
from haise_hunter.engine import HunterEngine, token_view
from haise_hunter.j7_session import SESSION_PATH, J7SessionStore
from haise_hunter.market import aggregate_trade_events
from haise_hunter.market_candles import GeckoTerminalClient
from haise_hunter.models import (
    ChainEvent,
    DeveloperEvidence,
    KillEntity,
    KillReviewAudit,
    PortfolioLedger,
    Position,
    PositionFill,
    ResearchPortfolioPosition,
    ShadowResearchEpisode,
    ShadowResearchMark,
    SystemState,
    Token,
    TokenObservation,
    TrackedWallet,
    TradeOrder,
    WalletAssociation,
)
from haise_hunter.narrative import (
    NarrativeEngine,
    NarrativeStore,
)
from haise_hunter.narrative_paper import (
    LAMPORTS,
    NarrativePaperLedger,
    NarrativePaperService,
    format_narrative_paper_performance,
    quoted_route,
)
from haise_hunter.narrative_quote import NarrativeQuoteResearch
from haise_hunter.professional_research import (
    read_professional_knowledge,
    seed_professional_knowledge,
)
from haise_hunter.provider_health import provider_health
from haise_hunter.providers import (
    USDC_MINT,
    WSOL_MINT,
    DexScreenerClient,
    HeliusDasClient,
    JupiterQuoteClient,
)
from haise_hunter.pump_curve import PumpBondingCurveReader
from haise_hunter.pump_wallet_trade import confirmed_trade_actor, direct_pump_swap
from haise_hunter.quote_paper import assess_quote_round_trip
from haise_hunter.rate_limit import InMemoryRateLimitMiddleware
from haise_hunter.readiness import build_readiness_report
from haise_hunter.research import (
    RESEARCH_STATUS,
    capability_gap_counts,
    historical_replay_once,
    historical_strategy_replay_once,
    record_forward_research,
    research_candidates,
    research_correlations,
    research_missed_opportunities,
    research_rank_comparison,
    research_shortlist,
    research_strategy_comparison,
    research_summary,
    research_walk_forward_thresholds,
    shadow_research_loop,
)
from haise_hunter.research_portfolios import (
    EXPERIMENTAL_COHORT_LIMITS,
    apply_market_snapshot_to_research_portfolios,
    deliver_pending_portfolio_telegram_events,
    initialize_research_portfolios,
    portfolio_dashboard,
)
from haise_hunter.research_workers import evaluate_research_workers
from haise_hunter.risk import ReputationScorer
from haise_hunter.risk_audit import capability_matrix
from haise_hunter.rpc import SolanaHistoryReader
from haise_hunter.secure_config import ConfigurationWriteError, atomic_update_env_file
from haise_hunter.security_logging import configure_safe_logging
from haise_hunter.strategy import IndependentStrategyEngine, rank_opportunity
from haise_hunter.strategy_studio import (
    FEATURES as STRATEGY_STUDIO_FEATURES,
)
from haise_hunter.strategy_studio import (
    parse_hypothesis_text,
    run_independent_replay,
    validate_conditions,
)
from haise_hunter.telegram import TelegramControl

settings = get_settings()
logging.basicConfig(level=settings.log_level.upper())
configure_safe_logging(
    secret_values=(
        settings.api_control_token,
        settings.database_url,
        settings.pumpportal_api_key,
        settings.pumpportal_ws_url,
        settings.solana_rpc_url,
        settings.solana_rpc_fallback_urls,
        settings.helius_api_key,
        settings.ankr_api_key,
        settings.token_risk_provider_url,
        settings.token_risk_provider_api_key,
        settings.jupiter_api_key,
        settings.solana_keypair_json,
        settings.telegram_bot_token,
    ),
)
control_token_resolver = ControlTokenResolver(Path(settings.model_config.get("env_file") or ".env"))
_project_root = Path(__file__).resolve().parents[2]
_project_fingerprint = hashlib.sha256(str(_project_root).casefold().encode("utf-8")).hexdigest()[
    :16
]
_instance_id = uuid.uuid4().hex
_process_started_at = datetime.now(UTC)
FRONTEND_DIST = Path(__file__).parent / "static" / "app"
engine = HunterEngine(settings, event_bus)
pump_curve_reader = PumpBondingCurveReader(engine.risk.rpc)
event_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=20_000)
_studio_run_lock = asyncio.Lock()
_STUDIO_HYPOTHESIS_PREFIX = "studio_hyp_"
_STUDIO_EXPERIMENT_PREFIX = "studio_exp_"
_STUDIO_MAX_HYPOTHESES = 500
_STUDIO_RUNS_PER_UTC_DAY = 20
_STUDIO_OBSERVATION_LIMIT = 5_000
_STUDIO_RECENT_SAMPLE_FRACTION = 0.5


async def enqueue_event(raw: dict[str, Any]) -> None:
    raw.setdefault("_haise_received_at", datetime.now(UTC).isoformat())
    await event_queue.put(raw)


async def event_worker() -> None:
    while True:
        raw = await event_queue.get()
        try:
            await engine.handle_event(raw)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logging.error("Queued event processing failed (%s)", type(exc).__name__)
        finally:
            event_queue.task_done()


async def _cached_dashboard_analytics(
    key: str,
    build: Any,
    session: AsyncSession | None = None,
    *,
    background_build: Any = None,
    warming_value: dict[str, Any] | None = None,
) -> Any:
    """Coalesce expensive dashboard reads; live observations stay on uncached endpoints."""
    if session is not None and session.bind is not SessionFactory.kw.get("bind"):
        return await build()
    now_mono = time.monotonic()
    cached = _dashboard_analytics_cache.get(key)
    if cached:
        age = now_mono - cached[0]
        if age < _DASHBOARD_ANALYTICS_CACHE_TTL_S:
            return _dashboard_analytics_view(cached, now_mono)
        if background_build is not None:
            _schedule_dashboard_analytics_refresh(key, background_build)
            return _dashboard_analytics_view(cached, now_mono, stale=True)
    elif background_build is not None:
        _schedule_dashboard_analytics_refresh(key, background_build)
        return _dashboard_analytics_warming(warming_value or {})
    lock = _dashboard_analytics_locks.setdefault(key, asyncio.Lock())
    async with lock:
        now_mono = time.monotonic()
        cached = _dashboard_analytics_cache.get(key)
        if cached and now_mono - cached[0] < _DASHBOARD_ANALYTICS_CACHE_TTL_S:
            return _dashboard_analytics_view(cached, now_mono)
        if cached and background_build is not None:
            _schedule_dashboard_analytics_refresh(key, background_build)
            return _dashboard_analytics_view(cached, now_mono, stale=True)
        result = await build()
        _dashboard_analytics_cache[key] = (
            time.monotonic(),
            datetime.now(UTC).isoformat(),
            result,
        )
        return _dashboard_analytics_view(_dashboard_analytics_cache[key], time.monotonic())


def _schedule_dashboard_analytics_refresh(key: str, build: Any) -> None:
    task = _dashboard_analytics_refresh_tasks.get(key)
    if task is not None and not task.done():
        return

    async def refresh() -> None:
        try:
            async with _dashboard_analytics_refresh_semaphore:
                lock = _dashboard_analytics_locks.setdefault(key, asyncio.Lock())
                async with lock:
                    cached = _dashboard_analytics_cache.get(key)
                    if cached and time.monotonic() - cached[0] < _DASHBOARD_ANALYTICS_CACHE_TTL_S:
                        return
                    async with SessionFactory() as session:
                        result = await build(session)
                    _dashboard_analytics_cache[key] = (
                        time.monotonic(),
                        datetime.now(UTC).isoformat(),
                        result,
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logging.warning(
                "Dashboard analytics refresh failed for %s (%s)", key, type(exc).__name__
            )
        finally:
            if _dashboard_analytics_refresh_tasks.get(key) is asyncio.current_task():
                _dashboard_analytics_refresh_tasks.pop(key, None)

    _dashboard_analytics_refresh_tasks[key] = asyncio.create_task(
        refresh(), name=f"dashboard-analytics-{key}"
    )


def _dashboard_analytics_warming(value: dict[str, Any]) -> dict[str, Any]:
    result = copy.deepcopy(value)
    result["dashboard_cache"] = {
        "status": "warming",
        "generated_at": None,
        "age_seconds": None,
        "ttl_seconds": _DASHBOARD_ANALYTICS_CACHE_TTL_S,
    }
    return result


def _dashboard_analytics_view(
    cached: tuple[float, str, Any], now_mono: float, *, stale: bool = False
) -> Any:
    result = copy.deepcopy(cached[2])
    if isinstance(result, dict):
        result["dashboard_cache"] = {
            "status": "stale_refreshing" if stale else "fresh",
            "generated_at": cached[1],
            "age_seconds": round(max(0.0, now_mono - cached[0]), 3),
            "ttl_seconds": _DASHBOARD_ANALYTICS_CACHE_TTL_S,
        }
    return result


def _dashboard_analytics_health() -> dict[str, Any]:
    now = time.monotonic()
    status: dict[str, Any] = {}
    for key in set(_dashboard_analytics_cache) | set(_dashboard_analytics_refresh_tasks):
        cached = _dashboard_analytics_cache.get(key)
        age = max(0.0, now - cached[0]) if cached else None
        task = _dashboard_analytics_refresh_tasks.get(key)
        status[key] = {
            "state": "refreshing"
            if task is not None and not task.done()
            else "warming"
            if cached is None
            else "stale"
            if age is not None and age >= _DASHBOARD_ANALYTICS_CACHE_TTL_S
            else "fresh",
            "age_seconds": round(age, 3) if age is not None else None,
            "generated_at": cached[1] if cached else None,
        }
    return status


crawler = PumpPortalCrawler(settings, enqueue_event)
crawler_task = None
telegram = TelegramControl(settings)
telegram_task = None
worker_task = None
rpc_health_task = None
position_monitor_task = None
market_enrichment_task = None
wallet_monitor_task = None
telegram_provider_alert_task = None
telegram_daily_summary_task = None
telegram_hourly_summary_task = None
shadow_portfolio_notification_task = None
_shadow_portfolio_notification_status: dict[str, Any] = {
    "enabled": True,
    "running": False,
    "last_cycle_at": None,
    "last_error_type": None,
    "attempted": 0,
    "delivered": 0,
    "deferred_or_failed": 0,
}
shadow_research_task = None
historical_replay_task = None
narrative_task = None
quote_paper_research_task = None
narrative_engine: NarrativeEngine | None = None
_dashboard_analytics_cache: dict[str, tuple[float, str, Any]] = {}
_dashboard_analytics_locks: dict[str, asyncio.Lock] = {}
_dashboard_analytics_refresh_tasks: dict[str, asyncio.Task] = {}
_dashboard_analytics_refresh_semaphore = asyncio.Semaphore(1)
_DASHBOARD_ANALYTICS_CACHE_TTL_S = 45.0
history_reader = SolanaHistoryReader(engine.risk.rpc)
dexscreener_client = DexScreenerClient()
geckoterminal_client = GeckoTerminalClient()
_candle_collection_lock = asyncio.Lock()
jupiter_quote_client = JupiterQuoteClient(settings)
helius_das_client = HeliusDasClient(settings)
PROVIDER_HEALTH_PROBE_TIMEOUT_S = 10.0
PROVIDER_HEALTH_STALE_AFTER_S = {
    "solana_pump_rpc": 120.0,
    # The read-only probe loop sleeps 300 seconds and runs two bounded requests.
    # Two full cycles plus probe allowance distinguishes an expired observation
    # from the normal interval without carrying a stale green indefinitely.
    "dexscreener": 620.0,
    "jupiter": 620.0,
    "pump_curve_rpc": 620.0,
    # RugCheck has no periodic generic health endpoint; this is the age of the
    # last real cached-report request, not a promise about report freshness.
    "rugcheck": 900.0,
    # Public OHLCV sampling runs with market enrichment on a five-minute cadence.
    "geckoterminal": 900.0,
}
_event_loop_diagnostics: dict[str, Any] = {
    "last_lag_seconds": None,
    "last_checked_at": None,
    "max_lag_seconds_recent": None,
}
_market_enrichment_lock = asyncio.Lock()
_market_enrichment_status: dict[str, Any] = {
    "enabled": True,
    "last_cycle_at": None,
    "last_success_at": None,
    "last_error_type": None,
    "tokens_requested": 0,
    "tokens_with_pairs": 0,
    "tokens_without_indexed_pairs": 0,
}
_wallet_monitor_cursor = 0
_wallet_monitor_status: dict[str, Any] = {
    "configured": bool(settings.primary_rpc_url),
    "healthy": None,
    "last_cycle_at": None,
    "last_success_at": None,
    "last_error_type": None,
    "wallets_checked": 0,
    "transactions_persisted": 0,
}


async def event_loop_lag_monitor(interval_s: float = 1.0) -> None:
    """Record scheduling stalls without putting work on the health request path."""
    if interval_s <= 0:
        raise ValueError("event-loop monitor interval must be positive")
    loop = asyncio.get_running_loop()
    expected_tick = loop.time() + interval_s
    recent_lags: list[float] = []
    while True:
        await asyncio.sleep(max(0.0, expected_tick - loop.time()))
        now = loop.time()
        lag_s = max(0.0, now - expected_tick)
        recent_lags.append(lag_s)
        del recent_lags[:-60]
        _event_loop_diagnostics.update(
            {
                "last_lag_seconds": round(lag_s, 4),
                "last_checked_at": datetime.now(UTC).isoformat(),
                "max_lag_seconds_recent": round(max(recent_lags, default=0.0), 4),
            }
        )
        if lag_s >= 2.0:
            logging.error("Event loop scheduling lag detected: %.2fs", lag_s)
        expected_tick = now + interval_s


async def telegram_scanner_status() -> dict[str, Any]:
    return {
        "connected": crawler.connected,
        "ready": crawler.ready,
        "state": _crawler_state(),
        "persisted_token_event_count": crawler.persisted_token_event_count,
        "last_persisted_token_event_at": crawler.last_persisted_token_event_at,
        "queued_events": event_queue.qsize(),
        "subscriptions": len(crawler.token_subscriptions),
        "trade_stream_enabled": bool(
            settings.pumpportal_subscribe_trades and settings.pumpportal_api_key
        ),
        "position_monitor": engine.position_monitor_status,
    }


telegram.scanner_status = telegram_scanner_status


def _crawler_state() -> str:
    persisted = crawler.health().get("solana_rpc_discovery", {}).get("last_persisted_at")
    stamp = _parse_iso_datetime(persisted)
    if not crawler.ready and stamp and 0 <= (datetime.now(UTC) - stamp).total_seconds() <= 120:
        return "solana_rpc_fallback_discovering"
    if not crawler.connected:
        return "reconnecting"
    if not crawler.ready:
        return "connected_awaiting_persisted_event"
    return "receiving_and_persisting"


def _narrative_observation_values(
    observation: TokenObservation,
) -> tuple[float | None, float | None]:
    values = observation.observed_values if isinstance(observation.observed_values, dict) else {}
    field_status = observation.field_status if isinstance(observation.field_status, dict) else {}
    metrics = observation.derived_metrics if isinstance(observation.derived_metrics, dict) else {}
    pump_curve = metrics.get("pump_curve") or values.get("pump_curve")
    price = None
    direct_price = values.get("price_sol_estimate")
    if (
        values.get("status") == "observed"
        and isinstance(direct_price, int | float)
        and math.isfinite(direct_price)
        and direct_price > 0
        and field_status.get("price_sol_estimate") != "unavailable"
    ):
        price = float(direct_price)
    elif (
        isinstance(pump_curve, dict)
        and pump_curve.get("status") == "observed"
        and pump_curve.get("account_owner_verified") is True
        and pump_curve.get("mint_supply_crosscheck") == "exact_match"
        and pump_curve.get("sellability_verified") is False
    ):
        curve_price = pump_curve.get("price_sol_estimate")
        if isinstance(curve_price, int | float) and math.isfinite(curve_price) and curve_price > 0:
            price = float(curve_price)
    liquidity = None
    direct_liquidity = values.get("liquidity_sol_estimate")
    liquidity_kind = str(values.get("liquidity_kind") or "")
    if (
        values.get("status") == "observed"
        and not liquidity_kind.startswith("pump_curve_")
        and isinstance(direct_liquidity, int | float)
        and math.isfinite(direct_liquidity)
        and direct_liquidity >= 0
        and field_status.get("liquidity_sol_estimate") != "unavailable"
    ):
        liquidity = float(direct_liquidity)
    return price, liquidity


async def _narrative_market_provider(mints: list[str]) -> dict[str, dict[str, Any]]:
    bounded_mints = list(dict.fromkeys(mints))[:200]
    if not bounded_mints:
        return {}
    cutoff = datetime.now(UTC) - timedelta(minutes=3)
    async with SessionFactory() as session:
        rows = (
            (
                await session.execute(
                    select(TokenObservation)
                    .where(
                        TokenObservation.mint.in_(bounded_mints),
                        TokenObservation.event_type.in_(
                            ("market_snapshot", "buy", "sell", "create")
                        ),
                        TokenObservation.observed_at >= cutoff,
                    )
                    .order_by(desc(TokenObservation.observed_at))
                    .limit(5000)
                )
            )
            .scalars()
            .all()
        )
    markets: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row.mint in markets:
            continue
        price, liquidity = _narrative_observation_values(row)
        if price is None:
            continue
        markets[row.mint] = {
            "mint": row.mint,
            "price_sol": price,
            "liquidity_sol": liquidity,
            "observed_at": row.observed_at,
            "source": row.source,
        }
    return markets


async def _narrative_token_catalog(mints: list[str] | None = None) -> list[dict[str, Any]]:
    cutoff = datetime.now(UTC) - timedelta(days=7)
    async with SessionFactory() as session:
        rows = (
            await session.execute(
                select(
                    Token.mint,
                    Token.name,
                    Token.symbol,
                    Token.created_at,
                    Token.source_created_at,
                    Token.liquidity_sol,
                    Token.liquidity_observed_at,
                )
                .where(
                    Token.mint.in_(mints[:6])
                    if mints is not None
                    else Token.last_event_at >= cutoff
                )
                .order_by(desc(Token.last_event_at))
                .limit(6 if mints is not None else 5000)
            )
        ).all()
    return [
        {
            "mint": row.mint,
            "name": row.name,
            "symbol": row.symbol,
            "discovered_at": row.created_at,
            "source_created_at": row.source_created_at,
        }
        for row in rows
    ]


async def _narrative_global_block() -> bool:
    if settings.live_trading_enabled or not settings.paper_trading:
        return True
    return any(
        await asyncio.gather(
            *(
                get_flag(name)
                for name in ("paused", "killed", "reconcile_required", "consecutive_loss_shutdown")
            )
        )
    )


async def _narrative_paper_guards(mint: str, budget: int) -> str | None:
    if not _valid_mint(mint):
        return "invalid_mint"
    async with SessionFactory() as session:
        token = await session.scalar(select(Token).where(Token.mint == mint))
        if not token:
            return "contract_not_yet_discovered"
        if await session.scalar(
            select(Position.id).where(Position.mint == mint, Position.state == "open").limit(1)
        ):
            return "existing_strict_position_in_mint"
        if await _narrative_global_block():
            return "global_paper_gate_active"
        if not settings.token_risk_provider_url:
            return "mandatory_token_sellability_verifier_unconfigured"
        allowed, _ = await engine.trader.can_open(session, budget / LAMPORTS)
        if not allowed:
            return "existing_portfolio_risk_guard"
        market = await session.scalar(
            select(TokenObservation)
            .where(
                TokenObservation.mint == mint,
                TokenObservation.event_type == "market_snapshot",
            )
            .order_by(desc(TokenObservation.id))
            .limit(1)
        )
        try:
            evidence = await asyncio.wait_for(
                engine.risk.inspect(
                    session, token, market_metrics=_risk_metrics_from_market_snapshot(market)
                ),
                timeout=60,
            )
        finally:
            # The independent narrative lane does not change the production token row.
            await session.rollback()
        if (
            evidence.get("verified") is not True
            or evidence.get("blockers")
            or evidence.get("checks", {}).get("sellability") is not True
        ):
            return "mandatory_risk_or_sellability_rejected"
    return None


async def _narrative_route(input_mint: str, output_mint: str, amount: int):
    try:
        raw = await provider_health.measure(
            "jupiter", lambda: engine.risk.jupiter._quote(input_mint, output_mint, amount)
        )
    except httpx.HTTPError:
        raise RuntimeError("jupiter_quote_unavailable") from None
    return quoted_route(
        raw,
        input_mint,
        output_mint,
        amount,
        slippage_bps=settings.paper_slippage_bps,
        max_slippage_bps=settings.max_slippage_bps,
        observed_at=time.time(),
    )


async def _narrative_entry_blocked() -> bool:
    if await _narrative_global_block():
        return True
    async with SessionFactory() as session:
        allowed, _ = await engine.trader.can_open(session, narrative_paper.ledger.budget / LAMPORTS)
    return not allowed


async def _narrative_quote_blocked() -> bool:
    if settings.live_trading_enabled or not settings.paper_trading:
        return True
    paused, killed, reconcile = await asyncio.gather(
        get_flag("paused"), get_flag("killed"), get_flag("reconcile_required")
    )
    if killed or reconcile:
        return True
    return paused and await get_value("pause_reason", "unknown") != "graceful_shutdown"


async def _narrative_quote_guards(mint: str, _budget: int) -> str | None:
    if await _narrative_quote_blocked():
        return "quote_research_paused_or_reconciliation_required"
    if not _valid_mint(mint):
        return "invalid_mint"
    async with SessionFactory() as session:
        token = await session.scalar(select(Token).where(Token.mint == mint))
        if token is None:
            return "contract_not_yet_discovered"
        if token.risk_state not in {"unknown", "verified"}:
            return "existing_token_risk_block"
        local_risk: dict[str, Any] = {"blockers": [], "checks": {}}
        await engine.risk._check_kill_list(session, token, local_risk)
        if local_risk["blockers"]:
            return "confirmed_kill_list_match"
    return None


async def _narrative_paper_performance() -> str:
    if not narrative_paper.running:
        return ""
    summary = await asyncio.to_thread(narrative_paper.ledger.summary)
    message = "\n\n" + format_narrative_paper_performance(summary)
    if narrative_quote.service.running:
        quotes = await asyncio.to_thread(narrative_quote.service.ledger.summary)
        message += "\n\n" + format_narrative_paper_performance(quotes)
    return message


async def _narrative_telegram_report(command: str) -> str:
    report = await narrative_engine.command_report(command)
    if command in {"/socialstatus", "/narrativeedge"}:
        report += await _narrative_paper_performance()
    return report


narrative_store = NarrativeStore(_project_root / "data" / "narrative_intelligence.sqlite3")
narrative_paper = NarrativePaperService(
    NarrativePaperLedger(_project_root / "data" / "narrative_paper.sqlite3", settings),
    _narrative_paper_guards,
    lambda mint, amount: _narrative_route(WSOL_MINT, mint, amount),
    lambda mint, amount: _narrative_route(mint, WSOL_MINT, amount),
    telegram.notify,
    lambda: get_flag("killed"),
    _narrative_entry_blocked,
)
narrative_quote = NarrativeQuoteResearch(
    NarrativePaperService(
        NarrativePaperLedger(
            _project_root / "data" / "narrative_quotes.sqlite3", settings, quote_only=True
        ),
        _narrative_quote_guards,
        lambda mint, amount: _narrative_route(WSOL_MINT, mint, amount),
        lambda mint, amount: _narrative_route(mint, WSOL_MINT, amount),
        telegram.notify,
        lambda: get_flag("killed"),
        _narrative_quote_blocked,
    ),
    helius_das_client.asset_by_mint,
)


async def _on_narrative_market_persisted(raw: dict[str, Any]) -> None:
    await crawler.note_persisted_event(raw)
    narrative_quote.note_launch(raw)


narrative_engine = NarrativeEngine(
    narrative_store,
    token_catalog_provider=_narrative_token_catalog,
    token_market_provider=_narrative_market_provider,
    notify=telegram.notify,
    j7_access_token=(
        settings.j7tracker_access_token.get_secret_value()
        if settings.j7tracker_access_token
        else None
    ),
    j7_handles=tuple(settings.j7tracker_watched_handles.split(",")),
    j7_session_store=J7SessionStore() if SESSION_PATH.is_file() else None,
    paper_signal=narrative_paper.submit,
    paper_worker=narrative_paper.run,
    quote_signal=narrative_quote.note_social,
    quote_worker=narrative_quote.run,
    exact_catalog_provider=_narrative_token_catalog,
)
telegram.narrative_command_provider = _narrative_telegram_report


async def rpc_health_monitor() -> None:
    while True:
        try:
            states = await asyncio.wait_for(
                engine.risk.rpc.probe_all(),
                timeout=max(PROVIDER_HEALTH_PROBE_TIMEOUT_S, settings.rpc_request_timeout_s),
            )
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            logging.warning(
                "Solana RPC health probe cycle timed out after %.1fs",
                max(PROVIDER_HEALTH_PROBE_TIMEOUT_S, settings.rpc_request_timeout_s),
            )
        except Exception as exc:
            logging.warning("Solana RPC health probe cycle failed (%s)", type(exc).__name__)
        else:
            failed = [state["provider"] for state in states if state["healthy"] is False]
            if failed:
                logging.warning("Solana RPC provider health failure: %s", ", ".join(failed))
        await asyncio.sleep(settings.rpc_health_interval_s)


async def _bounded_provider_health_probe(name: str, operation: Any) -> None:
    """Run a read-only health probe with a hard deadline and secret-safe status."""
    started = time.monotonic()
    try:
        await asyncio.wait_for(operation(), timeout=PROVIDER_HEALTH_PROBE_TIMEOUT_S)
    except asyncio.CancelledError:
        raise
    except TimeoutError as exc:
        await provider_health.record(
            name,
            configured=True,
            healthy=False,
            latency_ms=(time.monotonic() - started) * 1000,
            error=exc,
            error_code="timeout",
        )
        logging.warning(
            "%s read-only health probe timed out after %.1fs",
            name,
            PROVIDER_HEALTH_PROBE_TIMEOUT_S,
        )
    except Exception as exc:
        # Adapters normally record their own failures; this log is a safe fallback.
        logging.warning("%s read-only health probe failed (%s)", name, type(exc).__name__)


async def market_provider_health_monitor() -> None:
    """Probe public market APIs with read-only SOL/USDC and wrapped-SOL requests."""
    while True:
        await _bounded_provider_health_probe(
            "dexscreener", lambda: dexscreener_client.token_market(WSOL_MINT)
        )
        await _bounded_provider_health_probe(
            "jupiter", lambda: jupiter_quote_client.round_trip(USDC_MINT)
        )
        snapshots = {p["name"]: p for p in provider_health.snapshot(PROVIDER_HEALTH_STALE_AFTER_S)}
        if settings.rugcheck_enabled and snapshots.get("rugcheck", {}).get("healthy") is not True:
            await _bounded_provider_health_probe(
                "rugcheck", lambda: engine.risk.rugcheck.inspect(USDC_MINT)
            )
        if settings.helius_api_key and snapshots.get("helius_das", {}).get("healthy") is not True:
            await _bounded_provider_health_probe(
                "helius_das",
                lambda: helius_das_client.assets_by_owner("11111111111111111111111111111111"),
            )
        await asyncio.sleep(300)


async def enrich_market_data_once(
    *, mint: str | None = None, limit: int = 30, force: bool = False
) -> dict[str, Any]:
    """Persist bounded, source-attributed DexScreener snapshots for recent tokens."""
    if not 1 <= limit <= 30:
        raise ValueError("DexScreener enrichment batch must be between 1 and 30")
    if _market_enrichment_lock.locked():
        return {"status": "busy", "requested": 0, "snapshots": []}
    async with _market_enrichment_lock:
        now = datetime.now(UTC)
        _market_enrichment_status["last_cycle_at"] = now.isoformat()
        async with SessionFactory() as session:
            token_query = select(Token)
            open_book_mints: list[str] = []
            if mint:
                token_query = token_query.where(Token.mint == mint)
            else:
                # Work on recent discoveries; historical rows remain queryable but
                # cannot monopolize the continuous live enrichment queue. Open
                # research positions are also refreshed until their simulated exit.
                open_book_mint_query = (
                    select(ResearchPortfolioPosition.mint)
                    .where(ResearchPortfolioPosition.state == "open")
                    .distinct()
                )
                token_query = token_query.where(
                    or_(
                        Token.last_event_at >= now - timedelta(hours=24),
                        Token.mint.in_(open_book_mint_query),
                    )
                )
            tokens = list(
                (
                    await session.execute(
                        token_query.order_by(desc(Token.last_event_at)).limit(5_000)
                    )
                )
                .scalars()
                .all()
            )
            if not mint:
                open_book_mints = list(
                    (
                        await session.execute(
                            select(ResearchPortfolioPosition.mint)
                            .where(ResearchPortfolioPosition.state == "open")
                            .distinct()
                        )
                    )
                    .scalars()
                    .all()
                )
                if open_book_mints:
                    open_book_tokens = list(
                        (
                            await session.execute(
                                select(Token).where(Token.mint.in_(open_book_mints))
                            )
                        )
                        .scalars()
                        .all()
                    )
                    tokens_by_mint = {row.mint: row for row in tokens}
                    tokens_by_mint.update({row.mint: row for row in open_book_tokens})
                    tokens = list(tokens_by_mint.values())
            if not tokens:
                _market_enrichment_status.update(
                    {
                        "tokens_requested": 0,
                        "tokens_with_pairs": 0,
                        "tokens_without_indexed_pairs": 0,
                    }
                )
                return {"status": "no_recent_tokens", "requested": 0, "snapshots": []}

            mints = [token.mint for token in tokens]
            snapshot_ids = (
                select(func.max(TokenObservation.id))
                .where(
                    TokenObservation.mint.in_(mints),
                    TokenObservation.event_type == "market_snapshot",
                )
                .group_by(TokenObservation.mint)
            )
            previous_snapshots = (
                (
                    await session.execute(
                        select(TokenObservation).where(TokenObservation.id.in_(snapshot_ids))
                    )
                )
                .scalars()
                .all()
            )
            previous_by_mint = {row.mint: row for row in previous_snapshots}
            eligible = []
            for token in tokens:
                previous = previous_by_mint.get(token.mint)
                if force or previous is None:
                    eligible.append(token)
                    continue
                last_observed = previous.observed_at
                if last_observed.tzinfo is None:
                    last_observed = last_observed.replace(tzinfo=UTC)
                values = (
                    previous.observed_values if isinstance(previous.observed_values, dict) else {}
                )
                refresh_after = 3600 if values.get("status") == "no_indexed_pool" else 300
                if (now - last_observed).total_seconds() >= refresh_after:
                    eligible.append(token)
            # Oldest eligible snapshot first keeps backfill fair; never let the
            # newest thirty tokens starve every other recent discovery.
            eligible.sort(
                key=lambda token: (
                    _as_utc(previous_by_mint[token.mint].observed_at)
                    if token.mint in previous_by_mint
                    else datetime.min.replace(tzinfo=UTC),
                    -_as_utc(token.last_event_at).timestamp(),
                )
            )
            open_book_mint_set = set(open_book_mints)
            priority = [token for token in eligible if token.mint in open_book_mint_set]
            general = [token for token in eligible if token.mint not in open_book_mint_set]
            selected = priority[:limit]
            selected.extend(general[: max(0, limit - len(selected))])
            if not selected:
                return {"status": "fresh_enough", "requested": 0, "snapshots": []}
            # Mint strings originate in public chain events. Reject malformed rows
            # independently so one bad event cannot block the whole provider batch.
            valid = [token for token in selected if _valid_mint(token.mint)]
            if not valid:
                return {"status": "no_valid_mints", "requested": 0, "snapshots": []}
            try:
                snapshots = await dexscreener_client.token_markets([token.mint for token in valid])
                await provider_health.record("dexscreener", configured=True, healthy=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logging.warning("DexScreener enrichment failed (%s)", type(exc).__name__)
                await provider_health.record(
                    "dexscreener", configured=True, healthy=False, error=exc
                )
                snapshots = {}
            curve_snapshots = await pump_curve_reader.observe_many(
                [token.mint for token in valid if not token.migrated]
            )
            curve_failures = [
                row
                for row in curve_snapshots.values()
                if str(row.get("reason", "")).startswith("rpc_unavailable")
            ]
            await provider_health.record(
                "pump_curve_rpc",
                configured=engine.risk.rpc.configured,
                healthy=engine.risk.rpc.configured and not curve_failures,
                error=(
                    RuntimeError("Pump bonding-curve state lookup failed")
                    if curve_failures
                    else None
                ),
            )

            # Provider calls can take seconds. Use the retrieval-complete time
            # for freshness, strategy evaluation, research marks and persistence.
            # Anchoring those values to the batch start makes valid provider
            # timestamps appear to be in the future and turns fresh evidence into
            # unavailable data.
            now = datetime.now(UTC)

            event_ids = (
                select(func.max(TokenObservation.id))
                .where(
                    TokenObservation.mint.in_([token.mint for token in valid]),
                    TokenObservation.event_type != "market_snapshot",
                )
                .group_by(TokenObservation.mint)
            )
            event_rows = (
                (
                    await session.execute(
                        select(TokenObservation).where(TokenObservation.id.in_(event_ids))
                    )
                )
                .scalars()
                .all()
            )
            latest_event_by_mint = {row.mint: row for row in event_rows}
            persisted = []
            with_pairs = 0
            without_pairs = 0
            for token in valid:
                snapshot = snapshots.get(token.mint)
                curve = curve_snapshots.get(token.mint)
                if (
                    not token.migrated
                    and isinstance(curve, dict)
                    and curve.get("status") == "observed"
                ):
                    snapshot = {
                        "source": curve["source"],
                        "observed_at": curve["observed_at"],
                        "mint": token.mint,
                        "status": "observed",
                        "price_sol_estimate": curve["price_sol_estimate"],
                        "market_cap_sol_estimate": curve["market_cap_sol_estimate"],
                        "liquidity_sol_estimate": curve["real_sol_reserve_sol"],
                        "liquidity_kind": "pump_curve_real_quote_reserve_not_dex_pool_liquidity",
                        "price_source_validation": curve["price_source_validation"],
                        "pump_curve": curve,
                    }
                if not isinstance(snapshot, dict):
                    snapshot = {
                        "source": "DexScreener tokens API",
                        "observed_at": now.isoformat(),
                        "mint": token.mint,
                        "status": "unavailable",
                        "reason": "Provider response omitted this requested mint.",
                    }
                if (
                    snapshot.get("status") == "observed"
                    and snapshot.get("source") == "DexScreener tokens API"
                ):
                    with_pairs += 1
                    token.name = token.name or snapshot.get("token_name")
                    token.symbol = token.symbol or snapshot.get("token_symbol")
                    token.pool_address = token.pool_address or snapshot.get("pair_address")
                    token.pool = token.pool or snapshot.get("dex_id")
                    liquidity_sol = _nonnegative_number(snapshot.get("liquidity_sol_estimate"))
                    if liquidity_sol is not None:
                        token.liquidity_sol = liquidity_sol
                        token.liquidity_observed_at = now
                    market_cap_usd = _nonnegative_number(snapshot.get("market_cap_usd"))
                    sol_price_usd = _positive_number(snapshot.get("sol_price_usd"))
                    if market_cap_usd is not None and sol_price_usd is not None:
                        token.market_cap_sol = market_cap_usd / sol_price_usd
                        token.market_cap_observed_at = now
                elif snapshot.get("status") == "observed" and snapshot.get("pump_curve"):
                    curve = snapshot["pump_curve"]
                    token.market_cap_sol = curve.get("market_cap_sol_estimate")
                    token.market_cap_observed_at = now
                else:
                    without_pairs += 1

                prior = latest_event_by_mint.get(token.mint)
                prior_metrics = (
                    prior.derived_metrics
                    if prior and isinstance(prior.derived_metrics, dict)
                    else {}
                )
                strategies = prior_metrics.get("strategies")
                if not isinstance(strategies, dict):
                    strategies = {}
                ranked_metrics = dict(prior_metrics)
                trade_stream_enabled = bool(
                    settings.pumpportal_subscribe_trades and settings.pumpportal_api_key
                )
                provider_metrics = _provider_strategy_metrics(
                    token,
                    snapshot,
                    previous_by_mint.get(token.mint),
                    now,
                    trade_stream_enabled=trade_stream_enabled,
                )
                prior_event_age = (
                    (now - _as_utc(prior.observed_at)).total_seconds()
                    if prior is not None
                    else None
                )
                if (
                    prior is not None
                    and prior.event_type in {"buy", "sell"}
                    and trade_stream_enabled
                    and prior_event_age is not None
                    and 0 <= prior_event_age <= settings.max_market_data_age_s
                ):
                    stream_metrics = (
                        prior.derived_metrics if isinstance(prior.derived_metrics, dict) else {}
                    )
                    for key in (
                        "volume_acceleration_ratio",
                        "volume_baseline_sol",
                        "recent_volume_sol",
                        "recent_unique_buyer_growth",
                        "recent_unique_seller_growth",
                        "buy_sell_ratio",
                        "trade_velocity_per_min",
                        "window_trade_count",
                        "window_unique_buyers",
                        "window_unique_sellers",
                    ):
                        if (
                            provider_metrics.get(key) is None
                            and stream_metrics.get(key) is not None
                        ):
                            provider_metrics[key] = stream_metrics[key]
                    provider_metrics["trade_stream_data_age_seconds"] = prior_event_age
                    provider_metrics["trade_stream_completeness"] = stream_metrics.get(
                        "trade_stream_completeness", "unknown_subscription_coverage"
                    )
                    provider_metrics["trade_stream_subscription_configured"] = (
                        settings.pumpportal_subscribe_trades
                    )
                if snapshot.get("pump_curve"):
                    provider_metrics["pump_curve"] = snapshot["pump_curve"]
                provider_metrics["price_trajectory"] = await _market_price_trajectory(
                    session, token.mint, snapshot, now
                )
                # Explicit None values must replace stale values from an earlier
                # provider or in-memory stream observation. Missing current evidence
                # stays missing; it must never inherit an old positive feature.
                ranked_metrics.update(provider_metrics)
                risk_evidence = (
                    token.risk_evidence if isinstance(token.risk_evidence, dict) else None
                )
                preliminary_opportunity = rank_opportunity(
                    token,
                    ranked_metrics,
                    settings,
                )
                strategies = engine.strategy_engine.evaluate_all(
                    token,
                    ranked_metrics,
                    risk_evidence=risk_evidence,
                    opportunity_score=preliminary_opportunity["score"],
                )
                opportunity = rank_opportunity(
                    token, ranked_metrics, settings, risk_evidence, strategies
                )
                ranked_metrics["opportunity_score"] = opportunity["score"]
                ranked_metrics["opportunity"] = opportunity
                ranked_metrics["market_snapshot"] = snapshot
                ranked_metrics["observed_at"] = now.isoformat()
                token.score = opportunity["score"]
                metrics = {
                    **prior_metrics,
                    **provider_metrics,
                    "provider_market_metrics": provider_metrics,
                    "market_snapshot": snapshot,
                    **(
                        {"pump_curve": snapshot["pump_curve"]} if snapshot.get("pump_curve") else {}
                    ),
                    "opportunity": opportunity,
                    "strategies": strategies,
                    "ranking_provenance": {
                        "market_liquidity": (
                            snapshot.get("liquidity_kind") or "DexScreener indexer snapshot"
                            if snapshot.get("liquidity_sol_estimate") is not None
                            else "unavailable"
                        ),
                        "trade_windows": "PumpPortal persisted events; incomplete when trade stream is disabled",
                        "unique_traders": "unavailable from this DexScreener endpoint",
                    },
                }
                await record_forward_research(
                    session,
                    token,
                    discovered_at=_as_utc(token.created_at),
                    observed_at=now,
                    event_type="market_snapshot",
                    trade_price_sol=snapshot.get("price_sol_estimate"),
                    liquidity_sol=snapshot.get("liquidity_sol_estimate"),
                    market_features=ranked_metrics,
                    strategies=strategies,
                    risk_evidence=risk_evidence,
                    selected_strategy=settings.paper_entry_strategy,
                    paused=await get_flag("paused"),
                    killed=await get_flag("killed"),
                    settings=settings,
                )
                if snapshot.get("status") == "observed":
                    await apply_market_snapshot_to_research_portfolios(session, snapshot, settings)
                fingerprint = hashlib.sha256(
                    f"dex-market:{token.mint}:{now.isoformat()}".encode()
                ).hexdigest()
                session.add(
                    TokenObservation(
                        mint=token.mint,
                        event_fingerprint=fingerprint,
                        source=str(snapshot.get("source") or "unknown market source"),
                        event_type="market_snapshot",
                        observed_at=now,
                        source_timestamp=now,
                        source_timestamp_field="retrieved_at",
                        verification="provider_observed",
                        confidence=None,
                        confidence_basis="Provider payload is timestamped at retrieval; data delay and indexer completeness are not independently calibrated.",
                        field_status=_market_field_status(snapshot),
                        observed_values=snapshot,
                        derived_metrics=metrics,
                    )
                )
                persisted.append(snapshot)
            await session.commit()
            _market_enrichment_status.update(
                {
                    "last_success_at": now.isoformat(),
                    "last_error_type": None,
                    "tokens_requested": len(valid),
                    "tokens_with_pairs": with_pairs,
                    "tokens_without_indexed_pairs": without_pairs,
                }
            )
            return {
                "status": "completed",
                "requested": len(valid),
                "tokens_with_pairs": with_pairs,
                "tokens_without_indexed_pairs": without_pairs,
                "snapshots": persisted,
                "observed_at": now.isoformat(),
            }


async def market_enrichment_loop(interval_s: float = 300.0) -> None:
    """Continuously enrich recent discoveries without blocking request handling."""
    while True:
        try:
            await asyncio.wait_for(enrich_market_data_once(), timeout=25.0)
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            _market_enrichment_status["last_error_type"] = "TimeoutError"
            logging.warning("DexScreener enrichment batch timed out")
        except Exception as exc:
            _market_enrichment_status["last_error_type"] = type(exc).__name__
            logging.warning("DexScreener enrichment batch failed (%s)", type(exc).__name__)
        try:
            await asyncio.wait_for(collect_market_candles_once(limit=2), timeout=45.0)
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            _candle_collection_status["last_error_type"] = "TimeoutError"
            logging.warning("GeckoTerminal candle collection batch timed out")
        except Exception as exc:
            _candle_collection_status["last_error_type"] = type(exc).__name__
            logging.warning("GeckoTerminal candle collection batch failed (%s)", type(exc).__name__)
        try:
            source = database_file_identity().get("path")
            if source:
                await asyncio.wait_for(
                    mature_research.collect(
                        Path(source),
                        dexscreener_client,
                        helius_das_client,
                        jupiter_quote_client,
                        engine.risk.rpc,
                    ),
                    timeout=80.0,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            mature_research.STATUS.update(
                state="cycle_incomplete", last_error_type=type(exc).__name__
            )
            logging.warning("Mature-token measurement cycle incomplete (%s)", type(exc).__name__)
        await asyncio.sleep(interval_s)


_candle_collection_status: dict[str, Any] = {
    "enabled": True,
    "provider": "GeckoTerminal public API v2",
    "timeframe": "1m",
    "interval_seconds": 300,
    "per_cycle_token_limit": 2,
    "last_cycle_at": None,
    "last_success_at": None,
    "tokens_requested": 0,
    "closed_candles_persisted": 0,
    "last_error_type": None,
}


async def collect_market_candles_once(*, limit: int = 2) -> dict[str, Any]:
    """Persist bounded completed 1m candles for recently active migrated DEX pools."""
    if not 1 <= limit <= 3:
        raise ValueError("Candle collection batch must be between one and three tokens")
    now = datetime.now(UTC)
    _candle_collection_status["last_cycle_at"] = now.isoformat()
    async with _candle_collection_lock:
        async with SessionFactory() as session:
            token_rows = (
                (
                    await session.execute(
                        select(Token)
                        .where(Token.migrated.is_(True), Token.pool_address.is_not(None))
                        .order_by(desc(Token.last_event_at), desc(Token.updated_at))
                        .limit(min(15, limit * 5))
                    )
                )
                .scalars()
                .all()
            )
            targets = [row.mint for row in token_rows]
        persisted = 0
        completed_tokens = 0
        errors = 0
        skipped = 0
        examined = 0
        for mint in targets:
            examined += 1
            try:
                async with SessionFactory() as session:
                    result = await _token_technical_snapshot(
                        session, mint, timeframe="1m", limit=100
                    )
                    persisted += int(result["new_candles_persisted"])
                    if result["bar_count"]:
                        completed_tokens += 1
            except asyncio.CancelledError:
                raise
            except HTTPException as exc:
                if exc.status_code == 404:
                    skipped += 1
                else:
                    errors += 1
                    _candle_collection_status["last_error_type"] = f"HTTP{exc.status_code}"
            except Exception as exc:
                errors += 1
                _candle_collection_status["last_error_type"] = type(exc).__name__
                logging.warning("OHLCV collection for one token failed (%s)", type(exc).__name__)
            if completed_tokens >= limit:
                break
        _candle_collection_status.update(
            {
                "last_success_at": datetime.now(UTC).isoformat()
                if targets and not errors
                else _candle_collection_status.get("last_success_at"),
                "tokens_requested": examined,
                "tokens_with_candles": completed_tokens,
                "closed_candles_persisted": persisted,
                "last_cycle_error_count": errors,
                "last_cycle_skipped_count": skipped,
                "last_error_type": None
                if errors == 0
                else _candle_collection_status.get("last_error_type"),
            }
        )
        return {
            "status": "completed"
            if completed_tokens and not errors
            else "no_eligible_pools"
            if not targets
            else "no_verified_candles"
            if not completed_tokens and not errors
            else "partial",
            "tokens_requested": examined,
            "tokens_with_candles": completed_tokens,
            "new_candles_persisted": persisted,
            "errors": errors,
            "skipped_without_current_pool": skipped,
        }


async def _token_technical_snapshot(
    session: AsyncSession,
    mint: str,
    *,
    timeframe: str,
    limit: int,
) -> dict[str, Any]:
    token = await session.scalar(select(Token).where(Token.mint == mint))
    if token is None:
        raise HTTPException(status_code=404, detail="Token was not found in persisted discoveries")

    market = await dexscreener_client.token_market(mint)
    if not isinstance(market, dict) or not market.get("pair_address"):
        raise HTTPException(
            status_code=404,
            detail="No current indexed DEX pair is available for this token; OHLCV cannot be verified.",
        )
    base = market.get("base_token") if isinstance(market.get("base_token"), dict) else {}
    quote = market.get("quote_token") if isinstance(market.get("quote_token"), dict) else {}
    if base.get("address") == mint:
        token_side = "base"
    elif quote.get("address") == mint:
        token_side = "quote"
    else:
        raise HTTPException(
            status_code=502,
            detail="The indexed pair did not identify the requested token as base or quote; chart rejected.",
        )

    try:
        provider_result = await geckoterminal_client.pool_ohlcv(
            str(market["pair_address"]), timeframe=timeframe, token_side=token_side, limit=limit
        )
        fetched_at = datetime.fromisoformat(provider_result["observed_at"].replace("Z", "+00:00"))
        candles = parse_geckoterminal_candles(
            {"data": {"attributes": {"ohlcv_list": provider_result["ohlcv_list"]}}},
            timeframe=timeframe,
            observed_at=fetched_at,
        )
    except asyncio.CancelledError:
        raise
    except (httpx.HTTPError, TimeoutError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"GeckoTerminal public OHLCV request failed ({type(exc).__name__}); retry after provider recovery.",
        ) from None
    except ValueError as exc:
        raise HTTPException(status_code=502, detail=f"OHLCV validation failed: {exc}") from None

    analysis = analyze_candles(candles, timeframe=timeframe, observed_at=fetched_at)
    new_count = await _persist_market_candles(
        session,
        mint=mint,
        pool_address=str(market["pair_address"]),
        timeframe=timeframe,
        candles=candles,
        analysis=analysis,
        observed_at=fetched_at,
    )
    return {
        "mint": mint,
        "pool_address": market["pair_address"],
        "venue": market.get("dex_id"),
        "market_pair_observed_at": market.get("observed_at"),
        "liquidity_usd_observation": market.get("liquidity_usd"),
        "liquidity_is_not_sellability_proof": True,
        "source": provider_result["source"],
        "source_url": provider_result["source_url"],
        "observed_at": fetched_at.isoformat(),
        "timeframe": timeframe,
        "price_currency": provider_result["currency"],
        "token_side": token_side,
        "bar_count": len(candles),
        "new_candles_persisted": new_count,
        "candles": [item.as_dict(timeframe) for item in candles],
        "analysis": analysis,
        "unsupported_timeframes": ["5s", "15s", "30s"],
    }


async def _persist_market_candles(
    session: AsyncSession,
    *,
    mint: str,
    pool_address: str,
    timeframe: str,
    candles: list[Any],
    analysis: dict[str, Any],
    observed_at: datetime,
) -> int:
    if not candles:
        return 0
    fingerprints = [
        hashlib.sha256(
            f"geckoterminal:{mint}:{pool_address}:{timeframe}:{candle.timestamp}".encode()
        ).hexdigest()
        for candle in candles
    ]
    latest_timestamp = candles[-1].timestamp
    summary_fingerprint = hashlib.sha256(
        f"technical-summary:{mint}:{timeframe}:{latest_timestamp}".encode()
    ).hexdigest()
    existing = set(
        (
            await session.execute(
                select(TokenObservation.event_fingerprint).where(
                    TokenObservation.event_fingerprint.in_([*fingerprints, summary_fingerprint])
                )
            )
        )
        .scalars()
        .all()
    )
    rows = []
    for fingerprint, candle in zip(fingerprints, candles, strict=True):
        if fingerprint in existing:
            continue
        rows.append(
            TokenObservation(
                mint=mint,
                event_fingerprint=fingerprint,
                source="GeckoTerminal public API v2",
                event_type="market_candle",
                observed_at=observed_at,
                source_timestamp=datetime.fromtimestamp(candle.timestamp, UTC),
                source_timestamp_field="OHLCV interval start; only completed bars persisted",
                verification="verified_source_observed",
                confidence=None,
                confidence_basis="Provider OHLCV record; source bar completion validated against observed_at.",
                field_status={"ohlcv": "observed", "timeframe": timeframe, "price_currency": "USD"},
                observed_values={"pool_address": pool_address, **candle.as_dict(timeframe)},
                derived_metrics={},
                risk_evidence=None,
            )
        )
    if summary_fingerprint not in existing:
        rows.append(
            TokenObservation(
                mint=mint,
                event_fingerprint=summary_fingerprint,
                source="HAISE deterministic technical analysis",
                event_type="technical_analysis_snapshot",
                observed_at=observed_at,
                source_timestamp=datetime.fromtimestamp(latest_timestamp, UTC),
                source_timestamp_field="latest completed OHLCV candle start",
                verification="derived_from_verified_source_observations",
                confidence=None,
                confidence_basis="Deterministic descriptive indicators; no calibrated outcome probability.",
                field_status={
                    "indicators": "computed_where_history_sufficient",
                    "patterns": "heuristic_checks_not_profit_predictions",
                    "source_bars": len(candles),
                },
                observed_values={"timeframe": timeframe, "pool_address": pool_address},
                derived_metrics=analysis,
                risk_evidence=None,
            )
        )
    if rows:
        session.add_all(rows)
        try:
            await session.commit()
        except Exception:
            await session.rollback()
            # An overlapping API request may have inserted the exact bars.
            # Read back to establish whether this batch is now fully persisted.
            now_existing = set(
                (
                    await session.execute(
                        select(TokenObservation.event_fingerprint).where(
                            TokenObservation.event_fingerprint.in_(fingerprints)
                        )
                    )
                )
                .scalars()
                .all()
            )
            if len(now_existing) < len(fingerprints):
                raise
            return 0
    return sum(1 for item in fingerprints if item not in existing)


async def poll_public_wallets_once(
    *, wallet_limit: int = 10, signature_limit: int = 5
) -> dict[str, Any]:
    """Poll bounded public-wallet activity using read-only confirmed Solana RPC."""
    global _wallet_monitor_cursor
    if not engine.risk.rpc.configured:
        return {"status": "rpc_not_configured", "wallets_checked": 0, "persisted": 0}
    if not 1 <= wallet_limit <= 25 or not 1 <= signature_limit <= 10:
        raise ValueError("Public wallet polling batch exceeds the configured bounds")
    discovered = await discover_creator_wallet_candidates()
    repeat_buyers_discovered = await discover_repeat_buyer_wallet_candidates()
    now = datetime.now(UTC)
    _wallet_monitor_status["last_cycle_at"] = now.isoformat()
    async with SessionFactory() as session:
        watch_rows = (
            await session.execute(select(TrackedWallet.address, TrackedWallet.watch_enabled))
        ).all()
    disabled_addresses = {address for address, enabled in watch_rows if not enabled}
    db_addresses = [address for address, enabled in watch_rows if enabled]
    configured_addresses = [
        address for address in settings.wallet_addresses if address not in disabled_addresses
    ]
    addresses = list(dict.fromkeys([*db_addresses, *configured_addresses]))[:500]
    if not addresses:
        _wallet_monitor_status.update(
            {
                "healthy": None,
                "wallets_checked": 0,
                "transactions_persisted": 0,
                "creator_candidates_discovered": discovered,
                "repeat_buyer_candidates_discovered": repeat_buyers_discovered,
            }
        )
        return {
            "status": "no_wallets_configured",
            "wallets_checked": 0,
            "persisted": 0,
            "creator_candidates_discovered": discovered,
            "repeat_buyer_candidates_discovered": repeat_buyers_discovered,
        }
    start = _wallet_monitor_cursor % len(addresses)
    batch = [
        addresses[(start + i) % len(addresses)] for i in range(min(wallet_limit, len(addresses)))
    ]
    _wallet_monitor_cursor = (start + len(batch)) % len(addresses)
    persisted = 0
    failures = 0
    for address in batch:
        try:
            signatures = await engine.risk.rpc.call_readonly(
                "getSignaturesForAddress",
                [address, {"limit": signature_limit, "commitment": "confirmed"}],
            )
            if not isinstance(signatures, list):
                raise ValueError("Signature history response has an invalid shape")
            for item in signatures[:signature_limit]:
                if not isinstance(item, dict):
                    continue
                signature = item.get("signature")
                if not isinstance(signature, str) or not signature:
                    continue
                fingerprint = hashlib.sha256(
                    f"wallet-activity:{address}:{signature}".encode()
                ).hexdigest()
                async with SessionFactory() as session:
                    already_stored = await session.scalar(
                        select(ChainEvent.id).where(ChainEvent.fingerprint == fingerprint)
                    )
                if already_stored:
                    continue
                transaction = await engine.risk.rpc.call_readonly(
                    "getTransaction",
                    [
                        signature,
                        {
                            "encoding": "jsonParsed",
                            "commitment": "confirmed",
                            "maxSupportedTransactionVersion": 1,
                        },
                    ],
                )
                payload = _wallet_activity_payload(address, item, transaction)
                block_time = item.get("blockTime")
                observed_at = (
                    datetime.fromtimestamp(block_time, UTC)
                    if isinstance(block_time, int) and block_time > 0
                    else now
                )
                async with SessionFactory() as session:
                    session.add(
                        ChainEvent(
                            fingerprint=fingerprint,
                            mint=None,
                            event_type="wallet_activity",
                            signature=signature,
                            observed_at=observed_at,
                            payload=payload,
                        )
                    )
                    tracked = await session.get(TrackedWallet, address)
                    if tracked is not None:
                        tracked.last_polled_at = now
                    await session.commit()
                persisted += 1
            async with SessionFactory() as session:
                tracked = await session.get(TrackedWallet, address)
                if tracked is not None:
                    tracked.last_polled_at = now
                    await session.commit()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failures += 1
            logging.warning("Public wallet history poll failed (%s)", type(exc).__name__)
    _wallet_monitor_status.update(
        {
            "healthy": failures == 0,
            "last_success_at": datetime.now(UTC).isoformat()
            if failures == 0
            else _wallet_monitor_status.get("last_success_at"),
            "last_error_type": None if failures == 0 else "provider_or_storage_error",
            "wallets_checked": len(batch),
            "transactions_persisted": persisted,
            "creator_candidates_discovered": discovered,
            "repeat_buyer_candidates_discovered": repeat_buyers_discovered,
        }
    )
    return {
        "status": "completed" if failures == 0 else "partial",
        "wallets_checked": len(batch),
        "persisted": persisted,
        "failures": failures,
        "creator_candidates_discovered": discovered,
        "repeat_buyer_candidates_discovered": repeat_buyers_discovered,
    }


async def discover_creator_wallet_candidates(
    *, max_candidates: int = 3, max_active_candidates: int = 20, lookback_hours: int = 24
) -> int:
    """Add a few recently observed token creators to the public RPC watchlist.

    This is source-attributed candidate discovery, not smart-money discovery or
    an accusation. Only creators attached to persisted token launch observations
    are eligible; old manually removed rows are never silently re-enabled.
    """
    if not 1 <= max_candidates <= 5 or not 1 <= max_active_candidates <= 50:
        raise ValueError("Creator wallet discovery exceeds its configured bounds")
    cutoff = datetime.now(UTC) - timedelta(hours=max(1, min(168, lookback_hours)))
    async with SessionFactory() as session:
        rows = (
            await session.execute(
                select(
                    Token.creator,
                    func.count(Token.id).label("launch_count"),
                    func.max(func.coalesce(Token.source_created_at, Token.created_at)).label(
                        "latest_launch_at"
                    ),
                )
                .where(
                    Token.creator.is_not(None),
                    func.coalesce(Token.source_created_at, Token.created_at) >= cutoff,
                )
                .group_by(Token.creator)
                .order_by(desc("launch_count"), desc("latest_launch_at"))
                .limit(100)
            )
        ).all()
        existing_rows = (
            await session.execute(
                select(
                    TrackedWallet.address,
                    TrackedWallet.watch_enabled,
                    TrackedWallet.discovery_source,
                )
            )
        ).all()
        existing = {address: (enabled, source) for address, enabled, source in existing_rows}
        active_auto = sum(
            1
            for _address, enabled, source in existing_rows
            if enabled and source == "token_creator_observation"
        )
        available = max(0, max_active_candidates - active_auto)
        additions = 0
        for creator, launch_count, latest_launch_at in rows:
            if additions >= min(max_candidates, available):
                break
            if not isinstance(creator, str) or not _valid_mint(creator):
                continue
            prior = existing.get(creator)
            if prior is not None:
                # A removed wallet stays removed; a manually watched wallet keeps
                # its manual provenance and is not counted as an auto candidate.
                continue
            session.add(
                TrackedWallet(
                    address=creator,
                    discovery_source="token_creator_observation",
                    discovery_evidence={
                        "source": "persisted PumpPortal token launch records",
                        "observed_launch_count_in_window": int(launch_count or 0),
                        "latest_observed_launch_at": (
                            latest_launch_at.isoformat()
                            if isinstance(latest_launch_at, datetime)
                            else None
                        ),
                        "window_hours": max(1, min(168, lookback_hours)),
                        "interpretation": "Public creator address candidate; not a smart-money or maliciousness finding.",
                    },
                    discovered_at=datetime.now(UTC),
                    watch_enabled=True,
                )
            )
            additions += 1
        if additions:
            await session.commit()
        return additions


async def discover_repeat_buyer_wallet_candidates(
    *,
    max_candidates: int = 2,
    max_active_candidates: int = 25,
    lookback_hours: int = 24,
    min_distinct_tokens: int = 3,
) -> int:
    """Watch repeat buyer observations as research leads, not smart-money labels.

    Candidate addresses must occur in PumpPortal buyer-wallet observations for
    at least three distinct recently observed mints. On-chain trade direction,
    realized P/L, wallet ownership relationships, and skill are not inferred.
    The combined automatic list is capped and a manually removed address stays
    disabled until explicitly re-added.
    """
    if (
        not 1 <= max_candidates <= 5
        or not 1 <= max_active_candidates <= 50
        or not 2 <= min_distinct_tokens <= 10
    ):
        raise ValueError("Repeat-buyer wallet discovery exceeds its configured bounds")
    window_hours = max(1, min(168, lookback_hours))
    cutoff = datetime.now(UTC) - timedelta(hours=window_hours)
    async with SessionFactory() as session:
        rows = (
            await session.execute(
                select(Token.mint, Token.buyer_wallets, Token.last_event_at)
                .where(Token.last_event_at >= cutoff)
                .order_by(desc(Token.last_event_at))
                .limit(2_000)
            )
        ).all()
        trade_rows = (
            await session.execute(
                select(ChainEvent.mint, ChainEvent.payload, ChainEvent.observed_at)
                .where(
                    ChainEvent.event_type == "confirmed_pump_trade",
                    ChainEvent.observed_at >= cutoff,
                )
                .order_by(desc(ChainEvent.observed_at))
                .limit(2_000)
            )
        ).all()
        rpc_buyers = [
            (mint, [payload["wallet_address"]], ts)
            for mint, payload, ts in trade_rows
            if isinstance(payload, dict)
            and payload.get("trade_direction") == "buy"
            and payload.get("creator_at_launch") is False
            and payload.get("wallet_address")
        ]
        existing_rows = (
            await session.execute(
                select(
                    TrackedWallet.address,
                    TrackedWallet.watch_enabled,
                    TrackedWallet.discovery_source,
                )
            )
        ).all()
        existing = {address: (enabled, source) for address, enabled, source in existing_rows}
        automatic_sources = {"token_creator_observation", "repeat_buyer_observation"}
        active_automatic = sum(
            1
            for _address, enabled, source in existing_rows
            if enabled and source in automatic_sources
        )
        available = max(0, max_active_candidates - active_automatic)
        observations: dict[str, dict[str, Any]] = {}
        for mint, buyer_wallets, observed_at in [*rows, *rpc_buyers]:
            if not isinstance(mint, str) or not _valid_mint(mint):
                continue
            if not isinstance(buyer_wallets, list):
                continue
            for address in buyer_wallets:
                if not isinstance(address, str) or not _valid_mint(address):
                    continue
                candidate = observations.setdefault(
                    address, {"mints": set(), "latest_observed_at": None}
                )
                candidate["mints"].add(mint)
                if observed_at and (
                    candidate["latest_observed_at"] is None
                    or observed_at > candidate["latest_observed_at"]
                ):
                    candidate["latest_observed_at"] = observed_at

        candidates = sorted(
            (
                (address, evidence)
                for address, evidence in observations.items()
                if len(evidence["mints"]) >= min_distinct_tokens and address not in existing
            ),
            key=lambda item: (-len(item[1]["mints"]), item[0]),
        )
        additions = 0
        for address, evidence in candidates[: min(max_candidates, available)]:
            latest = evidence["latest_observed_at"]
            session.add(
                TrackedWallet(
                    address=address,
                    discovery_source="repeat_buyer_observation",
                    discovery_evidence={
                        "source": "persisted PumpPortal buyer_wallets observations or confirmed Pump RPC trade events",
                        "distinct_mints_observed_in_window": len(evidence["mints"]),
                        "observed_mints_sample": sorted(evidence["mints"])[:10],
                        "latest_observed_at": latest.isoformat() if latest else None,
                        "window_hours": window_hours,
                        "interpretation": (
                            "Repeat buyer observation only; swap direction, wallet skill, realized P/L, "
                            "and common ownership are unverified."
                        ),
                    },
                    discovered_at=datetime.now(UTC),
                    watch_enabled=True,
                )
            )
            additions += 1
        if additions:
            await session.commit()
        return additions


def _wallet_activity_payload(
    address: str, signature_row: dict[str, Any], transaction: Any
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "wallet_address": address,
        "signature": signature_row.get("signature"),
        "slot": signature_row.get("slot"),
        "block_time": signature_row.get("blockTime"),
        "failed": bool(signature_row.get("err")),
        "transaction_available": isinstance(transaction, dict),
        "classification": "unclassified_balance_change",
        "trade_direction": "unknown",
        "token_balance_deltas": [],
        "sol_delta_lamports": None,
        "fee_lamports": None,
        "source": "Solana JSON-RPC getSignaturesForAddress/getTransaction",
        "interpretation": "Observed wallet balance changes only; this does not classify a swap or calculate realized P/L.",
    }
    if not isinstance(transaction, dict):
        return payload
    meta = transaction.get("meta") if isinstance(transaction.get("meta"), dict) else {}
    payload["failed"] = bool(meta.get("err") or payload["failed"])
    fee = meta.get("fee")
    payload["fee_lamports"] = fee if isinstance(fee, int) and fee >= 0 else None
    tx = transaction.get("transaction") if isinstance(transaction.get("transaction"), dict) else {}
    message = tx.get("message") if isinstance(tx.get("message"), dict) else {}
    keys = message.get("accountKeys") if isinstance(message.get("accountKeys"), list) else []
    wallet_index = None
    for index, key in enumerate(keys):
        pubkey = key.get("pubkey") if isinstance(key, dict) else key
        if pubkey == address:
            wallet_index = index
            break
    pre_balances = meta.get("preBalances") if isinstance(meta.get("preBalances"), list) else []
    post_balances = meta.get("postBalances") if isinstance(meta.get("postBalances"), list) else []
    if (
        wallet_index is not None
        and wallet_index < len(pre_balances)
        and wallet_index < len(post_balances)
    ):
        try:
            payload["sol_delta_lamports"] = int(post_balances[wallet_index]) - int(
                pre_balances[wallet_index]
            )
        except (TypeError, ValueError, OverflowError):
            pass
    balances: dict[str, dict[str, Any]] = {}
    for side, key in (("pre", "preTokenBalances"), ("post", "postTokenBalances")):
        rows = meta.get(key) if isinstance(meta.get(key), list) else []
        for row in rows:
            if not isinstance(row, dict) or row.get("owner") != address:
                continue
            mint = row.get("mint")
            if not isinstance(mint, str):
                continue
            amount = row.get("uiTokenAmount") or {}
            try:
                raw_amount = int((amount or {}).get("amount") or 0)
                decimals = int((amount or {}).get("decimals"))
            except (TypeError, ValueError, OverflowError):
                continue
            item = balances.setdefault(mint, {"pre_raw": 0, "post_raw": 0, "decimals": decimals})
            if item["decimals"] != decimals:
                continue
            item[f"{side}_raw"] += raw_amount
    deltas = []
    for mint, item in balances.items():
        delta = item["post_raw"] - item["pre_raw"]
        if delta:
            deltas.append(
                {
                    "mint": mint,
                    "raw_delta": str(delta),
                    "decimals": item["decimals"],
                    "direction": "increased" if delta > 0 else "decreased",
                }
            )
    payload["token_balance_deltas"] = deltas[:100]
    received = datetime.now(UTC)
    payload["rpc_received_at"] = received.isoformat()
    chain_time = payload.get("block_time")
    if isinstance(chain_time, int) and 0 < chain_time <= received.timestamp():
        payload["detection_latency_seconds"] = received.timestamp() - chain_time
    if not payload["failed"] and isinstance(payload.get("signature"), str):
        actor = confirmed_trade_actor(transaction, payload["signature"])
        if actor.get("wallet_address") == address:
            payload.update(actor)
        payload.update(direct_pump_swap(address, payload["signature"], transaction))
    return payload


async def public_wallet_monitor_loop(interval_s: float = 300.0) -> None:
    while True:
        try:
            await asyncio.wait_for(poll_public_wallets_once(), timeout=90.0)
            await asyncio.wait_for(sample_public_curve_trades(), timeout=25.0)
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            _wallet_monitor_status.update({"healthy": False, "last_error_type": "TimeoutError"})
            logging.warning("Public wallet monitor cycle timed out")
        except Exception as exc:
            _wallet_monitor_status.update({"healthy": False, "last_error_type": type(exc).__name__})
            logging.warning("Public wallet monitor cycle failed (%s)", type(exc).__name__)
        await asyncio.sleep(interval_s)


async def sample_public_curve_trades() -> int:
    """Sample one recently launched curve and at most two confirmed receipts per cycle."""
    from solders.pubkey import Pubkey

    from haise_hunter.pump_curve import PUMP_PROGRAM_ID

    rpc = engine.risk.rpc
    if not rpc.configured:
        return 0
    now = datetime.now(UTC)
    async with SessionFactory() as session:
        launch = (
            await session.execute(
                select(ChainEvent.mint, ChainEvent.payload)
                .where(
                    ChainEvent.event_type == "create",
                    ChainEvent.observed_at.between(
                        now - timedelta(minutes=5), now - timedelta(minutes=2)
                    ),
                )
                .order_by(desc(ChainEvent.observed_at))
                .limit(1)
            )
        ).first()
    if not launch or not _valid_mint(launch[0]):
        return 0
    mint, launch_payload = launch
    creator = (launch_payload or {}).get("traderPublicKey")
    curve, _ = Pubkey.find_program_address(
        [b"bonding-curve", bytes(Pubkey.from_string(mint))], Pubkey.from_string(PUMP_PROGRAM_ID)
    )
    signatures = await rpc.call_readonly(
        "getSignaturesForAddress", [str(curve), {"limit": 2, "commitment": "confirmed"}]
    )
    saved = 0
    for row in signatures if isinstance(signatures, list) else ():
        if (
            not isinstance(row, dict)
            or row.get("err") is not None
            or not isinstance(row.get("signature"), str)
        ):
            continue
        sig = row["signature"]
        fp = hashlib.sha256(f"confirmed-pump-trade:{sig}".encode()).hexdigest()
        async with SessionFactory() as session:
            if await session.scalar(select(ChainEvent.id).where(ChainEvent.fingerprint == fp)):
                continue
        tx = await rpc.call_readonly(
            "getTransaction",
            [
                sig,
                {
                    "encoding": "jsonParsed",
                    "commitment": "confirmed",
                    "maxSupportedTransactionVersion": 0,
                },
            ],
        )
        actor = confirmed_trade_actor(tx, sig) if isinstance(tx, dict) else {}
        if not actor or actor.get("mint") != mint or not isinstance(tx.get("blockTime"), int):
            continue
        received = datetime.now(UTC)
        chain_at = datetime.fromtimestamp(tx["blockTime"], UTC)
        if chain_at > received:
            continue
        actor.update(direct_pump_swap(actor["wallet_address"], sig, tx))
        actor.update(
            source="confirmed Solana RPC getTransaction",
            rpc_received_at=received.isoformat(),
            block_time=tx["blockTime"],
            detection_latency_seconds=(received - chain_at).total_seconds(),
            signature=sig,
            creator_at_launch=(actor["wallet_address"] == creator) if creator else None,
        )
        async with SessionFactory() as session:
            session.add(
                ChainEvent(
                    fingerprint=fp,
                    mint=mint,
                    event_type="confirmed_pump_trade",
                    signature=sig,
                    observed_at=chain_at,
                    payload=actor,
                )
            )
            await session.commit()
        saved += 1
    return saved


async def quote_paper_research_once(
    *, quote_client: Any | None = None, now: datetime | None = None
) -> dict[str, Any]:
    """Attach one fresh, keyless, size-specific quote assessment to a real signal episode.

    This is a separate research observation. It does not open a position, create
    an order, or turn a Jupiter route into sellability proof.
    """
    observed_now = now or datetime.now(UTC)
    async with SessionFactory() as session:
        episodes = (
            (
                await session.execute(
                    select(ShadowResearchEpisode)
                    .where(
                        ShadowResearchEpisode.observation_mode == "forward_live",
                        ShadowResearchEpisode.episode_kind == "strategy_signal",
                        ShadowResearchEpisode.strategy_signal.is_(True),
                    )
                    .order_by(desc(ShadowResearchEpisode.created_at))
                    .limit(100)
                )
            )
            .scalars()
            .all()
        )
        episode_data = None
        for episode in episodes:
            features = episode.features if isinstance(episode.features, dict) else {}
            if "jupiter_quote_paper_assessment" not in features:
                episode_data = (episode.id, episode.mint, episode.signal_at, features)
                break
    if episode_data is None:
        return {"status": "no_unassessed_forward_signals"}

    episode_id, mint, signal_at, features = episode_data
    if signal_at is None:
        assessment = {"status": "unavailable", "reason": "signal_timestamp_missing"}
    else:
        signal_stamp = signal_at if signal_at.tzinfo else signal_at.replace(tzinfo=UTC)
        age_s = (observed_now - signal_stamp.astimezone(UTC)).total_seconds()
        max_age_s = min(60.0, float(settings.max_market_data_age_s))
        if age_s < -5 or age_s > max_age_s:
            assessment = {
                "status": "unavailable",
                "reason": "signal_stale_before_quote_request",
                "signal_to_quote_request_latency_s": round(max(0.0, age_s), 3),
                "maximum_quote_age_s": max_age_s,
                "sellability_verified": False,
            }
        else:
            client = quote_client
            if client is None:
                keyless_settings = settings.model_copy(update={"jupiter_api_key": None})
                client = JupiterQuoteClient(keyless_settings)
            notional_sol = min(
                float(EXPERIMENTAL_COHORT_LIMITS["max_position_sol"]),
                max(0.001, float(settings.max_position_sol)),
            )
            try:
                quote = await client.round_trip_for_size(mint, notional_sol, keyless=True)
                assessment = assess_quote_round_trip(
                    quote,
                    estimated_network_fee_per_side_sol=settings.estimated_network_fee_sol,
                    priority_fee_per_side_sol=settings.trade_priority_fee_sol,
                )
                assessment["signal_to_quote_request_latency_s"] = round(max(0.0, age_s), 3)
            except httpx.HTTPStatusError as exc:
                # Preserve only the HTTP status and exception class. Provider
                # bodies and request URLs can contain sensitive diagnostics;
                # a rejected quote remains unavailable evidence, never a fill.
                assessment = {
                    "status": "unavailable",
                    "reason": "quote_provider_http_status",
                    "provider_http_status": int(exc.response.status_code),
                    "error_type": type(exc).__name__,
                    "sellability_verified": False,
                    "position_opened": False,
                }
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                assessment = {
                    "status": "unavailable",
                    "reason": "quote_provider_error",
                    "error_type": type(exc).__name__,
                    "sellability_verified": False,
                }
    assessment.update(
        {
            "source_signal_episode_id": episode_id,
            "signal_at": signal_at.isoformat() if signal_at else None,
            "strategy_id": features.get("strategy_evaluation", {}).get("strategy_id")
            if isinstance(features.get("strategy_evaluation"), dict)
            else None,
            "mode": "read_only_quote_research_not_a_position",
            "strict_risk_gates_changed": False,
            "live_trading_enabled": False,
        }
    )
    async with SessionFactory() as session:
        episode = await session.get(ShadowResearchEpisode, episode_id)
        if episode is None:
            return {"status": "episode_disappeared"}
        latest_features = episode.features if isinstance(episode.features, dict) else {}
        if "jupiter_quote_paper_assessment" in latest_features:
            return {"status": "already_assessed"}
        episode.features = {
            **latest_features,
            "jupiter_quote_paper_assessment": assessment,
        }
        await session.commit()
    return {"status": assessment.get("status", "unavailable"), "assessment": assessment}


async def quote_paper_research_loop(interval_s: float = 60.0) -> None:
    """Rate-limited keyless quote sampling for recent signals; no orders or positions."""
    while True:
        try:
            result = await asyncio.wait_for(quote_paper_research_once(), timeout=30.0)
            if result.get("status") not in {"no_unassessed_forward_signals", "quote_cost_estimate"}:
                logging.info("Size-specific quote research status: %s", result.get("status"))
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            logging.warning("Size-specific quote research timed out")
        except Exception as exc:
            logging.warning("Size-specific quote research failed (%s)", type(exc).__name__)
        await asyncio.sleep(max(30.0, interval_s))


def _valid_mint(value: str) -> bool:
    import re

    return bool(re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", value or ""))


def _positive_number(value: Any) -> float | None:
    try:
        parsed = float(value)
        return parsed if math.isfinite(parsed) and parsed > 0 else None
    except (TypeError, ValueError):
        return None


def _nonnegative_number(value: Any) -> float | None:
    try:
        parsed = float(value)
        return parsed if math.isfinite(parsed) and parsed >= 0 else None
    except (TypeError, ValueError):
        return None


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _market_field_status(snapshot: dict[str, Any]) -> dict[str, str]:
    keys = (
        "token_name",
        "token_symbol",
        "price_usd",
        "price_sol_estimate",
        "market_cap_usd",
        "fdv_usd",
        "liquidity_usd",
        "liquidity_sol_estimate",
        "volume",
        "transactions",
        "price_change_fraction",
    )
    return {
        key: "available" if _contains_value(snapshot.get(key)) else "unavailable" for key in keys
    } | {"market_data_status": str(snapshot.get("status") or "unknown")}


def _provider_strategy_metrics(
    token: Token,
    snapshot: dict[str, Any],
    previous: TokenObservation | None,
    now: datetime,
    *,
    trade_stream_enabled: bool | None = None,
) -> dict[str, Any]:
    """Derive only provider-supported strategy metrics; wallet counts stay unknown."""
    if trade_stream_enabled is None:
        trade_stream_enabled = bool(
            settings.pumpportal_subscribe_trades and settings.pumpportal_api_key
        )
    volume = snapshot.get("volume") if isinstance(snapshot.get("volume"), dict) else {}
    transactions = (
        snapshot.get("transactions") if isinstance(snapshot.get("transactions"), dict) else {}
    )
    price_changes = (
        snapshot.get("price_change_fraction")
        if isinstance(snapshot.get("price_change_fraction"), dict)
        else {}
    )
    m5_volume = volume.get("m5") if isinstance(volume.get("m5"), dict) else {}
    m5_transactions = transactions.get("m5") if isinstance(transactions.get("m5"), dict) else {}
    m5_volume_sol = _nonnegative_number(m5_volume.get("sol_estimate"))
    buys = m5_transactions.get("buys")
    sells = m5_transactions.get("sells")
    buys = buys if isinstance(buys, int) and not isinstance(buys, bool) and buys >= 0 else None
    sells = sells if isinstance(sells, int) and not isinstance(sells, bool) and sells >= 0 else None
    liquidity_sol = _nonnegative_number(snapshot.get("liquidity_sol_estimate"))
    observed_at = _parse_iso_datetime(snapshot.get("observed_at"))
    previous_observed_at = _as_utc(previous.observed_at) if previous is not None else None
    snapshot_interval = (
        (observed_at - previous_observed_at).total_seconds()
        if observed_at is not None and previous_observed_at is not None
        else None
    )
    comparable_previous = (
        previous if snapshot_interval is not None and 0 < snapshot_interval <= 900 else None
    )
    previous_values = (
        comparable_previous.observed_values
        if comparable_previous and isinstance(comparable_previous.observed_values, dict)
        else {}
    )
    pump_curve = (
        snapshot.get("pump_curve") if isinstance(snapshot.get("pump_curve"), dict) else None
    )
    previous_curve = (
        previous_values.get("pump_curve")
        if isinstance(previous_values.get("pump_curve"), dict)
        else None
    )
    curve_progress_delta = None
    if (
        pump_curve
        and previous_curve
        and pump_curve.get("status") == "observed"
        and previous_curve.get("status") == "observed"
        and pump_curve.get("account_owner_verified") is True
        and previous_curve.get("account_owner_verified") is True
        and snapshot_interval is not None
        and 0 < snapshot_interval <= 900
        and isinstance(pump_curve.get("slot"), int)
        and isinstance(previous_curve.get("slot"), int)
        and pump_curve["slot"] > previous_curve["slot"]
    ):
        current_progress = _nonnegative_number(pump_curve.get("progress_fraction"))
        prior_progress = _nonnegative_number(previous_curve.get("progress_fraction"))
        if current_progress is not None and prior_progress is not None:
            curve_progress_delta = current_progress - prior_progress
    # DexScreener m5 volume/transaction values are rolling five-minute
    # aggregates. Consecutive snapshots overlap, so dividing them is not a valid
    # acceleration measure. Acceleration stays unavailable unless independent,
    # non-overlapping trade windows are supplied by the live event stream.
    baseline_volume_sol = None
    volume_acceleration = None
    prior_liquidity = _nonnegative_number(previous_values.get("liquidity_sol_estimate"))
    liquidity_change = (
        liquidity_sol / prior_liquidity - 1
        if liquidity_sol is not None and prior_liquidity is not None and prior_liquidity > 0
        else None
    )
    retrieval_age = (now - _as_utc(observed_at)).total_seconds() if observed_at else None
    if retrieval_age is not None and retrieval_age < 0:
        retrieval_age = None
    trade_count = buys + sells if buys is not None and sells is not None else None
    first_seen = _as_utc(token.created_at) if token.created_at is not None else None
    time_since_discovery = (now - first_seen).total_seconds() if first_seen else None
    if time_since_discovery is not None and time_since_discovery < 0:
        time_since_discovery = None
    source_created = _as_utc(token.source_created_at) if token.source_created_at else None
    source_creation_age = (now - source_created).total_seconds() if source_created else None
    if source_creation_age is not None and source_creation_age < -10:
        source_creation_age = None
    migration_at = _as_utc(token.migration_observed_at) if token.migration_observed_at else None
    migration_age = (now - migration_at).total_seconds() if migration_at else None
    if migration_age is not None and migration_age < 0:
        migration_age = None
    buy_fraction = buys / trade_count if buys is not None and trade_count else None
    return {
        "provider_market_source": snapshot.get("source"),
        "provider_market_retrieved_at": snapshot.get("observed_at"),
        "provider_market_freshness_basis": "local retrieval age; DexScreener upstream update timestamp is unavailable",
        "provider_snapshot_interval_seconds": snapshot_interval,
        "pump_curve_progress_delta_fraction": curve_progress_delta,
        "pump_curve": pump_curve,
        "data_age_seconds": retrieval_age,
        "time_since_discovery_seconds": time_since_discovery,
        "time_since_discovery_basis": "tokens.created_at: first local observation time; not on-chain creation time",
        "source_creation_age_seconds": source_creation_age,
        "source_creation_time_available": source_creation_age is not None,
        "migration_age_seconds": migration_age,
        "migrated": token.migrated is True,
        "liquidity_sol": liquidity_sol,
        "liquidity_change_fraction": liquidity_change,
        "price_change_fraction": _signed_number(price_changes.get("m5")),
        "window_volume_sol": m5_volume_sol,
        "window_trade_count": trade_count,
        "buy_transaction_fraction": buy_fraction,
        "recent_volume_sol": m5_volume_sol,
        "volume_baseline_sol": baseline_volume_sol,
        "volume_acceleration_ratio": volume_acceleration,
        "volume_acceleration_status": "unavailable: overlapping DexScreener m5 windows are not comparable",
        "buy_sell_ratio": buys / sells
        if buys is not None and sells is not None and sells > 0
        else None,
        "trade_velocity_per_min": trade_count / 5 if trade_count is not None else None,
        "trade_stream_data_age_seconds": None,
        "trade_stream_subscription_configured": trade_stream_enabled,
        "trade_stream_completeness": (
            "unknown_subscription_coverage" if trade_stream_enabled else "subscription_disabled"
        ),
        "recent_unique_buyer_growth": None,
        "recent_unique_seller_growth": None,
        "sell_transaction_fraction": sells / trade_count
        if sells is not None and trade_count
        else None,
        "upstream_source_timestamp_available": False,
        "time_windows": {
            "5m": {
                "trade_count": trade_count,
                "unique_buyers": None,
                "unique_sellers": None,
                "volume_sol": m5_volume_sol,
                "completeness": "DexScreener aggregate; unique wallet counts are not provided",
            },
            "15m": {
                "trade_count": None,
                "unique_buyers": None,
                "unique_sellers": None,
                "completeness": "not provided by the configured market-data source",
            },
        },
    }


async def _market_price_trajectory(
    session: AsyncSession,
    mint: str,
    snapshot: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    """Derive a pullback/recovery only from the same-source persisted past and current mark."""
    source = snapshot.get("source")
    current_at = _parse_iso_datetime(snapshot.get("observed_at"))
    current_price = _positive_number(snapshot.get("price_sol_estimate"))
    if not isinstance(source, str) or current_at is None or current_price is None:
        return {"status": "unavailable", "timestamped": False, "observation_count": 0}
    if current_at > _as_utc(now):
        return {
            "status": "unavailable",
            "timestamped": False,
            "observation_count": 0,
            "reason": "Snapshot timestamp is in the future relative to the evaluation time.",
        }
    rows = (
        (
            await session.execute(
                select(TokenObservation)
                .where(
                    TokenObservation.mint == mint,
                    TokenObservation.event_type == "market_snapshot",
                    TokenObservation.observed_at >= now - timedelta(minutes=15),
                    TokenObservation.observed_at <= current_at,
                )
                .order_by(TokenObservation.observed_at, TokenObservation.id)
                .limit(100)
            )
        )
        .scalars()
        .all()
    )
    points: dict[datetime, float] = {}
    lower_bound = current_at - timedelta(minutes=15)
    for row in rows:
        values = row.observed_values if isinstance(row.observed_values, dict) else {}
        if values.get("source") != source:
            continue
        observed_at = _as_utc(row.observed_at)
        price = _positive_number(values.get("price_sol_estimate"))
        if price is not None and lower_bound <= observed_at <= current_at:
            points[observed_at] = price
    points[current_at] = current_price
    series = sorted(points.items())
    result: dict[str, Any] = {
        "status": "observed" if len(series) >= 3 else "insufficient_observations",
        "timestamped": True,
        "source": source,
        "observation_count": len(series),
        "window_minutes": (
            (series[-1][0] - series[0][0]).total_seconds() / 60 if len(series) > 1 else None
        ),
        "drawdown_from_peak_fraction": None,
        "recovery_from_trough_fraction": None,
        "timestamp_basis": "local persisted retrieval timestamps; upstream indexer timing may lag",
    }
    if len(series) < 3:
        return result
    prices = [price for _time, price in series]
    peak_index = max(range(len(prices) - 1), key=prices.__getitem__)
    trough_indexes = range(peak_index + 1, len(prices) - 1)
    trough_index = min(trough_indexes, key=prices.__getitem__, default=None)
    if trough_index is None:
        return result
    peak = prices[peak_index]
    trough = prices[trough_index]
    if peak <= 0 or trough <= 0 or trough >= peak:
        return result
    result["drawdown_from_peak_fraction"] = trough / peak - 1
    result["recovery_from_trough_fraction"] = current_price / trough - 1
    return result


def _parse_iso_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _as_utc(value)
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return _as_utc(parsed)


def _signed_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _risk_metrics_from_market_snapshot(
    observation: TokenObservation | None,
) -> dict[str, Any] | None:
    if observation is None or not isinstance(observation.observed_values, dict):
        return None
    snapshot = observation.observed_values
    if snapshot.get("status") != "observed":
        return None
    derived = observation.derived_metrics if isinstance(observation.derived_metrics, dict) else {}
    provider_metrics = (
        derived.get("provider_market_metrics")
        if isinstance(derived.get("provider_market_metrics"), dict)
        else {}
    )
    windows = snapshot.get("transactions") if isinstance(snapshot.get("transactions"), dict) else {}
    five_minute = windows.get("m5") if isinstance(windows.get("m5"), dict) else {}
    buys = five_minute.get("buys")
    sells = five_minute.get("sells")
    buys = buys if isinstance(buys, int) and not isinstance(buys, bool) and buys >= 0 else None
    sells = sells if isinstance(sells, int) and not isinstance(sells, bool) and sells >= 0 else None
    count = buys + sells if buys is not None and sells is not None else None
    observed_at = _parse_iso_datetime(provider_metrics.get("provider_market_retrieved_at"))
    if observed_at is None:
        observed_at = _as_utc(observation.observed_at)
    return {
        "risk_source": "DexScreener 5m pair aggregate",
        "observed_at": observed_at.isoformat(),
        "data_age_seconds": max(0.0, (datetime.now(UTC) - observed_at).total_seconds()),
        "upstream_source_timestamp_available": False,
        "window_trade_count": count,
        "sell_transaction_fraction": sells / count if sells is not None and count else None,
        "liquidity_sol": _nonnegative_number(snapshot.get("liquidity_sol_estimate")),
        "liquidity_change_fraction": provider_metrics.get("liquidity_change_fraction"),
        "unique_buyers": None,
        "freshness_basis": "local provider retrieval time; upstream indexer update time is unavailable",
    }


def _contains_value(value: Any) -> bool:
    if isinstance(value, dict):
        return any(_contains_value(item) for item in value.values())
    if isinstance(value, list):
        return any(_contains_value(item) for item in value)
    return value is not None


async def _latest_market_snapshots(
    session: AsyncSession, mints: list[str]
) -> dict[str, dict[str, Any]]:
    if not mints:
        return {}
    latest_ids = (
        select(func.max(TokenObservation.id))
        .where(
            TokenObservation.mint.in_(mints),
            TokenObservation.event_type == "market_snapshot",
        )
        .group_by(TokenObservation.mint)
    )
    rows = (
        (await session.execute(select(TokenObservation).where(TokenObservation.id.in_(latest_ids))))
        .scalars()
        .all()
    )
    now = datetime.now(UTC)
    output = {}
    for row in rows:
        observed = row.observed_at
        if observed.tzinfo is None:
            observed = observed.replace(tzinfo=UTC)
        values = row.observed_values if isinstance(row.observed_values, dict) else {}
        output[row.mint] = {
            "status": values.get("status", "unknown"),
            "source": row.source,
            "observed_at": observed,
            "age_seconds": max(0.0, (now - observed).total_seconds()),
            "stale": (now - observed).total_seconds() > 900,
            "values": values,
        }
    return output


async def position_monitor_loop() -> None:
    while True:
        try:
            await asyncio.wait_for(
                engine.monitor_open_positions_once(),
                timeout=max(20.0, PROVIDER_HEALTH_PROBE_TIMEOUT_S),
            )
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            logging.error(
                "Paper position monitor cycle timed out; positions were not assumed updated"
            )
        except Exception as exc:
            logging.error("Independent paper position monitor failed (%s)", type(exc).__name__)
        await asyncio.sleep(settings.position_monitor_interval_s)


def provider_alert_states() -> dict[str, str]:
    """Return only stable health categories suitable for operator alerts."""
    states: dict[str, str] = {}
    for item in provider_health.snapshot(PROVIDER_HEALTH_STALE_AFTER_S):
        name = str(item.get("name", ""))
        if not name or item.get("configured") is False:
            continue
        state = item.get("health_state")
        if state in {"unhealthy", "stale"}:
            states[name] = str(state)

    crawler_state = (
        "healthy"
        if crawler.connected and crawler.ready
        else "disconnected"
        if not crawler.connected
        else "awaiting_persisted_event"
    )
    if crawler_state != "healthy":
        states["pumpportal"] = crawler_state

    for item in engine.risk.rpc.health():
        name = str(item.get("provider", ""))
        if not name:
            continue
        if item.get("healthy") is False:
            states[f"rpc:{name}"] = "unhealthy"
    return states


async def telegram_provider_alert_monitor(interval_s: float = 30.0) -> None:
    """Send one bounded Telegram alert for each provider outage transition."""
    if interval_s <= 0:
        raise ValueError("provider alert interval must be positive")
    alerted: dict[str, str] = {}
    while True:
        current = provider_alert_states()
        for provider, state in current.items():
            if alerted.get(provider) == state:
                continue
            message = (
                f"[CRITICAL SYSTEM ALERT] Provider warning: {provider} is {state}. "
                "Risk checks remain fail-closed; no live trading is enabled."
            )
            if await telegram.notify(message, f"provider-warning:{provider}:{state}"):
                alerted[provider] = state
        for provider, old_state in tuple(alerted.items()):
            if provider not in current:
                message = f"[SYSTEM RECOVERY] Provider recovered: {provider} is healthy again. Paper-only mode remains active."
                if await telegram.notify(message, f"provider-recovery:{provider}:{old_state}"):
                    alerted.pop(provider, None)
        await asyncio.sleep(interval_s)


def next_local_paper_summary_time(now: datetime | None = None) -> datetime:
    """Find the next 09:00 on the host's local calendar, respecting its timezone."""
    local_now = now or datetime.now().astimezone()
    if local_now.tzinfo is None:
        raise ValueError("paper summary clock must be timezone-aware")
    due = local_now.replace(hour=9, minute=0, second=0, microsecond=0)
    if due <= local_now:
        due += timedelta(days=1)
    return due


def next_local_hourly_summary_time(now: datetime | None = None) -> datetime:
    """Return the next local top-of-hour boundary, strictly after ``now``."""
    local_now = now or datetime.now().astimezone()
    if local_now.tzinfo is None:
        raise ValueError("hourly summary clock must be timezone-aware")
    return local_now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)


async def _strict_paper_performance_snapshot(session: AsyncSession) -> dict[str, Any]:
    closed = await session.execute(
        select(
            func.count(),
            func.coalesce(func.sum(case((Position.realized_pnl_sol > 0, 1), else_=0)), 0),
            func.coalesce(
                func.sum(
                    case((Position.realized_pnl_sol > 0, Position.realized_pnl_sol), else_=0.0)
                ),
                0.0,
            ),
            func.coalesce(
                func.sum(
                    case((Position.realized_pnl_sol < 0, -Position.realized_pnl_sol), else_=0.0)
                ),
                0.0,
            ),
            func.coalesce(func.sum(Position.realized_pnl_sol), 0.0),
        ).where(Position.mode == "paper", Position.state == "closed")
    )
    closed_count, wins, gross_profit, gross_loss, closed_net = closed.one()
    strategy_rows = (
        await session.execute(
            select(
                Position.strategy_id,
                func.count(),
                func.coalesce(func.sum(Position.realized_pnl_sol), 0.0),
            )
            .where(Position.mode == "paper", Position.state == "closed")
            .group_by(Position.strategy_id)
            .order_by(func.sum(Position.realized_pnl_sol).desc())
        )
    ).all()
    closed_pnl_rows = (
        await session.execute(
            select(Position.realized_pnl_sol, Position.closed_at, Position.id)
            .where(Position.mode == "paper", Position.state == "closed")
            .order_by(Position.closed_at, Position.id)
        )
    ).all()
    equity = float(settings.initial_portfolio_sol)
    peak_equity = equity
    maximum_drawdown_sol = 0.0
    for realized_pnl, _closed_at, _position_id in closed_pnl_rows:
        equity += float(realized_pnl or 0.0)
        peak_equity = max(peak_equity, equity)
        maximum_drawdown_sol = max(maximum_drawdown_sol, peak_equity - equity)
    open_count = int(
        await session.scalar(
            select(func.count())
            .select_from(Position)
            .where(Position.mode == "paper", Position.state == "open")
        )
        or 0
    )
    open_exposure = float(
        await session.scalar(
            select(func.coalesce(func.sum(Position.remaining_cost_basis_sol), 0.0)).where(
                Position.mode == "paper", Position.state == "open"
            )
        )
        or 0.0
    )
    count = int(closed_count or 0)
    loss_total = float(gross_loss or 0.0)
    return {
        "closed_trade_count": count,
        "win_rate": (int(wins or 0) / count) if count else None,
        "profit_factor": (float(gross_profit or 0.0) / loss_total) if loss_total > 0 else None,
        "closed_net_realized_pnl_sol": float(closed_net or 0.0),
        "maximum_realized_drawdown_sol": maximum_drawdown_sol,
        "maximum_realized_drawdown_fraction": (
            maximum_drawdown_sol / float(settings.initial_portfolio_sol)
            if closed_pnl_rows and settings.initial_portfolio_sol > 0
            else None
        ),
        "open_position_count": open_count,
        "open_exposure_sol": open_exposure,
        "strategy_leaderboard": [
            {
                "strategy_id": strategy or "unknown",
                "closed_trades": int(n),
                "net_realized_pnl_sol": float(pnl),
            }
            for strategy, n, pnl in strategy_rows
        ],
    }


async def collect_hourly_paper_summary(
    now: datetime | None = None,
    session_factory: Any | None = None,
) -> dict[str, Any]:
    """Build an hourly snapshot from strict paper ledgers and isolated virtual books."""
    local_now = now or datetime.now().astimezone()
    if local_now.tzinfo is None:
        raise ValueError("hourly summary clock must be timezone-aware")
    local_hour_start = local_now.replace(minute=0, second=0, microsecond=0)
    utc_hour_end = local_hour_start.astimezone(UTC)
    # The summary is sent at the start of this local hour. Count the preceding
    # completed hour instead of the nearly empty hour that has just begun.
    utc_hour_start = utc_hour_end - timedelta(hours=1)
    factory = session_factory or SessionFactory
    async with factory() as session:
        book_snapshot = await portfolio_dashboard(
            session, max_market_data_age_s=settings.max_market_data_age_s
        )
        paper_metrics = await _strict_paper_performance_snapshot(session)
        episode_count = int(
            await session.scalar(
                select(func.count())
                .select_from(ShadowResearchEpisode)
                .where(
                    ShadowResearchEpisode.created_at >= utc_hour_start,
                    ShadowResearchEpisode.created_at < utc_hour_end,
                )
            )
            or 0
        )
        signal_count = int(
            await session.scalar(
                select(func.count())
                .select_from(ShadowResearchEpisode)
                .where(
                    ShadowResearchEpisode.created_at >= utc_hour_start,
                    ShadowResearchEpisode.created_at < utc_hour_end,
                    ShadowResearchEpisode.observation_mode == "forward_live",
                    ShadowResearchEpisode.episode_kind == "strategy_signal",
                    ShadowResearchEpisode.strategy_signal.is_(True),
                )
            )
            or 0
        )
        blocked_token_count = int(
            await session.scalar(
                select(func.count())
                .select_from(Token)
                .where(
                    Token.risk_state == "blocked",
                    Token.last_event_at >= utc_hour_start,
                    Token.last_event_at < utc_hour_end,
                )
            )
            or 0
        )
        sampled_mark_rows = (
            await session.execute(
                select(
                    func.count(ShadowResearchMark.id),
                    func.count(func.distinct(ShadowResearchMark.episode_id)),
                )
                .join(
                    ShadowResearchEpisode,
                    ShadowResearchEpisode.id == ShadowResearchMark.episode_id,
                )
                .where(
                    ShadowResearchEpisode.observation_mode == "forward_live",
                    ShadowResearchMark.observed_at >= utc_hour_start,
                    ShadowResearchMark.observed_at < utc_hour_end,
                )
            )
        ).one()
    return {
        "local_hour": local_hour_start.isoformat(),
        "paper_only": True,
        "live_trading_enabled": settings.live_trading_enabled,
        "paused": await get_flag("paused"),
        "pause_state_reason": await get_value("pause_reason", "legacy_pause_source_unrecorded"),
        "killed": await get_flag("killed"),
        "portfolio_books": book_snapshot.get("portfolios", []),
        "strict_paper": paper_metrics,
        "research_episodes_last_hour": episode_count,
        "strategy_signals_last_hour": signal_count,
        "blocked_tokens_updated_last_hour": blocked_token_count,
        "research_marks_last_hour": int(sampled_mark_rows[0] or 0),
        "research_episodes_sampled_last_hour": int(sampled_mark_rows[1] or 0),
        "research_window_start": utc_hour_start.isoformat(),
        "research_window_end": utc_hour_end.isoformat(),
        "research_sampler_status": dict(RESEARCH_STATUS),
        "provider_snapshot": await providers_health(),
        "scanner_snapshot": await telegram_scanner_status(),
        "no_trade_reason": (
            "Strict strategy selection is disabled."
            if settings.paper_entry_strategy == "disabled"
            else "No strict paper order is counted unless its strategy and every mandatory risk gate pass."
        ),
    }


async def collect_daily_paper_summary(
    now: datetime | None = None,
    session_factory: Any | None = None,
) -> dict[str, Any]:
    """Reconcile today's simulated fills and costs without counting open P/L as realized."""
    local_now = now or datetime.now().astimezone()
    if local_now.tzinfo is None:
        raise ValueError("paper summary clock must be timezone-aware")
    local_start = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    utc_start = local_start.astimezone(UTC)
    factory = session_factory or SessionFactory
    async with factory() as session:
        realized = float(
            await session.scalar(
                select(func.coalesce(func.sum(PositionFill.realized_pnl_sol), 0.0))
                .where(PositionFill.occurred_at >= utc_start)
                .where(
                    PositionFill.position_id.in_(
                        select(Position.id).where(Position.mode == "paper")
                    )
                )
            )
            or 0.0
        )
        fill_fees = float(
            await session.scalar(
                select(func.coalesce(func.sum(PositionFill.fees_sol), 0.0))
                .where(PositionFill.occurred_at >= utc_start)
                .where(
                    PositionFill.position_id.in_(
                        select(Position.id).where(Position.mode == "paper")
                    )
                )
            )
            or 0.0
        )
        failed_count = int(
            await session.scalar(
                select(func.count())
                .select_from(TradeOrder)
                .where(
                    TradeOrder.mode == "paper",
                    TradeOrder.status == "paper_failed",
                    TradeOrder.requested_at >= utc_start,
                )
            )
            or 0
        )
        failed_cost = float(
            await session.scalar(
                select(func.coalesce(func.sum(PortfolioLedger.amount_sol), 0.0)).where(
                    PortfolioLedger.mode == "paper",
                    PortfolioLedger.event_type == "failed_transaction_fee",
                    PortfolioLedger.occurred_at >= utc_start,
                )
            )
            or 0.0
        )
        open_positions = int(
            await session.scalar(
                select(func.count())
                .select_from(Position)
                .where(Position.mode == "paper", Position.state == "open")
            )
            or 0
        )
        open_exposure = float(
            await session.scalar(
                select(func.coalesce(func.sum(Position.remaining_cost_basis_sol), 0.0)).where(
                    Position.mode == "paper", Position.state == "open"
                )
            )
            or 0.0
        )
        paper_order_count = int(
            await session.scalar(
                select(func.count())
                .select_from(TradeOrder)
                .where(
                    TradeOrder.mode == "paper",
                    TradeOrder.requested_at >= utc_start,
                )
            )
            or 0
        )
        research_episode_count = int(
            await session.scalar(
                select(func.count())
                .select_from(ShadowResearchEpisode)
                .where(ShadowResearchEpisode.created_at >= utc_start)
            )
            or 0
        )
        rejected_tokens = (
            (
                await session.execute(
                    select(Token)
                    .where(Token.risk_state == "blocked", Token.last_event_at >= utc_start)
                    .order_by(desc(Token.last_event_at))
                    .limit(500)
                )
            )
            .scalars()
            .all()
        )
        rejection_reasons: dict[str, int] = {}
        for token in rejected_tokens:
            risk = token.risk_evidence if isinstance(token.risk_evidence, dict) else {}
            blockers = risk.get("blockers") if isinstance(risk.get("blockers"), list) else []
            reason = str(blockers[0])[:120] if blockers else "Risk evidence rejected or incomplete"
            rejection_reasons[reason] = rejection_reasons.get(reason, 0) + 1
        order_reason = (
            "No strict paper orders occurred; the selected strategy is disabled."
            if paper_order_count == 0 and settings.paper_entry_strategy == "disabled"
            else "No strict paper order occurred; no candidate passed the selected strategy and mandatory entry gates."
            if paper_order_count == 0
            else "Paper orders are recorded; positions still require confirmed fills and exits."
        )
        research_books = await portfolio_dashboard(
            session, max_market_data_age_s=settings.max_market_data_age_s
        )
        strict_performance = await _strict_paper_performance_snapshot(session)
    return {
        "local_date": local_now.date().isoformat(),
        "realized_pnl_sol": realized,
        "fill_fees_sol": fill_fees,
        "failed_order_count": failed_count,
        "modeled_failed_transaction_costs_sol": abs(failed_cost),
        "open_position_count": open_positions,
        "open_exposure_sol": open_exposure,
        "paper_order_count": paper_order_count,
        "research_episode_count": research_episode_count,
        "risk_rejection_count": len(rejected_tokens),
        "top_risk_rejection_reasons": sorted(
            rejection_reasons.items(), key=lambda item: (-item[1], item[0])
        )[:3],
        "no_trade_reason": order_reason,
        "research_portfolios": research_books.get("portfolios", []),
        "strict_performance": strict_performance,
        "unrealized_pnl_included": False,
        "live_trading_enabled": settings.live_trading_enabled,
    }


async def telegram_daily_paper_summary_loop() -> None:
    """Send one local-time daily paper summary; no startup/test message is emitted."""
    while True:
        due = next_local_paper_summary_time()
        await asyncio.sleep(max(1.0, (due - datetime.now(due.tzinfo)).total_seconds()))
        try:
            summary = await collect_daily_paper_summary()
            message = (
                "[PAPER ONLY â€” DAILY RESEARCH AND PERFORMANCE SUMMARY] "
                f"for {summary['local_date']}\n"
                f"Realized P/L: {summary['realized_pnl_sol']:+.6f} SOL\n"
                f"Paper fill fees: {summary['fill_fees_sol']:.6f} SOL\n"
                f"Modeled failed-order costs: "
                f"{summary['modeled_failed_transaction_costs_sol']:.6f} SOL "
                f"({summary['failed_order_count']} failed orders)\n"
                f"Open simulated positions: {summary['open_position_count']} "
                f"({summary['open_exposure_sol']:.6f} SOL cost basis)\n"
                f"Research episodes today: {summary['research_episode_count']} Â· "
                f"risk rejections recorded: {summary['risk_rejection_count']}\n"
                f"Virtual books: "
                + ", ".join(
                    f"{book['portfolio_id']}={_format_sol_or_unknown(book.get('equity_sol'), 4)} SOL"
                    for book in summary.get("research_portfolios", [])
                )
                + "\n"
                + _format_paper_performance(summary.get("strict_performance", {}))
                + "\n"
                f"Paper order status: {summary['no_trade_reason']}\n"
                "Unrealized P/L is excluded from realized P/L. No live trades."
            )
            await telegram.notify(message, f"daily-paper-summary:{summary['local_date']}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logging.warning("Daily paper summary failed (%s)", type(exc).__name__)


def _format_paper_performance(performance: dict[str, Any]) -> str:
    closed = int(performance.get("closed_trade_count", 0) or 0)
    win_rate = performance.get("win_rate")
    factor = performance.get("profit_factor")
    drawdown = performance.get("maximum_realized_drawdown_fraction")
    win_text = f"{win_rate:.1%}" if isinstance(win_rate, int | float) else "unavailable"
    factor_text = f"{factor:.2f}" if isinstance(factor, int | float) else "unavailable"
    drawdown_text = f"{drawdown:.1%}" if isinstance(drawdown, int | float) else "unavailable"
    leaderboard = performance.get("strategy_leaderboard") or []
    leaders = "no closed strategy trades"
    if leaderboard:
        best = leaderboard[0]
        worst = leaderboard[-1]
        leaders = (
            f"best={best['strategy_id']} {best['net_realized_pnl_sol']:+.5f} SOL; "
            f"worst={worst['strategy_id']} {worst['net_realized_pnl_sol']:+.5f} SOL"
        )
    return (
        f"Strict paper closed={closed} win-rate={win_text} profit-factor={factor_text} "
        f"max-drawdown={drawdown_text} Â· strategy leaderboard: {leaders}."
    )


async def telegram_hourly_paper_summary_loop() -> None:
    """Send one top-of-hour summary using actual persisted strict and research ledgers."""
    while True:
        due = next_local_hourly_summary_time()
        await asyncio.sleep(max(1.0, (due - datetime.now(due.tzinfo)).total_seconds()))
        try:
            summary = await collect_hourly_paper_summary()
            books = (
                ", ".join(
                    f"{book['portfolio_id']} available={book['available_balance_sol']:.4f}/"
                    f"equity={_format_sol_or_unknown(book.get('equity_sol'), 4)} SOL"
                    for book in summary.get("portfolio_books", [])
                )
                or "no independent research books"
            )
            provider_rows = summary.get("provider_snapshot", {}).get("providers", [])
            unhealthy = [
                str(row.get("name"))
                for row in provider_rows
                if row.get("health_state") not in {"healthy", "not_probed", "unconfigured"}
            ]
            provider_text = (
                "all configured market providers within status window"
                if not unhealthy
                else "degraded: " + ", ".join(unhealthy[:5])
            )
            scanner = summary.get("scanner_snapshot", {})
            drawdown = summary["strict_paper"].get("maximum_realized_drawdown_fraction")
            drawdown_text = (
                f"{drawdown:.1%}" if isinstance(drawdown, int | float) else "unavailable"
            )
            message = (
                "[PAPER ONLY â€” HOURLY RESEARCH SUMMARY]\n"
                f"Virtual books: {books}\n"
                f"Strict paper closed={summary['strict_paper']['closed_trade_count']} Â· "
                f"realized={summary['strict_paper']['closed_net_realized_pnl_sol']:+.5f} SOL Â· "
                f"max drawdown={drawdown_text} Â· "
                f"open={summary['strict_paper']['open_position_count']} Â· "
                f"exposure={summary['strict_paper']['open_exposure_sol']:.5f} SOL\n"
                f"Research episodes created in prior hour={summary['research_episodes_last_hour']} Â· "
                f"strategy signal episodes={summary['strategy_signals_last_hour']} Â· "
                f"blocked token records updated={summary['blocked_tokens_updated_last_hour']}\n"
                f"Forward research marks in prior hour={summary['research_marks_last_hour']} across "
                f"{summary['research_episodes_sampled_last_hour']} episodes; latest cycle mints/marks/outcomes="
                f"{summary['research_sampler_status'].get('last_cycle_mints', 0)}/"
                f"{summary['research_sampler_status'].get('last_cycle_marks', 0)}/"
                f"{summary['research_sampler_status'].get('last_cycle_outcomes', 0)}\n"
                f"Crawler={scanner.get('state', 'unknown')} Â· persisted events="
                f"{scanner.get('persisted_token_event_count', 'unknown')} Â· providers={provider_text}\n"
                f"Paused={summary['paused']} emergency-stop={summary['killed']} Â· "
                f"pause-state={summary['pause_state_reason']} Â· "
                f"{summary['no_trade_reason']}\n"
                "Mark-based research is not executable P/L. Live trading remains off."
            )
            message += await _narrative_paper_performance()
            await telegram.notify(message, f"hourly-paper-summary:{summary['local_hour']}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logging.warning("Hourly paper summary failed (%s)", type(exc).__name__)


async def shadow_portfolio_telegram_notification_loop(interval_s: float = 5.0) -> None:
    """Drain persisted experimental-entry/exit notices independently of market scans."""
    _shadow_portfolio_notification_status["running"] = True
    try:
        while True:
            try:
                result = await asyncio.wait_for(
                    deliver_pending_portfolio_telegram_events(SessionFactory, telegram.notify),
                    timeout=20.0,
                )
                attempted = int(result.get("attempted", 0))
                delivered = int(result.get("delivered", 0))
                _shadow_portfolio_notification_status.update(
                    {
                        "last_cycle_at": datetime.now(UTC).isoformat(),
                        "last_error_type": None,
                        "attempted": attempted,
                        "delivered": delivered,
                        "deferred_or_failed": max(0, attempted - delivered),
                    }
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                _shadow_portfolio_notification_status.update(
                    {
                        "last_cycle_at": datetime.now(UTC).isoformat(),
                        "last_error_type": type(exc).__name__,
                    }
                )
                logging.warning(
                    "Experimental paper Telegram outbox failed (%s)", type(exc).__name__
                )
            await asyncio.sleep(interval_s)
    finally:
        _shadow_portfolio_notification_status["running"] = False


async def _run_historical_shadow_replay() -> None:
    """Run idempotent historical baseline and strategy replays without blocking startup."""
    try:
        result = await historical_replay_once(session_factory=SessionFactory, settings=settings)
        strategy_result = await historical_strategy_replay_once(
            session_factory=SessionFactory, settings=settings
        )
        logging.info(
            "Historical discovery replay finished: status=%s episodes=%s outcomes=%s",
            result.get("status"),
            result.get("episodes"),
            result.get("outcomes"),
        )
        logging.info(
            "Historical strategy replay finished: status=%s episodes=%s outcomes=%s",
            strategy_result.get("status"),
            strategy_result.get("episodes"),
            strategy_result.get("outcomes"),
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        RESEARCH_STATUS["historical_replay_state"] = f"failed:{type(exc).__name__}"
        logging.warning("Historical shadow replay failed (%s)", type(exc).__name__)


def _format_sol_or_unknown(value: Any, precision: int = 6) -> str:
    return (
        f"{float(value):.{precision}f}"
        if isinstance(value, int | float)
        else "unavailable (stale mark)"
    )


@asynccontextmanager
async def lifespan(_: FastAPI):
    global crawler_task, telegram_task, worker_task, rpc_health_task, position_monitor_task
    global market_enrichment_task, wallet_monitor_task
    global telegram_provider_alert_task, telegram_daily_summary_task
    global telegram_hourly_summary_task
    global shadow_portfolio_notification_task
    global shadow_research_task, historical_replay_task
    global narrative_task
    global quote_paper_research_task
    market_probe_task = None
    loop_lag_task = None
    ml_task = None
    ml_stop_event = asyncio.Event()
    if database_instance_lock:
        database_instance_lock.acquire(
            instance_id=_instance_id, project_fingerprint=_project_fingerprint
        )
    try:
        await initialize_database()
        async with SessionFactory() as session:
            seeded_knowledge = await seed_professional_knowledge(session)
            if seeded_knowledge:
                await session.commit()
            else:
                await session.rollback()
        async with SessionFactory() as session:
            interrupted_studio_runs = await recover_interrupted_strategy_studio_runs(session)
        if interrupted_studio_runs:
            logging.warning(
                "Marked %s incomplete Strategy Studio replay(s) interrupted after restart",
                interrupted_studio_runs,
            )
        await initialize_controls()
        async with SessionFactory() as session:
            portfolio_init = await initialize_research_portfolios(session, settings)
            await session.commit()
        logging.info(
            "Independent paper research portfolios initialized: created=%s",
            portfolio_init["created"],
        )
        restored_market_events = await engine.restore_market_windows()
        logging.info(
            "Restored %d recent market events for paper/risk windows", restored_market_events
        )
        engine.subscribe_token = crawler.add_token
        engine.pin_token = crawler.pin_token
        engine.unpin_token = crawler.unpin_token
        engine.notify = telegram.notify
        engine.on_event_persisted = _on_narrative_market_persisted
        async with SessionFactory() as session:
            wallet_rows = (
                await session.execute(select(TrackedWallet.address, TrackedWallet.watch_enabled))
            ).all()
            known_addresses = {address for address, _enabled in wallet_rows}
            for address in settings.wallet_addresses:
                if address not in known_addresses:
                    session.add(TrackedWallet(address=address, watch_enabled=True))
            if settings.wallet_addresses:
                await session.commit()
            wallet_rows = (
                await session.execute(select(TrackedWallet.address, TrackedWallet.watch_enabled))
            ).all()
        for address, enabled in wallet_rows:
            if enabled:
                await crawler.add_wallet(address)
            else:
                await crawler.remove_wallet(address)
        await engine.restore_open_position_subscriptions()
        worker_task = asyncio.create_task(event_worker(), name="event-worker")
        loop_lag_task = asyncio.create_task(event_loop_lag_monitor(), name="event-loop-lag-monitor")
        crawler_task = asyncio.create_task(crawler.run(), name="pumpportal-crawler")
        telegram_task = asyncio.create_task(telegram.run(), name="telegram-control")
        if settings.position_monitor_enabled:
            position_monitor_task = asyncio.create_task(
                position_monitor_loop(), name="paper-position-monitor"
            )
        if engine.risk.rpc.configured:
            rpc_health_task = asyncio.create_task(rpc_health_monitor(), name="solana-rpc-health")
        market_probe_task = asyncio.create_task(
            market_provider_health_monitor(), name="market-provider-health"
        )
        market_enrichment_task = asyncio.create_task(
            market_enrichment_loop(), name="market-data-enrichment"
        )
        wallet_monitor_task = asyncio.create_task(
            public_wallet_monitor_loop(), name="public-wallet-monitor"
        )
        telegram_provider_alert_task = asyncio.create_task(
            telegram_provider_alert_monitor(), name="telegram-provider-alert-monitor"
        )
        telegram_daily_summary_task = asyncio.create_task(
            telegram_daily_paper_summary_loop(), name="telegram-daily-paper-summary"
        )
        telegram_hourly_summary_task = asyncio.create_task(
            telegram_hourly_paper_summary_loop(), name="telegram-hourly-paper-summary"
        )
        shadow_portfolio_notification_task = asyncio.create_task(
            shadow_portfolio_telegram_notification_loop(),
            name="experimental-paper-telegram-outbox",
        )
        shadow_research_task = asyncio.create_task(
            shadow_research_loop(
                session_factory=SessionFactory,
                market_client=dexscreener_client,
                settings=settings,
            ),
            name="shadow-research-sampler",
        )
        quote_paper_research_task = asyncio.create_task(
            quote_paper_research_loop(), name="jupiter-quote-paper-research"
        )
        narrative_task = asyncio.create_task(
            narrative_engine.run(), name="narrative-intelligence-research"
        )
        historical_replay_task = asyncio.create_task(
            _run_historical_shadow_replay(), name="shadow-research-historical-replay"
        )
        ml_task = asyncio.create_task(
            ml_runtime.research_loop(
                database_file_identity().get("path"),
                telegram.notify,
                get_flag,
                stop_event=ml_stop_event,
            ),
            name="ml-forward-research",
        )
        try:
            yield
        finally:
            # Let the ML loop finish its current bounded read-only work before
            # cancelling its task. Cancelling asyncio.to_thread only cancels
            # the awaiter; the worker thread continues and can keep Windows
            # alive after Uvicorn has already logged application shutdown.
            ml_stop_event.set()
            if ml_task:
                try:
                    await asyncio.wait_for(asyncio.shield(ml_task), timeout=60)
                except TimeoutError:
                    logging.error("Timed out waiting for the ML research worker to stop cleanly")
                    ml_task.cancel()
                    await asyncio.wait((ml_task,), timeout=5)
                except Exception as exc:
                    logging.warning("ML research worker shutdown failed (%s)", type(exc).__name__)
            try:
                await asyncio.wait_for(crawler.stop(), timeout=8)
            except TimeoutError:
                logging.error("Timed out closing PumpPortal during application shutdown")
            except Exception as exc:
                logging.warning("PumpPortal shutdown failed (%s)", type(exc).__name__)
            try:
                await asyncio.wait_for(telegram.stop(), timeout=5)
            except TimeoutError:
                logging.error("Timed out stopping Telegram polling during application shutdown")
            except Exception as exc:
                logging.warning("Telegram shutdown failed (%s)", type(exc).__name__)
            try:
                await asyncio.wait_for(event_queue.join(), timeout=10)
            except TimeoutError:
                logging.warning("Timed out draining queued discovery events during shutdown")
            if narrative_engine:
                try:
                    await asyncio.wait_for(narrative_engine.stop(), timeout=3)
                except TimeoutError:
                    logging.warning("Timed out stopping narrative research workers")
            background_analytics_tasks = tuple(_dashboard_analytics_refresh_tasks.values())
            for task in (
                ml_task,
                crawler_task,
                telegram_task,
                worker_task,
                rpc_health_task,
                position_monitor_task,
                market_probe_task,
                market_enrichment_task,
                wallet_monitor_task,
                telegram_provider_alert_task,
                telegram_daily_summary_task,
                telegram_hourly_summary_task,
                shadow_portfolio_notification_task,
                shadow_research_task,
                quote_paper_research_task,
                historical_replay_task,
                narrative_task,
                loop_lag_task,
                *background_analytics_tasks,
            ):
                if task:
                    task.cancel()
            shutdown_tasks = tuple(
                task
                for task in (
                    ml_task,
                    crawler_task,
                    telegram_task,
                    worker_task,
                    rpc_health_task,
                    position_monitor_task,
                    market_probe_task,
                    market_enrichment_task,
                    wallet_monitor_task,
                    telegram_provider_alert_task,
                    telegram_daily_summary_task,
                    telegram_hourly_summary_task,
                    shadow_portfolio_notification_task,
                    shadow_research_task,
                    quote_paper_research_task,
                    historical_replay_task,
                    narrative_task,
                    loop_lag_task,
                    *background_analytics_tasks,
                )
                if task
            )
            done, pending = await asyncio.wait(shutdown_tasks, timeout=15)
            if done:
                await asyncio.gather(*done, return_exceptions=True)
            if pending:
                logging.error(
                    "Background task shutdown timed out; pending=%s",
                    ",".join(sorted(task.get_name() for task in pending)),
                )
    finally:
        await engine.risk.rpc.aclose()
        try:
            await close_database()
        finally:
            if database_instance_lock:
                database_instance_lock.release()


app = FastAPI(title="HAISE AI HUNTER PRO", version="0.1.0", lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def safe_provider_input_validation(request: Request, exc: RequestValidationError):
    if request.url.path == "/configuration/setup":
        return JSONResponse(
            status_code=422,
            content={
                "detail": "Invalid provider setup fields. Check the credential format and length.",
            },
        )
    return await request_validation_exception_handler(request, exc)


app.add_middleware(InMemoryRateLimitMiddleware)


@app.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    react_app = FRONTEND_DIST / "index.html"
    if react_app.is_file():
        return HTMLResponse(react_app.read_text(encoding="utf-8"))
    page = Path(__file__).parent / "static" / "dashboard.html"
    return HTMLResponse(page.read_text(encoding="utf-8"))


class KillEntryInput(BaseModel):
    entity_type: Literal["mint", "wallet", "wallet_cluster", "liquidity_provider"]
    entity_value: str = Field(min_length=8, max_length=128)
    reason: str = Field(min_length=8, max_length=2000)
    evidence: list[dict[str, Any]] = Field(min_length=1, max_length=50)
    confidence: float = Field(ge=0, le=1)
    source: str = Field(min_length=2, max_length=128)
    review_status: Literal["pending", "confirmed", "false_positive"] = "pending"
    expires_at: datetime | None = None


class KillReviewInput(BaseModel):
    review_status: Literal["pending", "confirmed", "false_positive"]
    review_note: str = Field(default="", max_length=2000)
    manual_override: bool = False
    override_note: str | None = Field(default=None, max_length=2000)


class DeveloperEvidenceInput(BaseModel):
    evidence_key: str = Field(min_length=4, max_length=128)
    category: Literal["observed_pattern", "verified_positive", "confirmed_adverse", "performance"]
    summary: str = Field(min_length=8, max_length=2000)
    source: str = Field(min_length=2, max_length=128)
    confidence: float = Field(ge=0, le=1)
    supporting_evidence: list[dict[str, Any]] = Field(min_length=1, max_length=50)


class WatchWalletInput(BaseModel):
    address: str = Field(min_length=32, max_length=44)


class NarrativeSourceInput(BaseModel):
    handle: str = Field(min_length=3, max_length=253)


class StrategyStudioCondition(BaseModel):
    feature: str = Field(min_length=1, max_length=64)
    operator: Literal["gte", "lte"]
    threshold: float


class StrategyStudioHypothesisInput(BaseModel):
    name: str = Field(min_length=3, max_length=100)
    statement: str = Field(min_length=10, max_length=500)
    conditions: list[StrategyStudioCondition] = Field(min_length=1, max_length=3)
    history_hours: int = Field(default=168, ge=24, le=24 * 90)
    max_holding_seconds: int = Field(default=900, ge=60, le=86_400)
    stop_loss_fraction: float | None = Field(default=0.25, gt=0, le=1)
    take_profit_fraction: float | None = Field(default=0.50, gt=0, le=10)
    trailing_stop_fraction: float | None = Field(default=None, gt=0, le=1)
    liquidity_drop_exit_fraction: float = Field(default=0.40, ge=0, le=1)


class StrategyStudioParseInput(BaseModel):
    statement: str = Field(min_length=4, max_length=500)


class ProviderSetupInput(BaseModel):
    helius_api_key: str | None = Field(default=None, max_length=256)
    ankr_api_key: str | None = Field(default=None, max_length=256)
    telegram_bot_token: str | None = Field(default=None, max_length=256)
    telegram_allowed_chat_ids: str | None = Field(default=None, max_length=2048)
    telegram_allowed_user_ids: str | None = Field(default=None, max_length=2048)
    clear_helius_api_key: bool = False
    clear_ankr_api_key: bool = False
    clear_telegram_bot_token: bool = False
    clear_telegram_allowed_chat_ids: bool = False
    clear_telegram_allowed_user_ids: bool = False
    enable_public_rpc_fallback: bool | None = None


class TelegramNotificationPreferencesInput(BaseModel):
    categories: str = Field(default="*", min_length=1, max_length=300)
    quiet_hours: str = Field(default="", max_length=11)

    @field_validator("categories")
    @classmethod
    def validate_categories(cls, value: str) -> str:
        selected = {item.strip().lower() for item in value.split(",") if item.strip()}
        if not selected or selected == {"*"}:
            return "*"
        if "*" in selected:
            raise ValueError("use '*' alone to enable all notification categories")
        if selected - TELEGRAM_ALERT_CATEGORIES:
            raise ValueError("one or more Telegram notification categories are unsupported")
        return ",".join(sorted(selected))

    @field_validator("quiet_hours")
    @classmethod
    def validate_quiet_hours(cls, value: str) -> str:
        value = value.strip()
        if value and not re.fullmatch(
            r"(?:[01]\d|2[0-3]):[0-5]\d-(?:[01]\d|2[0-3]):[0-5]\d", value
        ):
            raise ValueError("quiet_hours must use HH:MM-HH:MM local time")
        return value


class PaperStrategyInput(BaseModel):
    strategy_id: Literal[
        "disabled",
        "momentum_heuristic",
        "early_launch_momentum",
        "volume_acceleration",
        "smart_money_confirmation",
        "migration_momentum",
        "liquidity_breakout",
        "buyer_growth_acceleration",
        "momentum_continuation",
        "bonding_curve_progression",
        "pullback_recovery",
    ]


class ReconciliationOutcome(BaseModel):
    order_id: str = Field(min_length=1, max_length=36)
    outcome: Literal["filled", "not_filled"]
    cost_sol: float | None = Field(default=None, gt=0)
    token_amount: float | None = Field(default=None, gt=0)
    realized_pnl_sol: float | None = None


class ReconciliationInput(BaseModel):
    note: str = Field(min_length=8, max_length=1000)
    outcomes: list[ReconciliationOutcome] = Field(default_factory=list, max_length=100)


async def require_control_token(authorization: str | None = Header(default=None)) -> None:
    secret = control_token_resolver.resolve(settings.api_control_token)
    if not secret:
        raise HTTPException(
            status_code=503, detail="Control API disabled: configure API_CONTROL_TOKEN"
        )
    if not control_token_matches(secret, authorization):
        raise HTTPException(status_code=401, detail="Invalid control token")


def control_token_matches(expected: str, authorization: str | None) -> bool:
    if not authorization:
        return False
    scheme, separator, supplied = authorization.partition(" ")
    return bool(
        separator and scheme.lower() == "bearer" and hmac.compare_digest(supplied, expected)
    )


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "haise-ai-hunter-pro",
        "pid": os.getpid(),
        "instance_id": _instance_id,
        "project_fingerprint": _project_fingerprint,
        "started_at": _process_started_at.isoformat(),
        "control_auth": control_token_resolver.diagnostics(settings.api_control_token),
        "crawler": _crawler_state(),
        "crawler_ready": crawler.ready,
        "crawler_diagnostics": crawler.health(),
        "crawler_persisted_token_event_count": crawler.persisted_token_event_count,
        "crawler_last_persisted_token_event_at": crawler.last_persisted_token_event_at,
        "event_loop": dict(_event_loop_diagnostics),
    }


def _rpc_health_view(
    states: list[dict[str, Any]], now: datetime | None = None
) -> list[dict[str, Any]]:
    checked_at = now or datetime.now(UTC)
    if checked_at.tzinfo is None:
        checked_at = checked_at.replace(tzinfo=UTC)
    checked_at = checked_at.astimezone(UTC)
    stale_after = max(
        90.0,
        settings.rpc_health_interval_s * 3 + settings.rpc_request_timeout_s,
    )
    output: list[dict[str, Any]] = []
    for state in states:
        item = dict(state)
        item["stale_after_seconds"] = stale_after
        item["last_success_age_seconds"] = None
        item["stale"] = False
        item["last_result_healthy"] = item.get("healthy")
        last_success_at = item.get("last_success_at")
        if isinstance(last_success_at, str) and last_success_at:
            try:
                last_success = datetime.fromisoformat(last_success_at.replace("Z", "+00:00"))
                if last_success.tzinfo is None:
                    last_success = last_success.replace(tzinfo=UTC)
                age = max(0.0, (checked_at - last_success.astimezone(UTC)).total_seconds())
                item["last_success_age_seconds"] = round(age, 3)
                if age > stale_after and item.get("healthy") is True:
                    item["healthy"] = None
                    item["stale"] = True
            except (TypeError, ValueError, OverflowError):
                if item.get("healthy") is True:
                    item["healthy"] = None
                    item["stale"] = True
        elif item.get("healthy") is True:
            item["healthy"] = None
            item["stale"] = True
        item["health_state"] = (
            "stale"
            if item["stale"]
            else "healthy"
            if item.get("healthy") is True
            else "unhealthy"
            if item.get("healthy") is False
            else "not_probed"
        )
        output.append(item)
    return output


@app.get("/storage", dependencies=[Depends(require_control_token)])
async def storage_diagnostics(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    position_count = int(await session.scalar(select(func.count()).select_from(Position)) or 0)
    identity = database_file_identity()
    return {
        "database": identity,
        "position_count": position_count,
        "instance_lock": {
            "held": database_instance_lock.held if database_instance_lock else None,
            "lock_path": str(database_instance_lock.lock_path) if database_instance_lock else None,
        },
        "process": {"pid": os.getpid(), "instance_id": _instance_id},
    }


@app.get("/rpc/health", dependencies=[Depends(require_control_token)])
async def rpc_health() -> dict[str, Any]:
    return {
        "configured": engine.risk.rpc.configured,
        "providers": _rpc_health_view(engine.risk.rpc.health()),
        "read_only": True,
    }


@app.get("/providers/health", dependencies=[Depends(require_control_token)])
async def providers_health() -> dict[str, Any]:
    existing = {
        item["name"]: item
        for item in provider_health.snapshot(
            PROVIDER_HEALTH_STALE_AFTER_S,
            now=datetime.now(UTC),
        )
    }
    pumpportal = existing.get("pumpportal", {})
    pumpportal["name"] = "pumpportal"
    pumpportal["configured"] = True
    pumpportal["last_result_healthy"] = pumpportal.get("healthy")
    pumpportal["healthy"] = bool(crawler.connected and crawler.ready)
    pumpportal["stale"] = False
    pumpportal["stale_after_seconds"] = None
    pumpportal["health_state"] = (
        "healthy"
        if pumpportal["healthy"]
        else "awaiting_persisted_event"
        if crawler.connected
        else "disconnected"
    )
    pumpportal["last_persisted_event_at"] = crawler.last_persisted_token_event_at
    existing["pumpportal"] = pumpportal
    configured = {
        "pumpportal": True,
        "solana_pump_rpc": settings.pump_rpc_discovery_enabled,
        "dexscreener": True,
        "jupiter": True,
        "pump_curve_rpc": engine.risk.rpc.configured,
        "rugcheck": settings.rugcheck_enabled,
        "token_risk_provider": bool(settings.token_risk_provider_url),
        "helius_das": bool(settings.helius_api_key),
        "geckoterminal": True,
    }
    providers = []
    for name, is_configured in configured.items():
        providers.append(
            existing.get(
                name,
                {
                    "name": name,
                    "configured": is_configured,
                    "healthy": None,
                    "consecutive_failures": 0,
                    "last_success_at": None,
                    "last_failure_at": None,
                    "last_latency_ms": None,
                    "last_error_type": None,
                    "last_success_age_seconds": None,
                    "stale_after_seconds": PROVIDER_HEALTH_STALE_AFTER_S.get(name),
                    "stale": False,
                    "last_result_healthy": None,
                    "health_state": "unconfigured" if not is_configured else "not_probed",
                },
            )
        )
    return {
        "providers": providers,
        "rpc": {
            "configured": engine.risk.rpc.configured,
            "providers": _rpc_health_view(engine.risk.rpc.health()),
            "read_only": True,
        },
    }


telegram.provider_status = providers_health


@app.get("/status")
async def status() -> dict[str, Any]:
    return {
        "project": "HAISE AI HUNTER PRO",
        "pid": os.getpid(),
        "instance_id": _instance_id,
        "project_fingerprint": _project_fingerprint,
        "mode": "live" if settings.live_trading_enabled and not settings.paper_trading else "paper",
        "paused": await get_flag("paused"),
        "pause_state_reason": await get_value("pause_reason", "legacy_pause_source_unrecorded"),
        "pause_state_changed_at": await get_value("pause_changed_at"),
        "killed": await get_flag("killed"),
        "reconcile_required": await get_flag("reconcile_required"),
        "consecutive_loss_shutdown": await get_flag("consecutive_loss_shutdown"),
        "crawler_connected": crawler.connected,
        "crawler_ready": crawler.ready,
        "crawler_state": _crawler_state(),
        "crawler_diagnostics": crawler.health(),
        "crawler_persisted_token_event_count": crawler.persisted_token_event_count,
        "crawler_last_persisted_token_event_at": crawler.last_persisted_token_event_at,
        "subscribed_token_count": len(crawler.token_subscriptions),
        "tracked_wallet_count": len(settings.wallet_addresses),
        "portfolio_reference_sol": settings.initial_portfolio_sol,
        "paper_entry_strategy": settings.paper_entry_strategy,
        "paper_strategy_stage": (
            "disabled"
            if settings.paper_entry_strategy == "disabled"
            else "unvalidated_experimental_paper_only"
        ),
        "live_enabled": settings.live_trading_enabled,
        "position_monitor": engine.position_monitor_status,
        "market_enrichment": dict(_market_enrichment_status),
        "candlestick_collection": dict(_candle_collection_status),
        "public_wallet_monitor": dict(_wallet_monitor_status),
        "shadow_research": dict(RESEARCH_STATUS),
        "dashboard_analytics": _dashboard_analytics_health(),
        "telegram_control": {
            "configured": bool(settings.telegram_bot_token and settings.telegram_chat_ids),
            "alerts_enabled": settings.telegram_alerts_enabled,
            "training_category_enabled": "training" in settings.telegram_notification_category_ids,
            "quiet_hours_configured": bool(settings.telegram_quiet_hours),
            "poller_running": telegram_task is not None and not telegram_task.done(),
            "last_successful_poll_at": telegram.last_poll_at,
            "last_poll_error_type": telegram.last_poll_error_type,
            "last_poll_http_status": telegram.last_poll_http_status,
            "last_poll_api_error_code": telegram.last_poll_api_error_code,
            "last_poll_error_reason": telegram.last_poll_error_reason,
            "last_authorized_command": telegram.last_authorized_command,
            "last_authorized_command_at": telegram.last_authorized_command_at,
            "last_delivery_at": telegram.last_delivery_at,
            "last_notify_status": telegram.last_notify_status,
            "daily_summary_running": telegram_daily_summary_task is not None
            and not telegram_daily_summary_task.done(),
            "hourly_summary_running": telegram_hourly_summary_task is not None
            and not telegram_hourly_summary_task.done(),
            "experimental_paper_outbox": dict(_shadow_portfolio_notification_status),
        },
        "learning_runtime": ml_runtime.runtime_status(),
        "mature_research": dict(mature_research.STATUS),
    }


@app.get("/configuration", dependencies=[Depends(require_control_token)])
async def safe_configuration() -> dict[str, Any]:
    return {
        "mode": {
            "paper_trading": settings.paper_trading,
            "live_trading_enabled": settings.live_trading_enabled,
            "selected_paper_strategy": settings.paper_entry_strategy,
            "paper_strategy_stage": (
                "disabled"
                if settings.paper_entry_strategy == "disabled"
                else "unvalidated_experimental_paper_only"
            ),
        },
        "portfolio_limits": {
            "initial_reference_sol": settings.initial_portfolio_sol,
            "max_position_sol": settings.max_position_sol,
            "max_open_positions": settings.max_open_positions,
            "max_open_exposure_sol": settings.max_open_exposure_sol,
            "max_daily_loss_sol": settings.max_daily_loss_sol,
            "max_consecutive_losses": settings.max_consecutive_losses,
            "max_slippage_bps": settings.max_slippage_bps,
        },
        "data_sources": {
            "pumpportal_configured": bool(settings.pumpportal_ws_url),
            "pumpportal_trade_stream_enabled": bool(
                settings.pumpportal_subscribe_trades and settings.pumpportal_api_key
            ),
            "solana_rpc_configured": engine.risk.rpc.configured,
            "helius_rpc_configured": bool(settings.helius_api_key),
            "ankr_rpc_fallback_configured": bool(settings.ankr_api_key),
            "rpc_fallback_count": len(settings.rpc_fallback_urls),
            "dexscreener_configured": True,
            "jupiter_api_key_configured": bool(settings.jupiter_api_key),
            "rugcheck_enabled": settings.rugcheck_enabled,
            "token_risk_provider_configured": bool(settings.token_risk_provider_url),
            "telegram_configured": bool(settings.telegram_bot_token and settings.telegram_chat_ids),
            "api_control_token_configured": bool(
                control_token_resolver.resolve(settings.api_control_token)
            ),
        },
        "telegram_notifications": {
            "categories": settings.telegram_notification_categories,
            "quiet_hours": settings.telegram_quiet_hours,
            "time_zone": "server local time",
            "live_trading_enabled": False,
        },
        "freshness": {
            "max_market_data_age_s": settings.max_market_data_age_s,
            "rpc_health_interval_s": settings.rpc_health_interval_s,
        },
        "paper_position_management": {
            "independent_monitor_enabled": settings.position_monitor_enabled,
            "monitor_interval_s": settings.position_monitor_interval_s,
            "stop_loss_fraction": settings.stop_loss_fraction,
            "partial_take_profit_fraction": settings.partial_take_profit_fraction,
            "partial_take_profit_size_fraction": settings.partial_take_profit_size_fraction,
            "take_profit_fraction": settings.take_profit_fraction,
            "trailing_drawdown_fraction": settings.trailing_drawdown_fraction,
            "max_holding_seconds": settings.max_holding_seconds,
            "liquidity_exit_drop_fraction": settings.max_liquidity_drop_fraction,
        },
        "strategy_cooldown_seconds": {
            strategy: settings.strategy_cooldown_seconds(strategy)
            for strategy in IndependentStrategyEngine.STRATEGIES
        },
    }


@app.get("/configuration/setup", dependencies=[Depends(require_control_token)])
async def provider_setup_status() -> dict[str, Any]:
    env_overrides = [
        key
        for key in (
            "HELIUS_API_KEY",
            "ANKR_API_KEY",
            "SOLANA_RPC_FALLBACK_URLS",
            "PAPER_ENTRY_STRATEGY",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_ALLOWED_CHAT_IDS",
            "TELEGRAM_ALLOWED_USER_IDS",
            "TELEGRAM_NOTIFICATION_CATEGORIES",
            "TELEGRAM_QUIET_HOURS",
        )
        if key in os.environ
    ]
    primary_url = settings.primary_rpc_url.get_secret_value() if settings.primary_rpc_url else ""
    primary_host = urlsplit(primary_url).hostname
    primary_label = {
        "api.mainnet.solana.com": "Solana public RPC",
        "mainnet.helius-rpc.com": "Helius",
        "rpc.ankr.com": "Ankr",
        "solana-rpc.publicnode.com": "PublicNode",
    }.get(primary_host, "Configured endpoint")
    fallback_labels: list[str] = []
    for endpoint in settings.rpc_fallback_urls:
        host = urlsplit(endpoint).hostname
        if not host:
            continue
        provider = {
            "solana-rpc.publicnode.com": "PublicNode",
            "rpc.ankr.com": "Ankr",
            "api.mainnet.solana.com": "Solana public RPC (shared, rate-limited)",
        }.get(host, host)
        if provider not in fallback_labels:
            fallback_labels.append(provider)
    return {
        "credentials": {
            "helius_api_key_configured": bool(settings.helius_api_key),
            "j7tracker_renewal_configured": SESSION_PATH.is_file(),
            "ankr_api_key_configured": bool(settings.ankr_api_key),
            "telegram_bot_token_configured": bool(settings.telegram_bot_token),
            "telegram_chat_ids_configured": bool(settings.telegram_chat_ids),
            "telegram_admin_user_ids_configured": bool(settings.telegram_user_ids),
        },
        "rpc": {
            "primary": primary_label,
            "fallbacks": fallback_labels,
            "public_fallback_enabled": any(
                urlsplit(url).hostname in {"api.mainnet.solana.com", "solana-rpc.publicnode.com"}
                for url in settings.rpc_fallback_urls
            ),
            "read_only": True,
        },
        "dotenv_file_exists": (_project_root / ".env").is_file(),
        "environment_overrides": env_overrides,
        "restart_required": False,
        "live_trading_enabled": False,
        "secrets_returned": False,
    }


@app.post("/configuration/setup", dependencies=[Depends(require_control_token)])
async def save_provider_setup(body: ProviderSetupInput, request: Request) -> dict[str, Any]:
    client_host = request.client.host if request.client else ""
    if client_host not in {"127.0.0.1", "::1", "testclient"}:
        raise HTTPException(
            status_code=403,
            detail="Credential setup is available only from the local machine",
        )

    candidate_values = {
        "HELIUS_API_KEY": body.helius_api_key,
        "ANKR_API_KEY": body.ankr_api_key,
        "TELEGRAM_BOT_TOKEN": body.telegram_bot_token,
        "TELEGRAM_ALLOWED_CHAT_IDS": body.telegram_allowed_chat_ids,
        "TELEGRAM_ALLOWED_USER_IDS": body.telegram_allowed_user_ids,
    }
    clear_flags = {
        "HELIUS_API_KEY": body.clear_helius_api_key,
        "ANKR_API_KEY": body.clear_ankr_api_key,
        "TELEGRAM_BOT_TOKEN": body.clear_telegram_bot_token,
        "TELEGRAM_ALLOWED_CHAT_IDS": body.clear_telegram_allowed_chat_ids,
        "TELEGRAM_ALLOWED_USER_IDS": body.clear_telegram_allowed_user_ids,
    }
    updates: dict[str, str | None] = {}
    for key, value in candidate_values.items():
        if clear_flags[key]:
            updates[key] = None
        elif value is not None:
            normalized = value.strip()
            if not normalized:
                continue
            if any(character.isspace() for character in normalized) or any(
                ord(character) < 32 for character in normalized
            ):
                raise HTTPException(status_code=422, detail=f"{key} contains invalid whitespace")
            if key in {"TELEGRAM_ALLOWED_CHAT_IDS", "TELEGRAM_ALLOWED_USER_IDS"}:
                parts = normalized.split(",")
                if len(parts) > 100 or any(
                    not re.fullmatch(r"-?\d+", part.strip())
                    or (key.endswith("USER_IDS") and part.strip().startswith("-"))
                    for part in parts
                ):
                    raise HTTPException(
                        status_code=422, detail=f"{key} must be comma-separated numeric IDs"
                    )
                normalized = ",".join(dict.fromkeys(part.strip() for part in parts))
            updates[key] = normalized
    if body.enable_public_rpc_fallback is not None:
        fallbacks = (
            [
                item.strip()
                for item in settings.solana_rpc_fallback_urls.get_secret_value().split(",")
                if item.strip()
            ]
            if settings.solana_rpc_fallback_urls
            else []
        )
        has_public_fallback = any(
            urlsplit(url).hostname in {"api.mainnet.solana.com", "solana-rpc.publicnode.com"}
            for url in fallbacks
        )
        if body.enable_public_rpc_fallback and not has_public_fallback:
            fallbacks.append(PUBLIC_SOLANA_RPC_URL)
        elif not body.enable_public_rpc_fallback and has_public_fallback:
            fallbacks = [
                url
                for url in fallbacks
                if urlsplit(url).hostname
                not in {"api.mainnet.solana.com", "solana-rpc.publicnode.com"}
            ]
        updates["SOLANA_RPC_FALLBACK_URLS"] = ",".join(fallbacks) or None
    if not updates:
        raise HTTPException(
            status_code=422, detail="Enter a provider credential or select a clear option"
        )
    overrides = sorted(key for key in updates if key in os.environ)
    if overrides:
        raise HTTPException(
            status_code=409,
            detail={
                "message": "These settings are overridden by the service process environment; clear those overrides and restart before saving.",
                "keys": overrides,
            },
        )
    try:
        written_keys = atomic_update_env_file(_project_root / ".env", updates)
    except ConfigurationWriteError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    logging.info("Local provider setup updated keys: %s", ",".join(written_keys))
    return {
        "saved": True,
        "written_keys": written_keys,
        "restart_required": True,
        "credentials_returned": False,
        "live_trading_enabled": False,
        "public_rpc_fallback_enabled": body.enable_public_rpc_fallback
        if body.enable_public_rpc_fallback is not None
        else any(
            urlsplit(url).hostname in {"api.mainnet.solana.com", "solana-rpc.publicnode.com"}
            for url in settings.rpc_fallback_urls
        ),
    }


@app.post("/configuration/paper-strategy", dependencies=[Depends(require_control_token)])
async def save_paper_strategy(body: PaperStrategyInput, request: Request) -> dict[str, Any]:
    client_host = request.client.host if request.client else ""
    if client_host not in {"127.0.0.1", "::1", "testclient"}:
        raise HTTPException(
            status_code=403,
            detail="Paper strategy configuration is available only from the local machine",
        )
    if not settings.paper_trading or settings.live_trading_enabled:
        raise HTTPException(
            status_code=409,
            detail="Paper strategy changes require paper mode with live trading disabled",
        )
    if "PAPER_ENTRY_STRATEGY" in os.environ:
        raise HTTPException(
            status_code=409,
            detail="PAPER_ENTRY_STRATEGY is overridden by the service process environment",
        )
    try:
        written = atomic_update_env_file(
            _project_root / ".env", {"PAPER_ENTRY_STRATEGY": body.strategy_id}
        )
    except ConfigurationWriteError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    settings.paper_entry_strategy = body.strategy_id
    logging.info("Paper-only strategy selection updated: %s", body.strategy_id)
    return {
        "saved": True,
        "written_keys": written,
        "strategy_id": settings.paper_entry_strategy,
        "strategy_stage": "disabled"
        if settings.paper_entry_strategy == "disabled"
        else "unvalidated_experimental_paper_only",
        "restart_required": False,
        "live_trading_enabled": False,
        "paper_trading": True,
    }


@app.post("/configuration/telegram/preferences", dependencies=[Depends(require_control_token)])
async def save_telegram_notification_preferences(
    body: TelegramNotificationPreferencesInput,
    request: Request,
) -> dict[str, Any]:
    client_host = request.client.host if request.client else ""
    if client_host not in {"127.0.0.1", "::1", "testclient"}:
        raise HTTPException(
            status_code=403,
            detail="Telegram notification preferences are available only from the local machine",
        )
    updates = {
        "TELEGRAM_NOTIFICATION_CATEGORIES": body.categories,
        "TELEGRAM_QUIET_HOURS": body.quiet_hours or None,
    }
    overridden = sorted(key for key in updates if key in os.environ)
    if overridden:
        raise HTTPException(
            status_code=409,
            detail={
                "message": "Telegram preferences are overridden by the service process environment.",
                "keys": overridden,
            },
        )
    try:
        written = atomic_update_env_file(_project_root / ".env", updates)
    except ConfigurationWriteError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    settings.telegram_notification_categories = body.categories
    settings.telegram_quiet_hours = body.quiet_hours
    logging.info(
        "Telegram notification preferences updated: selected_categories=%d quiet_hours_configured=%s",
        len(settings.telegram_notification_category_ids),
        bool(settings.telegram_quiet_hours),
    )
    return {
        "saved": True,
        "written_keys": written,
        "categories": settings.telegram_notification_categories,
        "quiet_hours": settings.telegram_quiet_hours,
        "time_zone": "server local time",
        "restart_required": False,
        "live_trading_enabled": False,
    }


@app.post("/configuration/telegram/test", dependencies=[Depends(require_control_token)])
async def send_telegram_test() -> dict[str, Any]:
    if not settings.telegram_bot_token or not settings.telegram_chat_ids:
        raise HTTPException(
            status_code=409,
            detail="Configure Telegram credentials and restart the service before testing delivery",
        )
    result = await telegram.test_delivery()
    if not result.get("delivered"):
        raise HTTPException(status_code=502, detail=result)
    return result


@app.get("/tokens", dependencies=[Depends(require_control_token)])
async def tokens(
    limit: int = Query(default=100, ge=1, le=500),
    hours: int = Query(default=24, ge=1, le=168),
    status_filter: str | None = Query(default=None, alias="status"),
    session: AsyncSession = Depends(get_session),
    compact: bool = False,
) -> list[dict[str, Any]]:
    query = (
        select(Token)
        .where(Token.last_event_at >= datetime.now(UTC) - timedelta(hours=hours))
        .order_by(desc(Token.last_event_at))
        .limit(limit)
    )
    if status_filter:
        query = query.where(Token.status == status_filter)
    rows = (await session.execute(query)).scalars().all()
    market_data = await _latest_market_snapshots(session, [row.mint for row in rows])
    result = []
    for row in rows:
        view = token_view(row, settings.max_market_data_age_s)
        market = market_data.get(row.mint)
        if compact:
            view.pop("risk_evidence", None)
            market = _compact_market_view(market)
        result.append({**view, "market_data": market})
    return result


@app.get("/events", dependencies=[Depends(require_control_token)])
async def event_history(
    limit: int = Query(default=100, ge=1, le=500),
    mint: str | None = Query(default=None, min_length=1, max_length=64),
    session: AsyncSession = Depends(get_session),
) -> list[dict[str, Any]]:
    query = select(ChainEvent).order_by(desc(ChainEvent.observed_at), desc(ChainEvent.id))
    if mint:
        query = query.where(ChainEvent.mint == mint)
    rows = (await session.execute(query.limit(limit))).scalars().all()
    return [
        {
            "id": row.id,
            "mint": row.mint,
            "event_type": row.event_type,
            "signature": row.signature,
            "observed_at": row.observed_at,
            "source": "PumpPortal WebSocket",
            "payload_included": False,
        }
        for row in rows
    ]


@app.get("/audit", dependencies=[Depends(require_control_token)])
async def audit_log(
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
) -> list[dict[str, Any]]:
    reviews = (
        (
            await session.execute(
                select(KillReviewAudit).order_by(desc(KillReviewAudit.occurred_at)).limit(limit)
            )
        )
        .scalars()
        .all()
    )
    orders = (
        (
            await session.execute(
                select(TradeOrder).order_by(desc(TradeOrder.requested_at)).limit(limit)
            )
        )
        .scalars()
        .all()
    )
    entries = [
        {
            "occurred_at": row.occurred_at,
            "kind": "kill_list_review",
            "entity_id": row.entity_id,
            "action": row.action,
            "previous_status": row.previous_status,
            "new_status": row.new_status,
            "reviewer": row.reviewer,
            "note": row.note,
        }
        for row in reviews
    ]
    entries.extend(
        {
            "occurred_at": row.completed_at or row.requested_at,
            "kind": "trade_order",
            "order_id": row.id,
            "mint": row.mint,
            "side": row.side,
            "mode": row.mode,
            "status": row.status,
            "requested_at": row.requested_at,
            "completed_at": row.completed_at,
            "error_type": row.error_type,
            "error_detail": row.error_detail,
        }
        for row in orders
    )

    def timestamp(entry: dict[str, Any]) -> float:
        value = entry.get("occurred_at")
        if not isinstance(value, datetime):
            return float("-inf")
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.timestamp()

    entries.sort(key=timestamp, reverse=True)
    return entries[:limit]


@app.get("/opportunities", dependencies=[Depends(require_control_token)])
async def opportunities(
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
    compact: bool = False,
) -> list[dict[str, Any]]:
    active_cutoff = datetime.now(UTC) - timedelta(hours=24)
    token_rows = (
        (
            await session.execute(
                select(Token)
                .where(Token.last_event_at >= active_cutoff)
                .order_by(desc(Token.score), desc(Token.last_event_at))
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    if not token_rows:
        return []
    mints = [row.mint for row in token_rows]
    latest_observation_ids = (
        select(func.max(TokenObservation.id))
        .where(TokenObservation.mint.in_(mints))
        .group_by(TokenObservation.mint)
    )
    observation_rows = (
        (
            await session.execute(
                select(TokenObservation).where(TokenObservation.id.in_(latest_observation_ids))
            )
        )
        .scalars()
        .all()
    )
    latest_by_mint = {row.mint: row for row in observation_rows}
    market_by_mint = await _latest_market_snapshots(session, mints)
    result = []
    for token in token_rows:
        observation = latest_by_mint.get(token.mint)
        derived = observation.derived_metrics if observation else {}
        opportunity = derived.get("opportunity") if isinstance(derived, dict) else None
        strategies = derived.get("strategies") if isinstance(derived, dict) else None
        if not isinstance(opportunity, dict):
            opportunity = rank_opportunity(
                token,
                derived if isinstance(derived, dict) else {},
                settings,
                token.risk_evidence if isinstance(token.risk_evidence, dict) else None,
                strategies if isinstance(strategies, dict) else None,
            )
        market_data = market_by_mint.get(token.mint)
        if compact:
            opportunity = _compact_opportunity_view(opportunity)
            market_data = _compact_market_view(market_data)
        result.append(
            {
                "token": _list_token_view(token, compact=compact),
                "market_data": market_data,
                "opportunity": opportunity,
                "strategies": {}
                if compact
                else (strategies if isinstance(strategies, dict) else {}),
                "latest_observation_at": observation.observed_at if observation else None,
                "observation_source": observation.source if observation else None,
            }
        )
    return result


def _list_token_view(token: Token, *, compact: bool) -> dict[str, Any]:
    view = token_view(token, settings.max_market_data_age_s)
    if compact:
        view.pop("risk_evidence", None)
    return view


def _compact_market_view(market: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(market, dict):
        return None
    values = market.get("values") if isinstance(market.get("values"), dict) else {}
    return {
        key: market[key]
        for key in ("status", "source", "observed_at", "age_seconds", "stale")
        if key in market
    } | {
        "values": {
            key: values[key]
            for key in ("liquidity_sol_estimate", "liquidity_kind")
            if key in values
        }
    }


def _compact_opportunity_view(opportunity: dict[str, Any]) -> dict[str, Any]:
    result = {
        key: opportunity[key]
        for key in (
            "score",
            "confidence",
            "risk_score",
            "entry_eligible",
            "eligible_by_score",
            "score_kind",
        )
        if key in opportunity
    }
    for key in ("reasons_to_reject", "missing_evidence", "reasons_to_enter"):
        value = opportunity.get(key)
        if isinstance(value, list):
            result[key] = value[:8]
    return result


@app.get("/tokens/{mint}", dependencies=[Depends(require_control_token)])
async def token_detail(mint: str, session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    token = await session.scalar(select(Token).where(Token.mint == mint))
    if token is None:
        raise HTTPException(status_code=404, detail="Token not found")
    latest = await session.scalar(
        select(TokenObservation)
        .where(TokenObservation.mint == mint)
        .order_by(desc(TokenObservation.observed_at), desc(TokenObservation.id))
        .limit(1)
    )
    market_by_mint = await _latest_market_snapshots(session, [mint])
    return {
        "token": token_view(token, settings.max_market_data_age_s),
        "market_data": market_by_mint.get(mint),
        "latest_observation": (
            {
                "source": latest.source,
                "event_type": latest.event_type,
                "observed_at": latest.observed_at,
                "source_timestamp": latest.source_timestamp,
                "source_timestamp_field": latest.source_timestamp_field,
                "verification": latest.verification,
                "confidence": latest.confidence,
                "confidence_basis": latest.confidence_basis,
                "field_status": latest.field_status,
                "observed_values": latest.observed_values,
                "derived_metrics": latest.derived_metrics,
                "risk_evidence": latest.risk_evidence,
            }
            if latest
            else None
        ),
    }


@app.get("/tokens/{mint}/technical-analysis", dependencies=[Depends(require_control_token)])
async def token_technical_analysis(
    mint: str,
    timeframe: Literal["1m", "5m", "15m", "1h", "4h", "1d"] = Query(default="1m"),
    limit: int = Query(default=100, ge=20, le=250),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    """Fetch, validate, persist, and summarize public completed DEX candles."""
    if not _valid_mint(mint):
        raise HTTPException(status_code=422, detail="Mint address is invalid")
    async with _candle_collection_lock:
        try:
            return await asyncio.wait_for(
                _token_technical_snapshot(session, mint, timeframe=timeframe, limit=limit),
                timeout=30.0,
            )
        except TimeoutError as exc:
            raise HTTPException(
                status_code=504,
                detail="Public OHLCV analysis timed out; no candle result was assumed.",
            ) from exc


@app.get("/research/knowledge", dependencies=[Depends(require_control_token)])
async def research_knowledge(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    sources = await read_professional_knowledge(session)
    return {
        "status": "reviewed_sources_available" if sources else "knowledge_catalog_not_seeded",
        "source_count": len(sources),
        "sources": sources,
        "automated_web_research": "not_enabled; sources below were manually reviewed and persisted",
        "limitations": [
            "Source summaries are paraphrases and do not assert profitability.",
            "Some trader references are bibliographic only because complete rules or redistribution rights were not established.",
            "No source-provided result is treated as a validated HAISE experiment.",
        ],
    }


@app.get("/research/candle-replay", dependencies=[Depends(require_control_token)])
async def research_candle_replay() -> dict[str, Any]:
    """Return the fixed, offline candle replay report without scanning source data."""
    report_path = (
        _project_root
        / "outputs"
        / "ml_lab"
        / "technical_research"
        / "pumpfun_v2_1m_candle_rules_v2.json"
    )
    try:
        resolved_path = report_path.resolve()
        if _project_root.resolve() not in resolved_path.parents:
            raise ValueError("report path escaped its configured directory")
        if not resolved_path.is_file():
            return {
                "status": "not_run",
                "historical_only": True,
                "execution_eligible": False,
                "message": "The bounded historical candle replay has not produced a report.",
            }
        if resolved_path.stat().st_size > 1_000_000:
            raise ValueError("report exceeds the bounded response size")
        report = json.loads(resolved_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
        logging.warning("Candle replay report unavailable (%s)", type(exc).__name__)
        raise HTTPException(
            status_code=503,
            detail="Historical candle replay report is unavailable or invalid.",
        ) from exc
    if report.get("status") != "completed_exploratory_mark_research":
        raise HTTPException(status_code=503, detail="Historical candle replay is incomplete.")
    return {
        "status": "report_available",
        "historical_only": True,
        "execution_eligible": False,
        "report": report,
    }


@app.post("/market/enrich", dependencies=[Depends(require_control_token)])
async def refresh_market_data(
    mint: str | None = Query(default=None, min_length=32, max_length=44),
    limit: int = Query(default=30, ge=1, le=30),
) -> dict[str, Any]:
    """Manually refresh up to 30 recent public market-data snapshots; no trading occurs."""
    if mint and not _valid_mint(mint):
        raise HTTPException(status_code=422, detail="Mint address is invalid")
    try:
        return await asyncio.wait_for(
            enrich_market_data_once(mint=mint, limit=limit, force=True), timeout=25.0
        )
    except TimeoutError as exc:
        raise HTTPException(status_code=504, detail="Market-data refresh timed out") from exc
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=502, detail="Market-data provider is unavailable") from exc


@app.post("/tokens/{mint}/analyze-risk", dependencies=[Depends(require_control_token)])
async def analyze_token_risk(
    mint: str, session: AsyncSession = Depends(get_session)
) -> dict[str, Any]:
    """Run and persist read-only risk checks; this endpoint never creates paper orders."""
    token = await session.scalar(select(Token).where(Token.mint == mint))
    if token is None:
        raise HTTPException(status_code=404, detail="Token not found")
    market_snapshot = await session.scalar(
        select(TokenObservation)
        .where(
            TokenObservation.mint == mint,
            TokenObservation.event_type == "market_snapshot",
        )
        .order_by(desc(TokenObservation.id))
        .limit(1)
    )
    market_metrics = _risk_metrics_from_market_snapshot(market_snapshot)
    try:
        evidence = await asyncio.wait_for(
            engine.risk.inspect(session, token, market_metrics=market_metrics), timeout=60.0
        )
    except TimeoutError as exc:
        raise HTTPException(status_code=504, detail="Read-only risk analysis timed out") from exc
    token.risk_evidence = evidence
    token.risk_state = "verified" if evidence.get("verified") is True else "blocked"
    token.status = "candidate" if evidence.get("verified") is True else "blocked"
    prior = await session.scalar(
        select(TokenObservation)
        .where(TokenObservation.mint == mint)
        .order_by(desc(TokenObservation.id))
        .limit(1)
    )
    prior_metrics = (
        prior.derived_metrics if prior and isinstance(prior.derived_metrics, dict) else {}
    )
    strategies = prior_metrics.get("strategies")
    if not isinstance(strategies, dict):
        strategies = {}
    opportunity = rank_opportunity(
        token,
        prior_metrics,
        settings,
        evidence,
        strategies,
    )
    token.score = opportunity["score"]
    fingerprint = hashlib.sha256(f"risk-analysis:{mint}:{uuid.uuid4().hex}".encode()).hexdigest()
    now = datetime.now(UTC)
    session.add(
        TokenObservation(
            mint=mint,
            event_fingerprint=fingerprint,
            source="HAISE read-only risk engine",
            event_type="risk_analysis",
            observed_at=now,
            source_timestamp=now,
            source_timestamp_field="analysis_completed_at",
            verification="risk_evidence",
            confidence=None,
            confidence_basis="Deterministic checks with provider provenance; unresolved mandatory evidence remains blocking.",
            field_status={
                "risk_analysis": "verified" if evidence.get("verified") is True else "incomplete",
                "entry_decision": "blocked unless every separate deterministic gate passes",
            },
            observed_values={
                "checks": evidence.get("checks", {}),
                "provenance": evidence.get("provenance", {}),
            },
            derived_metrics={
                **prior_metrics,
                "opportunity": opportunity,
                "strategies": strategies,
                "risk_evidence": evidence,
            },
            risk_evidence=evidence,
        )
    )
    await session.commit()
    return {
        "mint": mint,
        "risk_evidence": evidence,
        "opportunity": opportunity,
        "paper_order_created": False,
        "live_trading_enabled": False,
    }


@app.get("/tokens/{mint}/observations", dependencies=[Depends(require_control_token)])
async def token_observations(
    mint: str,
    limit: int = Query(default=100, ge=1, le=500),
    before_id: int | None = Query(default=None, ge=1),
    session: AsyncSession = Depends(get_session),
) -> list[dict[str, Any]]:
    query = select(TokenObservation).where(TokenObservation.mint == mint)
    if before_id is not None:
        query = query.where(TokenObservation.id < before_id)
    rows = (
        (
            await session.execute(
                query.order_by(desc(TokenObservation.observed_at), desc(TokenObservation.id)).limit(
                    limit
                )
            )
        )
        .scalars()
        .all()
    )
    return [
        {
            "id": row.id,
            "mint": row.mint,
            "event_fingerprint": row.event_fingerprint,
            "source": row.source,
            "event_type": row.event_type,
            "observed_at": row.observed_at,
            "source_timestamp": row.source_timestamp,
            "source_timestamp_field": row.source_timestamp_field,
            "verification": row.verification,
            "confidence": row.confidence,
            "confidence_basis": row.confidence_basis,
            "field_status": row.field_status,
            "observed_values": row.observed_values,
            "derived_metrics": row.derived_metrics,
            "risk_evidence": row.risk_evidence,
        }
        for row in rows
    ]


@app.get("/tokens/{mint}/market-windows", dependencies=[Depends(require_control_token)])
async def token_market_windows(
    mint: str,
    hours: int = Query(default=24, ge=1, le=168),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    now = datetime.now(UTC)
    cutoff = now - timedelta(hours=hours)
    rows = (
        await session.execute(
            select(ChainEvent.observed_at, ChainEvent.event_type, ChainEvent.payload)
            .where(
                ChainEvent.mint == mint,
                ChainEvent.event_type.in_(("buy", "sell")),
                ChainEvent.observed_at >= cutoff,
                ChainEvent.observed_at <= now + timedelta(seconds=10),
            )
            .order_by(desc(ChainEvent.observed_at), desc(ChainEvent.id))
            .limit(10_001)
        )
    ).all()
    truncated = len(rows) > 10_000
    rows = rows[:10_000]
    trade_rows: list[tuple[float, str, float, str | None]] = []
    for row in rows:
        timestamp = row.observed_at
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=UTC)
        payload = row.payload if isinstance(row.payload, dict) else {}
        side = row.event_type if row.event_type in {"buy", "sell"} else ""
        if not side:
            continue
        try:
            amount = float(payload.get("solAmount") or 0)
        except (TypeError, ValueError):
            amount = 0.0
        if not math.isfinite(amount) or amount < 0:
            amount = 0.0
        wallet = payload.get("traderPublicKey") or payload.get("user")
        trade_rows.append((timestamp.timestamp(), side, amount, str(wallet) if wallet else None))
    now_epoch = now.timestamp()
    windows = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600}
    windows[f"requested_{hours}h"] = hours * 3600
    result = {
        label: aggregate_trade_events(trade_rows, seconds, now_epoch)
        for label, seconds in windows.items()
    }
    for window in result.values():
        if truncated:
            window["completeness"] = "truncated_database_query"
    latest_market = (await _latest_market_snapshots(session, [mint])).get(mint)
    dex_values = (latest_market or {}).get("values") or {}
    dex_volume = dex_values.get("volume") if isinstance(dex_values.get("volume"), dict) else {}
    dex_transactions = (
        dex_values.get("transactions") if isinstance(dex_values.get("transactions"), dict) else {}
    )
    dex_changes = (
        dex_values.get("price_change_fraction")
        if isinstance(dex_values.get("price_change_fraction"), dict)
        else {}
    )
    provider_windows = {}
    for label, provider_label in (("1m", None), ("5m", "m5"), ("15m", None), ("1h", "h1")):
        if provider_label is None or dex_values.get("status") != "observed":
            provider_windows[label] = {
                "status": "not_provided_by_source",
                "source": "DexScreener indexed pair API",
                "transaction_count": None,
                "volume_usd": None,
                "unique_buyers": None,
                "unique_sellers": None,
            }
            continue
        counts = dex_transactions.get(provider_label) or {}
        buy_count = counts.get("buys")
        sell_count = counts.get("sells")
        provider_windows[label] = {
            "status": "observed"
            if buy_count is not None or sell_count is not None
            else "unavailable",
            "source": "DexScreener indexed pair API",
            "observed_at": latest_market.get("observed_at"),
            "data_age_seconds": latest_market.get("age_seconds"),
            "transaction_count": (
                buy_count + sell_count
                if isinstance(buy_count, int) and isinstance(sell_count, int)
                else None
            ),
            "buys": buy_count,
            "sells": sell_count,
            "volume_usd": (dex_volume.get(provider_label) or {}).get("usd"),
            "price_change_fraction": dex_changes.get(provider_label),
            "unique_buyers": None,
            "unique_sellers": None,
            "completeness": "provider indexer aggregate; coverage and unique traders are not available",
        }
    return {
        "mint": mint,
        "observed_at": now,
        "requested_hours": hours,
        "windows": result,
        "provider_windows": provider_windows,
        "market_data_status": latest_market.get("status") if latest_market else "not_checked",
        "events_considered": len(rows),
        "query_truncated": truncated,
        "source": "Persisted PumpPortal source events, aggregated by local receipt time",
        "trade_subscription_enabled": settings.pumpportal_subscribe_trades,
        "crawler_connected": crawler.connected,
        "overall_completeness": "unknown; provider stream and account coverage cannot be assumed complete",
    }


@app.get("/strategies", dependencies=[Depends(require_control_token)])
async def strategies(
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
    compact: bool = False,
) -> dict[str, Any]:
    rows = (
        (
            await session.execute(
                select(TokenObservation)
                .order_by(desc(TokenObservation.observed_at), desc(TokenObservation.id))
                .limit(limit * 4)
            )
        )
        .scalars()
        .all()
    )
    seen: set[str] = set()
    latest = []
    for row in rows:
        if row.mint in seen:
            continue
        seen.add(row.mint)
        evaluations = (row.derived_metrics or {}).get("strategies") or {}
        if compact and isinstance(evaluations, dict):
            compact_evaluations = {}
            for strategy_id, evaluation in evaluations.items():
                if not isinstance(evaluation, dict):
                    continue
                compact_evaluations[strategy_id] = {
                    key: evaluation[key]
                    for key in (
                        "score",
                        "signal_detected",
                        "risk_score",
                        "paper_entry_candidate",
                        "evaluation_status",
                        "condition_states",
                        "blockers",
                        "unavailable_conditions",
                    )
                    if key in evaluation
                }
                if isinstance(evaluation.get("explanation"), str):
                    compact_evaluations[strategy_id]["explanation"] = evaluation["explanation"][
                        :240
                    ]
            evaluations = compact_evaluations
        latest.append(
            {
                "mint": row.mint,
                "observed_at": row.observed_at,
                "selected_strategy": settings.paper_entry_strategy,
                "evaluations": evaluations,
            }
        )
        if len(latest) >= limit:
            break
    top_by_strategy = {}
    diagnostics = {}
    for strategy_id in IndependentStrategyEngine.STRATEGIES:
        signals = []
        counts: dict[str, Any] = {
            "evaluation_count": 0,
            "signal_count": 0,
            "evaluable_count": 0,
            "partial_count": 0,
            "unavailable_count": 0,
            "legacy_unclassified_count": 0,
            "conditions": {},
        }
        for token_row in latest:
            evaluation = token_row["evaluations"].get(strategy_id)
            if evaluation:
                counts["evaluation_count"] += 1
                if evaluation.get("signal_detected") is True:
                    counts["signal_count"] += 1
                status = evaluation.get("evaluation_status")
                if status == "evaluable":
                    counts["evaluable_count"] += 1
                elif status == "partial":
                    counts["partial_count"] += 1
                elif status == "unavailable":
                    counts["unavailable_count"] += 1
                else:
                    counts["legacy_unclassified_count"] += 1
                conditions = evaluation.get("condition_states")
                if not isinstance(conditions, dict):
                    raw_conditions = evaluation.get("conditions")
                    conditions = (
                        {
                            key: "passed"
                            if value is True
                            else "failed"
                            if value is False
                            else "unavailable"
                            for key, value in raw_conditions.items()
                        }
                        if isinstance(raw_conditions, dict) and status
                        else {}
                    )
                for condition, state in conditions.items():
                    bucket = counts["conditions"].setdefault(
                        condition, {"passed": 0, "failed": 0, "unavailable": 0}
                    )
                    if state in bucket:
                        bucket[state] += 1
                signals.append(
                    {
                        "mint": token_row["mint"],
                        "score": evaluation.get("score"),
                        "signal_detected": evaluation.get("signal_detected"),
                        "evaluation_status": evaluation.get(
                            "evaluation_status", "legacy_unclassified"
                        ),
                        "blockers": evaluation.get("blockers", []),
                        "unavailable_conditions": evaluation.get("unavailable_conditions", []),
                        "risk_score": evaluation.get("risk_score"),
                        "explanation": evaluation.get("explanation"),
                    }
                )
        top_by_strategy[strategy_id] = sorted(
            signals, key=lambda item: item.get("score") or 0, reverse=True
        )[:10]
        diagnostics[strategy_id] = counts
    return {
        "selected_paper_strategy": settings.paper_entry_strategy,
        "strategy_ids": list(IndependentStrategyEngine.STRATEGIES),
        "scores_combined": False,
        "latest_token_evaluations": latest,
        "evaluated_token_count": len(latest),
        "top_by_strategy": top_by_strategy,
        "diagnostics": diagnostics,
        "diagnostic_basis": (
            "Counts use the latest persisted evaluation per mint. Current null inputs are unavailable, "
            "observed threshold misses are failed, and pre-tristate records remain legacy_unclassified."
        ),
    }


@app.get("/performance", dependencies=[Depends(require_control_token)])
async def performance(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    closed_positions = (
        (
            await session.execute(
                select(Position)
                .where(Position.mode == "paper", Position.state == "closed")
                .order_by(desc(Position.closed_at))
                .limit(10_000)
            )
        )
        .scalars()
        .all()
    )
    orders = (
        (
            await session.execute(
                select(TradeOrder)
                .where(TradeOrder.mode == "paper")
                .order_by(desc(TradeOrder.requested_at))
                .limit(20_000)
            )
        )
        .scalars()
        .all()
    )
    ledger = (
        (
            await session.execute(
                select(PortfolioLedger)
                .where(PortfolioLedger.mode == "paper")
                .order_by(desc(PortfolioLedger.occurred_at))
                .limit(20_000)
            )
        )
        .scalars()
        .all()
    )
    return paper_performance(closed_positions, orders, ledger)


@app.get("/performance/history", dependencies=[Depends(require_control_token)])
async def performance_history(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    """Return a realized-only paper equity curve from persisted closed positions."""
    closed_positions = (
        (
            await session.execute(
                select(Position)
                .where(
                    Position.mode == "paper",
                    Position.state == "closed",
                    Position.closed_at.is_not(None),
                )
                .order_by(Position.closed_at, Position.id)
                .limit(10_000)
            )
        )
        .scalars()
        .all()
    )
    if not closed_positions:
        return {
            "basis": "closed paper positions only; unrealized returns excluded",
            "data_available": False,
            "points": [],
        }
    points = [
        {
            "observed_at": closed_positions[0].opened_at.isoformat(),
            "equity_sol": settings.initial_portfolio_sol,
            "cumulative_realized_pnl_sol": 0.0,
            "kind": "paper_reference_start",
        }
    ]
    cumulative = 0.0
    for position in closed_positions:
        cumulative += float(position.realized_pnl_sol or 0.0)
        points.append(
            {
                "observed_at": position.closed_at.isoformat(),
                "equity_sol": settings.initial_portfolio_sol + cumulative,
                "cumulative_realized_pnl_sol": cumulative,
                "kind": "closed_paper_position",
                "position_id": position.id,
                "strategy_id": position.strategy_id,
            }
        )
    return {
        "basis": "paper reference plus cumulative net realized P/L from closed paper positions; unrealized returns excluded",
        "data_available": True,
        "points": points,
    }


@app.get("/backtest", dependencies=[Depends(require_control_token)])
async def strategy_backtest(
    hours: int = Query(default=168, ge=1, le=720),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    async def build(analysis_session: AsyncSession) -> dict[str, Any]:
        cutoff = datetime.now(UTC) - timedelta(hours=hours)
        observations = list(
            (
                await analysis_session.execute(
                    select(TokenObservation)
                    .where(TokenObservation.observed_at >= cutoff)
                    .order_by(TokenObservation.observed_at, TokenObservation.id)
                    .limit(5_000)
                    .options(
                        load_only(
                            TokenObservation.id,
                            TokenObservation.mint,
                            TokenObservation.source,
                            TokenObservation.event_type,
                            TokenObservation.observed_at,
                            TokenObservation.source_timestamp,
                            TokenObservation.field_status,
                            TokenObservation.observed_values,
                            TokenObservation.derived_metrics,
                            TokenObservation.risk_evidence,
                        )
                    )
                )
            )
            .scalars()
            .all()
        )
        snapshots = snapshots_from_observations(observations)
        result = await asyncio.to_thread(HistoricalBacktester(settings).run, snapshots)
        result["requested_hours"] = hours
        result["record_limit"] = 5_000
        result["truncated"] = len(observations) == 5_000
        return result

    return await _cached_dashboard_analytics(
        f"backtest:{hours}",
        lambda: build(session),
        session,
        background_build=build,
        warming_value={"requested_hours": hours, "observations": 0, "strategies": {}},
    )


@app.get("/research/ml", dependencies=[Depends(require_control_token)])
async def ml_research_dashboard() -> dict[str, Any]:
    state = await asyncio.to_thread(ml_runtime.status)
    return {
        **state,
        "panels": {
            k: ml_runtime.message("/" + k, state)
            for k in ("datasets", "training", "models", "edge")
        },
    }


def _decode_studio_value(row: SystemState) -> dict[str, Any] | None:
    try:
        value = json.loads(row.value)
    except (TypeError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) else None


async def _studio_records(
    session: AsyncSession, prefix: str, *, limit: int = _STUDIO_MAX_HYPOTHESES
) -> list[dict[str, Any]]:
    rows = list(
        (
            await session.execute(
                select(SystemState)
                .where(SystemState.key.like(f"{prefix}%"))
                .order_by(SystemState.updated_at.desc(), SystemState.key.desc())
                .limit(min(max(limit, 1), _STUDIO_MAX_HYPOTHESES + 1))
            )
        )
        .scalars()
        .all()
    )
    decoded = [_decode_studio_value(row) for row in rows]
    return [record for record in decoded if record is not None]


async def _strategy_studio_observation_sample(
    session: AsyncSession, cutoff: datetime
) -> tuple[list[TokenObservation], dict[str, Any]]:
    """Load a bounded sample that retains recent data and spans older history.

    The previous query always took the newest 5,000 rows. On a busy crawler this
    could represent only a short interval and discard older, potentially useful
    evidence despite a much longer requested history window. Newest rows remain
    complete; older rows are sampled systematically by persistent observation id.
    """
    base = TokenObservation.observed_at >= cutoff
    total = int(
        await session.scalar(select(func.count()).select_from(TokenObservation).where(base)) or 0
    )
    columns = (
        load_only(
            TokenObservation.id,
            TokenObservation.mint,
            TokenObservation.source,
            TokenObservation.event_type,
            TokenObservation.observed_at,
            TokenObservation.source_timestamp,
            TokenObservation.verification,
            TokenObservation.field_status,
            TokenObservation.observed_values,
            TokenObservation.derived_metrics,
            TokenObservation.risk_evidence,
        ),
    )
    statement = select(TokenObservation).where(base).options(*columns)
    if total <= _STUDIO_OBSERVATION_LIMIT:
        sampled = list(
            (
                await session.execute(
                    statement.order_by(TokenObservation.observed_at, TokenObservation.id)
                )
            )
            .scalars()
            .all()
        )
        return sampled, {
            "total_in_requested_window": total,
            "sampled_observations": len(sampled),
            "truncated": False,
            "sampling_method": "all_rows_within_limit",
            "older_sample_stride": 1,
        }

    recent_limit = int(_STUDIO_OBSERVATION_LIMIT * _STUDIO_RECENT_SAMPLE_FRACTION)
    recent_descending = list(
        (
            await session.execute(
                statement.order_by(
                    TokenObservation.observed_at.desc(), TokenObservation.id.desc()
                ).limit(recent_limit)
            )
        )
        .scalars()
        .all()
    )
    boundary_id = recent_descending[-1].id if recent_descending else None
    older_total = 0
    older: list[TokenObservation] = []
    stride = 1
    if boundary_id is not None:
        older_filter = base & (TokenObservation.id < boundary_id)
        older_total = int(
            await session.scalar(
                select(func.count()).select_from(TokenObservation).where(older_filter)
            )
            or 0
        )
        older_quota = max(1, _STUDIO_OBSERVATION_LIMIT - len(recent_descending))
        stride = max(1, math.ceil(older_total / older_quota))
        older = list(
            (
                await session.execute(
                    select(TokenObservation)
                    .where(older_filter, TokenObservation.id % stride == 0)
                    .order_by(TokenObservation.observed_at, TokenObservation.id)
                    .options(*columns)
                )
            )
            .scalars()
            .all()
        )
    sampled = sorted(
        [*older, *reversed(recent_descending)],
        key=lambda row: (row.observed_at, row.id),
    )
    return sampled, {
        "total_in_requested_window": total,
        "sampled_observations": len(sampled),
        "truncated": len(sampled) < total,
        "sampling_method": "complete_recent_half_plus_systematic_older_id_sample",
        "older_sample_stride": stride,
    }


async def recover_interrupted_strategy_studio_runs(session: AsyncSession) -> int:
    """Mark persisted in-flight replays interrupted after a manual process restart."""
    experiments = await _studio_records(session, _STUDIO_EXPERIMENT_PREFIX)
    recovered = 0
    for experiment in experiments:
        if experiment.get("status") != "running":
            continue
        experiment_id = experiment.get("id")
        hypothesis_id = experiment.get("hypothesis_id")
        if not isinstance(experiment_id, str) or not isinstance(hypothesis_id, str):
            continue
        experiment_row = await session.get(
            SystemState, f"{_STUDIO_EXPERIMENT_PREFIX}{experiment_id}"
        )
        hypothesis_row = await session.get(
            SystemState, f"{_STUDIO_HYPOTHESIS_PREFIX}{hypothesis_id}"
        )
        if experiment_row is None:
            continue
        experiment["status"] = "interrupted"
        experiment["finished_at"] = datetime.now(UTC).isoformat()
        experiment["failure"] = (
            "Replay was interrupted by application shutdown or restart; it was not rerun."
        )
        experiment_row.value = json.dumps(experiment, separators=(",", ":"))
        hypothesis = _decode_studio_value(hypothesis_row) if hypothesis_row else None
        if hypothesis is not None:
            hypothesis["status"] = "interrupted"
            hypothesis_row.value = json.dumps(hypothesis, separators=(",", ":"))
        recovered += 1
    if recovered:
        await session.commit()
    return recovered


@app.get("/research/strategy-studio/features", dependencies=[Depends(require_control_token)])
async def strategy_studio_features() -> dict[str, Any]:
    return {
        "features": STRATEGY_STUDIO_FEATURES,
        "limitations": [
            "Only persisted point-in-time features are accepted; no current token state is joined into historical rows.",
            "Missing feature fields are excluded from signal evaluation and counted as unavailable.",
            "This research schema cannot create strict paper orders or live transactions.",
        ],
    }


@app.post("/research/strategy-studio/parse", dependencies=[Depends(require_control_token)])
async def strategy_studio_parse(request: StrategyStudioParseInput) -> dict[str, Any]:
    return parse_hypothesis_text(request.statement)


@app.post("/research/strategy-studio/hypotheses", dependencies=[Depends(require_control_token)])
async def strategy_studio_register_hypothesis(
    request: StrategyStudioHypothesisInput,
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    conditions = [item.model_dump() for item in request.conditions]
    errors = validate_conditions(conditions)
    if errors:
        raise HTTPException(status_code=422, detail=" ".join(errors))
    async with _studio_run_lock:
        existing = await _studio_records(session, _STUDIO_HYPOTHESIS_PREFIX)
        if len(existing) >= _STUDIO_MAX_HYPOTHESES:
            raise HTTPException(
                status_code=429, detail="Strategy Studio hypothesis capacity reached"
            )
        hypothesis_id = uuid.uuid4().hex
        now = datetime.now(UTC).isoformat()
        record = {
            "id": hypothesis_id,
            "name": request.name.strip(),
            "statement": request.statement.strip(),
            "conditions": conditions,
            "exits": {
                "max_holding_seconds": request.max_holding_seconds,
                "stop_loss_fraction": request.stop_loss_fraction,
                "take_profit_fraction": request.take_profit_fraction,
                "trailing_stop_fraction": request.trailing_stop_fraction,
                "liquidity_drop_exit_fraction": request.liquidity_drop_exit_fraction,
            },
            "history_hours": request.history_hours,
            "status": "registered",
            "pre_registered_at": now,
            "run_ids": [],
            "registry_note": "Immutable registered hypothesis definition; one bounded replay is permitted.",
        }
        session.add(
            SystemState(
                key=f"{_STUDIO_HYPOTHESIS_PREFIX}{hypothesis_id}",
                value=json.dumps(record, separators=(",", ":")),
            )
        )
        await session.commit()
    return record


@app.get("/research/strategy-studio/hypotheses", dependencies=[Depends(require_control_token)])
async def strategy_studio_hypotheses(
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
) -> list[dict[str, Any]]:
    return await _studio_records(session, _STUDIO_HYPOTHESIS_PREFIX, limit=limit)


@app.get("/research/strategy-studio/experiments", dependencies=[Depends(require_control_token)])
async def strategy_studio_experiments(
    limit: int = Query(default=50, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
) -> list[dict[str, Any]]:
    return await _studio_records(session, _STUDIO_EXPERIMENT_PREFIX, limit=limit)


@app.post(
    "/research/strategy-studio/hypotheses/{hypothesis_id}/run",
    dependencies=[Depends(require_control_token)],
)
async def strategy_studio_run_hypothesis(
    hypothesis_id: str,
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    if not re.fullmatch(r"[a-f0-9]{32}", hypothesis_id):
        raise HTTPException(status_code=404, detail="Registered hypothesis was not found")
    async with _studio_run_lock:
        hyp_key = f"{_STUDIO_HYPOTHESIS_PREFIX}{hypothesis_id}"
        hypothesis_row = await session.get(SystemState, hyp_key)
        hypothesis = _decode_studio_value(hypothesis_row) if hypothesis_row else None
        if hypothesis is None:
            raise HTTPException(status_code=404, detail="Registered hypothesis was not found")
        if hypothesis.get("status") != "registered" or hypothesis.get("run_ids"):
            raise HTTPException(
                status_code=409,
                detail="This pre-registered hypothesis has already been run or is in progress",
            )
        now = datetime.now(UTC)
        experiments = await _studio_records(session, _STUDIO_EXPERIMENT_PREFIX)
        todays_runs = [
            item
            for item in experiments
            if isinstance(item.get("started_at"), str)
            and item["started_at"][:10] == now.date().isoformat()
        ]
        if len(todays_runs) >= _STUDIO_RUNS_PER_UTC_DAY:
            raise HTTPException(
                status_code=429, detail="Daily Strategy Studio replay budget reached"
            )
        experiment_id = uuid.uuid4().hex
        experiment = {
            "id": experiment_id,
            "hypothesis_id": hypothesis_id,
            "status": "running",
            "started_at": now.isoformat(),
            "finished_at": None,
            "result": None,
            "failure": None,
        }
        experiment_key = f"{_STUDIO_EXPERIMENT_PREFIX}{experiment_id}"
        session.add(
            SystemState(key=experiment_key, value=json.dumps(experiment, separators=(",", ":")))
        )
        hypothesis["status"] = "running"
        hypothesis["run_ids"] = [experiment_id]
        hypothesis_row.value = json.dumps(hypothesis, separators=(",", ":"))
        await session.commit()

    try:
        cutoff = now - timedelta(hours=int(hypothesis.get("history_hours", 168)))
        observations, sample_metadata = await _strategy_studio_observation_sample(session, cutoff)
        snapshots = snapshots_from_observations(observations)
        exits = hypothesis["exits"]
        result = await asyncio.to_thread(
            run_independent_replay,
            snapshots,
            conditions=hypothesis["conditions"],
            max_holding_seconds=int(exits["max_holding_seconds"]),
            stop_loss_fraction=exits["stop_loss_fraction"],
            take_profit_fraction=exits["take_profit_fraction"],
            trailing_stop_fraction=exits["trailing_stop_fraction"],
            liquidity_drop_exit_fraction=float(exits["liquidity_drop_exit_fraction"]),
            settings=settings,
            seed=experiment_id,
            max_rows=_STUDIO_OBSERVATION_LIMIT,
        )
        result["requested_history_hours"] = int(hypothesis.get("history_hours", 168))
        result["record_limit"] = _STUDIO_OBSERVATION_LIMIT
        result.update(sample_metadata)
        result["observation_period"] = {
            "start": snapshots[0].observed_at.isoformat() if snapshots else None,
            "end": snapshots[-1].observed_at.isoformat() if snapshots else None,
        }
        result["registered_hypothesis_id"] = hypothesis_id
        experiment["status"] = "completed"
        experiment["finished_at"] = datetime.now(UTC).isoformat()
        experiment["result"] = result
        hypothesis["status"] = "completed"
    except Exception as exc:
        experiment["status"] = "failed"
        experiment["finished_at"] = datetime.now(UTC).isoformat()
        experiment["failure"] = f"Replay failed ({type(exc).__name__}); no result was recorded."
        hypothesis["status"] = "failed"
        result = None
    experiment_row = await session.get(SystemState, experiment_key)
    hypothesis_row = await session.get(SystemState, f"{_STUDIO_HYPOTHESIS_PREFIX}{hypothesis_id}")
    if experiment_row is not None and hypothesis_row is not None:
        experiment_row.value = json.dumps(experiment, separators=(",", ":"))
        hypothesis_row.value = json.dumps(hypothesis, separators=(",", ":"))
        await session.commit()
    if result is None:
        raise HTTPException(status_code=500, detail=experiment["failure"])
    return experiment


@app.get("/research/agents", dependencies=[Depends(require_control_token)])
async def research_worker_status(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    hypotheses = await _studio_records(session, _STUDIO_HYPOTHESIS_PREFIX)
    experiments = await _studio_records(session, _STUDIO_EXPERIMENT_PREFIX)
    observations = list(
        (
            await session.execute(
                select(TokenObservation.observed_at)
                .order_by(TokenObservation.observed_at.desc(), TokenObservation.id.desc())
                .limit(_STUDIO_OBSERVATION_LIMIT)
            )
        )
        .scalars()
        .all()
    )
    days = {item.date().isoformat() for item in observations if item is not None}
    wallet_count = int(await session.scalar(select(func.count()).select_from(TrackedWallet)) or 0)
    association_count = int(
        await session.scalar(select(func.count()).select_from(WalletAssociation)) or 0
    )
    candle_count = int(
        await session.scalar(
            select(func.count())
            .select_from(TokenObservation)
            .where(TokenObservation.event_type == "market_candle")
        )
        or 0
    )
    technical_summary_count = int(
        await session.scalar(
            select(func.count())
            .select_from(TokenObservation)
            .where(TokenObservation.event_type == "technical_analysis_snapshot")
        )
        or 0
    )
    wallet_rows = (
        (
            await session.execute(
                select(TrackedWallet).where(TrackedWallet.watch_enabled.is_(True)).limit(100)
            )
        )
        .scalars()
        .all()
    )
    wallet_trade_rows = [
        trade
        for wallet in wallet_rows
        for trade in (wallet.closed_trades if isinstance(wallet.closed_trades, list) else [])
        if isinstance(trade, dict)
    ]
    complete_wallet_trade_count = sum(
        1
        for trade in wallet_trade_rows
        if all(
            trade.get(field) is not None
            for field in ("mint", "cost_basis_sol", "proceeds_sol", "fee_sol", "closed_at")
        )
    )
    knowledge_sources = await read_professional_knowledge(session)
    portfolio_state = await portfolio_dashboard(
        session, max_market_data_age_s=settings.max_market_data_age_s
    )
    capabilities = capability_matrix(
        helius_configured=bool(settings.helius_api_key),
        rpc_configured=engine.risk.rpc.configured,
    )
    model_state = await asyncio.to_thread(ml_runtime.status)
    return evaluate_research_workers(
        {
            "hypotheses": hypotheses,
            "experiments": experiments,
            "observation_count": len(observations),
            "distinct_observation_days": len(days),
            "model_state": model_state,
            "wallet_watchlist": [{}] * wallet_count,
            "wallet_associations": [{}] * association_count,
            "professional_source_count": len(knowledge_sources),
            "professional_sources": knowledge_sources,
            "candle_observation_count": candle_count,
            "technical_summary_count": technical_summary_count,
            "tracked_wallet_count": len(wallet_rows),
            "observed_wallet_trade_count": len(wallet_trade_rows),
            "complete_wallet_trade_count": complete_wallet_trade_count,
            "portfolios": portfolio_state.get("portfolios", []),
            "capabilities": capabilities,
        }
    )


@app.get("/research/capabilities", dependencies=[Depends(require_control_token)])
async def research_capabilities() -> dict[str, Any]:
    matrix = capability_matrix(
        helius_configured=bool(settings.helius_api_key),
        rpc_configured=engine.risk.rpc.configured,
    )
    permanently_unavailable = [
        item
        for item in matrix
        if item["required_for_strict_entry"]
        and item["status"]
        in {
            "not_available_in_current_research_contract",
            "not_verified_by_available_history",
            "bounded_recent_sample_only",
            "not_verified_by_current_free_market_sources",
            "partial_indicators_only",
            "quote_only",
        }
    ]
    risk_provider_configured = bool(settings.token_risk_provider_url)
    return {
        "strict_entry_path_complete": not permanently_unavailable and risk_provider_configured,
        "strict_entry_possible_with_current_sources": False,
        "separate_token_risk_provider_configured": risk_provider_configured,
        "live_trading_enabled": False,
        "mandatory_capabilities": matrix,
        "current_unconditional_gaps": [
            "The configured native RPC/RugCheck path does not verify token-specific sell transaction simulation.",
            "Free indexed holdings and bounded RPC history do not establish complete creator launch outcomes or realized performance.",
            "Current free market sources do not verify LP identity and complete liquidity withdrawal history.",
            "Wallet clustering and wash-trading evidence remain partial and non-conclusive.",
            "Current PumpPortal trade-stream subscriptions are disabled, so some buyer-count checks are unobserved rather than zero-risk.",
        ],
        "explanation": (
            "No candidate can satisfy the current strict entry contract with the currently configured free providers. "
            "Risk gates remain unchanged; missing evidence is not converted into a pass. This is a capability conclusion, "
            "not a finding that every token is malicious."
        ),
    }


@app.get("/research/blockers", dependencies=[Depends(require_control_token)])
async def research_blocker_audit(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    return await capability_gap_counts(session)


@app.get("/research/summary", dependencies=[Depends(require_control_token)])
async def research_dashboard_summary(
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    async def build_for(analysis_session: AsyncSession) -> dict[str, Any]:
        shadow = await research_summary(analysis_session)
        strict = await performance(analysis_session)
        caps = await research_capabilities()
        return {
            "strict_paper": {
                **strict,
                "mode": "strict_paper_only",
                "orders_are_real": False,
                "strict_gates_preserved": True,
            },
            "shadow_research": shadow,
            "capability_audit": caps,
            "risk_blockers": await capability_gap_counts(analysis_session),
        }

    async def build() -> dict[str, Any]:
        return await build_for(session)

    return await _cached_dashboard_analytics(
        "research-summary",
        build,
        session,
        background_build=build_for,
        warming_value={"shadow_research": {}, "strict_paper": {}, "capability_audit": {}},
    )


@app.get("/readiness", dependencies=[Depends(require_control_token)])
async def operational_readiness(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    """Report current evidence and blocking gaps without inferring safety or profitability."""
    database_ok: bool | None = None
    database_detail = (
        "A full-file integrity scan is not run on dashboard refresh; run the read-only "
        "database inspection command for an explicit SQLite quick_check result."
    )
    database_reachable: bool | None = None
    if session.get_bind().dialect.name == "sqlite":
        try:
            database_reachable = int(await session.scalar(text("SELECT 1")) or 0) == 1
            database_detail = (
                "SQLite answered a lightweight read query; full-file integrity was not scanned here."
                if database_reachable
                else "SQLite did not return the expected lightweight read result."
            )
        except Exception as exc:
            database_reachable = False
            database_detail = f"SQLite lightweight read failed ({type(exc).__name__})."

    paper_positions = int(
        await session.scalar(
            select(func.count()).select_from(Position).where(Position.mode == "paper")
        )
        or 0
    )
    closed_positions = int(
        await session.scalar(
            select(func.count())
            .select_from(Position)
            .where(Position.mode == "paper", Position.state == "closed")
        )
        or 0
    )
    # These append-only research tables can become large. Do not full-scan them
    # during a dashboard health refresh; their dedicated research endpoints own
    # those aggregates and readiness reports the counts as unavailable here.
    strategy_evaluations = None
    outcome_count = None
    now = datetime.now(UTC)
    event_time = crawler.last_persisted_token_event_at
    event_age = None
    if event_time:
        event_datetime = _parse_iso_datetime(event_time)
        if event_datetime:
            event_age = max(0.0, (now - event_datetime).total_seconds())
    recent_delivery = (
        telegram.last_delivery_at is not None
        and (now - telegram.last_delivery_at).total_seconds() <= 24 * 60 * 60
    )
    guards_configured = (
        settings.max_position_sol > 0
        and settings.max_open_exposure_sol > 0
        and settings.max_daily_loss_sol > 0
        and settings.max_drawdown_fraction > 0
        and settings.live_trading_enabled is False
    )
    evidence = {
        "database_integrity_ok": database_ok,
        "database_integrity_ok_detail": database_detail,
        "token_sellability_simulation_available": False,
        "token_sellability_simulation_available_detail": (
            "No current free provider performs token-specific signed-transaction simulation; a quote is not sellability evidence."
        ),
        "strict_entry_lifecycle_verified": True if paper_positions else None,
        "strict_entry_lifecycle_verified_detail": (
            f"{paper_positions} persisted strict paper position record(s)."
            if paper_positions
            else "No strict paper position exists in the live database; lifecycle evidence is unavailable."
        ),
        "strict_exit_lifecycle_verified": True if closed_positions else None,
        "strict_exit_lifecycle_verified_detail": (
            f"{closed_positions} persisted closed strict paper position(s)."
            if closed_positions
            else "No completed strict paper exit exists in the live database."
        ),
        "drawdown_guards_configured": guards_configured,
        "drawdown_guards_configured_detail": (
            "Paper position, exposure, daily-loss and drawdown limits are configured; this is not a loss-prevention guarantee."
            if guards_configured
            else "One or more expected paper risk limits are not configured."
        ),
        "telegram_delivery_recently_confirmed": recent_delivery,
        "telegram_delivery_recently_confirmed_detail": (
            f"Telegram sendMessage was confirmed at {telegram.last_delivery_at.isoformat()}."
            if recent_delivery
            else "No successful Telegram delivery has been confirmed by this process in the last 24 hours."
        ),
        "continuous_runtime_recently_observed": (
            crawler.connected is True and event_age is not None and event_age <= 600
        ),
        "continuous_runtime_recently_observed_detail": (
            f"Crawler is connected; last persisted token event age is {event_age:.1f} seconds."
            if crawler.connected is True and event_age is not None
            else "No connected crawler and fresh persisted token event are both observed."
        ),
    }
    report = build_readiness_report(evidence)
    report["runtime_evidence"] = {
        "database_backend": session.get_bind().dialect.name,
        "database_reachable": database_reachable,
        "paper_position_records": paper_positions,
        "closed_paper_positions": closed_positions,
        "forward_strategy_evaluations": strategy_evaluations,
        "research_horizon_records": outcome_count,
        "research_record_counts_detail": (
            "Not recalculated by this endpoint to keep health refreshes bounded; use the research APIs."
        ),
        "crawler_state": _crawler_state(),
        "last_persisted_event_age_seconds": event_age,
        "live_trading_enabled": settings.live_trading_enabled,
    }
    return report


@app.get("/research/quote-execution", dependencies=[Depends(require_control_token)])
async def research_quote_execution(
    limit: int = Query(default=30, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    """Report persisted size-specific quote observations separately from positions."""
    rows = (
        (
            await session.execute(
                select(ShadowResearchEpisode)
                .where(
                    ShadowResearchEpisode.observation_mode == "forward_live",
                    ShadowResearchEpisode.episode_kind == "strategy_signal",
                    ShadowResearchEpisode.strategy_signal.is_(True),
                )
                .order_by(desc(ShadowResearchEpisode.created_at))
                .limit(500)
            )
        )
        .scalars()
        .all()
    )
    assessments = []
    states: dict[str, int] = {}
    for episode in rows:
        features = episode.features if isinstance(episode.features, dict) else {}
        item = features.get("jupiter_quote_paper_assessment")
        if not isinstance(item, dict):
            continue
        state = str(item.get("status") or "unknown")
        states[state] = states.get(state, 0) + 1
        assessments.append(
            {
                "episode_id": episode.id,
                "mint": episode.mint,
                "strategy_id": episode.strategy_id,
                "created_at": episode.created_at,
                **item,
            }
        )
    return {
        "mode": "read_only_quote_research",
        "recent_signal_episodes_scanned": len(rows),
        "assessments_found": len(assessments),
        "states": states,
        "recent": assessments[:limit],
        "positions_opened": 0,
        "sellability_verified": False,
        "live_trading_enabled": False,
        "coverage_note": "Quote observations are collected prospectively for fresh research signals at the experimental cohort's notional size. They are not fills, signed simulations, or executable profit records.",
    }


@app.get("/research/shortlist", dependencies=[Depends(require_control_token)])
async def research_dashboard_shortlist(
    limit: int = Query(default=20, ge=1, le=100),
    mode: Literal["forward_live", "historical_replay"] = Query(default="forward_live"),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    return await research_shortlist(
        session,
        limit=limit,
        mode=mode,
        minimum_score=settings.min_opportunity_score,
    )


@app.get("/research/ranking-comparison", dependencies=[Depends(require_control_token)])
async def research_dashboard_ranking_comparison(
    mode: Literal["forward_live", "historical_replay"] = Query(default="forward_live"),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    return await _cached_dashboard_analytics(
        f"research-ranking:{mode}",
        lambda: research_rank_comparison(
            session,
            observation_mode=mode,
            minimum_score=settings.min_opportunity_score,
        ),
        session,
        background_build=lambda analysis_session: research_rank_comparison(
            analysis_session,
            observation_mode=mode,
            minimum_score=settings.min_opportunity_score,
        ),
        warming_value={"observation_mode": mode, "horizons": []},
    )


@app.get("/research/strategy-comparison", dependencies=[Depends(require_control_token)])
async def research_dashboard_strategy_comparison(
    mode: Literal["forward_live", "historical_replay"] = Query(default="forward_live"),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    return await _cached_dashboard_analytics(
        f"research-strategies:{mode}",
        lambda: research_strategy_comparison(session, observation_mode=mode),
        session,
        background_build=lambda analysis_session: research_strategy_comparison(
            analysis_session, observation_mode=mode
        ),
        warming_value={"observation_mode": mode, "strategies": {}},
    )


@app.get("/research/walk-forward-thresholds", dependencies=[Depends(require_control_token)])
async def research_walk_forward_threshold_study(
    mode: Literal["forward_live", "historical_replay"] = Query(default="forward_live"),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    return await _cached_dashboard_analytics(
        f"research-walk-forward-thresholds:{mode}",
        lambda: research_walk_forward_thresholds(session, observation_mode=mode),
        session,
        background_build=lambda analysis_session: research_walk_forward_thresholds(
            analysis_session, observation_mode=mode
        ),
        warming_value={
            "observation_mode": mode,
            "features": {},
            "status": "warming",
            "thresholds_changed": False,
        },
    )


@app.get("/research/missed-opportunities", dependencies=[Depends(require_control_token)])
async def research_dashboard_missed_opportunities(
    mode: Literal["forward_live", "historical_replay"] = Query(default="forward_live"),
    horizon_minutes: int = Query(default=60, ge=1, le=60),
    minimum_gross_return_fraction: float = Query(default=1.0, ge=0, le=100),
    limit: int = Query(default=20, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    if horizon_minutes not in {1, 5, 15, 30, 60}:
        raise HTTPException(
            status_code=422,
            detail="horizon_minutes must be one of 1, 5, 15, 30 or 60",
        )
    return await _cached_dashboard_analytics(
        f"research-missed:{mode}:{horizon_minutes}:{minimum_gross_return_fraction}:{limit}",
        lambda: research_missed_opportunities(
            session,
            observation_mode=mode,
            horizon_minutes=horizon_minutes,
            minimum_gross_return_fraction=minimum_gross_return_fraction,
            limit=limit,
        ),
        session,
        background_build=lambda analysis_session: research_missed_opportunities(
            analysis_session,
            observation_mode=mode,
            horizon_minutes=horizon_minutes,
            minimum_gross_return_fraction=minimum_gross_return_fraction,
            limit=limit,
        ),
        warming_value={"observation_mode": mode, "entries": [], "count": 0},
    )


@app.get("/research/portfolios", dependencies=[Depends(require_control_token)])
async def research_portfolio_dashboard(
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    """Expose independent simulated books without touching strict paper orders."""
    return await portfolio_dashboard(session, max_market_data_age_s=settings.max_market_data_age_s)


@app.get("/research/candidates", dependencies=[Depends(require_control_token)])
async def research_candidate_feed(
    limit: int = Query(default=100, ge=1, le=500),
    mode: Literal["forward_live", "historical_replay"] | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
) -> list[dict[str, Any]]:
    return await research_candidates(session, limit=limit, mode=mode)


@app.get("/research/correlations", dependencies=[Depends(require_control_token)])
async def research_feature_correlations(
    mode: Literal["historical_replay", "forward_live"] = Query(default="historical_replay"),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    return await _cached_dashboard_analytics(
        f"research-correlations:{mode}",
        lambda: research_correlations(session, observation_mode=mode),
        session,
        background_build=lambda analysis_session: research_correlations(
            analysis_session, observation_mode=mode
        ),
        warming_value={"observation_mode": mode, "results": []},
    )


@app.get("/wallet-history/{address}", dependencies=[Depends(require_control_token)])
async def wallet_history(
    address: str,
    limit: int = Query(default=25, ge=1, le=100),
    before: str | None = Query(default=None, min_length=32, max_length=128),
    cursor: str | None = Query(default=None, max_length=256),
) -> dict[str, Any]:
    """Return a bounded confirmed-RPC window with transaction signatures and source times."""
    if not engine.risk.rpc.configured:
        raise HTTPException(status_code=503, detail="Solana RPC is not configured")
    try:
        if settings.solana_rpc_history_mode == "helius" and before:
            raise HTTPException(
                status_code=422,
                detail="Helius pagination uses cursor, not the standard-RPC before signature",
            )
        return await history_reader.recent_transactions(
            address, limit=limit, before=before, cursor=cursor
        )
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=502, detail="Wallet history lookup is unavailable") from exc


@app.get("/positions", dependencies=[Depends(require_control_token)])
async def positions(session: AsyncSession = Depends(get_session)) -> list[dict[str, Any]]:
    rows = (
        (await session.execute(select(Position).order_by(desc(Position.opened_at)).limit(500)))
        .scalars()
        .all()
    )
    return [
        {
            "id": row.id,
            "mint": row.mint,
            "strategy_id": row.strategy_id,
            "mode": row.mode,
            "state": row.state,
            "entry_cost_sol": row.entry_cost_sol,
            "remaining_cost_basis_sol": row.remaining_cost_basis_sol,
            "remaining_token_amount": row.remaining_token_amount,
            "partial_take_profit_done": row.partial_take_profit_done,
            "realized_pnl_sol": row.realized_pnl_sol,
            "unrealized_pnl_sol": row.unrealized_pnl_sol,
            "entry_price_sol": row.entry_price_sol,
            "mark_price_sol": row.mark_price_sol,
            "opened_at": row.opened_at,
            "closed_at": row.closed_at,
            "exit_reason": row.exit_reason,
        }
        for row in rows
    ]


@app.get("/orders", dependencies=[Depends(require_control_token)])
async def orders(
    limit: int = Query(default=100, ge=1, le=500), session: AsyncSession = Depends(get_session)
) -> list[dict[str, Any]]:
    rows = (
        (
            await session.execute(
                select(TradeOrder).order_by(desc(TradeOrder.requested_at)).limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return [
        {
            "id": row.id,
            "mint": row.mint,
            "side": row.side,
            "mode": row.mode,
            "status": row.status,
            "amount": row.amount,
            "signature": row.signature,
            "error_type": row.error_type,
            "error_detail": row.error_detail,
            "requested_at": row.requested_at,
            "completed_at": row.completed_at,
            "details": row.details,
        }
        for row in rows
    ]


@app.get("/portfolio", dependencies=[Depends(require_control_token)])
async def portfolio(session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    realized = float(
        await session.scalar(select(func.coalesce(func.sum(Position.realized_pnl_sol), 0))) or 0
    )
    unrealized = float(
        await session.scalar(
            select(func.coalesce(func.sum(Position.unrealized_pnl_sol), 0)).where(
                Position.state == "open"
            )
        )
        or 0
    )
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
    modeled_costs = float(
        await session.scalar(
            select(func.coalesce(func.sum(PortfolioLedger.amount_sol), 0)).where(
                PortfolioLedger.mode == "paper"
            )
        )
        or 0
    )
    return {
        "reference_sol": settings.initial_portfolio_sol,
        "realized_pnl_sol": realized,
        "unrealized_pnl_sol": unrealized,
        "modeled_failed_transaction_costs_sol": modeled_costs,
        "estimated_equity_sol": settings.initial_portfolio_sol
        + realized
        + unrealized
        + modeled_costs,
        "open_exposure_sol": exposure,
        "live_pnl_is_estimated": not settings.paper_trading,
    }


@app.get("/wallets", dependencies=[Depends(require_control_token)])
async def wallets(session: AsyncSession = Depends(get_session)) -> list[dict[str, Any]]:
    rows = (
        (await session.execute(select(TrackedWallet).where(TrackedWallet.watch_enabled.is_(True))))
        .scalars()
        .all()
    )
    activity_rows = (
        (
            await session.execute(
                select(ChainEvent)
                .where(ChainEvent.event_type == "wallet_activity")
                .order_by(desc(ChainEvent.observed_at))
                .limit(1_000)
            )
        )
        .scalars()
        .all()
    )
    activity_by_wallet: dict[str, list[ChainEvent]] = {}
    for event in activity_rows:
        payload = event.payload if isinstance(event.payload, dict) else {}
        address = payload.get("wallet_address")
        if isinstance(address, str):
            activity_by_wallet.setdefault(address, []).append(event)
    result = []
    for wallet in rows:
        closed = list(wallet.closed_trades or [])
        closed_trade_records = [item for item in closed if isinstance(item, dict)]
        complete_cost_records = sum(
            1
            for trade in closed_trade_records
            if all(
                trade.get(field) is not None
                for field in ("mint", "cost_basis_sol", "proceeds_sol", "fee_sol", "closed_at")
            )
        )
        observed_activity = activity_by_wallet.get(wallet.address, [])
        closed_trade_count = wallet.wins + wallet.losses
        result.append(
            {
                "address": wallet.address,
                "discovery_source": wallet.discovery_source,
                "discovery_evidence": wallet.discovery_evidence or {},
                "discovered_at": wallet.discovered_at,
                "last_polled_at": wallet.last_polled_at,
                "candidate_interpretation": (
                    "Creator address observed on persisted launches; historical skill is unverified."
                    if wallet.discovery_source == "token_creator_observation"
                    else "Manually configured public wallet; historical skill is unverified."
                ),
                "realized_pnl_sol_estimate_pre_unknown_costs": wallet.realized_pnl_sol,
                "win_rate": wallet.wins / closed_trade_count if closed_trade_count else None,
                "wins": wallet.wins,
                "losses": wallet.losses,
                "average_holding_seconds": wallet.total_holding_seconds / wallet.holding_trade_count
                if wallet.holding_trade_count
                else None,
                "average_entry_market_cap_sol": wallet.entry_market_cap_sum_sol
                / wallet.entry_market_cap_count
                if wallet.entry_market_cap_count
                else None,
                "observed_max_drawdown_sol": wallet.observed_max_drawdown_sol,
                "trades_observed": len(closed),
                "estimated_fees_observed_sol": wallet.estimated_fees_sol,
                "fee_data_complete": bool(closed_trade_records)
                and complete_cost_records == len(closed_trade_records),
                "complete_cost_documented_trade_count": complete_cost_records,
                "skill_leaderboard_eligible": False,
                "skill_leaderboard_status": "not_rankable_incomplete_history_or_unverified_costs",
                "performance_windows_available": [],
                "win_rate_basis": "observed_fifo_estimates_since_monitoring_started; incomplete lifetime history",
                "open_lot_count": sum(len(v) for v in (wallet.open_lots or {}).values()),
                "measurement_note": "FIFO estimates from observed trades since monitoring began; unavailable history and fees remain unknown.",
                "public_rpc_activity_count": len(observed_activity),
                "public_rpc_activity_classification": {
                    "sampled_events": len(observed_activity),
                    "verified_swap_events": sum(
                        1
                        for event in observed_activity
                        if isinstance(event.payload, dict)
                        and event.payload.get("classification") == "verified_swap"
                    ),
                    "unclassified_balance_change_events": sum(
                        1
                        for event in observed_activity
                        if isinstance(event.payload, dict)
                        and event.payload.get("classification") == "unclassified_balance_change"
                    ),
                    "realized_pnl": "unavailable_from_balance_delta_monitor",
                },
                "last_public_activity_at": (
                    observed_activity[0].observed_at if observed_activity else None
                ),
                "recent_public_activity": [
                    {
                        "signature": row.signature,
                        "observed_at": row.observed_at,
                        "slot": (row.payload or {}).get("slot"),
                        "failed": (row.payload or {}).get("failed"),
                        "classification": (row.payload or {}).get(
                            "classification", "unclassified_balance_change"
                        ),
                        "token_balance_deltas": (row.payload or {}).get("token_balance_deltas", []),
                        "trade_direction": (row.payload or {}).get("trade_direction", "unknown"),
                        "curve_delta_lamports": (row.payload or {}).get("curve_delta_lamports"),
                        "detection_latency_seconds": (row.payload or {}).get(
                            "detection_latency_seconds"
                        ),
                        "realized_pnl": "unavailable",
                    }
                    for row in observed_activity[:5]
                ],
            }
        )
    return result


@app.post("/wallets", dependencies=[Depends(require_control_token)])
async def watch_public_wallet(
    request: WatchWalletInput, session: AsyncSession = Depends(get_session)
) -> dict[str, Any]:
    address = request.address.strip()
    if not _valid_mint(address):
        raise HTTPException(status_code=422, detail="Wallet address is invalid")
    row = await session.get(TrackedWallet, address)
    if row is not None and row.watch_enabled:
        return {"address": address, "added": False, "monitoring": "already_watched"}
    count = int(
        await session.scalar(
            select(func.count())
            .select_from(TrackedWallet)
            .where(TrackedWallet.watch_enabled.is_(True))
        )
        or 0
    )
    if count >= 100:
        raise HTTPException(status_code=409, detail="The local watchlist is limited to 100 wallets")
    if row is None:
        session.add(TrackedWallet(address=address, watch_enabled=True))
    else:
        row.watch_enabled = True
        row.removed_at = None
    await session.commit()
    await crawler.add_wallet(address)
    return {
        "address": address,
        "added": True,
        "monitoring": "bounded_read_only_solana_rpc",
        "note": "Activity observations do not classify swaps or establish complete wallet P/L.",
    }


@app.delete("/wallets/{address}", dependencies=[Depends(require_control_token)])
async def unwatch_public_wallet(
    address: str, session: AsyncSession = Depends(get_session)
) -> dict[str, Any]:
    if not _valid_mint(address):
        raise HTTPException(status_code=422, detail="Wallet address is invalid")
    row = await session.get(TrackedWallet, address)
    if row is None or not row.watch_enabled:
        raise HTTPException(status_code=404, detail="Wallet is not on the active watchlist")
    row.watch_enabled = False
    row.removed_at = datetime.now(UTC)
    await session.commit()
    await crawler.remove_wallet(address)
    return {
        "address": address,
        "removed": True,
        "history_preserved": True,
        "monitoring": "disabled",
    }


@app.get("/wallets/{address}/activity", dependencies=[Depends(require_control_token)])
async def public_wallet_activity(
    address: str,
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    if not _valid_mint(address):
        raise HTTPException(status_code=422, detail="Wallet address is invalid")
    rows = (
        (
            await session.execute(
                select(ChainEvent)
                .where(
                    ChainEvent.event_type == "wallet_activity",
                    ChainEvent.payload["wallet_address"].as_string() == address,
                )
                .order_by(desc(ChainEvent.observed_at))
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return {
        "address": address,
        "source": "Solana JSON-RPC bounded confirmed history",
        "complete_history": False,
        "transactions": [
            {
                "signature": row.signature,
                "observed_at": row.observed_at,
                "payload": row.payload,
            }
            for row in rows
        ],
    }


@app.get("/wallets/{address}/assets", dependencies=[Depends(require_control_token)])
async def public_wallet_assets(
    address: str, session: AsyncSession = Depends(get_session)
) -> dict[str, Any]:
    if not _valid_mint(address):
        raise HTTPException(status_code=422, detail="Wallet address is invalid")
    watch = await session.get(TrackedWallet, address)
    if watch is None or not watch.watch_enabled:
        raise HTTPException(status_code=404, detail="Wallet is not on the active watchlist")
    if not settings.helius_api_key:
        raise HTTPException(
            status_code=409,
            detail="Helius is not configured. Add a free Helius API key in Provider setup and restart.",
        )
    try:
        snapshot = await helius_das_client.assets_by_owner(address)
    except (httpx.HTTPError, ValueError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Helius wallet holdings request failed ({type(exc).__name__})",
        ) from None
    fingerprint = hashlib.sha256(
        f"wallet-assets:{address}:{snapshot['observed_at']}".encode()
    ).hexdigest()
    session.add(
        ChainEvent(
            fingerprint=fingerprint,
            mint=None,
            event_type="wallet_asset_snapshot",
            signature=None,
            observed_at=datetime.now(UTC),
            payload=snapshot,
        )
    )
    await session.commit()
    return {**snapshot, "persisted": True}


@app.get("/developers/{address}", dependencies=[Depends(require_control_token)])
async def developer(address: str, session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    query = (
        select(DeveloperEvidence)
        .where(DeveloperEvidence.creator == address)
        .order_by(desc(DeveloperEvidence.observed_at))
    )
    evidence = (await session.execute(query)).scalars().all()
    launch_count = await session.scalar(
        select(func.count()).select_from(Token).where(Token.creator == address)
    )
    creator_tokens = (
        (
            await session.execute(
                select(Token)
                .where(Token.creator == address)
                .order_by(desc(Token.updated_at))
                .limit(20)
            )
        )
        .scalars()
        .all()
    )
    reputation = ReputationScorer.summarize(evidence)
    provider_snapshots = []
    for token in creator_tokens:
        risk_data = token.risk_evidence if isinstance(token.risk_evidence, dict) else {}
        checks = risk_data.get("checks") if isinstance(risk_data.get("checks"), dict) else {}
        market = (
            checks.get("market_evidence") if isinstance(checks.get("market_evidence"), dict) else {}
        )
        provider_snapshots.append(
            {
                "mint": token.mint,
                "risk_classification": risk_data.get("risk_classification", "UNKNOWN"),
                "checked_at": risk_data.get("checked_at"),
                "developer_wallet_balance_sol": checks.get("developer_wallet_balance_sol"),
                "developer_holding_fraction": checks.get("developer_holding_fraction"),
                "developer_recent_funding": checks.get("developer_recent_funding"),
                "full_holder_distribution": checks.get("full_holder_distribution"),
                "developer_realized_pnl_sol": market.get("developer_realized_pnl_sol"),
                "previous_launches": market.get("previous_launches"),
                "blockers": risk_data.get("blockers", []),
            }
        )
    return {
        "address": address,
        "observed_launches": launch_count or 0,
        "reputation": reputation,
        "evidence": [
            {
                "category": row.category,
                "summary": row.summary,
                "source": row.source,
                "confidence": row.confidence,
                "supporting_evidence": row.supporting_evidence,
                "observed_at": row.observed_at,
            }
            for row in evidence
        ],
        "provider_snapshots": provider_snapshots,
        "note": "Repeated launches alone are not adverse evidence.",
    }


@app.post("/developers/{address}/evidence", dependencies=[Depends(require_control_token)])
async def add_developer_evidence(
    address: str, body: DeveloperEvidenceInput, session: AsyncSession = Depends(get_session)
) -> dict[str, Any]:
    if body.category == "confirmed_adverse" and body.confidence < 0.8:
        raise HTTPException(
            status_code=422, detail="confirmed adverse evidence requires confidence of at least 0.8"
        )
    existing = await session.scalar(
        select(DeveloperEvidence.id).where(
            DeveloperEvidence.creator == address,
            DeveloperEvidence.evidence_key == body.evidence_key,
        )
    )
    if existing:
        raise HTTPException(status_code=409, detail="Evidence key already exists for this creator")
    row = DeveloperEvidence(creator=address, **body.model_dump())
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return {
        "id": row.id,
        "creator": row.creator,
        "category": row.category,
        "confidence": row.confidence,
    }


@app.get("/wallet-associations", dependencies=[Depends(require_control_token)])
async def wallet_associations(
    limit: int = Query(default=100, ge=1, le=500), session: AsyncSession = Depends(get_session)
) -> list[dict[str, Any]]:
    rows = (
        (
            await session.execute(
                select(WalletAssociation)
                .order_by(desc(WalletAssociation.co_trade_count))
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return [
        {
            "wallet_a": row.wallet_a,
            "wallet_b": row.wallet_b,
            "co_trade_count": row.co_trade_count,
            "shared_mints": row.shared_mints,
            "same_slot_count": row.same_slot_count,
            "confidence": row.confidence,
            "last_observed_at": row.last_observed_at,
            "interpretation": "weak co-activity signal only; no relationship established",
        }
        for row in rows
    ]


@app.get("/kill-list", dependencies=[Depends(require_control_token)])
async def kill_list(session: AsyncSession = Depends(get_session)) -> list[dict[str, Any]]:
    rows = (
        (await session.execute(select(KillEntity).order_by(desc(KillEntity.detected_at))))
        .scalars()
        .all()
    )
    return [
        {
            "id": row.id,
            "entity_type": row.entity_type,
            "entity_value": row.entity_value,
            "reason": row.reason,
            "evidence": row.evidence,
            "detected_at": row.detected_at,
            "confidence": row.confidence,
            "source": row.source,
            "review_status": row.review_status,
            "expires_at": row.expires_at,
            "manual_override": row.manual_override,
            "override_note": row.override_note,
        }
        for row in rows
    ]


@app.post("/kill-list", dependencies=[Depends(require_control_token)])
async def add_kill_entry(
    body: KillEntryInput, session: AsyncSession = Depends(get_session)
) -> dict[str, Any]:
    if body.review_status == "confirmed" and body.confidence < 0.8:
        raise HTTPException(
            status_code=422, detail="confirmed entities require confidence of at least 0.8"
        )
    row = KillEntity(**body.model_dump())
    session.add(row)
    await session.commit()
    await session.refresh(row)
    session.add(
        KillReviewAudit(
            entity_id=row.id,
            action="created",
            previous_status=None,
            new_status=row.review_status,
            note="Entry created through authenticated control API.",
        )
    )
    await session.commit()
    return {"id": row.id, "review_status": row.review_status}


@app.post("/kill-list/{entry_id}/review", dependencies=[Depends(require_control_token)])
async def review_kill_entry(
    entry_id: int, body: KillReviewInput, session: AsyncSession = Depends(get_session)
) -> dict[str, Any]:
    row = await session.get(KillEntity, entry_id)
    if not row:
        raise HTTPException(status_code=404, detail="Kill-list entry not found")
    if body.manual_override and not body.override_note:
        raise HTTPException(status_code=422, detail="manual override requires an override_note")
    if body.review_status == "confirmed" and row.confidence < 0.8:
        raise HTTPException(
            status_code=422, detail="confirmed entities require confidence of at least 0.8"
        )
    previous_status = row.review_status
    row.review_status = body.review_status
    row.manual_override = body.manual_override
    row.override_note = body.override_note
    session.add(
        KillReviewAudit(
            entity_id=row.id,
            action="reviewed",
            previous_status=previous_status,
            new_status=row.review_status,
            note=body.review_note.strip() or body.override_note,
        )
    )
    await session.commit()
    return {
        "id": row.id,
        "review_status": row.review_status,
        "manual_override": row.manual_override,
    }


@app.get("/kill-list/{entry_id}/audit", dependencies=[Depends(require_control_token)])
async def kill_list_audit(
    entry_id: int, session: AsyncSession = Depends(get_session)
) -> list[dict[str, Any]]:
    if not await session.get(KillEntity, entry_id):
        raise HTTPException(status_code=404, detail="Kill-list entry not found")
    records = (
        (
            await session.execute(
                select(KillReviewAudit)
                .where(KillReviewAudit.entity_id == entry_id)
                .order_by(KillReviewAudit.occurred_at, KillReviewAudit.id)
            )
        )
        .scalars()
        .all()
    )
    return [
        {
            "action": record.action,
            "previous_status": record.previous_status,
            "new_status": record.new_status,
            "reviewer": record.reviewer,
            "note": record.note,
            "occurred_at": record.occurred_at,
        }
        for record in records
    ]


@app.get("/narratives/status", dependencies=[Depends(require_control_token)])
async def narrative_status() -> dict[str, Any]:
    return await narrative_engine.status()


@app.get("/narratives/sources", dependencies=[Depends(require_control_token)])
async def narrative_sources() -> list[dict[str, Any]]:
    return await asyncio.to_thread(narrative_store.list_sources)


@app.post("/narratives/sources", dependencies=[Depends(require_control_token)])
async def add_narrative_source(body: NarrativeSourceInput) -> dict[str, Any]:
    try:
        return await narrative_engine.resolve_and_add_source(body.handle)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except httpx.HTTPStatusError as exc:
        status_code = exc.response.status_code
        detail = (
            "Bluesky could not resolve this handle. Check spelling and try again."
            if status_code == 404
            else f"Bluesky public identity lookup failed (HTTP {status_code})."
        )
        raise HTTPException(status_code=502, detail=detail) from exc
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=502,
            detail="Could not reach the Bluesky public identity service; check DNS and outbound HTTPS.",
        ) from exc


@app.delete("/narratives/sources/{did}", dependencies=[Depends(require_control_token)])
async def remove_narrative_source(did: str) -> dict[str, Any]:
    if not did.startswith(("did:plc:", "did:web:")) or len(did) > 253:
        raise HTTPException(status_code=422, detail="Invalid Bluesky public identity.")
    removed = await asyncio.to_thread(narrative_store.remove_source, did)
    if removed:
        narrative_engine.source_list_changed()
    return {"removed": removed, "did": did}


@app.get("/narratives/catalysts", dependencies=[Depends(require_control_token)])
async def narrative_catalysts(limit: int = Query(default=50, ge=1, le=200)) -> list[dict[str, Any]]:
    return await asyncio.to_thread(
        narrative_store.recent_events,
        limit,
        include_stale=False,
        market_relevant_only=True,
    )


@app.get("/narratives/trending", dependencies=[Depends(require_control_token)])
async def narrative_trending() -> list[dict[str, Any]]:
    return await asyncio.to_thread(narrative_store.trending)


@app.get("/narratives/hypotheses", dependencies=[Depends(require_control_token)])
async def narrative_hypotheses() -> list[dict[str, Any]]:
    return await asyncio.to_thread(narrative_store.hypotheses)


@app.get("/narratives/edge", dependencies=[Depends(require_control_token)])
async def narrative_edge() -> dict[str, Any]:
    return await asyncio.to_thread(narrative_store.edge_summary)


@app.get("/narratives/paper", dependencies=[Depends(require_control_token)])
async def narrative_paper_status() -> dict[str, Any]:
    if not narrative_paper.ledger.path.is_file():
        return {"running": False, "mode": "narrative_paper_only", "policies": []}
    quote_service = narrative_quote.service
    quote_status = {"running": quote_service.running, **narrative_quote.diagnostics()}
    if quote_service.running:
        quote_status.update(await asyncio.to_thread(quote_service.ledger.summary))
        quote_status["entries_blocked"] = await _narrative_quote_blocked()
    return {
        **await asyncio.to_thread(narrative_paper.ledger.summary),
        "running": narrative_paper.running,
        "global_entry_blocked": await _narrative_global_block(),
        "sellability_verifier_configured": bool(settings.token_risk_provider_url),
        "observational_quotes": quote_status,
    }


@app.get("/narratives", dependencies=[Depends(require_control_token)])
async def narrative_dashboard() -> dict[str, Any]:
    status = await narrative_engine.status()
    edge = await asyncio.to_thread(narrative_store.edge_summary)
    catalysts = await asyncio.to_thread(
        narrative_store.recent_events,
        30,
        include_stale=False,
        market_relevant_only=True,
    )
    return {"status": status, "edge": edge, "catalysts": catalysts}


@app.post("/control/pause", dependencies=[Depends(require_control_token)])
async def pause() -> dict[str, bool]:
    await set_paused(True, "authenticated_api_pause")
    return {"paused": True}


@app.post("/control/resume", dependencies=[Depends(require_control_token)])
async def resume() -> dict[str, bool]:
    if (
        await get_flag("killed")
        or await get_flag("reconcile_required")
        or await get_flag("consecutive_loss_shutdown")
    ):
        raise HTTPException(
            status_code=409,
            detail="Clear emergency kill, reconciliation, and consecutive-loss guards first",
        )
    await set_paused(False, "authenticated_api_resume")
    return {"paused": False, "consecutive_loss_shutdown": False}


@app.post("/control/kill", dependencies=[Depends(require_control_token)])
async def kill() -> dict[str, bool]:
    await set_paused(True, "authenticated_api_emergency_kill")
    await set_flag("killed", True)
    return {"killed": True, "paused": True}


@app.post("/control/shutdown", dependencies=[Depends(require_control_token)])
async def shutdown_service() -> dict[str, Any]:
    """Pause new entries, then let Uvicorn drain tasks and close persistence gracefully."""
    await set_paused(True, "graceful_shutdown")
    asyncio.get_running_loop().call_later(0.25, signal.raise_signal, signal.SIGINT)
    return {"shutdown_requested": True, "paused": True}


@app.post("/control/unkill", dependencies=[Depends(require_control_token)])
async def unkill() -> dict[str, bool]:
    if await get_flag("reconcile_required") or await get_flag("consecutive_loss_shutdown"):
        raise HTTPException(
            status_code=409,
            detail="Reconciliation and consecutive-loss guards must be cleared before resuming",
        )
    await set_flag("killed", False)
    await set_paused(False, "authenticated_api_unkill")
    return {"killed": False, "paused": False}


@app.post("/control/reconcile", dependencies=[Depends(require_control_token)])
async def reconcile(body: ReconciliationInput) -> dict[str, bool]:
    try:
        await resolve_reconciliation(body.note, [item.model_dump() for item in body.outcomes])
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    await engine.restore_open_position_subscriptions()
    return {"reconcile_required": False}


@app.websocket("/ws/events")
async def event_stream(websocket: WebSocket) -> None:
    secret = settings.api_control_token
    if not secret or not secret.get_secret_value().strip():
        await websocket.close(
            code=1013, reason="Configure API_CONTROL_TOKEN to enable event access"
        )
        return
    if not control_token_matches(secret.get_secret_value(), websocket.headers.get("authorization")):
        await websocket.close(code=4401, reason="Invalid control token")
        return
    await websocket.accept()
    try:
        async for event in event_bus.subscribe():
            await websocket.send_json(event)
    except WebSocketDisconnect:
        return


# Keep this mount last so authenticated API routes take precedence over frontend assets.
app.mount("/", StaticFiles(directory=FRONTEND_DIST, html=True, check_dir=False), name="frontend")
