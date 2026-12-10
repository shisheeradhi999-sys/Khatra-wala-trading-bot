from __future__ import annotations

import asyncio
import hashlib
import logging
import math
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from statistics import median
from typing import Any

from sqlalchemy import and_, desc, distinct, func, or_, select, union_all
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import load_only

from haise_hunter.config import Settings
from haise_hunter.models import (
    ChainEvent,
    ResearchPortfolioPosition,
    ShadowResearchEpisode,
    ShadowResearchMark,
    ShadowResearchOutcome,
    SystemState,
    Token,
    TokenObservation,
)
from haise_hunter.research_portfolios import (
    apply_market_snapshot_to_research_portfolios,
    record_strategy_signal_entry,
)
from haise_hunter.risk_audit import audit_risk_evidence
from haise_hunter.shadow_costs import calculate_pump_curve_shadow_costs, calculate_shadow_costs

HORIZONS_MINUTES = (1, 5, 15, 30, 60)
RESEARCH_ANALYTICS_EPISODE_LIMIT = 1_000
WALK_FORWARD_EPISODE_LIMIT = 50_000
WALK_FORWARD_MIN_TRAIN = 30
WALK_FORWARD_MIN_OOS = 20
HORIZON_TOLERANCE_SECONDS = {1: 45, 5: 90, 15: 180, 30: 300, 60: 600}
SHADOW_SAMPLE_INTERVAL_SECONDS = 15
SHADOW_BATCH_MINTS = 30
SHADOW_CYCLE_TIMEOUT_SECONDS = 60.0
SHADOW_PRICE_MAX_AGE_SECONDS = 90
HISTORICAL_REPLAY_KEY = "shadow_research_backfill_v1"
HISTORICAL_STRATEGY_REPLAY_KEY = "shadow_strategy_replay_v1"
logger = logging.getLogger(__name__)

RESEARCH_STATUS: dict[str, Any] = {
    "enabled": True,
    "mode": "read_only_shadow_and_historical_replay",
    "last_cycle_at": None,
    "last_success_at": None,
    "last_error_type": None,
    "last_cycle_mints": 0,
    "last_cycle_marks": 0,
    "last_cycle_outcomes": 0,
    "last_cycle_open_book_mints": 0,
    "last_cycle_open_book_positions_checked": 0,
    "last_cycle_open_book_market_failures": 0,
    "last_cycle_open_book_exits": 0,
    "pending_horizon_count": 0,
    "pending_price_anchor_count": 0,
    "missed_sampling_windows": 0,
    "historical_replay_state": "not_started",
    "historical_strategy_replay_state": "not_started",
}


async def record_forward_research(
    session: AsyncSession,
    token: Token,
    *,
    discovered_at: datetime,
    observed_at: datetime,
    event_type: str,
    trade_price_sol: float | None,
    liquidity_sol: float | None,
    market_features: dict[str, Any],
    strategies: dict[str, Any],
    risk_evidence: dict[str, Any] | None,
    selected_strategy: str,
    paused: bool,
    killed: bool,
    settings: Settings,
) -> int:
    """Record a discovery baseline and first strategy signals, never a portfolio order."""
    created = 0
    risk_audit = audit_risk_evidence(risk_evidence)
    discovery = _utc(discovered_at)
    observed = _utc(observed_at)
    curve = market_features.get("pump_curve") if isinstance(market_features, dict) else None
    curve = curve if isinstance(curve, dict) else {}
    curve_price = _positive(curve.get("price_sol_estimate"))
    valid_price = (
        curve_price
        if event_type == "create" and curve.get("status") == "observed"
        else _positive(trade_price_sol)
        if event_type in {"buy", "sell", "market_snapshot"}
        else None
    )
    if event_type == "market_snapshot":
        snapshot = (
            market_features.get("market_snapshot") if isinstance(market_features, dict) else {}
        )
        anchor_source = (
            "Pump bonding-curve account via configured read-only Solana RPC; locally observed"
            if isinstance(snapshot, dict) and snapshot.get("pump_curve")
            else "DexScreener indexed pair snapshot; local retrieval time"
        )
    elif event_type == "create" and valid_price is not None:
        anchor_source = (
            "PumpPortal create reserves; normalized ratio cross-checked against marketCapSol"
        )
    else:
        anchor_source = "PumpPortal WebSocket observed buy/sell event"
    baseline = await _episode_for(
        session,
        fingerprint=_fingerprint(token.mint, "discovery_baseline", "forward_live"),
    )
    if baseline is None:
        baseline = ShadowResearchEpisode(
            fingerprint=_fingerprint(token.mint, "discovery_baseline", "forward_live"),
            mint=token.mint,
            strategy_id="discovery_baseline",
            episode_kind="discovery_baseline",
            observation_mode="forward_live",
            discovered_at=discovery,
            signal_at=observed,
            strategy_signal=False,
            strict_entry_eligible=False,
            strict_blockers=_baseline_blockers(
                risk_evidence, strategies, selected_strategy, paused, killed
            ),
            risk_facts=risk_audit["observed_adverse_findings"],
            capability_gaps=risk_audit["capability_gaps"],
            features=_feature_snapshot(token, market_features, risk_evidence, anchored_at=observed),
            execution_assumptions=_execution_assumptions(settings),
            state="awaiting_price",
        )
        session.add(baseline)
        await session.flush()
        created += 1
    elif not baseline.strict_blockers and not baseline.anchor_at:
        baseline.strict_blockers = _baseline_blockers(
            risk_evidence, strategies, selected_strategy, paused, killed
        )

    if not baseline.anchor_at and valid_price is not None:
        _set_anchor(
            session,
            baseline,
            anchor_at=observed,
            price=valid_price,
            liquidity=liquidity_sol,
            source=anchor_source,
            evidence=(
                {"pump_curve": curve}
                if event_type == "create" and valid_price is not None
                else _market_anchor_evidence(market_features, event_type, observed)
            ),
        )
        previous_features = baseline.features if isinstance(baseline.features, dict) else {}
        updated_features = _feature_snapshot(
            token, market_features, risk_evidence, anchored_at=observed
        )
        if isinstance(previous_features.get("anchor_observation"), dict):
            updated_features["anchor_observation"] = previous_features["anchor_observation"]
        if previous_features.get("anchor_observation_quality"):
            updated_features["anchor_observation_quality"] = previous_features[
                "anchor_observation_quality"
            ]
        baseline.features = updated_features

    # Persist the first observed market-time evaluation for every strategy, even when
    # it did not signal. This keeps the evaluated universe visible and prevents the
    # strategy table from silently consisting only of winners/signals. The episode is
    # research-only and uses only features available at this observation.
    if event_type == "market_snapshot":
        for strategy_id, evaluation in strategies.items():
            if not isinstance(evaluation, dict):
                continue
            fingerprint = _fingerprint(token.mint, strategy_id, "forward_live", "evaluation")
            if await _episode_for(session, fingerprint=fingerprint) is not None:
                continue
            blockers = _strategy_blockers(
                strategy_id,
                evaluation,
                risk_evidence,
                selected_strategy,
                paused,
                killed,
            )
            has_signal = evaluation.get("signal_detected") is True
            if not has_signal:
                blockers.append("Strategy did not detect an entry signal at this observation.")
            episode = ShadowResearchEpisode(
                fingerprint=fingerprint,
                mint=token.mint,
                strategy_id=strategy_id,
                episode_kind="strategy_evaluation",
                observation_mode="forward_live",
                discovered_at=discovery,
                signal_at=observed,
                strategy_signal=has_signal,
                strict_entry_eligible=False,
                strict_blockers=list(dict.fromkeys(blockers)),
                risk_facts=risk_audit["observed_adverse_findings"],
                capability_gaps=risk_audit["capability_gaps"],
                features=_feature_snapshot(
                    token,
                    market_features,
                    risk_evidence,
                    strategy_evaluation=evaluation,
                    anchored_at=observed,
                )
                | {"research_episode_role": "first_observed_strategy_evaluation"},
                execution_assumptions=_execution_assumptions(settings)
                | {"mode": "strategy evaluation only; no portfolio book or order is changed"},
                state="awaiting_price",
            )
            session.add(episode)
            await session.flush()
            created += 1
            if valid_price is not None:
                _set_anchor(
                    session,
                    episode,
                    anchor_at=observed,
                    price=valid_price,
                    liquidity=liquidity_sol,
                    source=anchor_source,
                    evidence=_market_anchor_evidence(market_features, event_type, observed),
                )

    for strategy_id, evaluation in strategies.items():
        if not isinstance(evaluation, dict) or evaluation.get("signal_detected") is not True:
            continue
        # Preserve later independent signal observations. A token/strategy-wide key
        # accidentally kept only the first signal forever, preventing repeated forward
        # evaluation. Bucket by the strategy's configured cooldown (at least five
        # minutes) so duplicate events in one market window remain idempotent.
        signal_slot_seconds = max(300, settings.strategy_cooldown_seconds(strategy_id))
        signal_slot = int(observed.timestamp() // signal_slot_seconds)
        fingerprint = _fingerprint(
            token.mint, strategy_id, "forward_live", "signal", str(signal_slot)
        )
        if await _episode_for(session, fingerprint=fingerprint) is not None:
            continue
        strict_blockers = _strategy_blockers(
            strategy_id,
            evaluation,
            risk_evidence,
            selected_strategy,
            paused,
            killed,
        )
        episode = ShadowResearchEpisode(
            fingerprint=fingerprint,
            mint=token.mint,
            strategy_id=strategy_id,
            episode_kind="strategy_signal",
            observation_mode="forward_live",
            discovered_at=discovery,
            signal_at=observed,
            strategy_signal=True,
            strict_entry_eligible=not strict_blockers,
            strict_blockers=strict_blockers,
            risk_facts=risk_audit["observed_adverse_findings"],
            capability_gaps=risk_audit["capability_gaps"],
            features=_feature_snapshot(
                token,
                market_features,
                risk_evidence,
                strategy_evaluation=evaluation,
                anchored_at=observed,
            )
            | {
                "strategy_evaluation": _json_safe(evaluation),
                "signal_slot_seconds": signal_slot_seconds,
                "signal_slot": signal_slot,
            },
            execution_assumptions=_execution_assumptions(settings),
            state="awaiting_price",
        )
        session.add(episode)
        await session.flush()
        created += 1
        if valid_price is not None:
            _set_anchor(
                session,
                episode,
                anchor_at=observed,
                price=valid_price,
                liquidity=liquidity_sol,
                source=anchor_source,
                evidence=(
                    {"pump_curve": curve}
                    if event_type == "create" and valid_price is not None
                    else _market_anchor_evidence(market_features, event_type, observed)
                ),
            )
            try:
                async with session.begin_nested():
                    entry = await record_strategy_signal_entry(session, episode, settings)
                    episode.features = {
                        **(episode.features if isinstance(episode.features, dict) else {}),
                        "experimental_portfolio_entry": entry,
                    }
            except Exception as exc:
                logger.warning(
                    "Experimental portfolio entry recording failed (%s)", type(exc).__name__
                )
    return created


async def sample_forward_research_once(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    market_client: Any,
    settings: Settings,
    now: datetime | None = None,
    max_mints: int = SHADOW_BATCH_MINTS,
) -> dict[str, Any]:
    """Observe a bounded batch of due shadow candidates from the read-only market API."""
    current = _utc(now or datetime.now(UTC))
    if not 1 <= max_mints <= 30:
        raise ValueError("shadow research market batch must be between 1 and 30 mints")
    RESEARCH_STATUS["last_cycle_at"] = current.isoformat()
    async with session_factory() as session:
        episodes = (
            (
                await session.execute(
                    select(ShadowResearchEpisode)
                    .where(
                        ShadowResearchEpisode.observation_mode == "forward_live",
                        ShadowResearchEpisode.state.in_(("awaiting_price", "tracking")),
                    )
                    .order_by(
                        ShadowResearchEpisode.anchor_at.is_(None).desc(),
                        ShadowResearchEpisode.last_probe_at,
                        ShadowResearchEpisode.created_at,
                    )
                    .limit(10_000)
                )
            )
            .scalars()
            .all()
        )
        pending: list[ShadowResearchOutcome] = []
        if episodes:
            pending = (
                (
                    await session.execute(
                        select(ShadowResearchOutcome).where(
                            ShadowResearchOutcome.episode_id.in_([row.id for row in episodes]),
                            ShadowResearchOutcome.status == "pending",
                        )
                    )
                )
                .scalars()
                .all()
            )
        outcome_by_episode: dict[str, list[ShadowResearchOutcome]] = defaultdict(list)
        for outcome in pending:
            outcome_by_episode[outcome.episode_id].append(outcome)

        due_by_mint: dict[str, datetime] = {}
        missed = 0
        for episode in episodes:
            if episode.anchor_at is None:
                age = (current - _utc(episode.created_at)).total_seconds()
                last_probe = _utc(episode.last_probe_at) if episode.last_probe_at else None
                if age >= 3600:
                    episode.state = "no_price_anchor"
                    episode.last_market_status = "no_price_observed_within_60m"
                    continue
                if last_probe is None or (current - last_probe).total_seconds() >= 45:
                    due_by_mint[episode.mint] = min(due_by_mint.get(episode.mint, current), current)
                continue

            next_target: datetime | None = None
            for outcome in outcome_by_episode.get(episode.id, []):
                target = _utc(outcome.target_at)
                tolerance = HORIZON_TOLERANCE_SECONDS[outcome.horizon_minutes]
                if current > target + timedelta(seconds=tolerance):
                    outcome.status = "unavailable"
                    outcome.missing_reason = "Sampling window passed without a timely observation."
                    missed += 1
                    continue
                if target <= current + timedelta(seconds=3):
                    next_target = target if next_target is None else min(next_target, target)
            if next_target is not None:
                prior = due_by_mint.get(episode.mint)
                due_by_mint[episode.mint] = (
                    next_target if prior is None else min(prior, next_target)
                )

        for episode in episodes:
            if episode.anchor_at is not None and all(
                outcome.status != "pending" for outcome in outcome_by_episode.get(episode.id, [])
            ):
                episode.state = "complete"
        open_book_rows = (
            await session.execute(
                select(
                    ResearchPortfolioPosition.mint,
                    func.min(ResearchPortfolioPosition.opened_at).label("opened_at"),
                )
                .where(ResearchPortfolioPosition.state == "open")
                .group_by(ResearchPortfolioPosition.mint)
                .order_by(func.min(ResearchPortfolioPosition.opened_at))
                .limit(max_mints)
            )
        ).all()
        open_book_mints = [row.mint for row in open_book_rows]
        await session.flush()
        # Position mints take batch slots before research backlog. Otherwise a
        # large set of unanchored episodes can keep marks and exits frozen.
        selected_mints = list(open_book_mints)
        selected_set = set(selected_mints)
        for mint, _target in sorted(due_by_mint.items(), key=lambda item: (item[1], item[0])):
            if len(selected_mints) >= max_mints:
                break
            if mint in selected_set:
                continue
            selected_mints.append(mint)
            selected_set.add(mint)
        if not selected_mints:
            RESEARCH_STATUS.update(
                {
                    "last_success_at": current.isoformat(),
                    "last_error_type": None,
                    "last_cycle_mints": 0,
                    "last_cycle_marks": 0,
                    "last_cycle_outcomes": 0,
                    "last_cycle_open_book_mints": 0,
                    "last_cycle_open_book_positions_checked": 0,
                    "last_cycle_open_book_market_failures": 0,
                    "last_cycle_open_book_exits": 0,
                    "missed_sampling_windows": missed,
                    "pending_horizon_count": sum(item.status == "pending" for item in pending),
                    "pending_price_anchor_count": sum(item.anchor_at is None for item in episodes),
                }
            )
            await session.commit()
            return {"status": "idle", "mints": 0, "marks": 0, "outcomes": 0, "missed": missed}

        selected_episodes = [row for row in episodes if row.mint in selected_set]
        snapshots: dict[str, Any] = {}
        try:
            snapshots = await market_client.token_markets(selected_mints)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            for episode in selected_episodes:
                episode.last_probe_at = current
                episode.last_market_status = f"provider_error:{type(exc).__name__}"
            await session.commit()
            RESEARCH_STATUS.update(
                {
                    "last_error_type": type(exc).__name__,
                    "last_cycle_mints": len(selected_mints),
                    "last_cycle_marks": 0,
                    "last_cycle_outcomes": 0,
                    "last_cycle_open_book_mints": len(open_book_mints),
                    "last_cycle_open_book_positions_checked": 0,
                    "last_cycle_open_book_market_failures": len(open_book_mints),
                    "last_cycle_open_book_exits": 0,
                    "missed_sampling_windows": missed,
                }
            )
            return {
                "status": "provider_error",
                "mints": len(selected_mints),
                "marks": 0,
                "outcomes": 0,
                "error_type": type(exc).__name__,
            }

        mark_count = 0
        outcome_count = 0
        open_book_positions_checked = 0
        open_book_market_failures = 0
        open_book_exits = 0
        for mint in selected_mints:
            snapshot = snapshots.get(mint) if isinstance(snapshots, dict) else None
            retrieved_at = datetime.now(UTC)
            market = _valid_market_snapshot(snapshot, mint, retrieved_at)
            mint_episodes = [row for row in selected_episodes if row.mint == mint]
            if mint in open_book_mints:
                if market is None:
                    open_book_market_failures += 1
                else:
                    portfolio_snapshot = {
                        **(market.get("raw") if isinstance(market.get("raw"), dict) else {}),
                        "mint": mint,
                        "status": "observed",
                        "source": market.get("source"),
                        "observed_at": market["observed_at"].isoformat(),
                        "price_sol_estimate": market["price_sol"],
                        "liquidity_sol_estimate": market["liquidity_sol"],
                    }
                    portfolio_result = await apply_market_snapshot_to_research_portfolios(
                        session, portfolio_snapshot, settings
                    )
                    open_book_positions_checked += int(portfolio_result.get("checked", 0) or 0)
                    open_book_exits += int(portfolio_result.get("closed", 0) or 0)
            for episode in mint_episodes:
                episode.last_probe_at = retrieved_at
                episode.last_market_status = (
                    str(snapshot.get("status") or "unavailable")
                    if isinstance(snapshot, dict)
                    else "provider_omitted_mint"
                )
                if episode.anchor_at is None and market is not None:
                    _set_anchor(
                        session,
                        episode,
                        anchor_at=market["observed_at"],
                        price=market["price_sol"],
                        liquidity=market["liquidity_sol"],
                        source="DexScreener indexed pair snapshot; local retrieval time",
                        evidence=_market_anchor_evidence(
                            {
                                "source": market.get("source"),
                                "market_snapshot": market.get("raw", {}),
                            },
                            "market_snapshot",
                            market["observed_at"],
                        ),
                    )
                    episode.state = "tracking"
                    await _create_horizon_outcomes(session, episode)
                    continue
                if episode.anchor_at is None or market is None:
                    continue
                prices = (
                    (
                        await session.execute(
                            select(ShadowResearchMark.price_sol)
                            .where(
                                ShadowResearchMark.episode_id == episode.id,
                                ShadowResearchMark.observed_at <= market["observed_at"],
                            )
                            .order_by(ShadowResearchMark.observed_at)
                        )
                    )
                    .scalars()
                    .all()
                )
                mark = _make_mark(
                    episode,
                    market,
                    [episode.anchor_price_sol, *prices, market["price_sol"]],
                )
                if mark is not None:
                    session.add(mark)
                    await session.flush()
                    mark_count += 1
                pending_outcomes = outcome_by_episode.get(episode.id, [])
                for outcome in pending_outcomes:
                    if outcome.status != "pending":
                        continue
                    target = _utc(outcome.target_at)
                    lag = (market["observed_at"] - target).total_seconds()
                    tolerance = HORIZON_TOLERANCE_SECONDS[outcome.horizon_minutes]
                    if lag < 0:
                        continue
                    if lag > tolerance:
                        outcome.status = "unavailable"
                        outcome.missing_reason = (
                            "No observation landed inside this horizon's sampling tolerance."
                        )
                        missed += 1
                        continue
                    if mark is None:
                        continue
                    _apply_market_outcome(outcome, episode, market, mark, settings)
                    outcome_count += 1
                if all(item.status != "pending" for item in pending_outcomes):
                    episode.state = "complete"
        await session.commit()

    RESEARCH_STATUS.update(
        {
            "last_success_at": current.isoformat(),
            "last_error_type": None,
            "last_cycle_mints": len(selected_mints),
            "last_cycle_marks": mark_count,
            "last_cycle_outcomes": outcome_count,
            "last_cycle_open_book_mints": len(open_book_mints),
            "last_cycle_open_book_positions_checked": open_book_positions_checked,
            "last_cycle_open_book_market_failures": open_book_market_failures,
            "last_cycle_open_book_exits": open_book_exits,
            "missed_sampling_windows": missed,
            "pending_horizon_count": sum(item.status == "pending" for item in pending),
            "pending_price_anchor_count": sum(item.anchor_at is None for item in episodes),
        }
    )
    return {
        "status": "completed",
        "mints": len(selected_mints),
        "marks": mark_count,
        "outcomes": outcome_count,
        "open_book_mints": len(open_book_mints),
        "open_book_positions_checked": open_book_positions_checked,
        "open_book_market_failures": open_book_market_failures,
        "open_book_exits": open_book_exits,
        "missed": missed,
    }


async def shadow_research_loop(
    *, session_factory: async_sessionmaker[AsyncSession], market_client: Any, settings: Settings
) -> None:
    """Bounded forward sampling loop; all output is kept outside strict portfolio tables."""
    while True:
        try:
            await asyncio.wait_for(
                sample_forward_research_once(
                    session_factory=session_factory,
                    market_client=market_client,
                    settings=settings,
                ),
                # DexScreener has an 8-second request timeout and retries up to
                # three times; a batch can also request the SOL/USD cross-check.
                # Keep a finite bound, but do not cancel the sampler before its
                # documented read-only retry budget can finish.
                timeout=SHADOW_CYCLE_TIMEOUT_SECONDS,
            )
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            RESEARCH_STATUS["last_error_type"] = "TimeoutError"
            logger.warning("Shadow research sampling timed out")
        except Exception as exc:
            RESEARCH_STATUS["last_error_type"] = type(exc).__name__
            logger.warning("Shadow research sampling failed (%s)", type(exc).__name__)
        await asyncio.sleep(SHADOW_SAMPLE_INTERVAL_SECONDS)


async def historical_replay_once(
    *, session_factory: async_sessionmaker[AsyncSession], settings: Settings
) -> dict[str, Any]:
    """Build historical shadow outcomes chronologically from persisted real snapshots."""
    RESEARCH_STATUS["historical_replay_state"] = "running"
    async with session_factory() as session:
        complete = await session.get(SystemState, HISTORICAL_REPLAY_KEY)
        if complete is not None:
            RESEARCH_STATUS["historical_replay_state"] = "complete"
            return {"status": "already_complete", "episodes": 0, "outcomes": 0}

        rows = (
            (
                await session.execute(
                    select(TokenObservation)
                    .where(TokenObservation.event_type == "market_snapshot")
                    .order_by(
                        TokenObservation.mint, TokenObservation.observed_at, TokenObservation.id
                    )
                    .limit(100_000)
                )
            )
            .scalars()
            .all()
        )
        grouped: dict[str, list[TokenObservation]] = defaultdict(list)
        for row in rows:
            if _valid_market_snapshot(row.observed_values, row.mint, _utc(row.observed_at)):
                grouped[row.mint].append(row)
        if not grouped:
            session.add(
                SystemState(
                    key=HISTORICAL_REPLAY_KEY,
                    value="complete_no_eligible_persisted_market_snapshots",
                )
            )
            await session.commit()
            RESEARCH_STATUS["historical_replay_state"] = "complete_no_data"
            return {"status": "complete_no_data", "episodes": 0, "outcomes": 0}

        mints = list(grouped)
        token_rows = (
            (await session.execute(select(Token).where(Token.mint.in_(mints)))).scalars().all()
        )
        tokens = {row.mint: row for row in token_rows}
        create_events = (
            await session.execute(
                select(ChainEvent.mint, ChainEvent.observed_at)
                .where(ChainEvent.mint.in_(mints), ChainEvent.event_type == "create")
                .order_by(ChainEvent.observed_at, ChainEvent.id)
            )
        ).all()
        discovery_times: dict[str, datetime] = {}
        for mint, observed_at in create_events:
            discovery_times.setdefault(mint, _utc(observed_at))

        episode_count = 0
        outcome_count = 0
        for mint, observations in grouped.items():
            observations.sort(key=lambda item: (_utc(item.observed_at), item.id))
            token = tokens.get(mint) or Token(mint=mint)
            discovery_at = discovery_times.get(mint, _utc(token.created_at))
            baseline_observation = observations[0]
            episode, was_added = await _ensure_historical_episode(
                session,
                token,
                baseline_observation,
                discovery_at,
                strategy_id="discovery_baseline",
                episode_kind="discovery_baseline",
                strategy_evaluation=None,
                settings=settings,
            )
            if was_added:
                episode_count += 1
                outcome_count += await _backfill_episode_outcomes(
                    session, episode, observations, settings
                )

            signaled: set[str] = set()
            for observation in observations:
                derived = (
                    observation.derived_metrics
                    if isinstance(observation.derived_metrics, dict)
                    else {}
                )
                strategy_map = (
                    derived.get("strategies") if isinstance(derived.get("strategies"), dict) else {}
                )
                for strategy_id, evaluation in strategy_map.items():
                    if (
                        strategy_id in signaled
                        or not isinstance(evaluation, dict)
                        or evaluation.get("signal_detected") is not True
                    ):
                        continue
                    signaled.add(strategy_id)
                    strategy_episode, strategy_added = await _ensure_historical_episode(
                        session,
                        token,
                        observation,
                        discovery_at,
                        strategy_id=strategy_id,
                        episode_kind="strategy_signal",
                        strategy_evaluation=evaluation,
                        settings=settings,
                    )
                    if strategy_added:
                        episode_count += 1
                        outcome_count += await _backfill_episode_outcomes(
                            session,
                            strategy_episode,
                            observations,
                            settings,
                        )
            if episode_count and episode_count % 50 == 0:
                await session.commit()
        session.add(
            SystemState(
                key=HISTORICAL_REPLAY_KEY,
                value=f"complete;source= persisted DexScreener market snapshots;episodes={episode_count}",
            )
        )
        await session.commit()
    RESEARCH_STATUS["historical_replay_state"] = "complete"
    return {"status": "completed", "episodes": episode_count, "outcomes": outcome_count}


async def historical_strategy_replay_once(
    *, session_factory: async_sessionmaker[AsyncSession], settings: Settings
) -> dict[str, Any]:
    """Backfill point-in-time strategy evaluations from persisted market snapshots."""
    RESEARCH_STATUS["historical_strategy_replay_state"] = "running"
    async with session_factory() as session:
        complete = await session.get(SystemState, HISTORICAL_STRATEGY_REPLAY_KEY)
        if complete is not None:
            RESEARCH_STATUS["historical_strategy_replay_state"] = "complete"
            return {"status": "already_complete", "episodes": 0, "outcomes": 0}
        rows = (
            (
                await session.execute(
                    select(TokenObservation)
                    .where(TokenObservation.event_type == "market_snapshot")
                    .order_by(
                        TokenObservation.mint, TokenObservation.observed_at, TokenObservation.id
                    )
                    .limit(100_000)
                )
            )
            .scalars()
            .all()
        )
        grouped: dict[str, list[TokenObservation]] = defaultdict(list)
        for row in rows:
            if _valid_market_snapshot(row.observed_values, row.mint, _utc(row.observed_at)):
                grouped[row.mint].append(row)
        if not grouped:
            session.add(
                SystemState(
                    key=HISTORICAL_STRATEGY_REPLAY_KEY,
                    value="complete_no_persisted_strategy_market_snapshots",
                )
            )
            await session.commit()
            RESEARCH_STATUS["historical_strategy_replay_state"] = "complete_no_data"
            return {"status": "complete_no_data", "episodes": 0, "outcomes": 0}

        mints = list(grouped)
        token_rows = (
            (await session.execute(select(Token).where(Token.mint.in_(mints)))).scalars().all()
        )
        tokens = {row.mint: row for row in token_rows}
        existing_strategy_fingerprints = set(
            (
                await session.execute(
                    select(ShadowResearchEpisode.fingerprint).where(
                        ShadowResearchEpisode.observation_mode == "historical_replay",
                        ShadowResearchEpisode.episode_kind.in_(
                            ("strategy_evaluation", "strategy_signal")
                        ),
                    )
                )
            )
            .scalars()
            .all()
        )
        create_events = (
            await session.execute(
                select(ChainEvent.mint, ChainEvent.observed_at)
                .where(ChainEvent.mint.in_(mints), ChainEvent.event_type == "create")
                .order_by(ChainEvent.observed_at, ChainEvent.id)
            )
        ).all()
        discovery_times: dict[str, datetime] = {}
        for mint, observed_at in create_events:
            discovery_times.setdefault(mint, _utc(observed_at))

        episode_count = 0
        outcome_count = 0
        for mint, observations in grouped.items():
            observations.sort(key=lambda item: (_utc(item.observed_at), item.id))
            token = tokens.get(mint) or Token(mint=mint)
            discovery_at = discovery_times.get(mint, _utc(token.created_at))
            evaluated: set[str] = set()
            signaled: set[str] = set()
            for observation in observations:
                derived = (
                    observation.derived_metrics
                    if isinstance(observation.derived_metrics, dict)
                    else {}
                )
                strategy_map = (
                    derived.get("strategies") if isinstance(derived.get("strategies"), dict) else {}
                )
                for strategy_id, evaluation in strategy_map.items():
                    if not isinstance(evaluation, dict):
                        continue
                    if strategy_id not in evaluated:
                        evaluated.add(strategy_id)
                        evaluation_fingerprint = _fingerprint(
                            token.mint,
                            strategy_id,
                            "historical_replay",
                            "strategy_evaluation",
                            anchor_id=observation.id,
                        )
                        if evaluation_fingerprint not in existing_strategy_fingerprints:
                            strategy_episode, added = await _ensure_historical_episode(
                                session,
                                token,
                                observation,
                                discovery_at,
                                strategy_id=strategy_id,
                                episode_kind="strategy_evaluation",
                                strategy_evaluation=evaluation,
                                settings=settings,
                            )
                            existing_strategy_fingerprints.add(evaluation_fingerprint)
                            if added:
                                episode_count += 1
                                outcome_count += await _backfill_episode_outcomes(
                                    session, strategy_episode, observations, settings
                                )
                    if evaluation.get("signal_detected") is True and strategy_id not in signaled:
                        signaled.add(strategy_id)
                        signal_fingerprint = _fingerprint(
                            token.mint,
                            strategy_id,
                            "historical_replay",
                            "strategy_signal",
                            anchor_id=observation.id,
                        )
                        if signal_fingerprint not in existing_strategy_fingerprints:
                            strategy_episode, added = await _ensure_historical_episode(
                                session,
                                token,
                                observation,
                                discovery_at,
                                strategy_id=strategy_id,
                                episode_kind="strategy_signal",
                                strategy_evaluation=evaluation,
                                settings=settings,
                            )
                            existing_strategy_fingerprints.add(signal_fingerprint)
                            if added:
                                episode_count += 1
                                outcome_count += await _backfill_episode_outcomes(
                                    session, strategy_episode, observations, settings
                                )
            if episode_count and episode_count % 100 == 0:
                await session.commit()
        session.add(
            SystemState(
                key=HISTORICAL_STRATEGY_REPLAY_KEY,
                value=(
                    "complete;source=persisted point-in-time DexScreener strategy evaluations;"
                    f"episodes={episode_count}"
                ),
            )
        )
        await session.commit()
    RESEARCH_STATUS["historical_strategy_replay_state"] = "complete"
    return {"status": "completed", "episodes": episode_count, "outcomes": outcome_count}


async def research_summary(session: AsyncSession) -> dict[str, Any]:
    # Performance summaries must use discovery baselines once per mint and actual
    # strategy-signal episodes only. First-observed strategy evaluations are useful
    # for coverage diagnostics, but treating them as entries duplicates the same
    # post-discovery return across every strategy and creates a false leaderboard.
    comparable_episode_filter = or_(
        ShadowResearchEpisode.episode_kind == "discovery_baseline",
        and_(
            ShadowResearchEpisode.episode_kind == "strategy_signal",
            ShadowResearchEpisode.strategy_signal.is_(True),
        ),
    )
    forward_window = (
        select(ShadowResearchEpisode.id)
        .where(
            ShadowResearchEpisode.observation_mode == "forward_live",
            comparable_episode_filter,
        )
        .order_by(desc(ShadowResearchEpisode.created_at), desc(ShadowResearchEpisode.id))
        .limit(RESEARCH_ANALYTICS_EPISODE_LIMIT)
        .subquery()
    )
    historical_window = (
        select(ShadowResearchEpisode.id)
        .where(
            ShadowResearchEpisode.observation_mode == "historical_replay",
            comparable_episode_filter,
        )
        .order_by(desc(ShadowResearchEpisode.created_at), desc(ShadowResearchEpisode.id))
        .limit(RESEARCH_ANALYTICS_EPISODE_LIMIT)
        .subquery()
    )
    episode_window = union_all(
        select(forward_window.c.id), select(historical_window.c.id)
    ).subquery()
    episodes = (
        (
            await session.execute(
                select(ShadowResearchEpisode)
                .options(
                    load_only(
                        ShadowResearchEpisode.id,
                        ShadowResearchEpisode.mint,
                        ShadowResearchEpisode.strategy_id,
                        ShadowResearchEpisode.episode_kind,
                        ShadowResearchEpisode.observation_mode,
                        ShadowResearchEpisode.anchor_at,
                        ShadowResearchEpisode.anchor_source,
                        ShadowResearchEpisode.strategy_signal,
                        ShadowResearchEpisode.strict_entry_eligible,
                        ShadowResearchEpisode.strict_blockers,
                        ShadowResearchEpisode.state,
                        ShadowResearchEpisode.created_at,
                    )
                )
                .where(ShadowResearchEpisode.id.in_(select(episode_window.c.id)))
                .order_by(desc(ShadowResearchEpisode.created_at), desc(ShadowResearchEpisode.id))
            )
        )
        .scalars()
        .all()
    )
    outcomes = (
        (
            await session.execute(
                select(ShadowResearchOutcome)
                .join(
                    ShadowResearchEpisode,
                    ShadowResearchOutcome.episode_id == ShadowResearchEpisode.id,
                )
                .where(ShadowResearchEpisode.id.in_(select(episode_window.c.id)))
                .options(
                    load_only(
                        ShadowResearchOutcome.episode_id,
                        ShadowResearchOutcome.horizon_minutes,
                        ShadowResearchOutcome.status,
                        ShadowResearchOutcome.target_at,
                        ShadowResearchOutcome.observed_at,
                        ShadowResearchOutcome.gross_return_fraction,
                        ShadowResearchOutcome.estimated_net_return_fraction,
                        ShadowResearchOutcome.max_drawdown_fraction,
                        ShadowResearchOutcome.estimated_fees_sol,
                        ShadowResearchOutcome.estimated_slippage_sol,
                        ShadowResearchOutcome.evidence,
                    )
                )
            )
        )
        .scalars()
        .all()
        if episodes
        else []
    )
    by_episode = {row.id: row for row in episodes}
    strict_blockers: Counter[str] = Counter()
    states: Counter[str] = Counter()
    strategy_signal_episodes: dict[str, list[ShadowResearchEpisode]] = defaultdict(list)
    for episode in episodes:
        if episode.observation_mode == "forward_live":
            states[episode.state] += 1
            for reason in episode.strict_blockers or []:
                strict_blockers[str(reason)] += 1
        if episode.episode_kind == "strategy_signal" and episode.strategy_signal:
            strategy_signal_episodes[episode.strategy_id].append(episode)

    samples_by_mode_horizon: dict[tuple[str, int], list[ShadowResearchOutcome]] = defaultdict(list)
    samples_by_strategy_mode_horizon: dict[tuple[str, str, int], list[ShadowResearchOutcome]] = (
        defaultdict(list)
    )
    observed_count = 0
    unavailable_by_mode: Counter[str] = Counter()
    unavailable_count = 0
    raw_observed_count = 0
    invalid_horizon_timestamp_count = 0
    strategy_signal_observed_count = 0
    strategy_signal_unavailable_count = 0
    strategy_signal_invalid_timestamp_count = 0
    summary_now = datetime.now(UTC)
    for outcome in outcomes:
        episode = by_episode.get(outcome.episode_id)
        if episode is None:
            continue
        is_baseline = episode.episode_kind == "discovery_baseline"
        is_strategy_signal = episode.episode_kind == "strategy_signal" and episode.strategy_signal
        if not is_baseline and not is_strategy_signal:
            continue
        if outcome.status == "observed":
            if is_baseline:
                raw_observed_count += 1
            if _horizon_timestamp_status(episode, outcome, summary_now) != "valid":
                if is_baseline:
                    invalid_horizon_timestamp_count += 1
                else:
                    strategy_signal_invalid_timestamp_count += 1
                continue
            if is_baseline:
                observed_count += 1
                key = (episode.observation_mode, outcome.horizon_minutes)
                samples_by_mode_horizon[key].append(outcome)
            else:
                strategy_signal_observed_count += 1
                samples_by_strategy_mode_horizon[
                    (episode.strategy_id, episode.observation_mode, outcome.horizon_minutes)
                ].append(outcome)
        elif outcome.status == "unavailable":
            if is_baseline:
                unavailable_count += 1
                unavailable_by_mode[episode.observation_mode] += 1
            else:
                strategy_signal_unavailable_count += 1

    strategy_evaluation_counts = (
        await session.execute(
            select(
                ShadowResearchEpisode.observation_mode,
                ShadowResearchEpisode.strategy_id,
                func.count(),
            )
            .where(ShadowResearchEpisode.episode_kind == "strategy_evaluation")
            .group_by(ShadowResearchEpisode.observation_mode, ShadowResearchEpisode.strategy_id)
        )
    ).all()
    evaluations_by_mode_strategy = {
        (mode, strategy_id): int(count) for mode, strategy_id, count in strategy_evaluation_counts
    }
    strategy_signal_counts = (
        await session.execute(
            select(
                ShadowResearchEpisode.observation_mode,
                ShadowResearchEpisode.strategy_id,
                func.count(),
            )
            .where(
                ShadowResearchEpisode.episode_kind == "strategy_signal",
                ShadowResearchEpisode.strategy_signal.is_(True),
            )
            .group_by(ShadowResearchEpisode.observation_mode, ShadowResearchEpisode.strategy_id)
        )
    ).all()
    signals_by_mode_strategy = {
        (mode, strategy_id): int(count) for mode, strategy_id, count in strategy_signal_counts
    }

    total_episodes = int(
        await session.scalar(select(func.count()).select_from(ShadowResearchEpisode)) or 0
    )
    unique_mints = int(
        await session.scalar(select(func.count(distinct(ShadowResearchEpisode.mint)))) or 0
    )
    forward_episode_count = int(
        await session.scalar(
            select(func.count())
            .select_from(ShadowResearchEpisode)
            .where(ShadowResearchEpisode.observation_mode == "forward_live")
        )
        or 0
    )
    historical_episode_count = int(
        await session.scalar(
            select(func.count())
            .select_from(ShadowResearchEpisode)
            .where(ShadowResearchEpisode.observation_mode == "historical_replay")
        )
        or 0
    )
    comparable_episode_count = int(
        await session.scalar(
            select(func.count()).select_from(ShadowResearchEpisode).where(comparable_episode_filter)
        )
        or 0
    )

    horizon: dict[str, dict[str, Any]] = {}
    for mode in ("historical_replay", "forward_live"):
        for minutes in HORIZONS_MINUTES:
            sample = samples_by_mode_horizon.get((mode, minutes), [])
            horizon[f"{mode}_{minutes}m"] = _outcome_summary(sample, episodes_by_id=by_episode)
    by_strategy: dict[str, Any] = {}
    strategy_ids = {strategy_id for (_, strategy_id) in evaluations_by_mode_strategy} | {
        strategy_id for (_, strategy_id) in signals_by_mode_strategy
    }
    for strategy_id in sorted(strategy_ids):
        episode_group = strategy_signal_episodes.get(strategy_id, [])
        strategy_results = {}
        for mode in ("historical_replay", "forward_live"):
            for minutes in HORIZONS_MINUTES:
                sample = samples_by_strategy_mode_horizon.get((strategy_id, mode, minutes), [])
                strategy_results[f"{mode}_{minutes}m"] = _outcome_summary(
                    sample, episodes_by_id=by_episode
                )
        by_strategy[strategy_id] = {
            "episodes": len(episode_group),
            "signal_episodes": sum(row.strategy_signal for row in episode_group),
            "strict_entry_eligible_at_anchor": sum(
                row.strict_entry_eligible for row in episode_group
            ),
            "evaluation_episodes": evaluations_by_mode_strategy.get(
                ("forward_live", strategy_id), 0
            ),
            "historical_evaluation_episodes": evaluations_by_mode_strategy.get(
                ("historical_replay", strategy_id), 0
            ),
            "forward_live_signal_episodes": signals_by_mode_strategy.get(
                ("forward_live", strategy_id), 0
            ),
            "historical_signal_episodes": signals_by_mode_strategy.get(
                ("historical_replay", strategy_id), 0
            ),
            "signal_episodes_in_analysis_window": len(episode_group),
            "performance_basis": "actual strategy-signal episodes only; non-signal evaluations excluded",
            "results": strategy_results,
        }
    return {
        "research_enabled": True,
        "strict_paper_is_separate": True,
        "shadow_never_creates_orders": True,
        "total_episodes": total_episodes,
        "unique_mints": unique_mints,
        "forward_live_episodes": forward_episode_count,
        "historical_replay_episodes": historical_episode_count,
        "analytics_window_episode_count": len(episodes),
        "analytics_window_episode_limit": RESEARCH_ANALYTICS_EPISODE_LIMIT * 2,
        "analytics_window_episode_limit_per_mode": RESEARCH_ANALYTICS_EPISODE_LIMIT,
        "analytics_window_truncated": comparable_episode_count > len(episodes),
        "analytics_window_comparable_episode_count": comparable_episode_count,
        "episode_counts_by_kind": {
            "forward_live_strategy_evaluations": sum(
                count
                for (mode, _), count in evaluations_by_mode_strategy.items()
                if mode == "forward_live"
            ),
            "historical_strategy_evaluations": sum(
                count
                for (mode, _), count in evaluations_by_mode_strategy.items()
                if mode == "historical_replay"
            ),
            "forward_live_strategy_signals": sum(
                count
                for (mode, _), count in signals_by_mode_strategy.items()
                if mode == "forward_live"
            ),
        },
        "forward_states": dict(states),
        "completed_observations": observed_count,
        "raw_completed_observations": raw_observed_count,
        "invalid_horizon_timestamp_count": invalid_horizon_timestamp_count,
        "unavailable_horizon_count": unavailable_count,
        "forward_unavailable_horizon_count": unavailable_by_mode["forward_live"],
        "historical_unavailable_horizon_count": unavailable_by_mode["historical_replay"],
        "strategy_signal_completed_observations": strategy_signal_observed_count,
        "strategy_signal_unavailable_horizon_count": strategy_signal_unavailable_count,
        "strategy_signal_invalid_horizon_timestamp_count": strategy_signal_invalid_timestamp_count,
        "horizons": horizon,
        "strategies": by_strategy,
        "rejection_reasons": [
            {"reason": reason, "count": count} for reason, count in strict_blockers.most_common(30)
        ],
        "research_status": dict(RESEARCH_STATUS),
        "interpretation": (
            "The general horizon summaries use one discovery baseline per token. Strategy summaries include only "
            "actual strategy-signal episodes; first-observed non-signal evaluations are counted separately and "
            "never treated as entries. All outcomes are mark-based observations with estimated costs, not orders, "
            "fills, executable profits, or proof of sellability. Historical replay and forward observations are separated."
        ),
    }


async def research_candidates(
    session: AsyncSession, *, limit: int = 100, mode: str | None = None
) -> list[dict[str, Any]]:
    query = select(ShadowResearchEpisode).order_by(desc(ShadowResearchEpisode.created_at))
    if mode in {"forward_live", "historical_replay"}:
        query = query.where(ShadowResearchEpisode.observation_mode == mode)
    episodes = list((await session.execute(query.limit(limit))).scalars().all())
    if not episodes:
        return []
    outcomes = (
        (
            await session.execute(
                select(ShadowResearchOutcome)
                .where(ShadowResearchOutcome.episode_id.in_([row.id for row in episodes]))
                .order_by(ShadowResearchOutcome.horizon_minutes)
            )
        )
        .scalars()
        .all()
    )
    grouped: dict[str, list[ShadowResearchOutcome]] = defaultdict(list)
    for outcome in outcomes:
        grouped[outcome.episode_id].append(outcome)
    return [
        {
            "id": row.id,
            "mint": row.mint,
            "strategy_id": row.strategy_id,
            "episode_kind": row.episode_kind,
            "observation_mode": row.observation_mode,
            "discovered_at": _iso_utc(row.discovered_at),
            "signal_at": _iso_utc(row.signal_at),
            "anchor_at": _iso_utc(row.anchor_at),
            "anchor_delay_seconds": (
                max(0.0, (_utc(row.anchor_at) - _utc(row.discovered_at)).total_seconds())
                if row.anchor_at
                else None
            ),
            "anchor_source": row.anchor_source,
            "anchor_price_sol": row.anchor_price_sol,
            "anchor_liquidity_sol": row.anchor_liquidity_sol,
            "anchor_observation_quality": (row.features or {}).get(
                "anchor_observation_quality", "legacy_anchor_provenance_unavailable"
            ),
            "strategy_signal": row.strategy_signal,
            "strict_entry_eligible_at_anchor": row.strict_entry_eligible,
            "strict_blockers": row.strict_blockers or [],
            "risk_facts": row.risk_facts or [],
            "capability_gaps": row.capability_gaps or [],
            "features": row.features or {},
            "state": row.state,
            "last_market_status": row.last_market_status,
            "outcomes": [_outcome_view(item, row) for item in grouped.get(row.id, [])],
        }
        for row in episodes
    ]


async def research_shortlist(
    session: AsyncSession,
    *,
    limit: int = 20,
    mode: str = "forward_live",
    minimum_score: float = 70.0,
) -> dict[str, Any]:
    """Return an evidence-ranked research list, never an order-eligible list."""
    if not 1 <= limit <= 100:
        raise ValueError("research shortlist limit must be between 1 and 100")
    now = datetime.now(UTC)
    episodes = (
        (
            await session.execute(
                select(ShadowResearchEpisode)
                .where(
                    ShadowResearchEpisode.episode_kind == "discovery_baseline",
                    ShadowResearchEpisode.observation_mode == mode,
                    ShadowResearchEpisode.anchor_at.is_not(None),
                )
                .order_by(
                    desc(ShadowResearchEpisode.anchor_at), desc(ShadowResearchEpisode.created_at)
                )
                .limit(1000)
            )
        )
        .scalars()
        .all()
    )
    scored: list[tuple[float, float, float, ShadowResearchEpisode, dict[str, Any]]] = []
    for episode in episodes:
        features = episode.features if isinstance(episode.features, dict) else {}
        score = _finite(features.get("opportunity_score"))
        feature_at = _parse_time(features.get("feature_timestamp"))
        if (
            score is None
            or episode.anchor_at is None
            or feature_at is None
            or _utc(episode.anchor_at) > now
            or _utc(feature_at) > _utc(episode.anchor_at)
        ):
            continue
        confidence = _finite(features.get("ranking_confidence")) or 0.0
        anchor_age = max(0.0, (now - _utc(episode.anchor_at)).total_seconds())
        risk_score = _finite(features.get("risk_score"))
        scored.append(
            (score, confidence, anchor_age, episode, features | {"risk_score": risk_score})
        )
    scored.sort(
        key=lambda item: (
            -item[0],
            -item[1],
            item[4].get("risk_score") if item[4].get("risk_score") is not None else 101.0,
            item[2],
        )
    )
    fresh_scored = [item for item in scored if item[2] <= SHADOW_PRICE_MAX_AGE_SECONDS]
    stale_scored = [item for item in scored if item[2] > SHADOW_PRICE_MAX_AGE_SECONDS]
    selected = fresh_scored[:limit]
    ids = [item[3].id for item in selected]
    outcomes = (
        (
            await session.execute(
                select(ShadowResearchOutcome).where(
                    ShadowResearchOutcome.episode_id.in_(ids),
                    ShadowResearchOutcome.horizon_minutes == 1,
                )
            )
        )
        .scalars()
        .all()
        if ids
        else []
    )
    outcome_by_episode = {row.episode_id: row for row in outcomes}
    entries = []
    for score, confidence, anchor_age, episode, features in selected:
        outcome = outcome_by_episode.get(episode.id)
        blockers = list(episode.strict_blockers or [])
        risks = [item.get("finding") for item in episode.risk_facts or [] if isinstance(item, dict)]
        gaps = [
            item.get("finding") for item in episode.capability_gaps or [] if isinstance(item, dict)
        ]
        entries.append(
            {
                "id": episode.id,
                "mint": episode.mint,
                "opportunity_score": score,
                "score_kind": features.get("ranking_score_kind")
                or "evidence-weighted deterministic rank; not a return probability",
                "ranking_confidence": confidence,
                "risk_score": features.get("risk_score"),
                "risk_classification": features.get("risk_classification", "UNKNOWN"),
                "ranking_dimensions": features.get("ranking_dimensions", {}),
                "ranking_reasons": features.get("ranking_reasons_to_enter", []),
                "ranking_rejections": features.get("ranking_reasons_to_reject", []),
                "missing_evidence": features.get("ranking_missing_evidence", []),
                "strict_blockers": blockers,
                "observed_risk_facts": risks,
                "capability_gaps": gaps,
                "anchor_at": _iso_utc(episode.anchor_at),
                "anchor_age_seconds": anchor_age,
                "anchor_stale": anchor_age > SHADOW_PRICE_MAX_AGE_SECONDS,
                "anchor_source": episode.anchor_source,
                "anchor_price_sol": episode.anchor_price_sol,
                "anchor_observation_quality": features.get(
                    "anchor_observation_quality", "legacy_anchor_provenance_unavailable"
                ),
                "above_configured_score_threshold": score >= minimum_score,
                "configured_score_threshold": minimum_score,
                "strict_entry_eligible": False,
                "one_minute_outcome": _outcome_view(outcome, episode) if outcome else None,
            }
        )
    return {
        "mode": mode,
        "count": len(entries),
        "ranked_episode_count_with_pre_anchor_score": len(scored),
        "fresh_ranked_episode_count": len(fresh_scored),
        "stale_ranked_episode_count": len(stale_scored),
        "configured_score_threshold": minimum_score,
        "threshold_candidate_count": sum(item[0] >= minimum_score for item in fresh_scored),
        "stale_threshold_candidate_count": sum(item[0] >= minimum_score for item in stale_scored),
        "entries": entries,
        "interpretation": (
            "Fresh-only relative deterministic ranking for research inspection. Stale and future anchors "
            "are excluded from the current shortlist; their records remain available in research history. "
            "Scores are not probabilities, strict eligibility, trade instructions, or evidence of expected "
            "profit. Missing risk data remains a blocker."
        ),
    }


async def research_rank_comparison(
    session: AsyncSession,
    *,
    observation_mode: str = "forward_live",
    minimum_score: float = 70.0,
) -> dict[str, Any]:
    """Compare discovery baselines with a fixed pre-outcome score threshold."""
    episode_window = (
        select(ShadowResearchEpisode.id)
        .where(
            ShadowResearchEpisode.episode_kind == "discovery_baseline",
            ShadowResearchEpisode.observation_mode == observation_mode,
        )
        .order_by(desc(ShadowResearchEpisode.created_at))
        .limit(RESEARCH_ANALYTICS_EPISODE_LIMIT)
        .subquery()
    )
    episodes = (
        (
            await session.execute(
                select(ShadowResearchEpisode)
                .where(
                    ShadowResearchEpisode.episode_kind == "discovery_baseline",
                    ShadowResearchEpisode.observation_mode == observation_mode,
                )
                .order_by(desc(ShadowResearchEpisode.created_at))
                .limit(RESEARCH_ANALYTICS_EPISODE_LIMIT)
                .options(
                    load_only(
                        ShadowResearchEpisode.id,
                        ShadowResearchEpisode.mint,
                        ShadowResearchEpisode.strategy_id,
                        ShadowResearchEpisode.episode_kind,
                        ShadowResearchEpisode.observation_mode,
                        ShadowResearchEpisode.anchor_at,
                        ShadowResearchEpisode.anchor_source,
                        ShadowResearchEpisode.strategy_signal,
                        ShadowResearchEpisode.strict_entry_eligible,
                        ShadowResearchEpisode.features,
                    )
                )
            )
        )
        .scalars()
        .all()
    )
    outcomes = (
        (
            await session.execute(
                select(ShadowResearchOutcome)
                .where(ShadowResearchOutcome.episode_id.in_(select(episode_window.c.id)))
                .options(
                    load_only(
                        ShadowResearchOutcome.episode_id,
                        ShadowResearchOutcome.horizon_minutes,
                        ShadowResearchOutcome.status,
                        ShadowResearchOutcome.target_at,
                        ShadowResearchOutcome.observed_at,
                        ShadowResearchOutcome.gross_return_fraction,
                        ShadowResearchOutcome.estimated_net_return_fraction,
                        ShadowResearchOutcome.max_drawdown_fraction,
                        ShadowResearchOutcome.estimated_fees_sol,
                        ShadowResearchOutcome.estimated_slippage_sol,
                        ShadowResearchOutcome.evidence,
                    )
                )
            )
        )
        .scalars()
        .all()
    )
    by_id = {row.id: row for row in episodes}
    scored_episode_ids: set[str] = set()
    score_by_episode: dict[str, float] = {}
    now = datetime.now(UTC)
    for episode in episodes:
        if episode.anchor_at is None or _utc(episode.anchor_at) > now:
            continue
        features = episode.features if isinstance(episode.features, dict) else {}
        score = _finite(features.get("opportunity_score"))
        feature_at = _parse_time(features.get("feature_timestamp"))
        if score is None or feature_at is None or _utc(feature_at) > _utc(episode.anchor_at):
            continue
        score_by_episode[episode.id] = score
        scored_episode_ids.add(episode.id)

    horizons = []
    bands = ((0.0, 25.0), (25.0, 50.0), (50.0, 70.0), (70.0, 100.000001))
    for minutes in HORIZONS_MINUTES:
        valid = []
        for outcome in outcomes:
            if (
                outcome.status != "observed"
                or outcome.horizon_minutes != minutes
                or outcome.observed_at is None
            ):
                continue
            episode = by_id.get(outcome.episode_id)
            if _horizon_timestamp_status(episode, outcome, now) != "valid":
                continue
            valid.append(outcome)
        scored_rows = [
            row
            for row in valid
            if row.episode_id in scored_episode_ids
            and _return_comparable(row, by_id.get(row.episode_id))
        ]
        threshold_rows = [
            row for row in scored_rows if score_by_episode.get(row.episode_id, -1) >= minimum_score
        ]
        band_rows = []
        for lower, upper in bands:
            sample = [
                row for row in scored_rows if lower <= score_by_episode[row.episode_id] < upper
            ]
            band_rows.append(
                {
                    "label": f"{lower:g}–{min(upper, 100.0):g}",
                    "sample": _outcome_summary(sample, episodes_by_id=by_id),
                }
            )
        baseline_scored = _outcome_summary(scored_rows, episodes_by_id=by_id)
        threshold = _outcome_summary(threshold_rows, episodes_by_id=by_id)
        comparison_ready = (
            baseline_scored["net_estimate_sample_count"] >= 30
            and threshold["net_estimate_sample_count"] >= 30
        )
        horizons.append(
            {
                "horizon_minutes": minutes,
                "observation_mode": observation_mode,
                "all_discovery_baseline": _outcome_summary(valid, episodes_by_id=by_id),
                "scored_baseline": baseline_scored,
                "configured_threshold_ranked": threshold,
                "median_net_difference_vs_scored_baseline": (
                    threshold["median_estimated_net_return_fraction"]
                    - baseline_scored["median_estimated_net_return_fraction"]
                    if comparison_ready
                    else None
                ),
                "comparison_state": "descriptive_only_sample_available"
                if comparison_ready
                else "insufficient_sample_for_comparison",
                "score_bands": band_rows,
            }
        )
    return {
        "observation_mode": observation_mode,
        "configured_score_threshold": minimum_score,
        "scored_episode_count": len(scored_episode_ids),
        "threshold_episode_count": sum(
            score >= minimum_score for score in score_by_episode.values()
        ),
        "analysis_window_episode_limit": RESEARCH_ANALYTICS_EPISODE_LIMIT,
        "analysis_window_limited": len(episodes) >= RESEARCH_ANALYTICS_EPISODE_LIMIT,
        "horizons": horizons,
        "basis": (
            "Only discovery baselines with a deterministic score timestamp at or before their anchor are scored. "
            "Observed outcomes must land on or after the target and inside that horizon's tolerance."
        ),
        "interpretation": (
            "This is an observational, non-causal comparison. It is not evidence of profitability; "
            "threshold conclusions are withheld until each scored and threshold cohort has 30 in-domain net observations."
        ),
    }


async def research_walk_forward_thresholds(
    session: AsyncSession,
    *,
    observation_mode: str = "forward_live",
    minimum_train: int = WALK_FORWARD_MIN_TRAIN,
    minimum_oos: int = WALK_FORWARD_MIN_OOS,
) -> dict[str, Any]:
    """Explore predeclared feature thresholds with an oldest-train/newest-OOS split.

    Only 60-minute outcomes with valid horizon timestamps, cross-checked price
    provenance, and in-domain modeled costs are included. This is research output;
    it never changes runtime strategy thresholds or strict entry permission.
    """
    if observation_mode not in {"forward_live", "historical_replay"}:
        raise ValueError("unsupported threshold-study mode")
    if not 1 <= minimum_train <= 10_000 or not 1 <= minimum_oos <= 10_000:
        raise ValueError("threshold-study sample requirements are out of range")
    feature_specs: dict[str, tuple[str, str, tuple[float, ...]]] = {
        "opportunity_score": ("opportunity_score", "at_least", (40, 50, 60, 70, 80, 90)),
        "risk_score": ("risk_score", "at_most", (20, 40, 60, 80)),
        "liquidity_sol": ("liquidity_sol", "at_least", (1, 2, 5, 10, 20)),
        "volume_5m_sol": ("volume_5m_sol", "at_least", (0.05, 0.1, 0.25, 0.5)),
        "price_change_5m_fraction": (
            "price_change_5m_fraction",
            "at_least",
            (-0.05, 0, 0.02, 0.05, 0.1),
        ),
        "top_holder_fraction": ("top_holder_fraction", "at_most", (0.1, 0.2, 0.3, 0.5)),
        "source_creation_age_seconds": (
            "source_creation_age_seconds",
            "at_most",
            (60, 120, 300, 900),
        ),
        "time_since_discovery_seconds": (
            "time_since_discovery_seconds",
            "at_most",
            (60, 120, 300, 900),
        ),
        "data_age_seconds": ("data_age_seconds", "at_most", (30, 60, 90, 180)),
    }
    rows = (
        await session.execute(
            select(ShadowResearchEpisode, ShadowResearchOutcome)
            .join(
                ShadowResearchOutcome,
                ShadowResearchOutcome.episode_id == ShadowResearchEpisode.id,
            )
            .where(
                ShadowResearchEpisode.observation_mode == observation_mode,
                ShadowResearchEpisode.episode_kind == "discovery_baseline",
                ShadowResearchOutcome.horizon_minutes == 60,
                ShadowResearchOutcome.status == "observed",
            )
            .order_by(ShadowResearchEpisode.anchor_at, ShadowResearchEpisode.id)
            .limit(WALK_FORWARD_EPISODE_LIMIT)
            .options(
                load_only(
                    ShadowResearchEpisode.id,
                    ShadowResearchEpisode.mint,
                    ShadowResearchEpisode.episode_kind,
                    ShadowResearchEpisode.observation_mode,
                    ShadowResearchEpisode.anchor_at,
                    ShadowResearchEpisode.anchor_source,
                    ShadowResearchEpisode.features,
                ),
                load_only(
                    ShadowResearchOutcome.episode_id,
                    ShadowResearchOutcome.horizon_minutes,
                    ShadowResearchOutcome.status,
                    ShadowResearchOutcome.target_at,
                    ShadowResearchOutcome.observed_at,
                    ShadowResearchOutcome.gross_return_fraction,
                    ShadowResearchOutcome.estimated_net_return_fraction,
                    ShadowResearchOutcome.max_drawdown_fraction,
                    ShadowResearchOutcome.evidence,
                ),
            )
        )
    ).all()
    now = datetime.now(UTC)
    eligible: list[dict[str, Any]] = []
    exclusions: Counter[str] = Counter()
    for episode, outcome in rows:
        if _horizon_timestamp_status(episode, outcome, now) != "valid":
            exclusions["invalid_horizon_timestamp"] += 1
            continue
        net = _finite(outcome.estimated_net_return_fraction)
        if net is None:
            exclusions["net_cost_estimate_unavailable"] += 1
            continue
        evidence = outcome.evidence if isinstance(outcome.evidence, dict) else {}
        if evidence.get("impact_model_in_domain") is not True:
            exclusions["cost_model_out_of_domain"] += 1
            continue
        if not _return_comparable(outcome, episode):
            exclusions["price_provenance_not_comparable"] += 1
            continue
        features = episode.features if isinstance(episode.features, dict) else {}
        feature_at = _parse_time(features.get("feature_timestamp"))
        if (
            episode.anchor_at is None
            or feature_at is None
            or _utc(feature_at) > _utc(episode.anchor_at)
        ):
            exclusions["feature_timestamp_missing_or_after_anchor"] += 1
            continue
        eligible.append(
            {
                "at": _utc(episode.anchor_at),
                "net": net,
                "drawdown": _finite(outcome.max_drawdown_fraction),
                "features": features,
            }
        )
    eligible.sort(key=lambda item: item["at"])
    split_index = int(len(eligible) * 0.7)
    # Keep identical observation timestamps on one side of the boundary so a
    # same-time cohort cannot leak across the train/OOS split.
    boundary = eligible[split_index]["at"] if split_index < len(eligible) else None
    train = [row for row in eligible if boundary is not None and row["at"] < boundary]
    out_of_sample = [row for row in eligible if boundary is not None and row["at"] >= boundary]
    feature_results = {}
    for public_name, (key, direction, thresholds) in feature_specs.items():
        train_rows = [
            (row, _finite(row["features"].get(key)))
            for row in train
            if _finite(row["features"].get(key)) is not None
        ]
        oos_rows = [
            (row, _finite(row["features"].get(key)))
            for row in out_of_sample
            if _finite(row["features"].get(key)) is not None
        ]
        candidates = []
        for threshold in thresholds:
            selected = [
                row
                for row, value in train_rows
                if (value >= threshold if direction == "at_least" else value <= threshold)
            ]
            if len(selected) < minimum_train:
                continue
            candidates.append(
                {
                    "threshold": threshold,
                    "sample_count": len(selected),
                    "median_net": median(row["net"] for row in selected),
                    "positive_share": sum(row["net"] > 0 for row in selected) / len(selected),
                }
            )
        if not candidates:
            feature_results[public_name] = {
                "status": "insufficient_train_sample",
                "direction": direction,
                "train_available": len(train_rows),
                "oos_available": len(oos_rows),
                "predeclared_thresholds": list(thresholds),
            }
            continue
        best = max(
            candidates,
            key=lambda item: (
                item["median_net"],
                item["positive_share"],
                item["threshold"] if direction == "at_least" else -item["threshold"],
            ),
        )
        oos_selected = [
            row
            for row, value in oos_rows
            if (
                value >= best["threshold"]
                if direction == "at_least"
                else value <= best["threshold"]
            )
        ]
        feature_results[public_name] = {
            "status": "out_of_sample_descriptive"
            if len(oos_selected) >= minimum_oos
            else "insufficient_oos_sample",
            "direction": direction,
            "selected_threshold_from_training_only": best["threshold"],
            "training_selection": best,
            "oos_feature_available": len(oos_rows),
            "oos_selected": _threshold_sample_summary(oos_selected),
            "oos_unfiltered_feature_baseline": _threshold_sample_summary(
                [row for row, _ in oos_rows]
            ),
        }
    return {
        "observation_mode": observation_mode,
        "horizon_minutes": 60,
        "candidate_episode_limit": WALK_FORWARD_EPISODE_LIMIT,
        "joined_records_loaded": len(rows),
        "eligible_price_and_cost_comparable_records": len(eligible),
        "excluded_records": dict(exclusions),
        "chronological_split": {
            "target_training_fraction": 0.7,
            "actual_training_fraction": len(train) / len(eligible) if eligible else None,
            "training_count": len(train),
            "oos_count": len(out_of_sample),
            "training_end_at": train[-1]["at"].isoformat() if train else None,
            "oos_start_at": out_of_sample[0]["at"].isoformat() if out_of_sample else None,
            "look_ahead_prevented": bool(
                train and out_of_sample and train[-1]["at"] < out_of_sample[0]["at"]
            ),
            "same_timestamp_cohorts_kept_together": True,
        },
        "thresholds_changed": False,
        "features": feature_results,
        "interpretation": (
            "Predeclared one-feature threshold sweeps select only on the oldest 70% and report the newest 30% untouched. "
            "Net returns are provenance-screened cost-model estimates, not executable profits. No runtime thresholds are promoted automatically."
        ),
    }


def _threshold_sample_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    net = [row["net"] for row in rows]
    drawdowns = [row["drawdown"] for row in rows if row["drawdown"] is not None]
    return {
        "sample_count": len(rows),
        "median_net_estimate": median(net) if net else None,
        "positive_net_estimate_share": sum(value > 0 for value in net) / len(net) if net else None,
        "median_drawdown": median(drawdowns) if drawdowns else None,
    }


async def research_strategy_comparison(
    session: AsyncSession,
    *,
    observation_mode: str = "forward_live",
    minimum_sample_size: int = 30,
) -> dict[str, Any]:
    """Compare first strategy signals with discovery, seeded-random, and no-trade baselines."""
    if observation_mode not in {"forward_live", "historical_replay"}:
        raise ValueError("unsupported strategy comparison mode")
    if not 1 <= minimum_sample_size <= 10_000:
        raise ValueError("minimum sample size must be between 1 and 10000")
    # Keep SQLite parameter counts bounded. The previous implementation loaded every
    # episode id (tens of thousands in a live database) and passed them back through an
    # IN clause, exceeding SQLite's host-parameter limit in production.
    evaluation_counts = (
        await session.execute(
            select(ShadowResearchEpisode.strategy_id, func.count())
            .where(
                ShadowResearchEpisode.observation_mode == observation_mode,
                ShadowResearchEpisode.episode_kind == "strategy_evaluation",
            )
            .group_by(ShadowResearchEpisode.strategy_id)
        )
    ).all()
    evaluations = {strategy_id: int(count) for strategy_id, count in evaluation_counts}
    episode_window = (
        select(ShadowResearchEpisode.id)
        .where(
            ShadowResearchEpisode.observation_mode == observation_mode,
            ShadowResearchEpisode.episode_kind.in_(("discovery_baseline", "strategy_signal")),
            (
                (ShadowResearchEpisode.episode_kind == "discovery_baseline")
                | ShadowResearchEpisode.strategy_signal.is_(True)
            ),
        )
        .order_by(desc(ShadowResearchEpisode.created_at))
        .limit(RESEARCH_ANALYTICS_EPISODE_LIMIT)
        .subquery()
    )
    episodes = (
        (
            await session.execute(
                select(ShadowResearchEpisode)
                .where(
                    ShadowResearchEpisode.observation_mode == observation_mode,
                    ShadowResearchEpisode.episode_kind.in_(
                        ("discovery_baseline", "strategy_signal")
                    ),
                    (
                        (ShadowResearchEpisode.episode_kind == "discovery_baseline")
                        | ShadowResearchEpisode.strategy_signal.is_(True)
                    ),
                )
                .where(ShadowResearchEpisode.id.in_(select(episode_window.c.id)))
                .order_by(desc(ShadowResearchEpisode.created_at))
                .options(
                    load_only(
                        ShadowResearchEpisode.id,
                        ShadowResearchEpisode.fingerprint,
                        ShadowResearchEpisode.mint,
                        ShadowResearchEpisode.strategy_id,
                        ShadowResearchEpisode.episode_kind,
                        ShadowResearchEpisode.observation_mode,
                        ShadowResearchEpisode.strategy_signal,
                        ShadowResearchEpisode.anchor_at,
                        ShadowResearchEpisode.anchor_source,
                        ShadowResearchEpisode.features,
                    )
                )
            )
        )
        .scalars()
        .all()
    )
    if not episodes:
        return {
            "observation_mode": observation_mode,
            "minimum_sample_size": minimum_sample_size,
            "strategies": {},
            "status": "no_research_episodes",
            "interpretation": _strategy_comparison_interpretation(),
        }
    outcomes = (
        (
            await session.execute(
                select(ShadowResearchOutcome)
                .where(ShadowResearchOutcome.episode_id.in_(select(episode_window.c.id)))
                .options(
                    load_only(
                        ShadowResearchOutcome.episode_id,
                        ShadowResearchOutcome.horizon_minutes,
                        ShadowResearchOutcome.status,
                        ShadowResearchOutcome.target_at,
                        ShadowResearchOutcome.observed_at,
                        ShadowResearchOutcome.gross_return_fraction,
                        ShadowResearchOutcome.estimated_net_return_fraction,
                        ShadowResearchOutcome.max_drawdown_fraction,
                        ShadowResearchOutcome.estimated_fees_sol,
                        ShadowResearchOutcome.estimated_slippage_sol,
                        ShadowResearchOutcome.evidence,
                    )
                )
            )
        )
        .scalars()
        .all()
    )
    outcome_map: dict[tuple[str, int], ShadowResearchOutcome] = {
        (row.episode_id, row.horizon_minutes): row for row in outcomes
    }
    episodes_by_id = {row.id: row for row in episodes}
    baseline_by_mint: dict[str, ShadowResearchEpisode] = {}
    for row in episodes:
        if row.episode_kind == "discovery_baseline":
            baseline_by_mint.setdefault(row.mint, row)
    signal_by_strategy: dict[str, list[ShadowResearchEpisode]] = defaultdict(list)
    for row in episodes:
        if row.episode_kind == "strategy_signal" and row.strategy_signal:
            signal_by_strategy[row.strategy_id].append(row)

    output: dict[str, Any] = {}
    strategy_ids = sorted(set(evaluations) | set(signal_by_strategy))
    baseline_universe = sorted(
        (
            row
            for row in episodes
            if row.episode_kind == "discovery_baseline" and row.anchor_at is not None
        ),
        key=lambda row: hashlib.sha256(
            f"haise-random-entry-v1|{row.fingerprint}".encode()
        ).hexdigest(),
    )
    for strategy_id in strategy_ids:
        signals = signal_by_strategy.get(strategy_id, [])
        strategy_horizons = []
        for minutes in HORIZONS_MINUTES:
            signal_samples: list[ShadowResearchOutcome] = []
            matched_baseline: list[ShadowResearchOutcome] = []
            for signal in signals:
                signal_outcome = outcome_map.get((signal.id, minutes))
                if _valid_strategy_comparison_outcome(signal, signal_outcome):
                    signal_samples.append(signal_outcome)
                baseline = baseline_by_mint.get(signal.mint)
                baseline_outcome = (
                    outcome_map.get((baseline.id, minutes)) if baseline is not None else None
                )
                if _valid_strategy_comparison_outcome(baseline, baseline_outcome):
                    matched_baseline.append(baseline_outcome)

            # The random cohort is chosen from discovery anchors using only a stable hash of
            # the episode fingerprint. Future prices, returns, and risk outcomes never affect
            # selection. Its size is capped at the strategy's signal count.
            random_episodes = baseline_universe[: len(signals)]
            randomized_samples = [
                outcome_map[(row.id, minutes)]
                for row in random_episodes
                if _valid_strategy_comparison_outcome(row, outcome_map.get((row.id, minutes)))
            ]
            strategy_summary = _outcome_summary(signal_samples, episodes_by_id=episodes_by_id)
            baseline_summary = _outcome_summary(matched_baseline, episodes_by_id=episodes_by_id)
            random_summary = _outcome_summary(randomized_samples, episodes_by_id=episodes_by_id)
            no_trade = {
                "sample_count": len(signals),
                "net_estimate_sample_count": len(signals),
                "median_gross_return_fraction": 0.0,
                "median_estimated_net_return_fraction": 0.0,
                "median_estimated_fees_sol": 0.0,
                "interpretation": "No positions opened; zero return and zero trading costs by definition.",
            }
            ready = all(
                summary["net_estimate_sample_count"] >= minimum_sample_size
                for summary in (strategy_summary, baseline_summary, random_summary)
            )
            strategy_horizons.append(
                {
                    "horizon_minutes": minutes,
                    "strategy_signal": strategy_summary,
                    "matched_discovery_baseline": baseline_summary,
                    "randomized_discovery_entry": random_summary,
                    "no_trade": no_trade,
                    "median_net_difference_vs_matched_discovery": (
                        strategy_summary["median_estimated_net_return_fraction"]
                        - baseline_summary["median_estimated_net_return_fraction"]
                        if ready
                        else None
                    ),
                    "comparison_state": "descriptive_only_not_validated"
                    if ready
                    else "insufficient_sample",
                }
            )
        output[strategy_id] = {
            "evaluation_episode_count": evaluations.get(strategy_id, 0),
            "first_signal_episode_count": len(signal_by_strategy.get(strategy_id, [])),
            "horizons": strategy_horizons,
        }
    return {
        "observation_mode": observation_mode,
        "minimum_sample_size": minimum_sample_size,
        "analysis_window_episode_limit": RESEARCH_ANALYTICS_EPISODE_LIMIT,
        "analysis_window_limited": len(episodes) >= RESEARCH_ANALYTICS_EPISODE_LIMIT,
        "strategies": output,
        "status": "insufficient_evidence"
        if not any(signal_by_strategy.values())
        else "descriptive_comparison_available",
        "randomization": (
            "SHA-256 seeded subset of discovery episodes; selected without return, future-price, "
            "or post-anchor information. It is a research control, not an executable trading strategy."
        ),
        "interpretation": _strategy_comparison_interpretation(),
    }


async def research_missed_opportunities(
    session: AsyncSession,
    *,
    observation_mode: str = "forward_live",
    horizon_minutes: int = 60,
    minimum_gross_return_fraction: float = 1.0,
    limit: int = 20,
) -> dict[str, Any]:
    """Find retrospective, integrity-checked discovery marks that later rose sharply.

    These are missed *research marks*, not executable trades or proof that a position
    could have been entered or exited. Only a bounded, chronological discovery cohort
    and an already observed horizon outcome are considered.
    """
    if observation_mode not in {"forward_live", "historical_replay"}:
        raise ValueError("unsupported missed-opportunity research mode")
    if horizon_minutes not in HORIZONS_MINUTES:
        raise ValueError("unsupported missed-opportunity horizon")
    if not math.isfinite(minimum_gross_return_fraction) or minimum_gross_return_fraction < 0:
        raise ValueError("minimum gross return must be finite and non-negative")
    if not 1 <= limit <= 100:
        raise ValueError("missed-opportunity limit must be between 1 and 100")

    episode_scope = (
        select(ShadowResearchEpisode.id)
        .where(
            ShadowResearchEpisode.observation_mode == observation_mode,
            ShadowResearchEpisode.episode_kind == "discovery_baseline",
            ShadowResearchEpisode.anchor_at.is_not(None),
        )
        .order_by(desc(ShadowResearchEpisode.created_at))
        .limit(10_000)
        .subquery()
    )
    observed_candidate_count = int(
        await session.scalar(
            select(func.count())
            .select_from(ShadowResearchOutcome)
            .join(
                ShadowResearchEpisode,
                ShadowResearchOutcome.episode_id == ShadowResearchEpisode.id,
            )
            .where(
                ShadowResearchEpisode.id.in_(select(episode_scope.c.id)),
                ShadowResearchOutcome.horizon_minutes == horizon_minutes,
                ShadowResearchOutcome.status == "observed",
            )
        )
        or 0
    )
    rows = (
        await session.execute(
            select(ShadowResearchEpisode, ShadowResearchOutcome)
            .join(
                ShadowResearchOutcome, ShadowResearchOutcome.episode_id == ShadowResearchEpisode.id
            )
            .where(
                ShadowResearchEpisode.id.in_(select(episode_scope.c.id)),
                ShadowResearchOutcome.horizon_minutes == horizon_minutes,
                ShadowResearchOutcome.status == "observed",
                ShadowResearchOutcome.gross_return_fraction.is_not(None),
                ShadowResearchOutcome.gross_return_fraction >= minimum_gross_return_fraction,
            )
            .options(
                load_only(
                    ShadowResearchEpisode.id,
                    ShadowResearchEpisode.mint,
                    ShadowResearchEpisode.strategy_id,
                    ShadowResearchEpisode.observation_mode,
                    ShadowResearchEpisode.episode_kind,
                    ShadowResearchEpisode.signal_at,
                    ShadowResearchEpisode.anchor_at,
                    ShadowResearchEpisode.anchor_source,
                    ShadowResearchEpisode.anchor_price_sol,
                    ShadowResearchEpisode.strict_blockers,
                    ShadowResearchEpisode.capability_gaps,
                    ShadowResearchEpisode.features,
                ),
                load_only(
                    ShadowResearchOutcome.episode_id,
                    ShadowResearchOutcome.horizon_minutes,
                    ShadowResearchOutcome.status,
                    ShadowResearchOutcome.target_at,
                    ShadowResearchOutcome.observed_at,
                    ShadowResearchOutcome.source,
                    ShadowResearchOutcome.price_sol,
                    ShadowResearchOutcome.liquidity_sol,
                    ShadowResearchOutcome.gross_return_fraction,
                    ShadowResearchOutcome.estimated_net_return_fraction,
                    ShadowResearchOutcome.max_drawdown_fraction,
                    ShadowResearchOutcome.executable_sellability_verified,
                    ShadowResearchOutcome.evidence,
                ),
            )
        )
    ).all()
    now = datetime.now(UTC)
    candidates: list[dict[str, Any]] = []
    excluded = Counter()
    for episode, outcome in rows:
        timestamp_status = _horizon_timestamp_status(episode, outcome, now)
        if timestamp_status != "valid":
            excluded[f"timestamp:{timestamp_status}"] += 1
            continue
        if not _return_comparable(outcome, episode):
            excluded["return_integrity"] += 1
            continue
        gross = _finite(outcome.gross_return_fraction)
        if gross is None or gross < minimum_gross_return_fraction:
            continue
        features = episode.features if isinstance(episode.features, dict) else {}
        candidates.append(
            {
                "mint": episode.mint,
                "observation_mode": episode.observation_mode,
                "episode_kind": "discovery_baseline",
                "horizon_minutes": horizon_minutes,
                "anchor_at": _iso_utc(episode.anchor_at),
                "observed_at": _iso_utc(outcome.observed_at),
                "anchor_source": episode.anchor_source,
                "anchor_price_sol": episode.anchor_price_sol,
                "mark_price_sol": outcome.price_sol,
                "liquidity_sol": outcome.liquidity_sol,
                "gross_return_fraction": gross,
                "estimated_net_return_fraction": outcome.estimated_net_return_fraction,
                "max_drawdown_fraction": outcome.max_drawdown_fraction,
                "opportunity_score_at_anchor": _finite(features.get("opportunity_score")),
                "ranking_reasons_at_anchor": features.get("ranking_reasons_to_enter", []),
                "ranking_rejections_at_anchor": features.get("ranking_reasons_to_reject", []),
                "missing_evidence_at_anchor": features.get("ranking_missing_evidence", []),
                "strict_blockers_at_anchor": episode.strict_blockers or [],
                "capability_gaps_at_anchor": episode.capability_gaps or [],
                "sellability_verified": bool(outcome.executable_sellability_verified),
                "outcome_source": outcome.source,
                "return_integrity_status": _return_integrity_status(outcome, episode),
                "interpretation": "Retrospective mark only; no executable entry, liquidity, or exit is proven.",
            }
        )
    candidates.sort(
        key=lambda item: (-item["gross_return_fraction"], item["mint"], item["anchor_at"] or "")
    )
    return {
        "observation_mode": observation_mode,
        "horizon_minutes": horizon_minutes,
        "minimum_gross_return_fraction": minimum_gross_return_fraction,
        "candidate_universe_limit": 10_000,
        "observed_outcome_count_in_universe": observed_candidate_count,
        "checked_outcome_count": observed_candidate_count,
        "threshold_candidate_count_examined": len(rows),
        "integrity_excluded_count": sum(excluded.values()),
        "integrity_exclusions": dict(excluded),
        "count": min(limit, len(candidates)),
        "entries": candidates[:limit],
        "interpretation": (
            "This is retrospective discovery-baseline analysis of observed marks. It does not imply "
            "that a candidate passed risk checks, could be bought, or could be sold at the marked price."
        ),
    }


def _valid_strategy_comparison_outcome(
    episode: ShadowResearchEpisode | None, outcome: ShadowResearchOutcome | None
) -> bool:
    if (
        episode is None
        or outcome is None
        or outcome.status != "observed"
        or episode.anchor_at is None
    ):
        return False
    features = episode.features if isinstance(episode.features, dict) else {}
    feature_at = _parse_time(features.get("feature_timestamp"))
    if feature_at is None or _utc(feature_at) > _utc(episode.anchor_at):
        return False
    if outcome.observed_at is None or outcome.estimated_net_return_fraction is None:
        return False
    if _horizon_timestamp_status(episode, outcome, datetime.now(UTC)) != "valid":
        return False
    evidence = outcome.evidence if isinstance(outcome.evidence, dict) else {}
    return (
        evidence.get("cost_model_version") in {"shadow_cost_v3", "pump_curve_cp_v1"}
        and evidence.get("impact_model_in_domain") is True
        and _return_comparable(outcome, episode)
    )


def _strategy_comparison_interpretation() -> str:
    return (
        "Strategy episodes are point-in-time hypotheses, not fills. Only source-checked prices, "
        "in-domain pool-specific costs, and marks inside their future horizon windows are included. "
        "Comparisons are observational and withheld as insufficient until each compared cohort "
        "reaches the configured sample minimum. Unknown sellability is not converted into a pass."
    )


def _horizon_timestamp_status(
    episode: ShadowResearchEpisode | None,
    outcome: ShadowResearchOutcome,
    now: datetime,
) -> str:
    if episode is None:
        return "episode_missing"
    if episode.anchor_at is None:
        return "anchor_timestamp_missing"
    if _utc(episode.anchor_at) > _utc(now):
        return "anchor_in_future"
    if outcome.observed_at is None:
        return "mark_timestamp_missing"
    if _utc(outcome.observed_at) > _utc(now):
        return "mark_in_future"
    lag = (_utc(outcome.observed_at) - _utc(outcome.target_at)).total_seconds()
    tolerance = HORIZON_TOLERANCE_SECONDS.get(outcome.horizon_minutes)
    if tolerance is None:
        return "unknown_horizon"
    if lag < 0:
        return "mark_before_horizon"
    if lag > tolerance:
        return "mark_outside_horizon_tolerance"
    return "valid"


async def research_correlations(
    session: AsyncSession, *, observation_mode: str = "historical_replay"
) -> dict[str, Any]:
    episode_window = (
        select(ShadowResearchEpisode.id)
        .where(
            ShadowResearchEpisode.episode_kind == "discovery_baseline",
            ShadowResearchEpisode.observation_mode == observation_mode,
        )
        .order_by(desc(ShadowResearchEpisode.created_at))
        .limit(RESEARCH_ANALYTICS_EPISODE_LIMIT)
        .subquery()
    )
    episodes = (
        (
            await session.execute(
                select(ShadowResearchEpisode)
                .where(
                    ShadowResearchEpisode.episode_kind == "discovery_baseline",
                    ShadowResearchEpisode.observation_mode == observation_mode,
                    ShadowResearchEpisode.id.in_(select(episode_window.c.id)),
                )
                .order_by(desc(ShadowResearchEpisode.created_at))
            )
        )
        .scalars()
        .all()
    )
    outcomes = (
        (
            await session.execute(
                select(ShadowResearchOutcome).where(
                    ShadowResearchOutcome.episode_id.in_(select(episode_window.c.id)),
                )
            )
        )
        .scalars()
        .all()
        if episodes
        else []
    )
    by_id = {row.id: row for row in episodes}
    analysis_now = datetime.now(UTC)
    output = []
    feature_names = (
        "opportunity_score",
        "risk_score",
        "liquidity_sol",
        "volume_5m_sol",
        "price_change_5m_fraction",
        "top_holder_fraction",
        "token_age_seconds",
        "time_since_discovery_seconds",
        "data_age_seconds",
    )
    for minutes in HORIZONS_MINUTES:
        rows = [row for row in outcomes if row.horizon_minutes == minutes]
        target: list[float] = []
        feature_values: dict[str, list[tuple[float, float]]] = {key: [] for key in feature_names}
        for outcome in rows:
            episode = by_id.get(outcome.episode_id)
            result = outcome.estimated_net_return_fraction
            if (
                outcome.status != "observed"
                or episode is None
                or episode.anchor_at is None
                or result is None
                or _horizon_timestamp_status(episode, outcome, analysis_now) != "valid"
                or not _return_comparable(outcome, episode)
            ):
                continue
            features = episode.features if isinstance(episode.features, dict) else {}
            feature_at = _parse_time(features.get("feature_timestamp"))
            if feature_at is None or _utc(feature_at) > _utc(episode.anchor_at):
                continue
            target.append(result)
            for key in feature_names:
                value = _finite(features.get(key))
                if value is not None:
                    feature_values[key].append((value, result))
        correlations = []
        for key, pairs in feature_values.items():
            coefficient = _spearman([a for a, _ in pairs], [b for _, b in pairs])
            correlations.append(
                {
                    "feature": key,
                    "sample_count": len(pairs),
                    "spearman_rho": coefficient,
                    "evidence_state": "exploratory_only"
                    if len(pairs) >= 30
                    else "insufficient_sample",
                }
            )
        correlations.sort(
            key=lambda row: abs(row["spearman_rho"]) if row["spearman_rho"] is not None else -1,
            reverse=True,
        )
        output.append(
            {
                "horizon_minutes": minutes,
                "observation_mode": observation_mode,
                "sample_count": len(target),
                "median_estimated_net_return_fraction": median(target) if target else None,
                "top_associations": correlations,
            }
        )
    return {
        "observation_mode": observation_mode,
        "analysis_window_episode_limit": RESEARCH_ANALYTICS_EPISODE_LIMIT,
        "analysis_window_limited": len(episodes) >= RESEARCH_ANALYTICS_EPISODE_LIMIT,
        "basis": "Anchor features were persisted before each outcome horizon; only completed observations are used.",
        "interpretation": "Exploratory rank associations are descriptive, not causal, predictive, or statistically validated.",
        "results": output,
    }


def capability_gap_audit(evidence_samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate strict blockers into observed risk versus source/capability gaps."""
    counts: Counter[str] = Counter()
    examples: dict[str, str] = {}
    for evidence in evidence_samples:
        audit = audit_risk_evidence(evidence)
        for item in audit["all_blockers"]:
            key = item["category"] + ":" + item["finding"]
            counts[key] += 1
            examples.setdefault(key, item["interpretation"])
    return {
        "sampled_risk_records": len(evidence_samples),
        "blockers": [
            {
                "category": key.split(":", 1)[0],
                "reason": key.split(":", 1)[1],
                "count": count,
                "interpretation": examples[key],
            }
            for key, count in counts.most_common(100)
        ],
        "warning": "Counts describe persisted risk records, not token prevalence. A missing capability is not a malicious-token finding.",
    }


async def capability_gap_counts(session: AsyncSession) -> dict[str, Any]:
    recent = (
        (
            await session.execute(
                select(Token.risk_evidence)
                .where(Token.risk_evidence.is_not(None))
                .order_by(desc(Token.updated_at))
                .limit(500)
            )
        )
        .scalars()
        .all()
    )
    evidence = [row for row in recent if isinstance(row, dict)]
    return capability_gap_audit(evidence)


def build_features(
    token: Token,
    metrics: dict[str, Any],
    risk_evidence: dict[str, Any] | None,
    *,
    strategy_evaluation: dict[str, Any] | None = None,
    anchored_at: datetime | None = None,
) -> dict[str, Any]:
    risk = risk_evidence if isinstance(risk_evidence, dict) else {}
    checks = risk.get("checks") if isinstance(risk.get("checks"), dict) else {}
    snapshot = checks.get("dexscreener") if isinstance(checks.get("dexscreener"), dict) else {}
    provider_metrics = (
        metrics.get("provider_market_metrics")
        if isinstance(metrics.get("provider_market_metrics"), dict)
        else metrics
    )
    volume = snapshot.get("volume") if isinstance(snapshot.get("volume"), dict) else {}
    m5 = volume.get("m5") if isinstance(volume.get("m5"), dict) else {}
    strategy = strategy_evaluation if isinstance(strategy_evaluation, dict) else {}
    opportunity = metrics.get("opportunity") if isinstance(metrics.get("opportunity"), dict) else {}
    opportunity_score = _finite(strategy.get("score"))
    if opportunity_score is None:
        opportunity_score = _finite(opportunity.get("score", metrics.get("opportunity_score")))
    source_age = _finite(provider_metrics.get("source_creation_age_seconds"))
    if source_age is not None and source_age < 0:
        source_age = None
    confidence = _finite(opportunity.get("confidence"))
    dimensions = (
        opportunity.get("dimensions") if isinstance(opportunity.get("dimensions"), dict) else {}
    )
    risk_score = _finite(risk.get("risk_score"))
    if risk_score is None:
        risk_score = _finite(opportunity.get("risk_score"))
    return _json_safe(
        {
            "opportunity_score": opportunity_score,
            "risk_score": risk_score,
            "ranking_confidence": confidence,
            "ranking_dimensions": dimensions,
            "ranking_reasons_to_enter": opportunity.get("reasons_to_enter", []),
            "ranking_reasons_to_reject": opportunity.get("reasons_to_reject", []),
            "ranking_missing_evidence": opportunity.get("missing_evidence", []),
            "ranking_score_kind": opportunity.get("score_kind"),
            "risk_classification": risk.get("risk_classification", "UNKNOWN"),
            "top_holder_fraction": checks.get("top_holder_fraction"),
            "developer_holding_fraction": checks.get("developer_holding_fraction"),
            "liquidity_sol": _finite(provider_metrics.get("liquidity_sol")),
            "volume_5m_sol": m5.get("sol_estimate", provider_metrics.get("window_volume_sol")),
            "price_change_5m_fraction": provider_metrics.get("price_change_fraction"),
            "buy_sell_ratio": provider_metrics.get("buy_sell_ratio"),
            "trade_count_5m": provider_metrics.get("window_trade_count"),
            "unique_buyers": _finite(provider_metrics.get("unique_buyers")),
            "token_age_seconds": source_age,
            "source_creation_age_seconds": source_age,
            "time_since_discovery_seconds": _finite(
                provider_metrics.get("time_since_discovery_seconds")
            ),
            "time_since_discovery_basis": provider_metrics.get(
                "time_since_discovery_basis",
                "unknown; local first-seen time is distinct from source token creation time",
            ),
            "data_age_seconds": provider_metrics.get("data_age_seconds"),
            "migrated": provider_metrics.get("migrated")
            if isinstance(provider_metrics.get("migrated"), bool)
            else None,
            "pool": provider_metrics.get("pool")
            if isinstance(provider_metrics.get("pool"), str)
            else None,
            "creator_evidence_count": (risk.get("developer") or {}).get("evidence_items")
            if isinstance(risk.get("developer"), dict)
            else None,
            "strategy_evaluation": strategy,
            "feature_timestamp": _utc(anchored_at).isoformat() if anchored_at else None,
            "feature_timestamp_basis": (
                "Persisted observation time; no mutable current token state is joined. Actual token age requires source creation evidence. Time since discovery uses the local first-seen timestamp and is reported separately."
            ),
        }
    )


def _feature_snapshot(
    token: Token,
    metrics: dict[str, Any],
    risk: dict[str, Any] | None,
    *,
    strategy_evaluation: dict[str, Any] | None = None,
    anchored_at: datetime | None = None,
) -> dict[str, Any]:
    return build_features(
        token,
        metrics,
        risk,
        strategy_evaluation=strategy_evaluation,
        anchored_at=anchored_at,
    )


def _baseline_blockers(
    risk: dict[str, Any] | None,
    strategies: dict[str, Any],
    selected_strategy: str,
    paused: bool,
    killed: bool,
) -> list[str]:
    reasons = _risk_blockers(risk)
    if not any(
        isinstance(item, dict) and item.get("signal_detected") is True
        for item in strategies.values()
    ):
        reasons.append("No independent strategy signal was observed at this baseline.")
    if selected_strategy == "disabled":
        reasons.append("Strict paper strategy selection is disabled.")
    if paused:
        reasons.append("Strict paper evaluation is paused.")
    if killed:
        reasons.append("Emergency kill switch is active.")
    reasons.append("Discovery baseline is research-only and does not create a strict order.")
    return list(dict.fromkeys(reasons))


def _strategy_blockers(
    strategy_id: str,
    evaluation: dict[str, Any],
    risk: dict[str, Any] | None,
    selected_strategy: str,
    paused: bool,
    killed: bool,
) -> list[str]:
    reasons = _risk_blockers(risk)
    if evaluation.get("paper_entry_candidate") is not True:
        reasons.extend(str(item) for item in evaluation.get("blockers", []) if item)
        if not evaluation.get("risk_evidence_verified"):
            reasons.append("Mandatory risk evidence is missing or not verified.")
    if selected_strategy != strategy_id:
        reasons.append(f"{strategy_id} is not the selected strict paper strategy.")
    if paused:
        reasons.append("Strict paper evaluation is paused.")
    if killed:
        reasons.append("Emergency kill switch is active.")
    return list(dict.fromkeys(reasons))


def _risk_blockers(risk: dict[str, Any] | None) -> list[str]:
    if not isinstance(risk, dict):
        return ["Mandatory risk evidence is missing; strict entry is blocked."]
    blockers = risk.get("blockers") if isinstance(risk.get("blockers"), list) else []
    if risk.get("verified") is not True and not blockers:
        blockers = ["Mandatory risk evidence is not verified; strict entry is blocked."]
    return [str(item) for item in blockers]


def _set_anchor(
    session: AsyncSession,
    episode: ShadowResearchEpisode,
    *,
    anchor_at: datetime,
    price: float,
    liquidity: float | None,
    source: str,
    evidence: dict[str, Any] | None = None,
) -> None:
    if episode.anchor_at is not None or _positive(price) is None:
        return
    episode.anchor_at = _utc(anchor_at)
    episode.anchor_price_sol = float(price)
    episode.anchor_liquidity_sol = _nonnegative(liquidity)
    episode.anchor_source = source
    episode.state = "tracking"
    features = dict(episode.features) if isinstance(episode.features, dict) else {}
    curve = evidence.get("pump_curve") if isinstance(evidence, dict) else None
    market = evidence.get("market_snapshot") if isinstance(evidence, dict) else None
    if not isinstance(curve, dict) and isinstance(market, dict):
        curve = market.get("pump_curve")
    if (
        isinstance(curve, dict)
        and curve.get("status") == "observed"
        and (
            curve.get("price_validation")
            == "reserve_ratio_matches_market_cap_and_documented_supply"
            or curve.get("price_source_validation")
            == "pump_program_curve_and_mint_supply_verified_onchain"
        )
    ):
        quality = (
            "pump_curve_account_and_mint_supply_verified_onchain"
            if curve.get("price_source_validation")
            == "pump_program_curve_and_mint_supply_verified_onchain"
            else "provider_fields_cross_checked_not_chain_verified"
        )
    elif (
        isinstance(market, dict)
        and isinstance(market.get("price_source_validation"), str)
        and "consistent" in market["price_source_validation"]
    ):
        quality = "dex_price_unit_consistency_checked_not_chain_verified"
    elif evidence:
        quality = "source_observed_not_independently_verified"
    else:
        quality = "source_raw_evidence_unavailable"
    features["anchor_observation_quality"] = quality
    features["anchor_observation"] = _json_safe(
        {
            "observed_at": _utc(anchor_at),
            "source": source,
            "price_sol": float(price),
            "liquidity_sol": _nonnegative(liquidity),
            "evidence": evidence or {},
            "quality": quality,
        }
    )
    episode.features = features
    for minutes in HORIZONS_MINUTES:
        session.add(
            ShadowResearchOutcome(
                episode_id=episode.id,
                horizon_minutes=minutes,
                target_at=episode.anchor_at + timedelta(minutes=minutes),
                status="pending",
                executable_sellability_verified=False,
                exit_feasibility="unknown_no_sell_simulation",
            )
        )


async def _create_horizon_outcomes(session: AsyncSession, episode: ShadowResearchEpisode) -> None:
    for minutes in HORIZONS_MINUTES:
        exists = await session.scalar(
            select(ShadowResearchOutcome.id).where(
                ShadowResearchOutcome.episode_id == episode.id,
                ShadowResearchOutcome.horizon_minutes == minutes,
            )
        )
        if exists is None:
            session.add(
                ShadowResearchOutcome(
                    episode_id=episode.id,
                    horizon_minutes=minutes,
                    target_at=_utc(episode.anchor_at) + timedelta(minutes=minutes),
                    status="pending",
                    executable_sellability_verified=False,
                    exit_feasibility="unknown_no_sell_simulation",
                )
            )


async def _episode_for(session: AsyncSession, *, fingerprint: str) -> ShadowResearchEpisode | None:
    return await session.scalar(
        select(ShadowResearchEpisode).where(ShadowResearchEpisode.fingerprint == fingerprint)
    )


def _market_anchor_evidence(
    metrics: dict[str, Any] | Any, event_type: str, observed_at: datetime
) -> dict[str, Any]:
    values = metrics if isinstance(metrics, dict) else {}
    snapshot = values.get("market_snapshot")
    if not isinstance(snapshot, dict):
        snapshot = values
    return {
        "event_type": event_type,
        "observed_at": _utc(observed_at),
        "source": snapshot.get("source") or "PumpPortal/WebSocket event",
        "market_snapshot": _json_safe(snapshot),
    }


async def _ensure_historical_episode(
    session: AsyncSession,
    token: Token,
    observation: TokenObservation,
    discovered_at: datetime,
    *,
    strategy_id: str,
    episode_kind: str,
    strategy_evaluation: dict[str, Any] | None,
    settings: Settings,
) -> tuple[ShadowResearchEpisode, bool]:
    fingerprint = (
        _fingerprint(token.mint, strategy_id, "historical_replay")
        if episode_kind == "discovery_baseline"
        else _fingerprint(
            token.mint,
            strategy_id,
            "historical_replay",
            episode_kind,
            anchor_id=observation.id,
        )
    )
    existing = await _episode_for(session, fingerprint=fingerprint)
    if existing is not None:
        return existing, False
    observed_at = _utc(observation.observed_at)
    values = observation.observed_values if isinstance(observation.observed_values, dict) else {}
    price = _positive(values.get("price_sol_estimate"))
    liquidity = _nonnegative(values.get("liquidity_sol_estimate"))
    derived = observation.derived_metrics if isinstance(observation.derived_metrics, dict) else {}
    risk = observation.risk_evidence if isinstance(observation.risk_evidence, dict) else None
    audit = audit_risk_evidence(risk)
    features = build_features(
        token,
        derived,
        risk,
        strategy_evaluation=strategy_evaluation,
        anchored_at=observed_at,
    )
    if risk is None or risk.get("verified") is not True:
        blockers = _risk_blockers(risk)
    else:
        blockers = _risk_blockers(risk)
    blockers.append("Historical global pause state and strict order lifecycle were not captured.")
    if strategy_evaluation:
        if strategy_evaluation.get("signal_detected") is not True:
            blockers.append("Strategy did not detect an entry signal at this observation.")
        if strategy_evaluation.get("paper_entry_candidate") is not True:
            blockers.extend(str(item) for item in strategy_evaluation.get("blockers", []) if item)
        features["research_episode_role"] = (
            "first_observed_strategy_evaluation"
            if episode_kind == "strategy_evaluation"
            else "first_observed_strategy_signal"
        )
    episode = ShadowResearchEpisode(
        fingerprint=fingerprint,
        mint=token.mint,
        strategy_id=strategy_id,
        episode_kind=episode_kind,
        observation_mode="historical_replay",
        discovered_at=_utc(discovered_at),
        signal_at=observed_at if strategy_evaluation else None,
        anchor_at=None,
        anchor_source=(
            "Historical persisted Pump curve snapshot; replay anchor, not an order"
            if values.get("pump_curve")
            else "Historical persisted DexScreener snapshot; replay anchor, not an order"
        ),
        strategy_signal=bool(
            strategy_evaluation and strategy_evaluation.get("signal_detected") is True
        ),
        strict_entry_eligible=False,
        strict_blockers=list(dict.fromkeys(blockers)),
        risk_facts=audit["observed_adverse_findings"],
        capability_gaps=audit["capability_gaps"],
        features=features,
        execution_assumptions=_execution_assumptions(settings),
        state="awaiting_price",
    )
    session.add(episode)
    await session.flush()
    if price is not None:
        _set_anchor(
            session,
            episode,
            anchor_at=observed_at,
            price=price,
            liquidity=liquidity,
            source=(
                "Historical Pump bonding-curve state via persisted Solana RPC observation"
                if values.get("pump_curve")
                else "Historical persisted DexScreener snapshot"
            ),
            evidence={
                "event_type": "historical_market_snapshot",
                "observed_at": observed_at,
                "market_snapshot": _json_safe(values),
            },
        )
    return episode, True


async def _backfill_episode_outcomes(
    session: AsyncSession,
    episode: ShadowResearchEpisode,
    observations: list[TokenObservation],
    settings: Settings,
) -> int:
    anchor = _utc(episode.anchor_at)
    anchor_price = _positive(episode.anchor_price_sol)
    if anchor_price is None:
        return 0
    window_end = anchor + timedelta(minutes=max(HORIZONS_MINUTES) + 11)
    marks = []
    prices: list[float] = [anchor_price]
    for observation in observations:
        observed_at = _utc(observation.observed_at)
        if observed_at <= anchor or observed_at > window_end:
            continue
        market = _valid_market_snapshot(observation.observed_values, episode.mint, observed_at)
        if market is None:
            continue
        mark = _make_mark(
            episode,
            market,
            [*prices, market["price_sol"]],
            fingerprint_suffix=f"historical-observation:{observation.id}",
        )
        if mark is None:
            continue
        marks.append(mark)
        prices.append(market["price_sol"])
    completed = 0
    for minutes in HORIZONS_MINUTES:
        target = anchor + timedelta(minutes=minutes)
        tolerance = HORIZON_TOLERANCE_SECONDS[minutes]
        candidate: TokenObservation | None = None
        candidate_market: dict[str, Any] | None = None
        for observation in observations:
            observed_at = _utc(observation.observed_at)
            if observed_at < target or observed_at > target + timedelta(seconds=tolerance):
                continue
            market = _valid_market_snapshot(observation.observed_values, episode.mint, observed_at)
            if market:
                candidate, candidate_market = observation, market
                break
        outcome = await session.scalar(
            select(ShadowResearchOutcome).where(
                ShadowResearchOutcome.episode_id == episode.id,
                ShadowResearchOutcome.horizon_minutes == minutes,
            )
        )
        if outcome is None:
            continue
        if candidate is None or candidate_market is None:
            outcome.status = "unavailable"
            outcome.missing_reason = (
                "No persisted market observation landed inside the historical horizon tolerance."
            )
            continue
        mark = next(
            (item for item in marks if item.observed_at == candidate_market["observed_at"]), None
        )
        if mark is None:
            mark = _make_mark(
                episode,
                candidate_market,
                [anchor_price, *prices],
                fingerprint_suffix=f"historical-outcome:{candidate.id}",
            )
        if mark is not None:
            _apply_market_outcome(outcome, episode, candidate_market, mark, settings)
        completed += outcome.status == "observed"
    session.add_all(marks)
    episode.state = "complete"
    return int(completed)


def _valid_market_snapshot(snapshot: Any, mint: str, now: datetime) -> dict[str, Any] | None:
    if not isinstance(snapshot, dict) or snapshot.get("mint") != mint:
        return None
    if snapshot.get("status") != "observed":
        return None
    observed_at = _parse_time(snapshot.get("observed_at"))
    price = _positive(snapshot.get("price_sol_estimate"))
    liquidity = _nonnegative(snapshot.get("liquidity_sol_estimate"))
    if observed_at is None or price is None:
        return None
    price_usd = _positive(snapshot.get("price_usd"))
    sol_usd = _positive(snapshot.get("sol_price_usd"))
    source_validation = "insufficient_independent_price_fields"
    if price_usd is not None and sol_usd is not None:
        usd_converted_price = price_usd / sol_usd
        relative_error = abs(price - usd_converted_price) / usd_converted_price
        if relative_error > 0.05:
            return None
        source_validation = "usd_sol_conversion_consistent"
    supplied_validation = snapshot.get("price_source_validation")
    if supplied_validation == "inconsistent":
        return None
    if isinstance(supplied_validation, str) and supplied_validation:
        source_validation = supplied_validation
    age = (_utc(now) - observed_at).total_seconds()
    if age < -5 or age > SHADOW_PRICE_MAX_AGE_SECONDS:
        return None
    return {
        "mint": mint,
        "observed_at": observed_at,
        "source": str(snapshot.get("source") or "DexScreener indexed pair snapshot"),
        "price_sol": price,
        "liquidity_sol": liquidity,
        "raw": _json_safe(
            {
                "pair_address": snapshot.get("pair_address"),
                "dex_id": snapshot.get("dex_id"),
                "price_usd": price_usd,
                "price_sol_estimate": price,
                "sol_price_usd": sol_usd,
                "price_native": snapshot.get("price_native"),
                "base_token_address": snapshot.get("base_token_address"),
                "quote_token_address": snapshot.get("quote_token_address"),
                "pair_orientation": snapshot.get("pair_orientation"),
                "price_source_validation": source_validation,
                "liquidity_usd": snapshot.get("liquidity_usd"),
                "liquidity_sol_estimate": liquidity,
                "liquidity_kind": snapshot.get("liquidity_kind"),
                "pump_curve": snapshot.get("pump_curve"),
                "market_cap_usd": snapshot.get("market_cap_usd"),
                "volume": snapshot.get("volume"),
                "transactions": snapshot.get("transactions"),
                "price_change_fraction": snapshot.get("price_change_fraction"),
                "pair_created_at_ms": snapshot.get("pair_created_at_ms"),
            }
        ),
    }


def _make_mark(
    episode: ShadowResearchEpisode,
    market: dict[str, Any],
    previous_prices: list[float | None],
    *,
    fingerprint_suffix: str | None = None,
) -> ShadowResearchMark | None:
    price = _positive(market.get("price_sol"))
    if price is None:
        return None
    values = [value for value in previous_prices if _positive(value) is not None]
    peak = max(values) if values else price
    current_dd = price / peak - 1 if peak > 0 else None
    run_peak = 0.0
    worst = 0.0
    for value in [*values, price]:
        run_peak = max(run_peak, value)
        if run_peak > 0:
            worst = min(worst, value / run_peak - 1)
    suffix = fingerprint_suffix or market["observed_at"].isoformat()
    return ShadowResearchMark(
        fingerprint=_fingerprint(episode.id, "mark", suffix),
        episode_id=episode.id,
        source=str(market.get("source") or "unknown_market_source"),
        observed_at=_utc(market["observed_at"]),
        price_sol=price,
        liquidity_sol=_nonnegative(market.get("liquidity_sol")),
        drawdown_from_peak_fraction=current_dd,
        max_drawdown_fraction=worst,
        evidence=market.get("raw", {}),
    )


def _apply_market_outcome(
    outcome: ShadowResearchOutcome,
    episode: ShadowResearchEpisode,
    market: dict[str, Any],
    mark: ShadowResearchMark,
    settings: Settings,
) -> None:
    anchor_price = _positive(episode.anchor_price_sol)
    mark_price = _positive(market.get("price_sol"))
    if anchor_price is None or mark_price is None:
        outcome.status = "unavailable"
        outcome.missing_reason = "Positive source-observed anchor or mark price is unavailable."
        return
    gross = mark_price / anchor_price - 1
    liquidity = _nonnegative(market.get("liquidity_sol"))
    anchor_liquidity = _nonnegative(episode.anchor_liquidity_sol)
    liquidity_change = (
        liquidity / anchor_liquidity - 1
        if liquidity is not None and anchor_liquidity is not None and anchor_liquidity > 0
        else None
    )
    size = min(settings.max_position_sol, settings.initial_portfolio_sol * 0.05)
    exit_feasibility = "unknown_missing_liquidity"
    if liquidity is not None:
        if liquidity <= 0:
            exit_feasibility = "observed_zero_liquidity"
        elif (
            liquidity_change is not None
            and liquidity_change < -settings.max_liquidity_drop_fraction
        ):
            exit_feasibility = "observed_liquidity_drop_above_configured_limit"
        elif liquidity < settings.min_liquidity_sol:
            exit_feasibility = "observed_liquidity_below_strict_minimum"
        else:
            exit_feasibility = "liquidity_observed_sell_not_simulated"
    anchor_curve = _anchor_curve(episode)
    market_raw = market.get("raw") if isinstance(market.get("raw"), dict) else {}
    mark_curve = (
        market_raw.get("pump_curve") if isinstance(market_raw.get("pump_curve"), dict) else None
    )
    if _verified_pump_curve(anchor_curve) and _verified_pump_curve(mark_curve):
        costs = calculate_pump_curve_shadow_costs(
            anchor_curve=anchor_curve,
            mark_curve=mark_curve,
            position_size_sol=size,
            swap_fee_bps_each_side=settings.pump_curve_swap_fee_bps_each_side,
            slippage_bps_each_side=settings.paper_slippage_bps,
            network_fee_sol_each_side=settings.estimated_network_fee_sol,
            priority_fee_sol_each_side=settings.trade_priority_fee_sol,
        )
    else:
        costs = calculate_shadow_costs(
            gross_return_fraction=gross,
            liquidity_sol=liquidity,
            position_size_sol=size,
            swap_fee_bps_each_side=settings.estimated_swap_fee_bps,
            slippage_bps_each_side=settings.paper_slippage_bps,
            network_fee_sol_each_side=settings.estimated_network_fee_sol,
            priority_fee_sol_each_side=settings.trade_priority_fee_sol,
        )
    net = costs.get("estimated_net_return_fraction")
    cost_reason = costs.get("reason")
    if (
        liquidity is not None
        and isinstance(cost_reason, str)
        and (
            cost_reason.startswith("impact_model_out_of_domain")
            or cost_reason.startswith("pump_curve_exit_exceeds")
        )
    ):
        exit_feasibility = cost_reason
    impact_sol = costs.get("estimated_price_impact_sol")
    impact_bps = costs.get("estimated_price_impact_bps")
    fees_total = costs.get("estimated_fees_sol")
    slippage = costs.get("estimated_slippage_sol")
    mark_value = costs.get("gross_mark_value_sol")
    outcome.status = "observed"
    outcome.observed_at = _utc(market["observed_at"])
    outcome.source = str(market.get("source") or "DexScreener indexed pair snapshot")
    outcome.price_sol = mark_price
    outcome.liquidity_sol = liquidity
    outcome.liquidity_change_fraction = liquidity_change
    outcome.gross_return_fraction = gross
    outcome.estimated_net_return_fraction = net
    outcome.drawdown_from_peak_fraction = mark.drawdown_from_peak_fraction
    outcome.max_drawdown_fraction = mark.max_drawdown_fraction
    outcome.estimated_fees_sol = fees_total
    outcome.estimated_slippage_sol = slippage
    outcome.estimated_price_impact_bps = impact_bps
    outcome.exit_feasibility = exit_feasibility
    outcome.executable_sellability_verified = False
    if net is not None:
        outcome.missing_reason = None
    elif isinstance(cost_reason, str) and cost_reason.startswith("impact_model_out_of_domain"):
        outcome.missing_reason = (
            "Net estimate omitted because the assumed position exceeds the screening model's "
            "one-side pool-depth domain."
        )
    elif cost_reason == "unknown_missing_liquidity":
        outcome.missing_reason = (
            "Net estimate omitted because positive indexed liquidity is unavailable."
        )
    else:
        outcome.missing_reason = "Net estimate omitted because required cost assumptions or indexed liquidity are unavailable."
    outcome.evidence = {
        **(market.get("raw") if isinstance(market.get("raw"), dict) else {}),
        "anchor_price_sol": anchor_price,
        "anchor_at": _iso_utc(episode.anchor_at),
        "discovered_at": _iso_utc(episode.discovered_at),
        "anchor_source": episode.anchor_source,
        "anchor_price_quality": (
            episode.features.get("anchor_observation_quality")
            if isinstance(episode.features, dict)
            else None
        ),
        "mark_price_quality": (
            (market.get("raw") or {}).get("price_source_validation")
            if isinstance(market.get("raw"), dict)
            else None
        ),
        "gross_return_interpretation": (
            "Raw ratio of persisted positive SOL prices; not an executable return."
        ),
        "position_size_assumption_sol": size,
        "marked_value_assumption_sol": mark_value,
        "round_trip_swap_fees_sol": costs.get("estimated_swap_fees_sol"),
        "round_trip_network_and_priority_fees_sol": costs.get(
            "estimated_network_and_priority_fees_sol"
        ),
        "configured_round_trip_slippage_sol": slippage,
        "estimated_round_trip_impact_sol": impact_sol,
        "estimated_impact_assumption": (
            "Pump curve state uses documented virtual reserves, a configured conservative fee and real quote-reserve bound; other pools use the v3 half-indexed-liquidity screen reducing buy token value. There is no sell simulation; neither estimate is an executable transaction simulation."
        ),
        "cost_model_version": costs.get("cost_model_version", "shadow_cost_v3"),
        "impact_model_in_domain": net is not None,
        "modeled_exit_proceeds_sol": costs.get("exit_proceeds_sol"),
        "side_depth_assumption_sol": costs.get("side_depth_sol"),
        "sellability_note": "No token-specific transaction-level sell simulation was performed.",
    }


def _outcome_summary(
    rows: list[ShadowResearchOutcome],
    *,
    episodes_by_id: dict[str, ShadowResearchEpisode] | None = None,
) -> dict[str, Any]:
    def episode_for(row: ShadowResearchOutcome) -> ShadowResearchEpisode | None:
        return episodes_by_id.get(row.episode_id) if episodes_by_id else None

    computed_returns = [
        value for row in rows if (value := _finite(row.estimated_net_return_fraction)) is not None
    ]
    integrity_by_row = {id(row): _return_integrity_status(row, episode_for(row)) for row in rows}
    comparable_rows = [
        row
        for row in rows
        if integrity_by_row[id(row)] in {"source_cross_checked", "chain_verified_extreme"}
    ]
    returns = [
        value
        for row in comparable_rows
        if (value := _finite(row.estimated_net_return_fraction)) is not None
    ]
    gross = [
        value
        for row in comparable_rows
        if (value := _finite(row.gross_return_fraction)) is not None
    ]
    drawdowns = [
        value
        for row in comparable_rows
        if (value := _finite(row.max_drawdown_fraction)) is not None
    ]
    cost_rows = [
        row
        for row in comparable_rows
        if (row.evidence if isinstance(row.evidence, dict) else {}).get("impact_model_in_domain")
        is True
        and _finite(row.estimated_fees_sol) is not None
        and _finite(row.estimated_slippage_sol) is not None
    ]
    fees = [float(row.estimated_fees_sol) for row in cost_rows]
    slippage = [float(row.estimated_slippage_sol) for row in cost_rows]
    integrity_counts = Counter(integrity_by_row.values())
    return {
        "sample_count": len(rows),
        "raw_gross_observation_count": sum(
            _finite(row.gross_return_fraction) is not None for row in rows
        ),
        "return_comparable_count": len(comparable_rows),
        "return_integrity_excluded_count": len(rows) - len(comparable_rows),
        "gross_return_sample_count": len(gross),
        "net_estimate_sample_count": len(returns),
        "computed_net_estimate_count": len(computed_returns),
        "net_estimate_provenance_unavailable_count": len(computed_returns) - len(returns),
        "net_cost_model_unavailable_count": len(rows) - len(computed_returns),
        "cost_estimate_sample_count": len(cost_rows),
        "drawdown_sample_count": len(drawdowns),
        "price_provenance_checked_count": sum(
            _price_provenance_checked(row) for row in comparable_rows
        ),
        "anchor_price_provenance_checked_count": sum(
            _anchor_provenance_checked(row) for row in comparable_rows
        ),
        "mark_price_provenance_checked_count": sum(
            _mark_provenance_checked(row) for row in comparable_rows
        ),
        "return_integrity_status_counts": dict(integrity_counts),
        "invalid_gross_ratio_count": integrity_counts["invalid_gross_ratio"],
        "unverified_extreme_gross_count": sum(
            row.gross_return_fraction is not None
            and abs(row.gross_return_fraction) > 1
            and integrity_by_row[id(row)] not in {"source_cross_checked", "chain_verified_extreme"}
            for row in rows
        ),
        "timestamp_conflict_count": sum(
            state.startswith("pool_") or state == "invalid_pool_creation_timestamp"
            for state in integrity_by_row.values()
        ),
        "unverified_100x_gross_count": sum(
            _finite(row.gross_return_fraction) is not None
            and float(row.gross_return_fraction) > 99
            and not _chain_price_provenance_checked(row)
            for row in rows
        ),
        "median_gross_return_fraction": median(gross) if gross else None,
        "median_estimated_net_return_fraction": median(returns) if returns else None,
        "positive_estimated_net_return_share": (
            sum(value > 0 for value in returns) / len(returns) if returns else None
        ),
        "median_sampled_drawdown_fraction": median(drawdowns) if drawdowns else None,
        "median_estimated_fees_sol": median(fees) if fees else None,
        "mean_estimated_fees_sol": _mean(fees),
        "median_estimated_slippage_sol": median(slippage) if slippage else None,
        "mean_estimated_slippage_sol": _mean(slippage),
        "sellability_simulated": False,
        "interpretation": "Mark-based research estimate; not executable P/L.",
    }


def _anchor_provenance_checked(row: ShadowResearchOutcome) -> bool:
    evidence = row.evidence if isinstance(row.evidence, dict) else {}
    return evidence.get("anchor_price_quality") in {
        "provider_fields_cross_checked_not_chain_verified",
        "dex_price_unit_consistency_checked_not_chain_verified",
        "pump_curve_account_and_mint_supply_verified_onchain",
    }


def _mark_provenance_checked(row: ShadowResearchOutcome) -> bool:
    evidence = row.evidence if isinstance(row.evidence, dict) else {}
    return evidence.get("mark_price_quality") in {
        "usd_sol_conversion_consistent",
        "native_quote_and_usd_sol_crosscheck_consistent",
        "native_quote_observed",
        "pump_program_curve_and_mint_supply_verified_onchain",
    }


def _price_provenance_checked(row: ShadowResearchOutcome) -> bool:
    return _anchor_provenance_checked(row) and _mark_provenance_checked(row)


def _chain_price_provenance_checked(row: ShadowResearchOutcome) -> bool:
    evidence = row.evidence if isinstance(row.evidence, dict) else {}
    return (
        evidence.get("anchor_price_quality")
        == "pump_curve_account_and_mint_supply_verified_onchain"
        and evidence.get("mark_price_quality")
        == "pump_program_curve_and_mint_supply_verified_onchain"
    )


def _market_timestamp_conflict(
    row: ShadowResearchOutcome, episode: ShadowResearchEpisode | None = None
) -> str | None:
    evidence = row.evidence if isinstance(row.evidence, dict) else {}
    pair_created_ms = _finite(evidence.get("pair_created_at_ms"))
    # DexScreener publishes this field in Unix milliseconds. Do not guess units
    # for small or malformed values.
    if pair_created_ms is None or pair_created_ms < 1_000_000_000_000:
        return None
    try:
        pair_created_at = datetime.fromtimestamp(pair_created_ms / 1000, UTC)
    except (OverflowError, OSError, ValueError):
        return "invalid_pool_creation_timestamp"

    observed_at = getattr(row, "observed_at", None)
    if observed_at is not None and pair_created_at > _utc(observed_at) + timedelta(minutes=5):
        return "pool_created_after_observation"

    anchor_at = episode.anchor_at if episode is not None else _parse_time(evidence.get("anchor_at"))
    anchor_source = (
        episode.anchor_source
        if episode is not None and episode.anchor_source
        else evidence.get("anchor_source")
    )
    source_label = str(anchor_source or "").lower()
    if (
        anchor_at is not None
        and "pumpportal" in source_label
        and "create" in source_label
        and pair_created_at < _utc(anchor_at) - timedelta(minutes=5)
    ):
        return "pool_predates_pump_launch_anchor"
    return None


def _return_integrity_status(
    row: ShadowResearchOutcome, episode: ShadowResearchEpisode | None = None
) -> str:
    gross = _finite(row.gross_return_fraction)
    if gross is None:
        return "unavailable"
    if gross < -1.0:
        return "invalid_gross_ratio"
    timestamp_conflict = _market_timestamp_conflict(row, episode)
    if timestamp_conflict:
        return timestamp_conflict
    # gross = mark / anchor - 1, so a >100x price multiple is gross > 99.
    if gross > 99.0:
        return (
            "chain_verified_extreme"
            if _chain_price_provenance_checked(row)
            else "extreme_unverified"
        )
    if not _price_provenance_checked(row):
        return "unverified_price_provenance"
    return "source_cross_checked"


def _return_comparable(
    row: ShadowResearchOutcome, episode: ShadowResearchEpisode | None = None
) -> bool:
    return _return_integrity_status(row, episode) in {
        "source_cross_checked",
        "chain_verified_extreme",
    }


def _anchor_curve(episode: ShadowResearchEpisode) -> dict[str, Any] | None:
    features = episode.features if isinstance(episode.features, dict) else {}
    anchor = features.get("anchor_observation")
    evidence = anchor.get("evidence") if isinstance(anchor, dict) else None
    if isinstance(evidence, dict) and isinstance(evidence.get("pump_curve"), dict):
        return evidence["pump_curve"]
    market = evidence.get("market_snapshot") if isinstance(evidence, dict) else None
    curve = market.get("pump_curve") if isinstance(market, dict) else None
    return curve if isinstance(curve, dict) else None


def _verified_pump_curve(curve: dict[str, Any] | None) -> bool:
    return bool(
        isinstance(curve, dict)
        and curve.get("status") == "observed"
        and curve.get("price_source_validation")
        == "pump_program_curve_and_mint_supply_verified_onchain"
        and curve.get("account_owner_verified") is True
        and curve.get("account_discriminator_verified") is True
        and curve.get("mint_supply_crosscheck") == "exact_match"
    )


def _outcome_view(
    item: ShadowResearchOutcome, episode: ShadowResearchEpisode | None = None
) -> dict[str, Any]:
    horizon_status = _horizon_timestamp_status(episode, item, datetime.now(UTC))
    return {
        "horizon_minutes": item.horizon_minutes,
        "target_at": _iso_utc(item.target_at),
        "status": item.status,
        "observed_at": _iso_utc(item.observed_at),
        "lag_seconds": (
            (_utc(item.observed_at) - _utc(item.target_at)).total_seconds()
            if item.observed_at
            else None
        ),
        "source": item.source,
        "price_sol": item.price_sol,
        "liquidity_sol": item.liquidity_sol,
        "liquidity_change_fraction": item.liquidity_change_fraction,
        "gross_return_fraction": item.gross_return_fraction,
        "estimated_net_return_fraction": item.estimated_net_return_fraction,
        "return_integrity_status": _return_integrity_status(item, episode),
        "horizon_timestamp_status": horizon_status,
        "return_comparable": _return_comparable(item, episode) and horizon_status == "valid",
        "drawdown_from_peak_fraction": item.drawdown_from_peak_fraction,
        "max_drawdown_fraction": item.max_drawdown_fraction,
        "estimated_fees_sol": item.estimated_fees_sol,
        "estimated_slippage_sol": item.estimated_slippage_sol,
        "estimated_price_impact_bps": item.estimated_price_impact_bps,
        "exit_feasibility": item.exit_feasibility,
        "executable_sellability_verified": item.executable_sellability_verified,
        "missing_reason": item.missing_reason,
        "evidence": item.evidence,
    }


def _execution_assumptions(settings: Settings) -> dict[str, Any]:
    size = min(settings.max_position_sol, settings.initial_portfolio_sol * 0.05)
    return {
        "position_size_sol": size,
        "swap_fee_bps_each_side": settings.estimated_swap_fee_bps,
        "configured_slippage_bps_each_side": settings.paper_slippage_bps,
        "network_fee_sol_each_side": settings.estimated_network_fee_sol,
        "priority_fee_sol_each_side": settings.trade_priority_fee_sol,
        "liquidity_impact_model": "two-sided screening estimate from half total indexed liquidity; not executable",
        "mode": "shadow only; no orders, portfolio balance, ledger, or positions are changed",
    }


def _fingerprint(*parts: Any, anchor_id: Any | None = None) -> str:
    material = "|".join(str(part) for part in parts)
    if anchor_id is not None:
        material += "|" + str(anchor_id)
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _parse_time(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _utc(value)
    if not isinstance(value, str):
        return None
    try:
        return _utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except ValueError:
        return None


def _iso_utc(value: datetime | None) -> str | None:
    return _utc(value).isoformat().replace("+00:00", "Z") if value is not None else None


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _positive(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number > 0 else None


def _nonnegative(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number >= 0 else None


def _mean(values: list[float | None]) -> float | None:
    available = [value for value in values if value is not None]
    return sum(available) / len(available) if available else None


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, datetime):
        return _utc(value).isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _spearman(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) != len(ys) or len(xs) < 3:
        return None
    rank_x, rank_y = _ranks(xs), _ranks(ys)
    mean_x, mean_y = sum(rank_x) / len(rank_x), sum(rank_y) / len(rank_y)
    numerator = sum((x - mean_x) * (y - mean_y) for x, y in zip(rank_x, rank_y, strict=True))
    denom_x = math.sqrt(sum((x - mean_x) ** 2 for x in rank_x))
    denom_y = math.sqrt(sum((y - mean_y) ** 2 for y in rank_y))
    if denom_x == 0 or denom_y == 0:
        return None
    return numerator / (denom_x * denom_y)


def _ranks(values: list[float]) -> list[float]:
    order = sorted(range(len(values)), key=lambda index: values[index])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i + 1
        while j < len(order) and values[order[j]] == values[order[i]]:
            j += 1
        average_rank = ((i + 1) + j) / 2
        for index in order[i:j]:
            ranks[index] = average_rank
        i = j
    return ranks
