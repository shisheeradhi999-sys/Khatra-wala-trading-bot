from __future__ import annotations

import math
from typing import Any

from haise_hunter.config import Settings
from haise_hunter.models import Token


def rank_opportunity(
    token: Token,
    momentum: dict[str, Any],
    settings: Settings,
    risk_evidence: dict[str, Any] | None = None,
    strategy_compatibility: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Rank only observed evidence; missing dimensions earn no points and lower coverage."""

    def metric(key: str, default: float = 0.0) -> float:
        fallback = default if default is not None else 0.0
        value = momentum.get(key, default)
        try:
            parsed = float(value) if value is not None else fallback
        except (TypeError, ValueError):
            return fallback
        return parsed if math.isfinite(parsed) else fallback

    ratio = _number(momentum.get("buy_sell_ratio"))
    acceleration = _number(momentum.get("volume_acceleration_ratio"))
    buyer_growth = _number(momentum.get("recent_unique_buyer_growth"))
    liquidity = _number(momentum.get("liquidity_sol"))
    price_change = _number(momentum.get("price_change_fraction"))
    creation_age = _number(momentum.get("source_creation_age_seconds"))
    data_age = _number(momentum.get("data_age_seconds"))
    risk = risk_evidence if isinstance(risk_evidence, dict) else momentum.get("risk_evidence")
    risk = risk if isinstance(risk, dict) else {}
    checks = risk.get("checks") if isinstance(risk.get("checks"), dict) else {}
    developer = risk.get("developer") if isinstance(risk.get("developer"), dict) else {}
    smart_money = momentum.get("smart_money_evidence")
    smart_money = smart_money if isinstance(smart_money, dict) else {}
    holder_fraction = _number(checks.get("top_holder_fraction"))
    developer_evidence_count = _number(developer.get("evidence_count")) or 0
    developer_reputation = _number(developer.get("score"))
    smart_wallet_count = _number(smart_money.get("qualifying_wallet_count"))

    dimensions: dict[str, dict[str, Any]] = {
        "launch_age": _dimension(
            5,
            max(0.0, 5 * (1 - creation_age / settings.strategy_early_launch_max_age_s))
            if creation_age is not None
            and momentum.get("source_creation_time_available") is True
            and creation_age <= settings.strategy_early_launch_max_age_s
            else 0.0,
            creation_age is not None and momentum.get("source_creation_time_available") is True,
            creation_age,
        ),
        "volume_acceleration": _dimension(
            15,
            min(15.0, max(0.0, (acceleration - 1) * 7.5)) if acceleration is not None else 0,
            acceleration is not None,
            acceleration,
        ),
        "buyer_growth": _dimension(
            15,
            min(15.0, max(0.0, (buyer_growth or 0) * 3)),
            buyer_growth is not None,
            buyer_growth,
        ),
        "buy_sell_balance": _dimension(
            10,
            min(10.0, max(0.0, (ratio - 1) * 5)) if ratio is not None else 0,
            ratio is not None,
            ratio,
        ),
        "liquidity_quality": _dimension(
            10,
            min(10.0, max(0.0, liquidity / max(settings.min_liquidity_sol, 0.1) * 2))
            if liquidity is not None
            else 0,
            liquidity is not None,
            liquidity,
        ),
        "market_momentum": _dimension(
            10,
            min(10.0, max(0.0, (price_change or 0) * 100)),
            price_change is not None,
            price_change,
        ),
        "holder_distribution": _dimension(
            10,
            max(0.0, 10 * (1 - holder_fraction / settings.max_top_holder_fraction))
            if holder_fraction is not None and settings.max_top_holder_fraction > 0
            else 0,
            holder_fraction is not None,
            holder_fraction,
        ),
        "developer_reputation": _dimension(
            8,
            8 * developer_reputation / 100
            if developer_reputation is not None and developer_evidence_count > 0
            else 0,
            developer_reputation is not None and developer_evidence_count > 0,
            developer,
        ),
        "wallet_intelligence": _dimension(
            5,
            min(5.0, 5 * (smart_wallet_count or 0) / settings.strategy_min_smart_wallets),
            smart_money.get("verified") is True
            and smart_money.get("realized_pnl_verified") is True
            and smart_money.get("fees_reconciled") is True,
            smart_money,
        ),
        "data_freshness": _dimension(
            7,
            max(0.0, 7 * (1 - data_age / settings.max_market_data_age_s))
            if data_age is not None
            else 0,
            data_age is not None,
            data_age,
        ),
        "market_conditions": _dimension(5, 5.0 if token.migrated else 0.0, True, token.migrated),
    }
    score = round(sum(item["points"] for item in dimensions.values()), 2)
    coverage = sum(item["available"] for item in dimensions.values()) / len(dimensions)
    risk_score = _number(risk.get("risk_score"))
    if risk_score is None:
        risk_score = 100.0
    strategies = (
        strategy_compatibility
        if isinstance(strategy_compatibility, dict)
        else momentum.get("strategy_compatibility")
    )
    strategies = strategies if isinstance(strategies, dict) else {}
    selected_strategy = settings.paper_entry_strategy
    selected_result = strategies.get(selected_strategy)
    selected_signal = selected_result is True or (
        isinstance(selected_result, dict) and selected_result.get("signal_detected") is True
    )
    risk_verified = risk.get("verified") is True
    fresh = data_age is not None and 0 <= data_age <= settings.max_market_data_age_s
    eligible = bool(
        risk_verified
        and selected_strategy != "disabled"
        and selected_signal
        and score >= settings.min_opportunity_score
        and fresh
        and token.migrated
        and settings.paper_trading
        and not settings.live_trading_enabled
    )
    missing = [name for name, item in dimensions.items() if not item["available"]]
    if not risk_verified:
        missing.append("verified_risk_evidence")
    reasons_to_enter = [
        name
        for name, item in dimensions.items()
        if item["available"] and item["points"] >= item["max_points"] * 0.6
    ]
    reasons_to_reject = list(risk.get("blockers") or [])
    if score < settings.min_opportunity_score:
        reasons_to_reject.append("Opportunity score is below the configured threshold")
    if not fresh:
        reasons_to_reject.append("Market trade data is missing or stale")
    if not token.migrated:
        reasons_to_reject.append("No verified migration or active pool")
    if selected_strategy == "disabled":
        reasons_to_reject.append("Automatic paper entry strategy is disabled")
    elif not selected_signal:
        reasons_to_reject.append("Selected strategy has not produced a signal")
    legacy_components = {
        "buy_pressure": min(25.0, max(0.0, ((ratio if ratio is not None else 0.0) - 1) * 12)),
        "buyer_growth": min(
            20.0, max(0.0, metric("window_unique_buyers", token.unique_buyers)) * 1.5
        ),
        "trade_velocity": min(15.0, max(0.0, metric("buy_velocity_per_min")) * 1.5),
        "liquidity": min(
            15.0,
            max(0.0, metric("liquidity_sol", token.liquidity_sol or 0))
            / max(settings.min_liquidity_sol, 0.1)
            * 5,
        ),
        "migration": 10.0 if token.migrated else 0.0,
        "market_observation": 5.0 if token.market_cap_sol and token.market_cap_sol > 0 else 0.0,
    }
    return {
        "score": score,
        "components": legacy_components,
        "dimensions": dimensions,
        "legacy_momentum_components": legacy_components,
        "risk_score": round(risk_score, 2),
        "risk_score_kind": risk.get(
            "risk_score_kind", "unknown risk evidence; fail-closed penalty"
        ),
        "confidence": round(coverage, 3),
        "confidence_basis": "Fraction of ranking dimensions with available source evidence; not a calibrated probability.",
        "strategy_compatibility": strategies or {"status": "not_evaluated"},
        "entry_eligible": eligible,
        "reasons_to_enter": reasons_to_enter,
        "reasons_to_reject": reasons_to_reject,
        "missing_evidence": missing,
        "eligible_by_score": score >= settings.min_opportunity_score,
        "score_kind": "evidence-weighted deterministic ranking; not a probability or expected return",
    }


def _dimension(max_points: float, points: float, available: bool, evidence: Any) -> dict[str, Any]:
    return {
        "points": round(min(max_points, max(0.0, points)), 3),
        "max_points": max_points,
        "available": available,
        "evidence": evidence,
    }


class IndependentStrategyEngine:
    """Separate deterministic evaluators; none combines scores or bypasses portfolio risk."""

    STRATEGIES = (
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
    )

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def evaluate_all(
        self,
        token: Token,
        metrics: dict[str, Any],
        risk_evidence: dict[str, Any] | None = None,
        opportunity_score: float | None = None,
    ) -> dict[str, dict[str, Any]]:
        builders = {
            "momentum_heuristic": self._momentum,
            "early_launch_momentum": self._early_launch,
            "volume_acceleration": self._volume_acceleration,
            "smart_money_confirmation": self._smart_money,
            "migration_momentum": self._migration,
            "liquidity_breakout": self._liquidity_breakout,
            "buyer_growth_acceleration": self._buyer_growth,
            "momentum_continuation": self._continuation,
            "bonding_curve_progression": self._bonding_curve_progression,
            "pullback_recovery": self._pullback_recovery,
        }
        results = {}
        risk_verified = isinstance(risk_evidence, dict) and risk_evidence.get("verified") is True
        risk_score, risk_assessment = self._risk_score(risk_evidence)
        for strategy_id, builder in builders.items():
            result = builder(token, metrics)
            result.update(
                {
                    "strategy_id": strategy_id,
                    "version": 1,
                    "score_kind": "rule coverage score; not a probability or expected return",
                    "risk_score": risk_score,
                    "risk_assessment": risk_assessment,
                    "risk_evidence_verified": risk_verified,
                    "selected_for_paper": self.settings.paper_entry_strategy == strategy_id,
                    "paper_entry_candidate": bool(
                        result["signal_detected"]
                        and risk_verified
                        and (
                            opportunity_score is None
                            or opportunity_score >= self.settings.min_opportunity_score
                        )
                        and self.settings.paper_trading
                        and not self.settings.live_trading_enabled
                        and self.settings.paper_entry_strategy == strategy_id
                        # Curve progression is a research signal until the token
                        # has migrated to an independently observable venue. The
                        # curve reserve reader does not prove that an exit is
                        # executable.
                        and (strategy_id != "bonding_curve_progression" or token.migrated is True)
                    ),
                    "execution_costs": self._execution_costs(),
                    "cooldown_seconds": self.settings.strategy_cooldown_seconds(strategy_id),
                    "recommended_position_sol": min(
                        self.settings.max_position_sol,
                        self.settings.initial_portfolio_sol * 0.05,
                    ),
                    "exit_conditions": {
                        "stop_loss_fraction": 0.25,
                        "take_profit_fraction": 0.50,
                        "trailing_drawdown_fraction": 0.25,
                        "max_hold_seconds": 6 * 60 * 60,
                    },
                }
            )
            results[strategy_id] = result
        return results

    def _momentum(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        del token
        # Research signal generation is based on observed market inputs only. The
        # global opportunity score includes risk-coverage penalties and is not an
        # independent momentum feature; it remains a separate strict-entry gate.
        conditions = {
            "five_minute_trade_activity_meets_minimum": _at_least(
                metrics.get("window_trade_count"), self.settings.strategy_continuation_min_trades_5m
            ),
            "buy_pressure_meets_minimum": _buy_pressure(metrics, self.settings.min_buy_sell_ratio),
            "positive_price_momentum": _at_least(
                metrics.get("price_change_fraction"),
                self.settings.strategy_continuation_min_price_change,
            ),
            "liquidity_meets_minimum": _at_least(
                metrics.get("liquidity_sol"), self.settings.min_liquidity_sol
            ),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        return _result(
            "Observed five-minute market momentum",
            conditions,
            _coverage(conditions),
            {
                "trade_count": _number(metrics.get("window_trade_count")),
                "buy_sell_ratio": _number(metrics.get("buy_sell_ratio")),
                "buy_transaction_fraction": _number(metrics.get("buy_transaction_fraction")),
                "price_change_fraction": _signed_number(metrics.get("price_change_fraction")),
                "liquidity_sol": _number(metrics.get("liquidity_sol")),
                "score_basis": "Observed market conditions only; global risk and coverage ranking is separate.",
            },
        )

    def _early_launch(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        age = _number(metrics.get("source_creation_age_seconds"))
        discovery_age = _number(metrics.get("time_since_discovery_seconds"))
        conditions = {
            # PumpPortal create payloads do not consistently include a source
            # creation time. This legacy strategy ID now means early observation
            # after first local discovery; actual token age remains separate.
            "inside_first_seen_window": (
                0 <= discovery_age <= self.settings.strategy_early_launch_max_age_s
                if discovery_age is not None
                else None
            ),
            "minimum_trade_activity": _at_least(
                metrics.get("window_trade_count"), self.settings.strategy_continuation_min_trades_5m
            ),
            "buy_pressure_present": _buy_pressure(metrics, 1.1),
            "positive_short_window_momentum": _at_least(
                metrics.get("price_change_fraction"),
                self.settings.strategy_continuation_min_price_change,
            ),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {
            "source_creation_age_seconds": age,
            "source_creation_time_available": metrics.get("source_creation_time_available") is True,
            "time_since_discovery_seconds": discovery_age,
            "configured_window_seconds": self.settings.strategy_early_launch_max_age_s,
            "age_interpretation": "First locally observed time is not the on-chain token creation time.",
            "trade_stream_coverage": metrics.get("trade_stream_completeness"),
        }
        return _result(
            "Early discovery-window momentum (actual launch age may be unknown)",
            conditions,
            _coverage(conditions),
            evidence,
        )

    def _volume_acceleration(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        del token
        conditions = {
            "acceleration_meets_minimum": _at_least(
                metrics.get("volume_acceleration_ratio"),
                self.settings.strategy_min_volume_acceleration,
            ),
            "baseline_volume_meets_minimum": _at_least(
                metrics.get("volume_baseline_sol"), self.settings.strategy_min_volume_baseline_sol
            ),
            "recent_volume_meets_minimum": _at_least(
                metrics.get("recent_volume_sol"), self.settings.strategy_min_window_volume_sol
            ),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {
            "acceleration_ratio": _number(metrics.get("volume_acceleration_ratio")),
            "baseline_sol": _number(metrics.get("volume_baseline_sol")),
            "recent_sol": _number(metrics.get("recent_volume_sol")),
        }
        return _result(
            "Volume acceleration (separate 60-second windows)",
            conditions,
            _coverage(conditions),
            evidence,
        )

    def _smart_money(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        del token
        evidence = metrics.get("smart_money_evidence")
        evidence = evidence if isinstance(evidence, dict) else {}
        count = _number(evidence.get("qualifying_wallet_count"))
        conditions = {
            "wallet_history_verified": _observed_true(evidence, "verified"),
            "realized_performance_verified": _observed_true(evidence, "realized_pnl_verified"),
            "fees_reconciled": _observed_true(evidence, "fees_reconciled"),
            "minimum_distinct_wallets": count is not None
            and count >= self.settings.strategy_min_smart_wallets
            if count is not None
            else None,
            "evidence_fresh": _fresh(evidence, self.settings.max_market_data_age_s),
        }
        summary = {
            "source": evidence.get("source"),
            "qualifying_wallet_count": count,
            "realized_pnl_sol": _signed_number(evidence.get("realized_pnl_sol")),
        }
        return _result(
            "Smart-wallet confirmation with fee-reconciled history",
            conditions,
            _coverage(conditions),
            summary,
        )

    def _migration(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        age = _number(metrics.get("migration_age_seconds"))
        migrated = metrics.get("migrated") if isinstance(metrics.get("migrated"), bool) else None
        if migrated is None and token.migrated is True:
            migrated = True
        conditions = {
            "migration_observed": migrated,
            "inside_post_migration_window": (
                False
                if migrated is False
                else age is not None and 0 <= age <= self.settings.strategy_migration_max_age_s
                if age is not None
                else None
            ),
            "liquidity_meets_minimum": _at_least(
                metrics.get("liquidity_sol"), self.settings.min_liquidity_sol
            ),
            "transaction_activity_meets_minimum": _at_least(
                metrics.get("window_trade_count"), self.settings.strategy_continuation_min_trades_5m
            ),
            "buy_pressure_meets_minimum": _buy_pressure(metrics, self.settings.min_buy_sell_ratio),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {"migration_age_seconds": age, "pool": token.pool}
        return _result("Post-migration momentum", conditions, _coverage(conditions), evidence)

    def _liquidity_breakout(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        del token
        conditions = {
            "liquidity_growth_meets_minimum": _at_least(
                metrics.get("liquidity_change_fraction"),
                self.settings.strategy_min_liquidity_breakout_fraction,
            ),
            "price_breakout_observed": _at_least(metrics.get("price_change_fraction"), 0.05),
            "liquidity_meets_minimum": _at_least(
                metrics.get("liquidity_sol"), self.settings.min_liquidity_sol
            ),
            "recent_volume_meets_minimum": _at_least(
                metrics.get("window_volume_sol"), self.settings.strategy_min_window_volume_sol
            ),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {
            "liquidity_change_fraction": _signed_number(metrics.get("liquidity_change_fraction")),
            "price_change_fraction": _signed_number(metrics.get("price_change_fraction")),
        }
        return _result(
            "Liquidity and observed-price breakout", conditions, _coverage(conditions), evidence
        )

    def _buyer_growth(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        del token
        stream_age = _number(metrics.get("trade_stream_data_age_seconds"))
        buyer_growth_observed = (
            metrics.get("trade_stream_subscription_configured") is True
            and stream_age is not None
            and 0 <= stream_age <= self.settings.max_market_data_age_s
        )
        conditions = {
            "buyer_growth_meets_minimum": _at_least(
                metrics.get("recent_unique_buyer_growth"), self.settings.strategy_min_buyer_growth
            )
            if buyer_growth_observed
            else None,
            "trade_velocity_meets_minimum": _at_least(
                metrics.get("trade_velocity_per_min"), self.settings.strategy_min_trade_velocity
            ),
            "volume_meets_minimum": _at_least(
                metrics.get("window_volume_sol"), self.settings.strategy_min_window_volume_sol
            ),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {
            "buyer_growth": _number(metrics.get("recent_unique_buyer_growth")),
            "buyer_growth_observation_state": (
                "observed_subscribed_trade_stream"
                if buyer_growth_observed
                else "unavailable_trade_stream_not_configured_or_stale"
            ),
            "trade_stream_completeness": metrics.get("trade_stream_completeness"),
            "trade_stream_data_age_seconds": stream_age,
            "trade_velocity_per_min": _number(metrics.get("trade_velocity_per_min")),
            "window_volume_sol": _number(metrics.get("window_volume_sol")),
        }
        return _result(
            "Buyer growth and transaction acceleration", conditions, _coverage(conditions), evidence
        )

    def _continuation(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        del token
        windows = metrics.get("time_windows")
        windows = windows if isinstance(windows, dict) else {}
        five_minute = windows.get("5m") if isinstance(windows.get("5m"), dict) else {}
        fifteen_minute = windows.get("15m") if isinstance(windows.get("15m"), dict) else {}
        conditions = {
            "five_minute_trade_activity": _at_least(
                five_minute.get("trade_count"), self.settings.strategy_continuation_min_trades_5m
            ),
            "fifteen_minute_buyer_breadth": _at_least(
                fifteen_minute.get("unique_buyers"),
                self.settings.strategy_continuation_min_buyers_15m,
            ),
            "positive_short_window_momentum": _at_least(
                metrics.get("price_change_fraction"),
                self.settings.strategy_continuation_min_price_change,
            ),
            "recent_buy_pressure": _buy_pressure(metrics, 1.1),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {
            "five_minute_trade_count": _number(five_minute.get("trade_count")),
            "fifteen_minute_unique_buyers": _number(fifteen_minute.get("unique_buyers")),
            "price_change_fraction": _signed_number(metrics.get("price_change_fraction")),
            "five_minute_completeness": five_minute.get("completeness"),
            "fifteen_minute_completeness": fifteen_minute.get("completeness"),
        }
        return _result(
            "Sustained post-launch momentum continuation",
            conditions,
            _coverage(conditions),
            evidence,
        )

    def _bonding_curve_progression(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        curve = metrics.get("pump_curve")
        curve = curve if isinstance(curve, dict) else {}
        progress = _number(curve.get("progress_fraction"))
        delta = _number(metrics.get("pump_curve_progress_delta_fraction"))
        conditions = {
            "onchain_curve_state_verified": _curve_verified(curve),
            "curve_progress_in_research_window": (
                self.settings.strategy_bonding_curve_min_progress_fraction <= progress < 1
                if progress is not None
                else None
            ),
            "progress_is_accelerating": (
                delta >= self.settings.strategy_bonding_curve_min_progress_delta_fraction
                if delta is not None
                else None
            ),
            "curve_not_complete_or_migrated": (
                curve.get("complete") is False and token.migrated is not True
                if isinstance(curve.get("complete"), bool)
                else None
            ),
            "chain_observation_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {
            "progress_fraction": progress,
            "progress_delta_fraction": delta,
            "real_sol_reserve_sol": _number(curve.get("real_sol_reserve_sol")),
            "slot": curve.get("slot"),
            "source": curve.get("source"),
            "interpretation": "On-chain curve progression only; not a sellability or profit signal.",
        }
        return _result(
            "Verified on-chain bonding-curve progression",
            conditions,
            _coverage(conditions),
            evidence,
        )

    def _pullback_recovery(self, token: Token, metrics: dict[str, Any]) -> dict[str, Any]:
        del token
        path = metrics.get("price_trajectory")
        path = path if isinstance(path, dict) else {}
        drawdown = _number(path.get("drawdown_from_peak_fraction"))
        recovery = _number(path.get("recovery_from_trough_fraction"))
        observations = _number(path.get("observation_count"))
        conditions = {
            "timestamped_price_path_observed": (
                path.get("timestamped") if isinstance(path.get("timestamped"), bool) else None
            ),
            "minimum_distinct_observations": observations >= 3
            if observations is not None
            else None,
            "pullback_meets_minimum": (
                drawdown <= -self.settings.strategy_pullback_min_drawdown_fraction
                if drawdown is not None
                else None
            ),
            "recovery_meets_minimum": (
                recovery >= self.settings.strategy_pullback_min_recovery_fraction
                if recovery is not None
                else None
            ),
            "market_data_fresh": _fresh(metrics, self.settings.max_market_data_age_s),
        }
        evidence = {
            "drawdown_from_peak_fraction": drawdown,
            "recovery_from_trough_fraction": recovery,
            "observation_count": observations,
            "window_minutes": _number(path.get("window_minutes")),
            "source": path.get("source"),
            "interpretation": "Locally timestamped provider observations; sparse/indexer lag may remain.",
        }
        return _result(
            "Timestamped pullback and recovery pattern",
            conditions,
            _coverage(conditions),
            evidence,
        )

    def _execution_costs(self) -> dict[str, float]:
        size = self.settings.max_position_sol
        fee_rate = self.settings.estimated_swap_fee_bps / 10_000
        slippage_rate = self.settings.paper_slippage_bps / 10_000
        network_fee = self.settings.estimated_network_fee_sol + self.settings.trade_priority_fee_sol
        total = size * 2 * (fee_rate + slippage_rate) + 2 * network_fee
        return {
            "reference_position_sol": size,
            "estimated_round_trip_cost_sol": total,
            "estimated_round_trip_cost_bps_ex_network": 2
            * (self.settings.estimated_swap_fee_bps + self.settings.paper_slippage_bps),
            "basis": "configured two-sided fee/slippage model plus estimated network and priority fees",
        }

    @staticmethod
    def _risk_score(risk: dict[str, Any] | None) -> tuple[int, str]:
        if not isinstance(risk, dict):
            return 100, "unknown risk evidence; fail-closed penalty score, not a probability"
        classified = _number(risk.get("risk_score"))
        if classified is not None:
            return int(max(0, min(100, classified))), str(
                risk.get("risk_score_kind") or "deterministic risk severity; not a probability"
            )
        blockers = risk.get("blockers")
        warnings = risk.get("warnings")
        blockers = blockers if isinstance(blockers, list) else ["risk blockers unavailable"]
        warnings = warnings if isinstance(warnings, list) else []
        score = min(100, len(blockers) * 20 + len(warnings) * 5)
        if risk.get("verified") is not True:
            score = max(80, score)
        return score, "evidence penalty score from blocker/warning counts; not a probability"


def _result(
    explanation: str,
    conditions: dict[str, bool | None],
    score: float,
    evidence: dict[str, Any],
) -> dict[str, Any]:
    blockers = [label for label, passed in conditions.items() if passed is False]
    unavailable = [label for label, passed in conditions.items() if passed is None]
    evaluation_status = (
        "unavailable"
        if len(unavailable) == len(conditions)
        else "partial"
        if unavailable
        else "evaluable"
    )
    name = explanation
    if not blockers and not unavailable:
        explanation_text = f"Signal conditions passed for {explanation}."
    else:
        parts = []
        if blockers:
            parts.append(f"observed conditions failed: {', '.join(blockers)}")
        if unavailable:
            parts.append(f"required evidence unavailable: {', '.join(unavailable)}")
        explanation_text = f"No signal; {'; '.join(parts)}."
    return {
        "name": name,
        "explanation": explanation_text,
        "score": round(max(0.0, min(100.0, score)), 2),
        "signal_detected": not blockers and not unavailable,
        "evaluation_status": evaluation_status,
        "conditions": conditions,
        "condition_states": {
            label: "passed" if passed is True else "failed" if passed is False else "unavailable"
            for label, passed in conditions.items()
        },
        "blockers": blockers,
        "unavailable_conditions": unavailable,
        "evidence": evidence,
    }


def _coverage(conditions: dict[str, bool | None]) -> float:
    if not conditions:
        return 0.0
    return 100.0 * sum(passed is True for passed in conditions.values()) / len(conditions)


def _number(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _signed_number(value: Any) -> float | None:
    return _number(value)


def _at_least(value: Any, threshold: float) -> bool | None:
    number = _number(value)
    return number >= threshold if number is not None else None


def _fresh(evidence: dict[str, Any], max_age_seconds: int) -> bool | None:
    age = _number(evidence.get("data_age_seconds"))
    if age is None:
        return None
    return 0 <= age <= max_age_seconds


def _observed_true(evidence: dict[str, Any], key: str) -> bool | None:
    value = evidence.get(key)
    return value if isinstance(value, bool) else None


def _buy_pressure(metrics: dict[str, Any], minimum_ratio: float) -> bool | None:
    ratio = _number(metrics.get("buy_sell_ratio"))
    if ratio is not None:
        return ratio >= minimum_ratio
    share = _number(metrics.get("buy_transaction_fraction"))
    if share is None:
        return None
    return share >= minimum_ratio / (1 + minimum_ratio)


def _curve_verified(curve: dict[str, Any]) -> bool | None:
    if curve.get("status") != "observed":
        return None
    required = (
        curve.get("account_owner_verified"),
        curve.get("account_discriminator_verified"),
        curve.get("mint_supply_crosscheck") == "exact_match"
        if curve.get("mint_supply_crosscheck") is not None
        else None,
    )
    if any(value is None for value in required):
        return None
    return all(value is True for value in required)
