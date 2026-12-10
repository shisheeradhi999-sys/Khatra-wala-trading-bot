from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import JSON


def utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass


class Token(Base):
    __tablename__ = "tokens"
    __table_args__ = (
        Index("ix_tokens_last_event_at", "last_event_at"),
        Index("ix_tokens_score_last_event", "score", "last_event_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    mint: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    symbol: Mapped[str | None] = mapped_column(String(32), nullable=True)
    creator: Mapped[str | None] = mapped_column(String(64), index=True, nullable=True)
    metadata_uri: Mapped[str | None] = mapped_column(Text, nullable=True)
    bonding_curve_address: Mapped[str | None] = mapped_column(String(64), nullable=True)
    pool: Mapped[str | None] = mapped_column(String(32), nullable=True)
    pool_address: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    source_created_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    migration_observed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )
    last_event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    migrated: Mapped[bool] = mapped_column(Boolean, default=False)
    market_cap_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    market_cap_observed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    liquidity_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    liquidity_observed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    buy_count: Mapped[int] = mapped_column(Integer, default=0)
    sell_count: Mapped[int] = mapped_column(Integer, default=0)
    unique_buyers: Mapped[int] = mapped_column(Integer, default=0)
    buyer_wallets: Mapped[list[str]] = mapped_column(JSON, default=list)
    last_trade_price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    score: Mapped[float] = mapped_column(Float, default=0)
    risk_state: Mapped[str] = mapped_column(String(24), default="unknown")
    risk_evidence: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(24), default="discovered")


class ChainEvent(Base):
    __tablename__ = "chain_events"
    __table_args__ = (Index("ix_chain_events_observed_id", "observed_at", "id"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    fingerprint: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    mint: Mapped[str | None] = mapped_column(String(64), index=True, nullable=True)
    event_type: Mapped[str] = mapped_column(String(32), index=True)
    signature: Mapped[str | None] = mapped_column(String(128), nullable=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class TokenObservation(Base):
    """Normalized source observation; null confidence means uncalibrated assertion."""

    __tablename__ = "token_observations"
    __table_args__ = (
        UniqueConstraint("event_fingerprint", name="uq_token_observation_fingerprint"),
        Index("ix_token_observation_mint_time", "mint", "observed_at"),
        Index("ix_token_observation_time_id", "observed_at", "id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    mint: Mapped[str] = mapped_column(String(64), index=True)
    event_fingerprint: Mapped[str] = mapped_column(String(128))
    source: Mapped[str] = mapped_column(String(128))
    event_type: Mapped[str] = mapped_column(String(32), index=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    source_timestamp: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    source_timestamp_field: Mapped[str | None] = mapped_column(String(64), nullable=True)
    verification: Mapped[str] = mapped_column(String(32), default="source_observed")
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
    confidence_basis: Mapped[str] = mapped_column(
        Text, default="No independently calibrated confidence score is available."
    )
    field_status: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    observed_values: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    derived_metrics: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    risk_evidence: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)


class KillEntity(Base):
    __tablename__ = "kill_entities"
    __table_args__ = (Index("ix_kill_kind_value", "entity_type", "entity_value"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    entity_type: Mapped[str] = mapped_column(String(32))
    entity_value: Mapped[str] = mapped_column(String(128))
    reason: Mapped[str] = mapped_column(Text)
    evidence: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    confidence: Mapped[float] = mapped_column(Float)
    source: Mapped[str] = mapped_column(String(128))
    review_status: Mapped[str] = mapped_column(String(24), default="pending")
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    manual_override: Mapped[bool] = mapped_column(Boolean, default=False)
    override_note: Mapped[str | None] = mapped_column(Text, nullable=True)


class KillReviewAudit(Base):
    __tablename__ = "kill_review_audit"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    entity_id: Mapped[int] = mapped_column(Integer, index=True)
    action: Mapped[str] = mapped_column(String(24))
    previous_status: Mapped[str | None] = mapped_column(String(24), nullable=True)
    new_status: Mapped[str | None] = mapped_column(String(24), nullable=True)
    reviewer: Mapped[str] = mapped_column(String(64), default="authenticated_api_control")
    note: Mapped[str | None] = mapped_column(Text, nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Position(Base):
    __tablename__ = "positions"
    __table_args__ = (Index("ix_positions_mode_state_closed", "mode", "state", "closed_at"),)

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    mint: Mapped[str] = mapped_column(String(64), index=True)
    strategy_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    mode: Mapped[str] = mapped_column(String(16), default="paper")
    state: Mapped[str] = mapped_column(String(16), default="open", index=True)
    entry_cost_sol: Mapped[float] = mapped_column(Float)
    remaining_cost_basis_sol: Mapped[float] = mapped_column(Float, default=0)
    token_amount: Mapped[float] = mapped_column(Float, default=0)
    remaining_token_amount: Mapped[float] = mapped_column(Float, default=0)
    entry_liquidity_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    partial_take_profit_done: Mapped[bool] = mapped_column(Boolean, default=False)
    entry_price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    mark_price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    peak_price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    realized_pnl_sol: Mapped[float] = mapped_column(Float, default=0)
    unrealized_pnl_sol: Mapped[float] = mapped_column(Float, default=0)
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    exit_reason: Mapped[str | None] = mapped_column(Text, nullable=True)


class PortfolioLedger(Base):
    __tablename__ = "portfolio_ledger"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    mode: Mapped[str] = mapped_column(String(16), default="paper")
    event_type: Mapped[str] = mapped_column(String(32))
    amount_sol: Mapped[float] = mapped_column(Float)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, index=True
    )
    details: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class TradeOrder(Base):
    __tablename__ = "trade_orders"
    __table_args__ = (Index("ix_trade_orders_mode_requested", "mode", "requested_at"),)

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    mint: Mapped[str] = mapped_column(String(64), index=True)
    side: Mapped[str] = mapped_column(String(8))
    mode: Mapped[str] = mapped_column(String(16))
    status: Mapped[str] = mapped_column(String(16), index=True)
    amount: Mapped[str] = mapped_column(String(64))
    signature: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_type: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    details: Mapped[dict[str, Any]] = mapped_column("metadata", JSON, default=dict)


class PositionFill(Base):
    """A confirmed paper exit fill used for daily P/L reconciliation."""

    __tablename__ = "position_fills"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    order_id: Mapped[str] = mapped_column(String(36), unique=True, index=True)
    position_id: Mapped[str] = mapped_column(String(36), index=True)
    mint: Mapped[str] = mapped_column(String(64), index=True)
    quantity: Mapped[float] = mapped_column(Float)
    proceeds_sol: Mapped[float] = mapped_column(Float)
    allocated_cost_basis_sol: Mapped[float] = mapped_column(Float)
    realized_pnl_sol: Mapped[float] = mapped_column(Float)
    fees_sol: Mapped[float] = mapped_column(Float, default=0)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, index=True
    )


class TrackedWallet(Base):
    __tablename__ = "tracked_wallets"

    address: Mapped[str] = mapped_column(String(64), primary_key=True)
    discovery_source: Mapped[str] = mapped_column(
        String(48), default="manual", server_default="manual"
    )
    discovery_evidence: Mapped[dict[str, Any]] = mapped_column(
        JSON, default=dict, server_default="{}"
    )
    discovered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_polled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    watch_enabled: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    removed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    realized_pnl_sol: Mapped[float] = mapped_column(Float, default=0)
    gross_profit_sol: Mapped[float] = mapped_column(Float, default=0)
    gross_loss_sol: Mapped[float] = mapped_column(Float, default=0)
    realized_peak_sol: Mapped[float] = mapped_column(Float, default=0)
    observed_max_drawdown_sol: Mapped[float] = mapped_column(Float, default=0)
    total_holding_seconds: Mapped[float] = mapped_column(Float, default=0)
    holding_trade_count: Mapped[int] = mapped_column(Integer, default=0)
    entry_market_cap_sum_sol: Mapped[float] = mapped_column(Float, default=0)
    entry_market_cap_count: Mapped[int] = mapped_column(Integer, default=0)
    wins: Mapped[int] = mapped_column(Integer, default=0)
    losses: Mapped[int] = mapped_column(Integer, default=0)
    buy_count: Mapped[int] = mapped_column(Integer, default=0)
    sell_count: Mapped[int] = mapped_column(Integer, default=0)
    estimated_fees_sol: Mapped[float] = mapped_column(Float, default=0)
    closed_trades: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    open_lots: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class SystemState(Base):
    __tablename__ = "system_state"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(Text)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )


class DeveloperEvidence(Base):
    __tablename__ = "developer_evidence"
    __table_args__ = (UniqueConstraint("creator", "evidence_key", name="uq_creator_evidence"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    creator: Mapped[str] = mapped_column(String(64), index=True)
    evidence_key: Mapped[str] = mapped_column(String(128))
    category: Mapped[str] = mapped_column(String(48))
    summary: Mapped[str] = mapped_column(Text)
    source: Mapped[str] = mapped_column(String(128))
    confidence: Mapped[float] = mapped_column(Float)
    supporting_evidence: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class WalletAssociation(Base):
    __tablename__ = "wallet_associations"
    __table_args__ = (UniqueConstraint("wallet_a", "wallet_b", name="uq_wallet_association_pair"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    wallet_a: Mapped[str] = mapped_column(String(64), index=True)
    wallet_b: Mapped[str] = mapped_column(String(64), index=True)
    co_trade_count: Mapped[int] = mapped_column(Integer, default=0)
    shared_mints: Mapped[list[str]] = mapped_column(JSON, default=list)
    same_slot_count: Mapped[int] = mapped_column(Integer, default=0)
    confidence: Mapped[float] = mapped_column(Float, default=0.0)
    last_observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ShadowResearchEpisode(Base):
    """A hypothetical, non-portfolio research entry anchored to observed data."""

    __tablename__ = "shadow_research_episodes"
    __table_args__ = (
        UniqueConstraint("fingerprint", name="uq_shadow_research_episode_fingerprint"),
        Index("ix_shadow_research_episode_mode_created", "observation_mode", "created_at"),
        Index("ix_shadow_research_episode_mint_strategy", "mint", "strategy_id"),
        Index(
            "ix_shadow_research_episode_mode_kind_created",
            "observation_mode",
            "episode_kind",
            "created_at",
        ),
        Index("ix_shadow_research_episode_created", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    fingerprint: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    mint: Mapped[str] = mapped_column(String(64), index=True)
    strategy_id: Mapped[str] = mapped_column(String(64), index=True)
    episode_kind: Mapped[str] = mapped_column(String(32), default="strategy_signal")
    observation_mode: Mapped[str] = mapped_column(String(24), default="forward_live", index=True)
    discovered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    signal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    anchor_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    anchor_source: Mapped[str | None] = mapped_column(String(128), nullable=True)
    anchor_price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    anchor_liquidity_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    strategy_signal: Mapped[bool] = mapped_column(Boolean, default=False)
    strict_entry_eligible: Mapped[bool] = mapped_column(Boolean, default=False)
    strict_blockers: Mapped[list[str]] = mapped_column(JSON, default=list)
    risk_facts: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    capability_gaps: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    features: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    execution_assumptions: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    state: Mapped[str] = mapped_column(String(24), default="awaiting_price", index=True)
    last_probe_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_market_status: Mapped[str | None] = mapped_column(String(48), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ShadowResearchMark(Base):
    """Actual time-stamped market observation used only by shadow research."""

    __tablename__ = "shadow_research_marks"
    __table_args__ = (
        UniqueConstraint("fingerprint", name="uq_shadow_research_mark_fingerprint"),
        Index("ix_shadow_research_mark_episode_time", "episode_id", "observed_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    fingerprint: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    episode_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("shadow_research_episodes.id", ondelete="CASCADE"), index=True
    )
    source: Mapped[str] = mapped_column(String(128))
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    price_sol: Mapped[float] = mapped_column(Float)
    liquidity_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    drawdown_from_peak_fraction: Mapped[float | None] = mapped_column(Float, nullable=True)
    max_drawdown_fraction: Mapped[float | None] = mapped_column(Float, nullable=True)
    evidence: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class ShadowResearchOutcome(Base):
    """A bounded post-anchor horizon outcome; never an order or portfolio fill."""

    __tablename__ = "shadow_research_outcomes"
    __table_args__ = (
        UniqueConstraint("episode_id", "horizon_minutes", name="uq_shadow_research_horizon"),
        Index("ix_shadow_research_outcome_status_target", "status", "target_at"),
        Index(
            "ix_shadow_research_outcome_status_horizon_episode",
            "status",
            "horizon_minutes",
            "episode_id",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    episode_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("shadow_research_episodes.id", ondelete="CASCADE"), index=True
    )
    horizon_minutes: Mapped[int] = mapped_column(Integer)
    target_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    status: Mapped[str] = mapped_column(String(24), default="pending", index=True)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    source: Mapped[str | None] = mapped_column(String(128), nullable=True)
    price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    liquidity_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    liquidity_change_fraction: Mapped[float | None] = mapped_column(Float, nullable=True)
    gross_return_fraction: Mapped[float | None] = mapped_column(Float, nullable=True)
    estimated_net_return_fraction: Mapped[float | None] = mapped_column(Float, nullable=True)
    drawdown_from_peak_fraction: Mapped[float | None] = mapped_column(Float, nullable=True)
    max_drawdown_fraction: Mapped[float | None] = mapped_column(Float, nullable=True)
    estimated_fees_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    estimated_slippage_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    estimated_price_impact_bps: Mapped[float | None] = mapped_column(Float, nullable=True)
    exit_feasibility: Mapped[str] = mapped_column(String(48), default="unknown")
    executable_sellability_verified: Mapped[bool] = mapped_column(Boolean, default=False)
    missing_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    evidence: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class ResearchPortfolioAccount(Base):
    """Persistent, isolated paper-research capital scenario; never a wallet balance."""

    __tablename__ = "research_portfolio_accounts"

    portfolio_id: Mapped[str] = mapped_column(String(8), primary_key=True)
    starting_balance_sol: Mapped[float] = mapped_column(Float)
    available_balance_sol: Mapped[float] = mapped_column(Float)
    reserved_balance_sol: Mapped[float] = mapped_column(Float, default=0.0)
    realized_pnl_sol: Mapped[float] = mapped_column(Float, default=0.0)
    unrealized_pnl_sol: Mapped[float | None] = mapped_column(Float, nullable=True, default=0.0)
    peak_equity_sol: Mapped[float] = mapped_column(Float)
    max_drawdown_sol: Mapped[float] = mapped_column(Float, default=0.0)
    consecutive_losses: Mapped[int] = mapped_column(Integer, default=0)
    limits: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )


class ResearchPortfolioPosition(Base):
    """A hypothetical position in an isolated experimental book, never an order."""

    __tablename__ = "research_portfolio_positions"
    __table_args__ = (
        UniqueConstraint(
            "portfolio_id", "source_position_id", name="uq_research_portfolio_source_position"
        ),
        Index("ix_research_portfolio_position_state", "portfolio_id", "state"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    portfolio_id: Mapped[str] = mapped_column(
        String(8), ForeignKey("research_portfolio_accounts.portfolio_id"), index=True
    )
    source_position_id: Mapped[str] = mapped_column(String(36), index=True)
    mint: Mapped[str] = mapped_column(String(64), index=True)
    strategy_id: Mapped[str] = mapped_column(String(64))
    state: Mapped[str] = mapped_column(String(16), default="open", index=True)
    principal_sol: Mapped[float] = mapped_column(Float)
    remaining_principal_sol: Mapped[float] = mapped_column(Float)
    entry_fees_sol: Mapped[float] = mapped_column(Float)
    entry_price_sol: Mapped[float] = mapped_column(Float)
    quantity: Mapped[float] = mapped_column(Float)
    remaining_quantity: Mapped[float] = mapped_column(Float)
    cost_basis_sol: Mapped[float] = mapped_column(Float)
    remaining_cost_basis_sol: Mapped[float] = mapped_column(Float)
    realized_pnl_sol: Mapped[float] = mapped_column(Float, default=0.0)
    mark_price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    mark_liquidation_value_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    entry_liquidity_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    peak_price_sol: Mapped[float | None] = mapped_column(Float, nullable=True)
    partial_exit_done: Mapped[bool] = mapped_column(Boolean, default=False)
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    exit_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    evidence: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)


class ResearchPortfolioLedger(Base):
    """Append-only cash and fee records for each isolated research portfolio."""

    __tablename__ = "research_portfolio_ledger"
    __table_args__ = (
        UniqueConstraint(
            "portfolio_id", "idempotency_key", name="uq_research_portfolio_ledger_idempotency"
        ),
        Index("ix_research_portfolio_ledger_time", "portfolio_id", "occurred_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    portfolio_id: Mapped[str] = mapped_column(
        String(8), ForeignKey("research_portfolio_accounts.portfolio_id"), index=True
    )
    idempotency_key: Mapped[str] = mapped_column(String(160))
    event_type: Mapped[str] = mapped_column(String(32))
    amount_sol: Mapped[float] = mapped_column(Float)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    details: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
