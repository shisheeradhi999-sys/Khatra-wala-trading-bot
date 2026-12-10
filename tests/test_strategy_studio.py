from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.backtesting import HistoricalBacktester, HistoricalSnapshot
from haise_hunter.config import Settings
from haise_hunter.models import Base
from haise_hunter.research_workers import evaluate_research_workers
from haise_hunter.strategy_studio import (
    _matched_random_signals,
    parse_hypothesis_text,
    run_independent_replay,
    validate_conditions,
)


def _snapshot(at: datetime, price: float, buyer_growth: float = 0) -> HistoricalSnapshot:
    return HistoricalSnapshot(
        mint="research-mint",
        observed_at=at,
        price_sol=price,
        metrics={
            "recent_unique_buyer_growth": buyer_growth,
            "data_age_seconds": 0,
            "liquidity_sol": 100,
            "liquidity_data_age_seconds": 0,
        },
    )


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "_env_file": None,
        "initial_portfolio_sol": 0.3,
        "max_position_sol": 0.05,
        "paper_failure_rate": 0,
        "paper_slippage_bps": 100,
        "estimated_swap_fee_bps": 50,
        "estimated_network_fee_sol": 0.00002,
        "trade_priority_fee_sol": 0.00001,
    }
    values.update(overrides)
    return Settings(**values)


def test_restricted_phrase_parser_explains_limits_and_does_not_generate_code() -> None:
    parsed = parse_hypothesis_text(
        "Investigate whether independent buyer growth with increasing liquidity predicts returns"
    )

    assert parsed["ready_to_register"] is True
    assert {item["feature"] for item in parsed["suggestions"]} == {
        "recent_unique_buyer_growth",
        "liquidity_change_fraction",
    }
    assert any("does not prove" in item for item in parsed["warnings"])
    assert "code" in parsed["parser"]


def test_condition_schema_rejects_unknown_features_duplicate_and_nonfinite_thresholds() -> None:
    assert validate_conditions([{"feature": "raw_code", "operator": "gte", "threshold": 1}])
    assert validate_conditions(
        [
            {"feature": "liquidity_sol", "operator": "gte", "threshold": 1},
            {"feature": "liquidity_sol", "operator": "gte", "threshold": 2},
        ]
    )
    assert validate_conditions(
        [{"feature": "liquidity_sol", "operator": "gte", "threshold": float("nan")}]
    )
    assert validate_conditions([{"feature": "liquidity_sol", "operator": "eq", "threshold": 1}])


def test_independent_replay_charges_costs_and_records_observed_gap_exit() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [
        _snapshot(start, 1.0),
        _snapshot(start + timedelta(seconds=10), 1.02),
        _snapshot(start + timedelta(seconds=20), 1.01),
        _snapshot(start + timedelta(seconds=30), 1.0, 5),
        _snapshot(start + timedelta(seconds=60), 1.6, 6),
    ]
    result = run_independent_replay(
        rows,
        conditions=[{"feature": "recent_unique_buyer_growth", "operator": "gte", "threshold": 5}],
        max_holding_seconds=300,
        stop_loss_fraction=0.25,
        take_profit_fraction=0.5,
        trailing_stop_fraction=None,
        liquidity_drop_exit_fraction=0.4,
        settings=_settings(),
        seed="deterministic-test",
    )

    oos = result["out_of_sample"]
    assert result["engine"] == "independent_studio_accounting_v1"
    assert oos["closed_mark_trades"] == 1
    assert oos["trade_examples"][0]["exit_reasons"] == ["take_profit"]
    assert oos["fees_and_network_cost_sol"] > 0
    assert oos["estimated_slippage_cost_sol"] > 0
    assert oos["return_basis"].startswith("hypothetical")
    assert result["no_trade_baseline"]["net_pnl_sol"] == 0


def test_independent_accounting_cross_checks_primary_simulator_on_controlled_path() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    settings = _settings(
        max_open_exposure_sol=0.1,
        stop_loss_fraction=0.25,
        partial_take_profit_fraction=0.5,
        take_profit_fraction=0.5,
        max_holding_seconds=300,
        min_liquidity_sol=5,
        strategy_continuation_min_trades_5m=10,
        min_buy_sell_ratio=1.3,
        strategy_continuation_min_price_change=0.02,
        estimated_network_fee_sol=0,
        trade_priority_fee_sol=0,
    )
    rows = [
        HistoricalSnapshot(
            mint="cross-check-mint",
            observed_at=start + timedelta(seconds=index * 30),
            price_sol=price,
            metrics={
                "data_age_seconds": 0,
                "liquidity_data_age_seconds": 0,
                "liquidity_sol": 100_000_000,
                "market_cap_sol": 100,
                "window_trade_count": 10,
                "buy_sell_ratio": 2,
                "price_change_fraction": 0.05,
            },
            risk_evidence={"verified": True},
            migrated=True,
        )
        for index, price in enumerate([1, 1, 1, 1, 1.6, 1.6])
    ]
    primary = HistoricalBacktester(settings).run(rows)["strategies"]["momentum_heuristic"][
        "all_observations"
    ]
    independent = run_independent_replay(
        rows,
        conditions=[{"feature": "window_trade_count", "operator": "gte", "threshold": 10}],
        max_holding_seconds=300,
        stop_loss_fraction=0.25,
        take_profit_fraction=0.5,
        trailing_stop_fraction=None,
        liquidity_drop_exit_fraction=0.4,
        settings=settings,
        seed="independent-cross-check",
    )["all_observations"]
    assert primary["closed_trades"] == independent["closed_mark_trades"] == 1
    assert primary["net_realized_pnl_sol"] == pytest.approx(independent["net_pnl_sol"], abs=0.00001)
    assert primary["net_realized_pnl_sol"] > 0


def test_stop_exit_uses_observed_gap_price_instead_of_requested_stop_price() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [
        _snapshot(start, 1.0),
        _snapshot(start + timedelta(seconds=10), 1.0),
        _snapshot(start + timedelta(seconds=20), 1.0),
        _snapshot(start + timedelta(seconds=30), 1.0, 5),
        _snapshot(start + timedelta(seconds=40), 0.5, 5),
    ]
    result = run_independent_replay(
        rows,
        conditions=[{"feature": "recent_unique_buyer_growth", "operator": "gte", "threshold": 5}],
        max_holding_seconds=300,
        stop_loss_fraction=0.25,
        take_profit_fraction=0.5,
        trailing_stop_fraction=None,
        liquidity_drop_exit_fraction=0.4,
        settings=_settings(),
        seed="gap-exit",
    )
    trade = result["all_observations"]["trade_examples"][0]
    assert trade["exit_reasons"] == ["stop_loss_observed_gap_mark"]
    assert trade["net_return_on_cost"] < -0.25


def test_replay_does_not_enter_or_claim_a_mark_when_entry_or_exit_data_are_stale() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [
        _snapshot(start, 1.0),
        _snapshot(start + timedelta(seconds=10), 1.0),
        _snapshot(start + timedelta(seconds=20), 1.0),
        _snapshot(start + timedelta(seconds=30), 1.0, 5),
    ]
    rows[-1].metrics["data_age_seconds"] = 999
    result = run_independent_replay(
        rows,
        conditions=[{"feature": "recent_unique_buyer_growth", "operator": "gte", "threshold": 5}],
        max_holding_seconds=60,
        stop_loss_fraction=0.25,
        take_profit_fraction=0.5,
        trailing_stop_fraction=None,
        liquidity_drop_exit_fraction=0.4,
        settings=_settings(max_market_data_age_s=90),
        seed="stale-test",
    )

    assert result["all_observations"]["closed_mark_trades"] == 0
    assert result["all_observations"]["execution_rejections"]["entry_price_missing_or_stale"] == 1
    assert result["all_observations"]["unrealized_mark_pnl_sol"] is None


def test_failed_entry_is_reproducible_and_charged_only_network_cost() -> None:
    at = datetime(2026, 1, 1, tzinfo=UTC)
    result = run_independent_replay(
        [_snapshot(at + timedelta(seconds=i), 1.0, 5 if i == 3 else 0) for i in range(4)],
        conditions=[{"feature": "recent_unique_buyer_growth", "operator": "gte", "threshold": 5}],
        max_holding_seconds=60,
        stop_loss_fraction=0.25,
        take_profit_fraction=0.5,
        trailing_stop_fraction=None,
        liquidity_drop_exit_fraction=0.4,
        settings=_settings(paper_failure_rate=1.0),
        seed="always-fail",
    )

    replay = result["all_observations"]
    assert replay["failed_entries"] == 1
    assert replay["closed_mark_trades"] == 0
    assert replay["failed_transaction_cost_sol"] == pytest.approx(0.00003)
    assert replay["fees_and_network_cost_sol"] == pytest.approx(0.00003)


def test_matched_random_baseline_never_samples_after_its_decision_time() -> None:
    start = datetime(2026, 1, 1, 12, tzinfo=UTC)
    rows = [
        SimpleNamespace(
            observed_at=start + timedelta(minutes=i),
            mint=f"m{i}",
            migrated=True,
            metrics={"liquidity_sol": 10, "price_change_fraction": 0.05},
        )
        for i in range(5)
    ]
    selected = _matched_random_signals(rows, [rows[3]], "seed")
    assert len(selected) == 1
    assert selected[0].observed_at <= rows[3].observed_at
    assert selected[0].mint != rows[3].mint


def test_research_workers_state_only_computed_evidence_and_reject_unqualified_runs() -> None:
    report = evaluate_research_workers(
        {
            "hypotheses": [{"id": "h1"}],
            "experiments": [],
            "observation_count": 25,
            "distinct_observation_days": 2,
            "wallet_watchlist": [],
            "wallet_associations": [],
            "capabilities": [
                {
                    "required_for_strict_entry": True,
                    "status": "not_available_in_current_research_contract",
                }
            ],
            "portfolios": [{"portfolio_id": "A"}],
            "model_state": {"serving": {"status": "research_only"}},
        }
    )
    by_id = {item["id"]: item for item in report["workers"]}
    assert by_id["research"]["evidence"]["hypothesis_count"] == 1
    assert by_id["quantitative"]["state"] == "awaiting_completed_independent_replays"
    assert by_id["risk"]["evidence"]["unavailable_or_unverified_count"] == 1
    assert by_id["wallet_intelligence"]["state"] == "insufficient_wallet_history"


@pytest.mark.asyncio
async def test_strategy_studio_api_preregisters_once_and_persists_run(
    tmp_path, monkeypatch
) -> None:
    import httpx

    from haise_hunter import api

    database = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'studio.db').as_posix()}")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)

    async def override_get_session():
        async with factory() as session:
            yield session

    monkeypatch.setitem(api.app.dependency_overrides, api.get_session, override_get_session)
    monkeypatch.setitem(api.app.dependency_overrides, api.require_control_token, lambda: None)
    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        parsed = await client.post(
            "/research/strategy-studio/parse",
            json={"statement": "Study whether increasing volume acceleration predicts net returns"},
        )
        registered = await client.post(
            "/research/strategy-studio/hypotheses",
            json={
                "name": "Observed volume acceleration",
                "statement": "Test higher volume acceleration against later net outcomes.",
                "conditions": [
                    {"feature": "volume_acceleration_ratio", "operator": "gte", "threshold": 1.5}
                ],
            },
        )
        hypothesis = registered.json()
        listed = await client.get("/research/strategy-studio/hypotheses")
        run = await client.post(f"/research/strategy-studio/hypotheses/{hypothesis['id']}/run")
        repeated = await client.post(f"/research/strategy-studio/hypotheses/{hypothesis['id']}/run")
        experiments = await client.get("/research/strategy-studio/experiments")

    assert parsed.status_code == 200
    assert parsed.json()["ready_to_register"] is True
    assert registered.status_code == 200
    assert hypothesis["status"] == "registered"
    assert listed.json()[0]["id"] == hypothesis["id"]
    assert run.status_code == 200
    assert run.json()["status"] == "completed"
    assert run.json()["result"]["source_observations"] == 0
    assert run.json()["result"]["feature_coverage"][0]["available_observations"] == 0
    assert "not executable" in run.json()["result"]["all_observations"]["return_basis"]
    assert repeated.status_code == 409
    assert experiments.json()[0]["id"] == run.json()["id"]
    await database.dispose()


@pytest.mark.asyncio
async def test_bounded_studio_sample_spans_old_history_and_keeps_recent_rows(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api
    from haise_hunter.models import TokenObservation

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'bounded-studio.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    async with factory() as session:
        session.add_all(
            [
                TokenObservation(
                    mint=f"sample-mint-{index}",
                    event_fingerprint=f"sample-fingerprint-{index}",
                    source="fixture source",
                    event_type="market_snapshot",
                    observed_at=start + timedelta(minutes=index),
                    observed_values={"status": "observed"},
                    derived_metrics={},
                    field_status={},
                )
                for index in range(8)
            ]
        )
        await session.commit()
        monkeypatch.setattr(api, "_STUDIO_OBSERVATION_LIMIT", 4)
        monkeypatch.setattr(api, "_STUDIO_RECENT_SAMPLE_FRACTION", 0.5)
        sampled, metadata = await api._strategy_studio_observation_sample(
            session, start - timedelta(days=1)
        )

    assert len(sampled) == 4
    assert [row.id for row in sampled] == [3, 6, 7, 8]
    assert metadata["total_in_requested_window"] == 8
    assert metadata["truncated"] is True
    assert metadata["sampling_method"] == "complete_recent_half_plus_systematic_older_id_sample"
    await database.dispose()


@pytest.mark.asyncio
async def test_strategy_studio_marks_inflight_replay_interrupted_after_restart(tmp_path) -> None:
    import json

    from haise_hunter.api import recover_interrupted_strategy_studio_runs
    from haise_hunter.models import SystemState

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'recover-studio.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    async with factory() as session:
        session.add_all(
            [
                SystemState(
                    key="studio_hyp_" + "a" * 32,
                    value=json.dumps({"id": "a" * 32, "status": "running", "run_ids": ["b" * 32]}),
                ),
                SystemState(
                    key="studio_exp_" + "b" * 32,
                    value=json.dumps(
                        {
                            "id": "b" * 32,
                            "hypothesis_id": "a" * 32,
                            "status": "running",
                            "started_at": datetime.now(UTC).isoformat(),
                        }
                    ),
                ),
            ]
        )
        await session.commit()
        assert await recover_interrupted_strategy_studio_runs(session) == 1
        hypothesis = await session.get(SystemState, "studio_hyp_" + "a" * 32)
        experiment = await session.get(SystemState, "studio_exp_" + "b" * 32)
        assert json.loads(hypothesis.value)["status"] == "interrupted"
        assert json.loads(experiment.value)["status"] == "interrupted"
        assert "was not rerun" in json.loads(experiment.value)["failure"]
    await database.dispose()


@pytest.mark.asyncio
async def test_strategy_studio_endpoints_remain_authenticated(tmp_path, monkeypatch) -> None:
    import httpx

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver

    monkeypatch.setattr(api.settings, "api_control_token", None)
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(tmp_path / "empty.env"))
    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        features = await client.get("/research/strategy-studio/features")
        parse = await client.post(
            "/research/strategy-studio/parse", json={"statement": "buyer growth"}
        )
        workers = await client.get("/research/agents")
    assert features.status_code == parse.status_code == workers.status_code == 503
