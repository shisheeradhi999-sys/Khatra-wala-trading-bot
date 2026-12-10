from __future__ import annotations

import duckdb
import pytest

from haise_hunter.quant_research_protocols import (
    PROTOCOLS,
    launch_rug_target,
    order_flow_data_status,
    position_return_after_round_trip_cost,
    protocol_sha256,
)
from tools import run_preregistered_quant_research as quant_research


def test_five_preregistered_hypotheses_are_unique_and_research_only() -> None:
    identifiers = [protocol.protocol_id for protocol in PROTOCOLS]
    assert len(identifiers) == 5
    assert len(set(identifiers)) == 5
    assert all(protocol.parameters for protocol in PROTOCOLS)
    assert protocol_sha256() == protocol_sha256()
    h1 = next(protocol for protocol in PROTOCOLS if protocol.protocol_id.startswith("H1_"))
    assert "CC-BY-NC-SA-4.0" in " ".join(h1.prohibited_inferences)


def test_round_trip_cost_formula_charges_both_legs_exactly() -> None:
    assert position_return_after_round_trip_cost(1.0, 0) == pytest.approx(0)
    assert position_return_after_round_trip_cost(1.0, 100) == pytest.approx((0.99**2) - 1)
    assert position_return_after_round_trip_cost(1.25, 100) == pytest.approx((0.99**2) * 1.25 - 1)


@pytest.mark.parametrize(
    ("rugged", "rug_time", "feature_age", "expected"),
    [
        (None, None, 8.0, None),
        (1, None, 8.0, None),
        (1, 7.0, 8.0, None),
        (0, None, 8.0, False),
        (1, 300.0, 8.0, True),
        (1, 309.0, 8.0, False),
        (1, 9.0, 11.0, None),
    ],
)
def test_post_feature_rug_label_keeps_unavailable_outcomes_unknown(
    rugged: int | None,
    rug_time: float | None,
    feature_age: float | None,
    expected: bool | None,
) -> None:
    assert (
        launch_rug_target(
            rugged=rugged,
            rug_time_seconds=rug_time,
            feature_age_seconds=feature_age,
        )
        is expected
    )


def test_hypotheses_do_not_claim_sellability_or_executable_performance() -> None:
    for protocol in PROTOCOLS:
        terms = " ".join(protocol.prohibited_inferences).lower()
        if protocol.protocol_id.startswith("H2_"):
            assert "execution" in terms
        elif protocol.protocol_id.startswith("H3_"):
            assert "sellability" in terms
        elif protocol.protocol_id.startswith("H5_"):
            assert "pool-level liquidity paths" in terms


def test_missing_sell_flow_blocks_imbalance_instead_of_treating_null_as_zero() -> None:
    result = order_flow_data_status(
        entry_state_count=63_175,
        buy_flow_count=63_134,
        sell_flow_count=0,
        both_flow_count=0,
    )
    assert result == {
        "entry_state_count": 63_175,
        "buy_flow_observed_count": 63_134,
        "sell_flow_observed_count": 0,
        "both_flow_observed_count": 0,
        "imbalance_evaluable_count": 0,
        "status": "blocked_missing_buy_or_sell_flow",
    }


def test_order_flow_becomes_evaluable_only_with_observed_both_sides() -> None:
    assert (
        order_flow_data_status(
            entry_state_count=100,
            buy_flow_count=95,
            sell_flow_count=70,
            both_flow_count=65,
        )["imbalance_evaluable_count"]
        == 65
    )


def test_funding_windows_are_inclusive_contiguous_and_non_overlapping() -> None:
    windows = quant_research.funding_query_windows(17, 17 + 10 * 86_400_000 - 1, chunk_days=4)
    assert len(windows) == 3
    assert windows[0][0] == 17
    assert windows[-1][1] == 17 + 10 * 86_400_000 - 1
    assert all(windows[index][1] + 1 == windows[index + 1][0] for index in range(len(windows) - 1))
    assert sum(end - start + 1 for start, end in windows) == 10 * 86_400_000


@pytest.mark.parametrize(
    ("start_ms", "end_ms", "chunk_days"),
    [(-1, 0, 1), (5, 4, 1), (0, 1, 0)],
)
def test_funding_windows_reject_invalid_bounds(start_ms: int, end_ms: int, chunk_days: int) -> None:
    with pytest.raises(ValueError):
        quant_research.funding_query_windows(start_ms, end_ms, chunk_days=chunk_days)


def test_h3_evaluator_stops_before_outcomes_when_sell_flow_is_missing(
    tmp_path, monkeypatch
) -> None:
    feature_dir = tmp_path / "ml_lab"
    feature_dir.mkdir()
    parquet_path = feature_dir / "pumpfun_v2_features_marks_v2.parquet"
    safe_path = str(parquet_path).replace("'", "''")
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (61.0, 1.0, NULL::DOUBLE),
                    (62.0, 2.0, NULL::DOUBLE),
                    (59.0, 1.0, 0.1)
                ) AS rows(entry_age_s, buy_volume_sol_60, sell_volume_sol_60)
            ) TO '{safe_path}' (FORMAT PARQUET)
            """
        )
    finally:
        connection.close()
    monkeypatch.setattr(quant_research, "LAB", feature_dir)
    db = quant_research._db()
    try:
        result = quant_research.evaluate_h3(db)
    finally:
        db.close()
    assert result["status"] == "blocked_missing_required_data"
    assert result["data_coverage"]["entry_state_count"] == 2
    assert result["data_coverage"]["buy_flow_observed_count"] == 2
    assert result["data_coverage"]["sell_flow_observed_count"] == 0
    assert result["strategy_metrics"] is None
    assert result["holdout_evaluated"] is False
