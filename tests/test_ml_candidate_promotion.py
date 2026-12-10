import polars as pl

from tools.ml_experiment import book, promotion_gate, uniform


def test_candidate_promotion_fails_closed_without_verified_sellability():
    simulated_book = {
        "attempts": 130,
        "completed_exits": 130,
        "profit_factor": 1.8,
        "net_sol": 0.10,
        "max_drawdown": 0.12,
    }
    months = [
        {"period": "2026-08", "completed_exits": 60, "net_sol": 0.05},
        {"period": "2026-09", "completed_exits": 70, "net_sol": 0.05},
    ]
    decision = promotion_gate(simulated_book, months, verified_sellability=False)
    assert decision["qualified"] is False
    assert decision["status"] == "rejected"
    assert "token_specific_sellability_not_verified" in decision["reasons"]


def test_attempted_or_stress_filled_rows_do_not_count_as_completed_exits():
    decision = promotion_gate(
        {"attempts": 500, "profit_factor": 2.0, "net_sol": 1.0, "max_drawdown": 0.05},
        [
            {"period": "2026-08", "attempts": 250, "net_sol": 0.5},
            {"period": "2026-09", "attempts": 250, "net_sol": 0.5},
        ],
        verified_sellability=True,
    )
    assert decision["qualified"] is False
    assert "fewer_than_100_independent_completed_simulations" in decision["reasons"]
    assert "fewer_than_two_positive_independent_months" in decision["reasons"]


def _market_row(mint, exit_reserve=10.0):
    return pl.DataFrame(
        {
            "mint": [mint],
            "t": [1_000.0],
            "p2": [0.01],
            "v2": [100.0],
            "r2": [10.0],
            "p4": [0.02],
            "v4": [100.0],
            "r4": [exit_reserve],
        }
    )


def test_only_reserve_sufficient_marked_exit_counts_as_completed():
    successful_mint = next(
        f"good-{i}"
        for i in range(10_000)
        if uniform(f"good-{i}", "entry-stress") >= 0.10
        and uniform(f"good-{i}", "exit-stress") >= 0.10
    )
    completed = book(_market_row(successful_mint), [True], 4, 1.0)
    unavailable = book(_market_row(successful_mint, exit_reserve=0.001), [True], 4, 1.0)
    assert completed["attempts"] == 1
    assert completed["completed_exits"] == 1
    assert completed["unavailable_exits"] == 0
    assert unavailable["attempts"] == 1
    assert unavailable["completed_exits"] == 0
    assert unavailable["unavailable_exits"] == 1


def test_modeled_failed_entry_does_not_count_as_completed_exit():
    failed_mint = next(
        f"failed-{i}" for i in range(10_000) if uniform(f"failed-{i}", "entry-stress") < 0.10
    )
    result = book(_market_row(failed_mint), [True], 4, 1.0)
    assert result["unfilled_entries"] == 1
    assert result["completed_exits"] == 0


def test_candidate_promotion_requires_sample_profit_factor_drawdown_and_periods():
    decision = promotion_gate(
        {"attempts": 99, "profit_factor": 1.2, "net_sol": -0.01, "max_drawdown": 0.30},
        [{"period": "2026-08", "attempts": 99, "net_sol": -0.01}],
        verified_sellability=False,
    )
    assert decision["qualified"] is False
    assert {
        "fewer_than_100_independent_completed_simulations",
        "profit_factor_below_1_5_or_unavailable",
        "non_positive_net_simulated_result",
        "drawdown_exceeds_20_percent_or_unavailable",
        "fewer_than_two_positive_independent_months",
        "token_specific_sellability_not_verified",
    } <= set(decision["reasons"])
