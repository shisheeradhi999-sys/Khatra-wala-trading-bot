import numpy as np

from tools.ml_v2_experiment import (
    _binary_metrics,
    _mark_summary,
    _top_decile_indices,
    calculate_net_return,
    chronological_split,
    exit_reserve_sufficient,
)


def _row(**overrides):
    row = {
        "entry_age_s": 61,
        "entry_x_sol": 30.0,
        "entry_y_tokens": 1_000_000_000.0,
        "entry_real_sol": 10.0,
        "entry_fee_bps": 100.0,
        "age_15m": 952,
        "x_15m": 35.0,
        "y_15m": 900_000_000.0,
        "real_15m": 36.0,
        "sell_fee_bps_15m": 200.0,
    }
    row.update(overrides)
    return row


def test_net_return_uses_both_observed_fee_rates_and_two_network_costs():
    row = _row()
    result = calculate_net_return(row, "15m", 0.05)
    assert result is not None and result > 0

    without_fees = calculate_net_return(_row(entry_fee_bps=0.0, sell_fee_bps_15m=0.0), "15m", 0.05)
    assert without_fees is not None and without_fees > result


def test_net_return_rejects_feature_leakage_stale_marks_and_unverifiable_liquidity():
    assert calculate_net_return(_row(entry_age_s=59), "15m", 0.05) is None
    assert calculate_net_return(_row(age_15m=931), "15m", 0.05) is None
    assert calculate_net_return(_row(real_15m=0.001), "15m", 0.05) is None
    assert calculate_net_return(_row(sell_fee_bps_15m=None), "15m", 0.05) is None


def test_mark_only_research_label_is_separate_from_reserve_feasibility():
    row = _row(real_15m=0.001)
    # Strict calculation keeps its fail-closed reserve requirement.
    assert calculate_net_return(row, "15m", 0.05) is None
    # Research may retain an observed, timestamp-valid curve mark for price
    # movement analysis, while separately flagging inadequate real reserves.
    mark = calculate_net_return(row, "15m", 0.05, require_exit_reserve=False)
    assert mark is not None
    assert exit_reserve_sufficient(row, "15m", 0.05) is False


def test_reserve_feasibility_is_unknown_when_real_reserve_is_missing():
    assert exit_reserve_sufficient(_row(real_15m=None), "15m", 0.05) is None


def test_buy_fee_proxy_is_opt_in_and_stress_reduces_hypothetical_return():
    row = _row(sell_fee_bps_15m=None)
    assert calculate_net_return(row, "15m", 0.05) is None
    baseline = calculate_net_return(row, "15m", 0.05, allow_fee_proxy=True)
    stress = calculate_net_return(row, "15m", 0.05, allow_fee_proxy=True, sell_fee_stress_bps=200)
    assert baseline is not None and stress is not None
    assert stress < baseline


def test_observed_transaction_fee_proxy_takes_precedence_over_buy_fee_proxy():
    row = _row(sell_fee_bps_15m=None, fee_proxy_bps_15m=300.0)
    transaction_proxy = calculate_net_return(row, "15m", 0.05, allow_fee_proxy=True)
    buy_proxy = calculate_net_return(_row(sell_fee_bps_15m=None), "15m", 0.05, allow_fee_proxy=True)
    assert transaction_proxy is not None and buy_proxy is not None
    assert transaction_proxy < buy_proxy


def test_parquet_nan_fee_values_are_treated_as_missing_and_proxy_is_used():
    row = _row(sell_fee_bps_15m=float("nan"), fee_proxy_bps_15m=300.0)
    assert calculate_net_return(row, "15m", 0.05) is None
    with_proxy = calculate_net_return(row, "15m", 0.05, allow_fee_proxy=True)
    assert with_proxy is not None

    no_fee_proxy = _row(sell_fee_bps_15m=float("nan"), fee_proxy_bps_15m=float("nan"))
    buy_fee_fallback = calculate_net_return(no_fee_proxy, "15m", 0.05, allow_fee_proxy=True)
    assert buy_fee_fallback is not None


def test_chronological_split_purges_training_labels_that_overlap_oos():
    times = np.arange(1_000, dtype=float) * 120
    train, test, boundary = chronological_split(times)
    assert np.all(times[train] + 3662 < boundary)
    assert np.all(times[test] >= boundary)
    assert np.max(times[train]) < np.min(times[test])


def test_mark_metrics_keep_extreme_outcomes_and_label_them_as_proxies():
    result = _mark_summary(np.array([-1.2, -0.5, 0.1, 2.0, np.nan]))
    assert result["n"] == 4
    assert result["worst_proxy_adjusted_curve_mark"] == -1.2
    assert result["median_proxy_adjusted_curve_mark"] == -0.2
    assert result["positive_mark_rate"] == 0.5
    assert np.isclose(result["observation_profit_factor_proxy"], 2.1 / 1.7)


def test_binary_economic_head_reports_base_rate_and_does_not_label_missing_rows():
    metrics = _binary_metrics(np.array([1, 0, 1, 0]), np.array([0.9, 0.2, 0.4, np.nan]))
    assert metrics["n"] == 3
    assert metrics["positive_rate"] == 2 / 3
    assert metrics["auc"] == 1.0
    assert metrics["base_rate_brier"] is not None


def test_top_decile_selection_uses_only_finite_candidate_scores():
    selected = _top_decile_indices(np.array([0.1, 0.2, 0.3, np.nan, 0.9]), np.arange(5))
    assert selected.tolist() == [4]
