from decimal import Decimal

import numpy as np
import pytest

from tools.established_research_20261201 import candidates, replay
from tools.historical_replay_20261201 import NETWORK, chronological_cash, launch_trade
from tools.pool_research_20261201 import replay as pool_replay


def tape():
    return np.array([[t, t - 2, 40.0, 1e6, 10.0, 125.0, 0.0] for t in range(90, 601, 30)])


def test_independent_decimal_engine_reconciles_sized_curve_return():
    result = launch_trade(tape(), 0, 30, 125, "fixed_300s")
    # Independent Decimal implementation; no simulator helper used for expected value.
    spent = (Decimal(".05") - Decimal(str(NETWORK))) / Decimal("1.0125")
    quantity = Decimal(1000000) * spent / (Decimal(40) + spent)
    cash = Decimal(40) * quantity / (Decimal(1000000) + quantity) * Decimal(".9875") - Decimal(
        str(NETWORK)
    )
    assert result["net"] == pytest.approx(float(cash / Decimal(".05") - 1), abs=1e-12)


def test_partial_sales_conserve_units_and_carry_prior_price_impact():
    full = launch_trade(tape(), 0, 30, 125, "fixed_300s")
    partial = launch_trade(tape(), 0, 30, 125, "half_at_180s_rest_300s")
    assert sum(f["fraction"] for f in partial["fills"]) == pytest.approx(1)
    assert partial["cash_received"] == pytest.approx(full["cash_received"] - NETWORK, abs=1e-12)
    assert partial["remaining_fraction"] == pytest.approx(0)


def test_unavailable_exit_retains_inventory_instead_of_inventing_loss():
    result = launch_trade(tape()[:4], 0, 30, 125, "fixed_300s")
    assert result["entered"] and result["net"] is None
    assert result["remaining_fraction"] == 1 and result["cash_return"] == -1
    assert result["status"] == "unknown_remaining_exit"


def test_first_invalid_mark_is_not_skipped_to_later_successful_state():
    rows = tape()
    rows[0, 4] = 0
    result = launch_trade(rows, 0, 30, 125, "fixed_300s")
    assert not result["entered"]
    rows = tape()
    rows[0, 6] = 1
    assert not launch_trade(rows, 0, 30, 125, "fixed_300s")["entered"]


def bars(n=100):
    return np.array(
        [
            [i * 3600, 100.0, 10000.0, 0.01, 100.0, 1e6 + i * 1000, 700000 + i * 700]
            for i in range(n)
        ]
    )


def test_hourly_closed_data_and_gap_stop_execution():
    data = bars()
    # Signal bar zero; 1h detection latency -> entry at hour two.
    data[2, 4] = 80  # closed mark triggers stop, cannot fill at requested 90
    data[4, 1] = 60  # delayed open is the actual modeled exit
    result = replay(data, 0, 1, 0.0015, "half_profit_8pct_stop_10pct_rest_24h", 10)
    assert result["entry_at"] == 7200 and result["fills"][0]["at"] == 14400
    assert result["net"] == pytest.approx(0.6 * 0.9985 / 1.0015 - 1)
    assert result["stop_trigger"] and result["net"] < -0.4


def test_hourly_baseline_independent_cash_accounting_and_minimum_orders():
    data = bars()
    data[26, 1] = 120
    trade = replay(data, 0, 1, 0.0015, "fixed_24h", 10)
    units = Decimal(10) / (Decimal(100) * Decimal("1.0015"))
    independently_reconciled = units * Decimal(120) * Decimal(".9985") / Decimal(10) - 1
    assert trade["net"] == pytest.approx(float(independently_reconciled))
    assert not replay(data, 0, 1, 0.0015, "fixed_24h", 4, min_order=5)["entered"]


def test_feature_values_do_not_change_when_future_prices_change():
    before = bars()
    after = before.copy()
    after[50:, 4] = 500
    a = candidates({"WIFUSDT": before}, 0, 100 * 3600)[0][0]
    b = candidates({"WIFUSDT": after}, 0, 100 * 3600)[0][0]
    assert a == b


def test_hourly_missing_path_and_partial_capacity_are_explicit():
    data = bars(10)
    trade = replay(data, 0, 1, 0.0015, "fixed_24h", 10)
    assert trade["entered"] and trade["net"] is None and trade["remaining_fraction"] == 1
    data = bars()
    data[0, 5] = 200  # 1% lagged-turnover cap allows only $2
    partial = replay(data, 0, 1, 0.0015, "fixed_24h", 10)
    assert partial["spent"] == 2


def test_reservations_prevent_future_proceeds_from_funding_past_decisions():
    decisions = [{"mint": str(i), "t": float(i)} for i in range(4)]

    def simulate(row, stake):
        return {
            "entered": True,
            "entry_at": row["t"] + 30,
            "budget": stake,
            "fills": [{"at": 100.0, "cash": stake * 2, "fraction": 1.0}],
        }

    result = chronological_cash(decisions, simulate, 1.0, 0, 30)
    assert result["entered"] == 2 and result["completed"] == 2
    assert result["blocked"]["exposure_or_pending_reservation"] == 2
    assert result["cash"] == pytest.approx(1.1)


def test_unknown_exits_never_recycle_capital():
    decisions = [{"mint": str(i), "t": float(i * 1000)} for i in range(4)]

    def simulate(row, stake):
        return {"entered": True, "entry_at": row["t"] + 30, "budget": stake, "fills": []}

    result = chronological_cash(decisions, simulate, 1.0, 0, 30)
    assert result["entered"] == 2 and result["unresolved_positions"] == 2
    assert result["cash"] == pytest.approx(0.9) and result[
        "unresolved_cost_basis"
    ] == pytest.approx(0.1)


def test_pool_virtual_reserve_pricing_and_partial_inventory_reconcile():
    rows = np.array([[t, 110.0, 1e6, 10.0] for t in range(30, 2000, 30)])
    full = pool_replay(rows, 0, 30, 0.005, "fixed_30m")
    partial = pool_replay(rows, 0, 30, 0.005, "half_15m_rest_30m")
    assert partial["net"] == pytest.approx(full["net"] - NETWORK / 0.05, abs=1e-12)
    assert sum(f["fraction"] for f in partial["fills"]) == pytest.approx(1.0)
    assert pool_replay(rows[:10], 0, 30, 0.005, "fixed_30m")["net"] is None
