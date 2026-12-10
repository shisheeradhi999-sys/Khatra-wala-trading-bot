from pathlib import Path

import pytest


def test_entry_relative_horizon_and_native_reserve_guard(tmp_path, monkeypatch):
    dbmod = pytest.importorskip("duckdb")
    pytest.importorskip("scipy")
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "tools"))
    from launch_hypotheses import evaluate

    q = dbmod.connect()
    path = tmp_path / "fixture.parquet"
    flow = tmp_path / "flow.parquet"
    cols = [
        "1.0 p0",
        "1.1 last_price_sol_30",
        "1.2 last_price_sol_60",
        "1.0 min_price_sol_60",
        "1.2 max_price_sol_60",
        "3 unique_buyers_60",
        "1 unique_buyers_30",
        "2 unique_buyers_30_to_60",
        "1 buy_volume_sol_30",
        "2 buy_volume_sol_30_to_60",
        "0.5 buyer_hhi",
        "0.6 top_buyer_volume_share",
        "61 entry_age_s",
        "40.0 entry_x_sol",
        "1000000 entry_y_tokens",
        "10.0 entry_real_sol",
        "125 entry_fee_bps",
    ]
    for label, seconds in (("5m", 362), ("15m", 962), ("30m", 1862), ("60m", 3662)):
        cols.extend(
            [
                f"42.0 x_{label}",
                f"950000 y_{label}",
                f"case when i=3 then 0.1 else 12 end real_{label}",
                f"case when i=2 then {seconds}-62 else {seconds} end age_{label}",
                f"125 sell_fee_bps_{label}",
                f"125 fee_proxy_bps_{label}",
            ]
        )
    q.execute(
        "copy (select i::varchar mint,i*3600 t0,"
        + ",".join(cols)
        + " from range(1,4) t(i)) to ? (format parquet)",
        [str(path)],
    )
    q.execute(
        "copy (select '1' mint,10 buy_sol,2 sell_sol,3 noncreator_buyers,1 sellers,0 ambiguous_rows) to ? (format parquet)",
        [str(flow)],
    )
    q.close()
    result = evaluate(path, flow)
    assert result["rows"] == 3
    assert result["priced_15m_count"] == 1
    assert result["rules"]["early_launch_momentum"]["strategy"]["observed"]["marks"] == 1
    assert result["tails_15m_gross_endpoint"]["missing_ratio"]["mints"] == 2
