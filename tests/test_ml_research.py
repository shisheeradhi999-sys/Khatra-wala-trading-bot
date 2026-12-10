import json
import sqlite3
from datetime import UTC, datetime

from haise_hunter import ml_runtime as ml


def test_prospective_forecast_precedes_entry_and_rejected_model_has_no_orders(
    tmp_path, monkeypatch
):
    lab = tmp_path / "lab"
    run = "20261125T000000000000Z"
    folder = lab / "runs" / run
    folder.mkdir(parents=True)
    monkeypatch.setattr(ml, "LAB", lab)
    ml.weights_for.cache_clear()
    weights = {"type": "linear", "coef": [0, 0, 0, 0], "intercept": 0}
    (folder / "inference.json").write_text(
        json.dumps(
            {
                "models": {"logistic": weights},
                "targets": {k: weights for k in ("q10", "q50", "q90")},
            }
        )
    )
    (folder / "policy.json").write_text(json.dumps({"threshold": 0.4, "k": 4}))
    (lab / "serving.json").write_text(json.dumps({"run": run, "status": "rejected"}))
    source = tmp_path / "market.sqlite3"
    t = 1795500000

    def dt(s):
        return datetime.fromtimestamp(t + s, UTC).isoformat()

    p = 35**2 / 32190000000
    with sqlite3.connect(source) as db:
        db.execute(
            "create table token_observations(id integer primary key,mint,event_type,observed_at,derived_metrics,observed_values)"
        )

        def event(offset, kind):
            v = {
                "pump_curve": {
                    "observed_at": dt(offset),
                    "price_sol_estimate": p,
                    "virtual_sol_reserves_raw": 35e9,
                    "real_sol_reserve_sol": 5,
                    "status": "observed",
                    "token_decimals": 6,
                }
            }
            db.execute(
                "insert into token_observations(mint,event_type,observed_at,derived_metrics,observed_values) values('m',?,?,?,?)",
                (kind, dt(offset), json.dumps(v), json.dumps(v)),
            )
            db.commit()

        event(0, "create")
        event(59, "market_snapshot")
        ml.tick(source, t + 61, True)
        event(105, "market_snapshot")
        event(230, "market_snapshot")
        ml.tick(source, t + 252, True)
        event(237, "market_snapshot")
        ml.tick(source, t + 271, True)
    with sqlite3.connect(lab / "forward.sqlite3") as f:
        assert f.execute(
            "select count(*),min(at),max(approved),max(chosen) from prediction"
        ).fetchone() == (1, t + 61, 0, 1)
        result, pnl, version = f.execute(
            "select result,pnl,outcome_version from prediction"
        ).fetchone()
        assert result == "mark_based_exit"
        assert version == "curve_marks_v2"
        assert pnl < 0
        assert f.execute("select ts from mark where k=4").fetchone() == (t + 237,)
        assert f.execute("select et,xt,stake_sol from prediction_mark_evidence").fetchone() == (
            t + 105,
            t + 230,
            0.05,
        )
        assert not f.execute("select * from paper").fetchall()
    ml.weights_for.cache_clear()


def test_unobserved_exit_is_unknown_not_a_failed_trade(tmp_path, monkeypatch):
    lab = tmp_path / "lab"
    run = "20261125T000000000000Z"
    folder = lab / "runs" / run
    folder.mkdir(parents=True)
    monkeypatch.setattr(ml, "LAB", lab)
    ml.weights_for.cache_clear()
    weights = {"type": "linear", "coef": [0, 0, 0, 0], "intercept": 0}
    (folder / "inference.json").write_text(
        json.dumps(
            {
                "models": {"logistic": weights},
                "targets": {k: weights for k in ("q10", "q50", "q90")},
            }
        )
    )
    (folder / "policy.json").write_text(json.dumps({"threshold": 0.4, "k": 4}))
    (lab / "serving.json").write_text(json.dumps({"run": run, "status": "rejected"}))
    source = tmp_path / "market.sqlite3"
    t = 1795500000

    def dt(seconds):
        return datetime.fromtimestamp(t + seconds, UTC).isoformat()

    p = 35**2 / 32190000000
    with sqlite3.connect(source) as db:
        db.execute(
            "create table token_observations(id integer primary key,mint,event_type,observed_at,derived_metrics,observed_values)"
        )
        for offset, kind in ((0, "create"), (58, "market_snapshot"), (105, "market_snapshot")):
            event = {
                "pump_curve": {
                    "observed_at": dt(offset),
                    "price_sol_estimate": p,
                    "virtual_sol_reserves_raw": 35e9,
                    "real_sol_reserve_sol": 5,
                    "status": "observed",
                    "token_decimals": 6,
                }
            }
            db.execute(
                "insert into token_observations(mint,event_type,observed_at,derived_metrics,observed_values) values('m',?,?,?,?)",
                (kind, dt(offset), json.dumps(event), json.dumps(event)),
            )
    ml.tick(source, t + 61, False)
    ml.tick(source, t + 271, False)
    with sqlite3.connect(lab / "forward.sqlite3") as db:
        result, pnl = db.execute("select result,pnl from prediction").fetchone()
        assert result == "exit_mark_unavailable"
        assert pnl is None
        assert db.execute("select count(*) from paper").fetchone()[0] == 0
    ml.weights_for.cache_clear()


def test_old_forward_rows_are_preserved_and_versioned_as_legacy(tmp_path):
    with sqlite3.connect(tmp_path / "forward.sqlite3") as db:
        db.execute(
            "create table prediction(mint text,run text,at real,decision real,k integer,chosen integer,approved integer,scores text,result text,pnl real,primary key(mint,run))"
        )
        db.execute("insert into prediction values('mint','run',1,1,4,0,0,'{}','old',0)")
        ml.init(db)
        assert db.execute("select result,outcome_version from prediction").fetchone() == (
            "old",
            "legacy_stress_v1",
        )


def test_float32_tree_runtime_accepts_non_four_feature_model():
    weights = {
        "type": "forest",
        "strict": True,
        "bias": 0.0,
        "trees": [[0, 1.0, -1.0, 1.0]],
    }
    assert ml.raw_score(weights, [0.5, 60.0]) == -1.0
    assert ml.raw_score(weights, [1.5, 60.0]) == 1.0


def test_missing_depth_abstains_and_unavailable_report_is_readable(tmp_path, monkeypatch):
    monkeypatch.setattr(ml, "LAB", tmp_path)
    assert ml.forecast({}, 1e-8, 2e-8, 35, None) is None
    assert ml.forecast({}, 1e-8, 2e-8, 35, 50) is None
    assert "No completed" in ml.message("/edge", ml.status())
