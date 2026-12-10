import json
from datetime import UTC, datetime

from haise_hunter import ml_runtime as ml
from haise_hunter.ml_runtime import message


def _state():
    return {
        "experiment": {
            "train_mints": 100,
            "supervised_samples": {"training_rows": 80, "validation_rows": 20},
            "seconds": 1.2,
            "validation_models": {},
            "policy": {"winner": "none"},
            "status": "research only",
            "portfolios": {},
        },
        "progress": {"phase": "complete"},
        "datasets": [],
        "risk_model": {},
        "forward": {},
        "maintenance": {"status": "idle"},
        "serving": {},
        "pumpfun_v2": {"coverage": {}, "experiment": {}, "progress": {}},
        "binance_vision_research": {
            "acquisition": {"archive_count": 239, "daily_rows": 7265, "raw_bytes": 492645},
            "experiment": {
                "license": "CC-BY-NC-SA-4.0",
                "time_split": {"train_rows": 5015, "oos_rows": 2244},
                "daily_return_models": {
                    "logistic": {
                        "validation": {"auc": 0.496, "brier": 0.251},
                        "oos_threshold_0_5_long_flat_mark_replay": {
                            "compound_return": -0.38,
                            "maximum_drawdown": -0.54,
                        },
                    }
                },
            },
        },
    }


def test_dataset_and_model_reports_keep_noncommercial_boundary_visible():
    datasets = message("/datasets", _state())
    models = message("/models", _state())
    assert "239 checksummed archives" in datasets
    assert "CC-BY-NC-SA" in datasets
    assert "not used for paper-order decisions" in datasets
    assert "AUC 0.496" in models
    assert "not promoted" in models
    assert "Source terms prohibit commercial/live signal use" in models


def test_edge_report_labels_established_market_replay_as_noncommercial_marks():
    report = message("/edge", _state())
    assert "Separate non-commercial BTC/ETH/SOL daily OOS market research" in report
    assert "marked compound -38.0%" in report
    assert "not HAISE paper orders" in report


def test_model_report_keeps_unavailable_economic_metrics_actionable():
    state = _state()
    state["experiment"]["validation_models"] = {"baseline": {"brier": None}}
    state["pumpfun_v2"]["experiment"] = {
        "economic_targets": {
            "expected_net_return_proxy": {"oos": {"mean_absolute_error": None}},
            "catastrophic_loss_proxy": {"oos": {"auc": None}},
            "profitable_executable_exit": {"status": "unavailable"},
        }
    }
    report = message("/models", state)
    assert "Brier" in report
    assert "expected-mark MAE unavailable" in report
    assert "executable-exit probability unavailable" in report


def test_training_and_edge_reports_include_separate_forward_learning_metrics():
    state = _state()
    state["forward"] = {"forecasts": 12, "mature": 10, "mark_based_exits": 4}
    state["learning"] = {
        "learning_status": "collecting_forward_evidence",
        "active_model_status": "rejected",
        "research_hypotheses": [{"id": "sample_size"}],
        "forward_metrics": {
            "unavailable_or_reserve_blocked_count": 6,
            "marked_outcomes": {
                "count": 4,
                "mean_mark_return": -0.02,
                "mean_absolute_prediction_error": 0.1,
                "brier_score_on_marked_outcomes": 0.2,
                "observation_profit_factor_proxy": 0.5,
                "q10_observed_coverage": 0.25,
            },
            "chosen_marked_outcomes": {"count": 2, "mean_mark_return": -0.1},
            "unchosen_marked_outcomes": {"count": 2, "mean_mark_return": 0.05},
        },
    }
    training = message("/training", state)
    edge = message("/edge", state)
    assert "Selected mark outcomes: 2; mean -10.0%" in training
    assert "Unselected mean +5.0%" in training
    assert "q10 observed coverage 25.0%" in training
    assert "selected cohort n=2, mean mark -10.0%" in edge
    assert "unselected mean +5.0%" in edge
    assert "Hypothetical marks only" in edge


def test_v2_economic_challenger_waits_for_memory_then_runs_once_needed(tmp_path, monkeypatch):
    lab = tmp_path / "lab"
    feature = lab / "pumpfun_v2_features_marks_v2.parquet"
    feature.parent.mkdir(parents=True)
    feature.write_bytes(b"feature fixture")
    reports = lab / "runs" / "pumpfun_v2"
    reports.mkdir(parents=True)
    (reports / "latest.json").write_text(
        json.dumps({"model_spec_version": 1, "created_at": "2026-11-25T00:00:00+00:00"}),
        encoding="utf-8",
    )
    monkeypatch.setattr(ml, "LAB", lab)
    monkeypatch.setattr(
        ml.ml_support,
        "resource_status",
        lambda _path: {
            "disk_free_bytes": 100 * 1024**3,
            "available_ram_bytes": 2 * 1024**3,
            "project_bytes": 20 * 1024**3,
            "blocked_reasons": [],
        },
    )
    monkeypatch.setattr(ml.ml_support, "can_start_research", lambda *_a, **_kw: True)
    assert ml.v2_training_needed() is False
    progress = json.loads((lab / "pumpfun_v2_progress.json").read_text(encoding="utf-8"))
    assert progress["phase"] == "waiting_for_3_gib_available_ram"

    monkeypatch.setattr(
        ml.ml_support,
        "resource_status",
        lambda _path: {
            "disk_free_bytes": 100 * 1024**3,
            "available_ram_bytes": 4 * 1024**3,
            "project_bytes": 20 * 1024**3,
            "blocked_reasons": [],
        },
    )
    assert ml.v2_training_needed() is True


def test_binance_monthly_refresh_waits_for_first_monday_and_has_a_cooldown(tmp_path, monkeypatch):
    lab = tmp_path / "lab"
    lab.mkdir()
    monkeypatch.setattr(ml, "LAB", lab)
    (lab / "binance_vision_daily_manifest.json").write_text(
        json.dumps({"archives": [{"month": "2026-10"}]})
    )
    report_dir = lab / "runs" / "binance_vision"
    report_dir.mkdir(parents=True)
    (report_dir / "latest.json").write_text(json.dumps({"created_at": "2026-11-20T00:00:00+00:00"}))

    assert not ml.binance_vision_update_needed(datetime(2026, 12, 6, tzinfo=UTC))
    monday = datetime(2026, 12, 7, 0, 0, tzinfo=UTC)
    assert ml.binance_vision_update_needed(monday)

    (lab / "binance_vision_last_attempt.json").write_text(
        json.dumps({"updated_at": monday.isoformat(), "status": "incomplete"})
    )
    assert not ml.binance_vision_update_needed(monday.replace(hour=23))
    assert ml.binance_vision_update_needed(datetime(2026, 12, 8, 1, 0, tzinfo=UTC))
