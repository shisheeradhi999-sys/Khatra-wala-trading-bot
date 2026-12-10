import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from haise_hunter.learning_review import run_review


def _prediction_table(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.execute(
            """create table prediction(
               mint text,run text,at real,decision real,k integer,chosen integer,
               approved integer,scores text,result text,pnl real,outcome_version text)"""
        )


def _insert(connection, mint, at, scores, result, pnl, *, chosen=1, version="curve_marks_v2"):
    connection.execute(
        "insert into prediction values(?,?,?,?,?,?,?,?,?,?,?)",
        (mint, "run-a", at, at, 2, chosen, 0, json.dumps(scores), result, pnl, version),
    )


def test_review_excludes_unavailable_exits_and_legacy_stress_rows(tmp_path):
    db = tmp_path / "forward.sqlite3"
    _prediction_table(db)
    with sqlite3.connect(db) as connection:
        _insert(
            connection,
            "positive",
            1,
            {"mean": 0.3, "q10": -0.1, "prob_positive_priced_outcome": 0.8},
            "mark_based_exit",
            0.01,
        )
        _insert(
            connection,
            "negative",
            2,
            {"mean": -0.2, "q10": -0.3, "prob_positive_priced_outcome": 0.7},
            "mark_based_exit",
            -0.02,
        )
        _insert(
            connection,
            "unknown",
            3,
            {"mean": 0.1, "q10": -0.1, "prob_positive_priced_outcome": 0.6},
            "exit_mark_unavailable",
            None,
        )
        _insert(
            connection,
            "legacy",
            4,
            {"mean": 0.1, "q10": -0.1, "prob_positive_priced_outcome": 0.6},
            "old_stress_result",
            -0.05,
            version="legacy_stress_v1",
        )

    from haise_hunter import learning_review

    rows = learning_review._ledger_rows(db)
    metrics = learning_review._prediction_metrics(rows)
    assert metrics["forecast_count"] == 3
    assert metrics["matured_count"] == 3
    assert metrics["mark_based_exit_count"] == 2
    assert metrics["unavailable_or_reserve_blocked_count"] == 1
    assert metrics["marked_outcomes"]["mean_mark_return"] == pytest.approx(-0.1)
    assert metrics["marked_outcomes"]["observation_profit_factor_proxy"] == 0.5
    assert metrics["marked_outcomes"]["brier_score_on_marked_outcomes"] == pytest.approx(0.265)
    assert metrics["marked_outcomes"]["positive_rate_baseline_brier"] == pytest.approx(0.25)
    assert metrics["marked_outcomes"]["brier_skill_vs_observed_base_rate"] == pytest.approx(-0.06)
    assert metrics["chosen_marked_outcomes"]["count"] == 2
    assert metrics["unchosen_marked_outcomes"]["count"] == 0


def test_review_records_evidence_once_and_proposes_future_tests_only(tmp_path):
    lab = tmp_path / "lab"
    lab.mkdir()
    db = lab / "forward.sqlite3"
    _prediction_table(db)
    with sqlite3.connect(db) as connection:
        for i in range(5):
            _insert(
                connection,
                f"mint-{i}",
                i + 1,
                {"mean": -0.1, "q10": -0.4, "prob_positive_priced_outcome": 0.4},
                "mark_based_exit",
                -0.01,
            )
    (lab / "latest.json").write_text(
        json.dumps({"run": "rejected-run", "status": "rejected"}), encoding="utf-8"
    )
    v2_dir = lab / "runs" / "pumpfun_v2"
    v2_dir.mkdir(parents=True)
    (v2_dir / "latest.json").write_text(
        json.dumps(
            {
                "run_id": "v2-run",
                "status": "research_only_not_promoted",
                "economic_targets": {
                    "oos_label_population": {
                        "total_launches": 1000,
                        "known_15m_curve_marks": 20,
                        "known_mark_coverage": 0.02,
                    },
                    "expected_net_return_proxy": {
                        "oos": {
                            "top_decile": {
                                "mean_proxy_adjusted_curve_mark": 0.2,
                                "median_proxy_adjusted_curve_mark": -0.1,
                            }
                        }
                    },
                    "wallet_feature_ablation": {
                        "results": {
                            "full_feature_set": {
                                "top_decile_proxy_adjusted_mark": {
                                    "median_proxy_adjusted_curve_mark": -0.1
                                }
                            },
                            "without_wallet_aggregate_features": {
                                "top_decile_proxy_adjusted_mark": {
                                    "median_proxy_adjusted_curve_mark": -0.2
                                }
                            },
                        }
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    now = datetime(2026, 11, 26, tzinfo=UTC)
    first = run_review(lab, now)
    second = run_review(lab, now.replace(hour=1))

    assert first["new_evidence_reviewed"] is True
    assert second["new_evidence_reviewed"] is False
    assert first["active_model_status"] == "not_configured"
    hypothesis_ids = {item["id"] for item in first["research_hypotheses"]}
    assert {
        "mark_coverage_bias",
        "right_tail_vs_median",
        "wallet_feature_incremental_value",
        "forward_sample_size",
        "executable_exit_evidence",
    } <= hypothesis_ids
    history = (lab / "learning_history.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(history) == 1
    assert "no_model_promoted_by_learning_review" in history[0]
    assert first["promotion_policy"]["status"] == "no_model_promoted_by_learning_review"


def test_forward_failures_create_evidence_linked_hypotheses_without_imputation(tmp_path):
    db = tmp_path / "forward.sqlite3"
    _prediction_table(db)
    with sqlite3.connect(db) as connection:
        for i in range(50):
            _insert(
                connection,
                f"marked-{i}",
                i + 1,
                {"mean": 0.1, "q10": 1.0, "prob_positive_priced_outcome": 0.8},
                "mark_based_exit",
                -0.005,
                chosen=i < 10,
            )
        for i in range(40):
            _insert(
                connection,
                f"unavailable-{i}",
                i + 51,
                {"mean": 0.1, "q10": 1.0, "prob_positive_priced_outcome": 0.8},
                "exit_mark_unavailable",
                None,
                chosen=i < 10,
            )

    from haise_hunter.learning_review import _hypotheses, _ledger_rows, _prediction_metrics

    metrics = _prediction_metrics(_ledger_rows(db))
    hypotheses = _hypotheses({}, metrics)
    by_id = {item["id"]: item for item in hypotheses}
    assert metrics["marked_outcomes"]["count"] == 50
    assert metrics["matured_count"] == 90
    assert "forward_outcome_coverage" in by_id
    assert "forward_selected_cohort_underperformance" in by_id
    assert by_id["forward_selected_cohort_underperformance"]["evidence"][
        "selected_mean_mark_return"
    ] == pytest.approx(-0.1)
    assert "downside_quantile_calibration" in by_id
