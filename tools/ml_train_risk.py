"""Train/evaluate a point-in-time pump.fun curve-risk classifier (research only)."""
# ruff: noqa: E402 -- limit native math-library threads before importing them.

import hashlib
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

for var in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[var] = "1"

import joblib
import numpy as np
import polars as pl
import xgboost as xgb
from catboost import CatBoostClassifier
from lightgbm import LGBMClassifier
from ml_prepare import LAB
from ml_weights import export
from sklearn.base import clone
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, log_loss, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

ROOT = Path(__file__).resolve().parents[1]
DATA = LAB / "loopholetape_risk.parquet"
VAL_START = datetime(2026, 10, 27, tzinfo=UTC).timestamp()
TEST_START = datetime(2026, 11, 3, tzinfo=UTC).timestamp()


def metrics(y, p):
    base = float(np.mean(y))
    result = {
        "rows": int(len(y)),
        "positive_rate": base,
        "brier": float(brier_score_loss(y, p)),
        "base_rate_brier": float(brier_score_loss(y, np.full(len(y), base))),
        "log_loss": float(log_loss(y, p, labels=[0, 1])),
        "auc": float(roc_auc_score(y, p)) if len(np.unique(y)) == 2 else None,
    }
    result["brier_skill_vs_base_rate"] = (
        1 - result["brier"] / result["base_rate_brier"] if result["base_rate_brier"] > 0 else None
    )
    return result


def models():
    return [
        ("logistic", make_pipeline(StandardScaler(), LogisticRegression(C=1.0, max_iter=200))),
        (
            "lightgbm_2",
            LGBMClassifier(
                n_estimators=80,
                max_depth=2,
                num_leaves=4,
                n_jobs=1,
                verbosity=-1,
                random_state=71,
            ),
        ),
        (
            "lightgbm_3",
            LGBMClassifier(
                n_estimators=80,
                max_depth=3,
                num_leaves=8,
                n_jobs=1,
                verbosity=-1,
                random_state=71,
            ),
        ),
        (
            "xgboost_2",
            xgb.XGBClassifier(
                n_estimators=80,
                max_depth=2,
                n_jobs=1,
                tree_method="hist",
                eval_metric="logloss",
                random_state=71,
            ),
        ),
        (
            "catboost_2",
            CatBoostClassifier(
                iterations=80,
                depth=2,
                thread_count=1,
                verbose=False,
                allow_writing_files=False,
                random_seed=71,
            ),
        ),
    ]


def run():
    started = time.monotonic()
    frame = pl.read_parquet(DATA).sort("t0", "mint")
    # Features are known by the 10–60s chain snapshot. Target is the source's
    # rug rule in the following 300s; no post-snapshot outcome field is an input.
    x = np.column_stack([np.log1p(frame["f60_rs"].to_numpy()), frame["f60_age"].to_numpy()]).astype(
        np.float32
    )
    y = frame["rug_5m"].to_numpy().astype(np.int8)
    t0 = frame["t0"].to_numpy()
    age = frame["f60_age"].to_numpy()
    label_end = t0 + age + 300
    train = label_end < VAL_START
    val = (t0 >= VAL_START) & (label_end < TEST_START)
    test = t0 >= TEST_START
    if min(train.sum(), val.sum(), test.sum()) < 1000:
        raise ValueError("Chronological risk folds are too small")

    validation = {}
    fitted = {}
    candidates = dict(models())
    for name, model in candidates.items():
        model.fit(x[train], y[train])
        p = model.predict_proba(x[val])[:, 1]
        validation[name] = metrics(y[val], p)
        fitted[name] = model
    winner = min(validation, key=lambda name: validation[name]["brier"])

    # Candidate choice is frozen on the validation interval. Refit the same
    # model family using all pre-test observations, then evaluate once on holdout.
    final = clone(candidates[winner])
    pretest = train | val
    final.fit(x[pretest], y[pretest])
    p_test = final.predict_proba(x[test])[:, 1]
    test_metrics = metrics(y[test], p_test)
    test_days = np.floor(t0[test] / 86400).astype(int)
    daily = []
    for day in np.unique(test_days):
        use = test_days == day
        daily.append(
            {
                "utc_day": datetime.fromtimestamp(day * 86400, UTC).date().isoformat(),
                **metrics(y[test][use], p_test[use]),
            }
        )

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    folder = LAB / "risk" / "runs" / run_id
    folder.mkdir(parents=True, exist_ok=True)
    joblib.dump(final, folder / "risk_model.joblib")
    weights = export(final, winner, folder)
    from sys import path

    path.insert(0, str(ROOT / "src"))
    from haise_hunter.ml_runtime import probability

    probe = x[test][:: max(1, int(test.sum()) // 200)]
    np.testing.assert_allclose(
        [probability(weights, row) for row in probe],
        final.predict_proba(probe)[:, 1],
        atol=2e-5,
    )
    inference = {
        "model": weights,
        "features": ["log1p(f60_real_sol_reserve_sol)", "f60_snapshot_age_seconds"],
        "target": "source-defined rug rule within 300 seconds after the observed f60 snapshot",
        "live_trading_eligible": False,
    }
    (folder / "inference.json").write_text(json.dumps(inference, allow_nan=False, indent=2))
    (folder / "input_sha256.json").write_text(
        json.dumps({DATA.name: hashlib.sha256(DATA.read_bytes()).hexdigest()}, indent=2)
    )
    cohort = json.loads((LAB / "risk_cohort.json").read_bytes())
    report = {
        "run": run_id,
        "completed_at": time.time(),
        "seconds": round(time.monotonic() - started, 2),
        "status": "offline_research_only",
        "dataset": cohort,
        "features": inference["features"],
        "label": inference["target"],
        "time_split": {
            "training": {
                "rows": int(train.sum()),
                "label_end_before": datetime.fromtimestamp(VAL_START, UTC).isoformat(),
            },
            "validation": {
                "rows": int(val.sum()),
                "from": datetime.fromtimestamp(VAL_START, UTC).isoformat(),
                "label_end_before": datetime.fromtimestamp(TEST_START, UTC).isoformat(),
            },
            "untouched_out_of_sample": {
                "rows": int(test.sum()),
                "from": datetime.fromtimestamp(TEST_START, UTC).isoformat(),
                "to": datetime.fromtimestamp(float(t0[test].max()), UTC).isoformat(),
            },
            "purge_seconds": 360,
            "one_row_per_mint": True,
        },
        "validation_models": validation,
        "selected_by_validation_brier": winner,
        "out_of_sample": test_metrics,
        "out_of_sample_daily": daily,
        "features_used_as_live_entry_permission": False,
        "limitations": [
            "The target is the dataset author's observed rug rule, not a verified fraud label.",
            "f60 observations are conditional on the source's >=5-buy sampling rule.",
            "Only SOL-quoted, classic-mode, decoder-complete, tape-replay rows with resolved outcomes were used.",
            "HAISE does not currently verify all source cohort conditions, so this model is not connected to trade permission or live scoring.",
            "Classification metrics do not establish a profitable executable trading edge.",
        ],
    }
    (folder / "report.json").write_text(json.dumps(report, allow_nan=False, indent=2))
    latest_dir = LAB / "risk"
    (latest_dir / "latest.json").write_text(json.dumps(report, allow_nan=False, indent=2))
    (latest_dir / "serving.json").write_text(
        json.dumps(
            {"run": run_id, "status": "offline_research_only", "live_trading_eligible": False},
            indent=2,
        )
    )
    print(run_id, winner, "OOS", test_metrics, "seconds", report["seconds"], flush=True)


if __name__ == "__main__":
    run()
