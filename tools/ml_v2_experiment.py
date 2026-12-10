"""Train and chronologically evaluate research-only Pumpfun V2 models.

Labels are constant-product bonding-curve marks from the pinned public dataset.
They are not executable fills or sellability proofs. No production database or
paper portfolio ledger is modified by this command.
"""
# ruff: noqa: E402 -- thread limits must precede native numerical library imports.

from __future__ import annotations

import gc
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

for _name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS"):
    os.environ[_name] = "1"

import numpy as np
import polars as pl
from scipy.stats import spearmanr
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    brier_score_loss,
    log_loss,
    mean_absolute_error,
    mean_squared_error,
    roc_auc_score,
)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

try:
    from .ml_support import ROOT, can_start_research, resource_status
except ImportError:  # Run directly from tools/ on Windows.
    from ml_support import ROOT, can_start_research, resource_status

LAB = ROOT / "outputs/ml_lab"
FEATURES = LAB / "pumpfun_v2_features_marks_v2.parquet"
REPORT_DIR = LAB / "runs" / "pumpfun_v2"
NETWORK_FEE_PER_TX_SOL = 0.000028528
FIXED_POSITION_SIZES = {"0.3": 0.015, "0.6": 0.03, "1.0": 0.05}
PROGRESS = LAB / "pumpfun_v2_progress.json"
RUN_HISTORY = LAB / "pumpfun_v2_run_history.jsonl"
FAILED_RUNS = LAB / "pumpfun_v2_failed_runs.jsonl"
HORIZONS = {"5m": 362, "15m": 962, "30m": 1862, "60m": 3662}
MIN_TRAINING_RAM_BYTES = 3 * 1024**3
MODEL_SPEC_VERSION = 2
MODEL_FEATURES = (
    "creator_prior_launches_in_capture",
    "is_mayhem_mode_num",
    "entry_age_s",
    "log_entry_virtual_sol",
    "log_entry_real_sol",
    "log_entry_price_sol",
    "log_price_from_launch_60",
    "log_price_change_30_to_60",
    "log_first_minute_trade_count",
    "log_first_minute_buyers",
    "log_buy_volume_30s",
    "log_buy_volume_30_to_60s",
    "buy_volume_acceleration",
    "buyer_growth_30_to_60s",
    "top_buyer_volume_share",
    "buyer_hhi",
    "log_largest_trade_sol",
)


def _estimate_exit_proceeds(
    row: dict,
    horizon: str,
    stake_sol: float,
    *,
    allow_fee_proxy: bool = False,
    sell_fee_stress_bps: float = 0.0,
) -> float | None:
    """Estimate constant-product proceeds without claiming exit liquidity."""
    cutoff = HORIZONS[horizon]
    entry_age = row.get("entry_age_s")
    exit_age = row.get(f"age_{horizon}")
    entry_x = row.get("entry_x_sol")
    entry_y = row.get("entry_y_tokens")
    exit_x = row.get(f"x_{horizon}")
    exit_y = row.get(f"y_{horizon}")
    buy_bps = row.get("entry_fee_bps")
    sell_bps = row.get(f"sell_fee_bps_{horizon}")
    fee_proxy = row.get(f"fee_proxy_bps_{horizon}")

    # Nullable Parquet columns are materialized as float NaN by Polars. Treat
    # those exactly like missing values; otherwise the opt-in proxy is skipped
    # and all otherwise-valid label rows silently become unavailable.
    def finite(value) -> bool:
        try:
            return bool(np.isfinite(float(value)))
        except (TypeError, ValueError):
            return False

    if not finite(sell_bps) and allow_fee_proxy:
        sell_bps = fee_proxy if finite(fee_proxy) else buy_bps
    if sell_bps is not None:
        sell_bps += sell_fee_stress_bps
    values = (
        entry_age,
        exit_age,
        entry_x,
        entry_y,
        exit_x,
        exit_y,
        buy_bps,
        sell_bps,
        sell_fee_stress_bps,
    )
    if any(value is None or not np.isfinite(value) for value in values):
        return None
    # The decision feature cutoff is +60s. The simulated delayed fill must be
    # after that cutoff and no more than 2s late; exit mark is within 30s.
    if not 60 <= entry_age <= 62 or not cutoff - 30 <= exit_age <= cutoff:
        return None
    if min(entry_x, entry_y, exit_x, exit_y, stake_sol) <= 0:
        return None
    if not 0 <= buy_bps <= 10_000 or not 0 <= sell_bps <= 10_000:
        return None

    buy_fee_rate = buy_bps / 10_000
    sell_fee_rate = sell_bps / 10_000
    # Stake is all-in; fees are paid on top of the curve swap input.
    curve_input = stake_sol / (1 + buy_fee_rate)
    token_quantity = curve_input / (entry_x / entry_y) / (1 + curve_input / entry_x)
    curve_proceeds = exit_x * token_quantity / (exit_y + token_quantity)
    proceeds = curve_proceeds * (1 - sell_fee_rate)
    if not np.isfinite(proceeds) or proceeds <= 0:
        return None
    return float(proceeds)


def calculate_net_return(
    row: dict,
    horizon: str,
    stake_sol: float,
    *,
    allow_fee_proxy: bool = False,
    sell_fee_stress_bps: float = 0.0,
    require_exit_reserve: bool = True,
) -> float | None:
    """Calculate a marked return; liquidity gating is a separate option."""
    proceeds = _estimate_exit_proceeds(
        row,
        horizon,
        stake_sol,
        allow_fee_proxy=allow_fee_proxy,
        sell_fee_stress_bps=sell_fee_stress_bps,
    )
    if proceeds is None:
        return None
    exit_real = row.get(f"real_{horizon}")
    if require_exit_reserve and (
        exit_real is None or not np.isfinite(exit_real) or proceeds > exit_real
    ):
        return None
    net = proceeds - stake_sol - 2 * NETWORK_FEE_PER_TX_SOL
    return float(net / stake_sol)


def exit_reserve_sufficient(row: dict, horizon: str, stake_sol: float) -> bool | None:
    """Observed reserve comparison only; not a sellability or execution test."""
    proceeds = _estimate_exit_proceeds(row, horizon, stake_sol, allow_fee_proxy=True)
    exit_real = row.get(f"real_{horizon}")
    if proceeds is None or exit_real is None or not np.isfinite(exit_real):
        return None
    return bool(proceeds <= exit_real)


def chronological_split(
    times: np.ndarray, max_horizon_seconds: int = 3662
) -> tuple[np.ndarray, np.ndarray, float]:
    """70/30 time split with a purge so training labels end before OOS begins."""
    valid_times = times[np.isfinite(times)]
    if len(valid_times) < 50:
        raise RuntimeError("Fewer than 50 timestamped examples are available")
    boundary = float(np.quantile(valid_times, 0.70))
    train = np.isfinite(times) & (times + max_horizon_seconds < boundary)
    test = np.isfinite(times) & (times >= boundary)
    if int(train.sum()) < 30 or int(test.sum()) < 30:
        raise RuntimeError("Chronological split has insufficient train or untouched OOS examples")
    return train, test, boundary


def _finite_number(value: float | np.floating | None) -> float | None:
    if value is None or not np.isfinite(value):
        return None
    return float(value)


def _mark_summary(values: np.ndarray) -> dict:
    """Descriptive statistics for proxy-adjusted curve marks, never fills."""
    values = np.asarray(values, dtype=np.float64)
    values = values[np.isfinite(values)]
    if not len(values):
        return {"n": 0}
    gains = float(values[values > 0].sum())
    losses = float(-values[values < 0].sum())
    return {
        "n": int(len(values)),
        "mean_proxy_adjusted_curve_mark": float(values.mean()),
        "median_proxy_adjusted_curve_mark": float(np.median(values)),
        "positive_mark_rate": float(np.mean(values > 0)),
        "p10_proxy_adjusted_curve_mark": float(np.quantile(values, 0.10)),
        "worst_proxy_adjusted_curve_mark": float(values.min()),
        "observation_profit_factor_proxy": gains / losses if losses > 0 else None,
    }


def _binary_metrics(actual: np.ndarray, probability: np.ndarray) -> dict:
    actual = np.asarray(actual, dtype=np.int8)
    probability = np.asarray(probability, dtype=np.float64)
    valid = np.isfinite(probability)
    actual = actual[valid]
    probability = probability[valid]
    result = {"n": int(len(actual)), "positive_rate": float(actual.mean()) if len(actual) else None}
    if not len(actual):
        return result
    result["brier"] = float(brier_score_loss(actual, probability))
    result["base_rate_brier"] = float(actual.mean() * (1 - actual.mean()))
    result["auc"] = (
        float(roc_auc_score(actual, probability)) if len(np.unique(actual)) == 2 else None
    )
    return result


def _top_decile_indices(scores: np.ndarray, candidate_indices: np.ndarray) -> np.ndarray:
    scores = np.asarray(scores, dtype=np.float64)
    candidate_indices = np.asarray(candidate_indices, dtype=np.int64)
    valid = np.isfinite(scores[candidate_indices])
    candidates = candidate_indices[valid]
    if not len(candidates):
        return candidates
    count = max(1, int(np.ceil(len(candidates) * 0.10)))
    return candidates[np.argsort(scores[candidates])[-count:]]


def _write_progress(run_id: str, phase: str, completed: int = 0, total: int = 0) -> None:
    state = {
        "run_id": run_id,
        "phase": phase,
        "completed_models": completed,
        "total_models": total,
        "updated_at": datetime.now(UTC).isoformat(),
    }
    temp = PROGRESS.with_suffix(".tmp")
    temp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    temp.replace(PROGRESS)


def _append_jsonl(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(record, sort_keys=True, allow_nan=False) + "\n")


def _read_json(path: Path, default: dict) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default
    return value if isinstance(value, dict) else default


def _feature_matrix(frame: pl.DataFrame) -> np.ndarray:
    age = frame["entry_age_s"].to_numpy().astype(np.float64)
    p0 = frame["p0"].to_numpy().astype(np.float64)
    entry_x = frame["entry_x_sol"].to_numpy().astype(np.float64)
    entry_y = frame["entry_y_tokens"].to_numpy().astype(np.float64)
    p30 = frame["last_price_sol_30"].to_numpy().astype(np.float64)
    p60 = frame["last_price_sol_60"].to_numpy().astype(np.float64)
    buyers = frame["unique_buyers_60"].to_numpy().astype(np.float64)
    buy30 = frame["buy_volume_sol_30"].to_numpy().astype(np.float64)
    buy_late = frame["buy_volume_sol_30_to_60"].to_numpy().astype(np.float64)
    total_trades = frame["trade_count_60"].to_numpy().astype(np.float64)
    largest = frame["largest_trade_sol_60"].to_numpy().astype(np.float64)
    entry_real = frame["entry_real_sol"].to_numpy().astype(np.float64)

    with np.errstate(divide="ignore", invalid="ignore"):
        derived = {
            "is_mayhem_mode_num": frame["is_mayhem_mode"].cast(pl.Float64, strict=False).to_numpy(),
            "log_entry_virtual_sol": np.log(entry_x),
            "log_entry_real_sol": np.log(entry_real),
            "log_entry_price_sol": np.log(entry_x / entry_y),
            "log_price_from_launch_60": np.log(p60 / p0),
            "log_price_change_30_to_60": np.log(p60 / p30),
            "log_first_minute_trade_count": np.log1p(total_trades),
            "log_first_minute_buyers": np.log1p(buyers),
            "log_buy_volume_30s": np.log1p(buy30),
            "log_buy_volume_30_to_60s": np.log1p(buy_late),
            "buy_volume_acceleration": np.log((buy30 + 1e-9) / (buy_late + 1e-9)),
            "buyer_growth_30_to_60s": frame["unique_buyers_30_to_60"].to_numpy().astype(np.float64)
            / (frame["unique_buyers_30"].to_numpy().astype(np.float64) + 1),
            "top_buyer_volume_share": frame["top_buyer_volume_share"].to_numpy().astype(np.float64),
            "buyer_hhi": frame["buyer_hhi"].to_numpy().astype(np.float64),
            "log_largest_trade_sol": np.log1p(largest),
        }
    derived["creator_prior_launches_in_capture"] = (
        frame["creator_prior_launches_in_capture"].to_numpy().astype(np.float64)
    )
    derived["entry_age_s"] = age
    matrix = np.column_stack([derived[name] for name in MODEL_FEATURES]).astype(np.float64)
    matrix[~np.isfinite(matrix)] = np.nan
    return matrix


def _models():
    from catboost import CatBoostClassifier
    from lightgbm import LGBMClassifier
    from xgboost import XGBClassifier

    return {
        "logistic": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            StandardScaler(),
            LogisticRegression(C=0.1, max_iter=300, class_weight="balanced", random_state=71),
        ),
        "lightgbm": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            LGBMClassifier(
                n_estimators=100,
                max_depth=3,
                num_leaves=7,
                min_child_samples=40,
                reg_lambda=2.0,
                n_jobs=1,
                verbosity=-1,
                random_state=71,
            ),
        ),
        "xgboost": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            XGBClassifier(
                n_estimators=90,
                max_depth=3,
                min_child_weight=30,
                learning_rate=0.04,
                reg_lambda=3.0,
                subsample=0.8,
                colsample_bytree=0.8,
                n_jobs=1,
                tree_method="hist",
                eval_metric="logloss",
                random_state=71,
            ),
        ),
        "catboost": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            CatBoostClassifier(
                iterations=100,
                depth=3,
                learning_rate=0.04,
                l2_leaf_reg=5,
                thread_count=1,
                verbose=False,
                allow_writing_files=False,
                random_seed=71,
            ),
        ),
    }


def run() -> dict:
    started = time.monotonic()
    limits = resource_status(LAB)
    if not can_start_research(
        LAB,
        available=limits["disk_free_bytes"],
        available_ram=limits["available_ram_bytes"],
        footprint=limits["project_bytes"],
    ):
        raise RuntimeError(
            "Model training paused by resource policy: " + ", ".join(limits["blocked_reasons"])
        )
    if limits["available_ram_bytes"] < MIN_TRAINING_RAM_BYTES:
        raise RuntimeError("Model training paused: at least 3 GiB of available RAM is required")
    if not FEATURES.is_file():
        raise RuntimeError("Verified Pumpfun V2 feature file is not available")

    data = pl.read_parquet(FEATURES)
    if data.height < 1_000:
        raise RuntimeError("Feature data is too small for a meaningful research comparison")
    data = data.sort("t0", "mint")
    X = _feature_matrix(data)
    times = data["t0"].to_numpy().astype(np.float64)
    train_time, test_time, boundary = chronological_split(times)

    outcomes: dict[str, dict[str, np.ndarray]] = {}
    for horizon in ("5m", "15m", "30m", "60m"):
        age = data[f"age_{horizon}"].to_numpy().astype(np.float64)
        row_dict = {
            column: data[column].to_numpy()
            for column in (
                "entry_age_s",
                "entry_x_sol",
                "entry_y_tokens",
                "entry_real_sol",
                f"age_{horizon}",
                f"x_{horizon}",
                f"y_{horizon}",
                f"real_{horizon}",
                "entry_fee_bps",
                f"sell_fee_bps_{horizon}",
                f"fee_proxy_bps_{horizon}",
            )
        }
        marks = np.full(data.height, np.nan, dtype=np.float64)
        fee_source = np.full(data.height, -1, dtype=np.int8)
        reserve_feasibility = np.full(data.height, -1, dtype=np.int8)
        sensitivity: dict[str, np.ndarray] = {}
        if horizon == "15m":
            for size_name in FIXED_POSITION_SIZES:
                for stress_bps in (0, 100, 200):
                    suffix = "base" if stress_bps == 0 else f"stress_{stress_bps}bps"
                    sensitivity[f"{size_name}_{suffix}"] = np.full(
                        data.height, np.nan, dtype=np.float64
                    )
        for index in range(data.height):
            row = {
                name: values[index].item() if hasattr(values[index], "item") else values[index]
                for name, values in row_dict.items()
            }
            value = calculate_net_return(
                row, horizon, 0.05, allow_fee_proxy=True, require_exit_reserve=False
            )
            if value is not None:
                marks[index] = value
                sell_bps = row.get(f"sell_fee_bps_{horizon}")
                transaction_fee_proxy = row.get(f"fee_proxy_bps_{horizon}")
                if sell_bps is not None and np.isfinite(sell_bps):
                    fee_source[index] = 0  # explicit observed sell fee
                elif transaction_fee_proxy is not None and np.isfinite(transaction_fee_proxy):
                    fee_source[index] = 1  # post-entry transaction fee proxy
                else:
                    fee_source[index] = 2  # entry buy-fee fallback
                feasibility = exit_reserve_sufficient(row, horizon, 0.05)
                reserve_feasibility[index] = -1 if feasibility is None else int(feasibility)
                if horizon == "15m":
                    for size_name, stake in FIXED_POSITION_SIZES.items():
                        for stress_bps in (0, 100, 200):
                            suffix = "base" if stress_bps == 0 else f"stress_{stress_bps}bps"
                            sensitivity[f"{size_name}_{suffix}"][index] = calculate_net_return(
                                row,
                                horizon,
                                stake,
                                allow_fee_proxy=True,
                                sell_fee_stress_bps=stress_bps,
                                require_exit_reserve=False,
                            )
        outcomes[horizon] = {
            "proxy_adjusted_curve_mark_return_0_05": marks,
            "age": age,
            "fee_source": fee_source,
            "reserve_feasibility": reserve_feasibility,
            "sensitivity": sensitivity,
        }

    target_name = "15m"
    # A market mark may exist without enough real reserves for a hypothetical
    # position exit. These labels are useful for ranking price movement only;
    # reserve feasibility is measured separately and does not imply sellability.
    returns = outcomes[target_name]["proxy_adjusted_curve_mark_return_0_05"]
    known = np.isfinite(returns)
    train_mask = train_time & known
    test_mask = test_time & known
    y = (returns > 0).astype(np.int8)
    cat = (returns <= -0.50).astype(np.int8)
    if int(train_mask.sum()) < 200 or int(test_mask.sum()) < 100:
        raise RuntimeError(
            f"Insufficient 15m proxy-adjusted curve-mark labels: "
            f"train={int(train_mask.sum())}, OOS={int(test_mask.sum())}; no model was fitted"
        )
    if len(np.unique(y[train_mask])) < 2 or len(np.unique(y[test_mask])) < 2:
        raise RuntimeError(
            "15m profitable-return target lacks both classes in train or untouched OOS"
        )

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    artifact_dir = REPORT_DIR / run_id
    artifact_dir.mkdir()
    _write_progress(run_id, "training_profitable_exit_classifiers", 0, 4)
    results: dict[str, dict] = {}
    oos_probabilities: dict[str, np.ndarray] = {}
    models = _models()
    y15 = y
    for completed, (name, model) in enumerate(models.items(), start=1):
        t0 = time.monotonic()
        model.fit(X[train_mask], y15[train_mask])
        probability = model.predict_proba(X[test_mask])[:, 1]
        oos_probabilities[name] = probability.copy()
        actual = y15[test_mask]
        auc = float(roc_auc_score(actual, probability))
        brier = float(brier_score_loss(actual, probability))
        logloss = float(log_loss(actual, probability, labels=[0, 1]))
        oos_returns = returns[test_mask]
        selected_count = max(1, int(np.ceil(len(probability) * 0.10)))
        order = np.argsort(probability)[-selected_count:]
        selected_returns = oos_returns[order]
        # Comparison baselines share the exact same labels and costs.
        rng = np.random.default_rng(71)
        random_means = [
            float(np.mean(rng.choice(oos_returns, size=selected_count, replace=False)))
            for _ in range(200)
        ]
        results[name] = {
            "validation": {
                "n": len(actual),
                "positive_rate": float(actual.mean()),
                "auc": auc,
                "brier": brier,
                "log_loss": logloss,
                "calibration_bins": _calibration(actual, probability),
            },
            "oos_ranked_top_decile": {
                "n": selected_count,
                "mean_proxy_adjusted_curve_mark": float(selected_returns.mean()),
                "median_proxy_adjusted_curve_mark": float(np.median(selected_returns)),
                "positive_rate": float((selected_returns > 0).mean()),
                "catastrophic_rate_le_minus_50pct": float((selected_returns <= -0.5).mean()),
                "worst_proxy_adjusted_curve_mark": float(selected_returns.min()),
                "observation_profit_factor_proxy": _mark_summary(selected_returns)[
                    "observation_profit_factor_proxy"
                ],
            },
            "oos_all_discoveries": {
                "n": len(oos_returns),
                "mean_proxy_adjusted_curve_mark": float(oos_returns.mean()),
                "median_proxy_adjusted_curve_mark": float(np.median(oos_returns)),
                "positive_rate": float((oos_returns > 0).mean()),
                "catastrophic_rate_le_minus_50pct": float((oos_returns <= -0.5).mean()),
            },
            "matched_random_top_decile_mean_proxy_adjusted_curve_mark": {
                "mean_proxy_adjusted_curve_mark": float(np.mean(random_means)),
                "p05": float(np.quantile(random_means, 0.05)),
                "p95": float(np.quantile(random_means, 0.95)),
            },
            "fit_seconds": round(time.monotonic() - t0, 2),
        }
        # Artifacts remain challengers, never loaded by the serving engine.
        import joblib

        joblib.dump(model, artifact_dir / f"{name}_positive_curve_mark_15m.joblib", compress=3)
        _write_progress(run_id, "training_profitable_exit_classifiers", completed, 4)
        del model, probability
        gc.collect()

    # Test whether the only captured developer-history signal and the early
    # wallet-aggregate features add value beyond price, reserve and activity
    # signals. The same old OOS block is used for diagnosis only, never for
    # strategy promotion. Full-wallet P/L and funding history are absent.
    wallet_feature_names = {
        "creator_prior_launches_in_capture",
        "log_first_minute_buyers",
        "buyer_growth_30_to_60s",
        "top_buyer_volume_share",
        "buyer_hhi",
    }
    ablation_specs = {
        "full_feature_set": list(range(len(MODEL_FEATURES))),
        "without_creator_launch_history": [
            i
            for i, name in enumerate(MODEL_FEATURES)
            if name != "creator_prior_launches_in_capture"
        ],
        "without_wallet_aggregate_features": [
            i for i, name in enumerate(MODEL_FEATURES) if name not in wallet_feature_names
        ],
    }
    wallet_ablation: dict[str, dict] = {}
    oos_indices = np.flatnonzero(test_mask)
    for ablation_name, feature_indices in ablation_specs.items():
        if ablation_name == "full_feature_set":
            probability = oos_probabilities["lightgbm"]
        else:
            ablation_model = _models()["lightgbm"]
            ablation_model.fit(X[train_mask][:, feature_indices], y[train_mask])
            probability = ablation_model.predict_proba(X[test_mask][:, feature_indices])[:, 1]
            joblib.dump(ablation_model, artifact_dir / f"{ablation_name}.joblib", compress=3)
        selected = _top_decile_indices(probability, np.arange(int(test_mask.sum())))
        selected_global = oos_indices[selected]
        wallet_ablation[ablation_name] = {
            "features": [MODEL_FEATURES[i] for i in feature_indices],
            "oos_classification": _binary_metrics(y[test_mask], probability),
            "top_decile_proxy_adjusted_mark": _mark_summary(returns[selected_global]),
        }

    # A regression model estimates net-return distribution. Quantiles are
    # trained only from the chronological training interval; no threshold is
    # selected using untouched future rows.
    from lightgbm import LGBMClassifier, LGBMRegressor

    regression: dict[str, dict] = {}
    quantile_models = {}
    quantile_predictions: dict[str, np.ndarray] = {}
    for alpha, label in ((0.1, "q10"), (0.5, "q50"), (0.9, "q90")):
        _write_progress(run_id, f"training_net_return_{label}", 4, 4)
        model = make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            LGBMRegressor(
                objective="quantile",
                alpha=alpha,
                n_estimators=100,
                max_depth=3,
                num_leaves=7,
                min_child_samples=40,
                n_jobs=1,
                verbosity=-1,
                random_state=71,
            ),
        )
        model.fit(X[train_mask], returns[train_mask])
        prediction = model.predict(X[test_mask])
        regression[label] = {
            "mae": float(mean_absolute_error(returns[test_mask], prediction)),
            "mean_prediction": float(np.mean(prediction)),
            "observed_coverage": float(np.mean(returns[test_mask] <= prediction))
            if label != "q50"
            else None,
        }
        quantile_models[label] = model
        quantile_predictions[label] = prediction
        import joblib

        joblib.dump(model, artifact_dir / f"lightgbm_{label}_net_return_15m.joblib", compress=3)
    del quantile_models
    gc.collect()

    # Direct conditional-mean regression makes the main target economic, while
    # risk heads estimate downside and reserve sufficiency separately. All are
    # still labels on curve marks. No executable exit evidence exists in this
    # source, so the executable-profit probability intentionally remains null.
    expected_return_model = make_pipeline(
        SimpleImputer(strategy="median", add_indicator=True),
        LGBMRegressor(
            objective="regression",
            n_estimators=120,
            max_depth=3,
            num_leaves=7,
            min_child_samples=40,
            reg_lambda=2.0,
            n_jobs=1,
            verbosity=-1,
            random_state=73,
        ),
    )
    expected_return_model.fit(X[train_mask], returns[train_mask])
    expected_return_prediction = expected_return_model.predict(X[test_mask])
    _expected_path = artifact_dir / "lightgbm_expected_curve_mark_return_15m.joblib"
    import joblib

    joblib.dump(expected_return_model, _expected_path, compress=3)
    oos_indices = np.flatnonzero(test_mask)
    expected_top = _top_decile_indices(expected_return_prediction, np.arange(len(oos_indices)))
    expected_top_global = oos_indices[expected_top]
    expected_top_summary = _mark_summary(returns[expected_top_global])
    expected_spearman = spearmanr(returns[test_mask], expected_return_prediction)
    expected_return_result = {
        "target": "proxy-adjusted constant-product curve mark return after modeled fees and fixed network cost",
        "oos_reuse_warning": "This holdout has already been inspected in earlier challenger reports; this fit is diagnostic, not independent confirmation.",
        "oos": {
            "n": int(test_mask.sum()),
            "mean_absolute_error": float(
                mean_absolute_error(returns[test_mask], expected_return_prediction)
            ),
            "root_mean_squared_error": float(
                mean_squared_error(returns[test_mask], expected_return_prediction) ** 0.5
            ),
            "spearman_rank_correlation": _finite_number(expected_spearman.statistic),
            "actual": _mark_summary(returns[test_mask]),
            "predicted_mean": float(expected_return_prediction.mean()),
            "top_decile": expected_top_summary,
            "matched_random_top_decile_mean": float(
                np.mean(
                    [
                        np.mean(
                            rng.choice(returns[test_mask], size=len(expected_top), replace=False)
                        )
                        for _ in range(500)
                    ]
                )
            ),
        },
    }

    catastrophe_target = (returns <= -0.50).astype(np.int8)
    catastrophe_result = {
        "definition": "proxy-adjusted curve mark return <= -50% by 15m at a fixed 0.05 SOL stake",
        "not_a_realized_loss_probability": True,
    }
    if len(np.unique(catastrophe_target[train_mask])) == 2:
        catastrophe_model = make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            LGBMClassifier(
                n_estimators=100,
                max_depth=3,
                num_leaves=7,
                min_child_samples=40,
                reg_lambda=2.0,
                n_jobs=1,
                verbosity=-1,
                random_state=79,
            ),
        )
        catastrophe_model.fit(X[train_mask], catastrophe_target[train_mask])
        catastrophe_probability = catastrophe_model.predict_proba(X[test_mask])[:, 1]
        joblib.dump(
            catastrophe_model,
            artifact_dir / "lightgbm_catastrophic_mark_risk_15m.joblib",
            compress=3,
        )
        catastrophe_result["oos"] = _binary_metrics(
            catastrophe_target[test_mask], catastrophe_probability
        )
        catastrophe_result["status"] = "fitted_research_proxy_only"
    else:
        catastrophe_result["oos"] = {"n": int(test_mask.sum()), "auc": None}
        catastrophe_result["status"] = "insufficient_training_class_support"

    reserve_target = outcomes[target_name]["reserve_feasibility"]
    reserve_train = train_time & np.isin(reserve_target, (0, 1))
    reserve_test = test_time & np.isin(reserve_target, (0, 1))
    reserve_model_result: dict = {
        "definition": "observed real curve SOL reserve compared with estimated 0.05 SOL exit proceeds",
        "interpretation": "Reserve sufficiency proxy only; it is not transaction simulation or proof of sellability.",
        "sellability_verified_rows": 0,
    }
    if (
        int(reserve_train.sum()) >= 200
        and int(reserve_test.sum()) >= 50
        and len(np.unique(reserve_target[reserve_train])) == 2
    ):
        reserve_model = make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            LGBMClassifier(
                n_estimators=80,
                max_depth=3,
                num_leaves=7,
                min_child_samples=40,
                n_jobs=1,
                verbosity=-1,
                random_state=83,
            ),
        )
        reserve_model.fit(X[reserve_train], reserve_target[reserve_train].astype(np.int8))
        reserve_probability = reserve_model.predict_proba(X[reserve_test])[:, 1]
        joblib.dump(
            reserve_model,
            artifact_dir / "lightgbm_reserve_sufficiency_proxy_15m.joblib",
            compress=3,
        )
        reserve_model_result["oos"] = _binary_metrics(
            reserve_target[reserve_test].astype(np.int8), reserve_probability
        )
        reserve_model_result["status"] = "fitted_research_proxy_only"
    else:
        reserve_model_result["status"] = "insufficient_class_support"
        reserve_model_result["oos"] = {"n": int(reserve_test.sum())}

    entry_real = data["entry_real_sol"].to_numpy().astype(np.float64)
    exit_real = data["real_15m"].to_numpy().astype(np.float64)
    liquidity_known = (
        (train_time | test_time)
        & np.isfinite(entry_real)
        & np.isfinite(exit_real)
        & (entry_real > 0)
        & (exit_real >= 0)
    )
    liquidity_target = np.zeros(data.height, dtype=np.int8)
    liquidity_target[liquidity_known] = (
        exit_real[liquidity_known] <= 0.30 * entry_real[liquidity_known]
    ).astype(np.int8)
    liquidity_train = train_time & liquidity_known
    liquidity_test = test_time & liquidity_known
    liquidity_result: dict = {
        "definition": "15m observed real curve reserve <= 30% of entry reserve",
        "interpretation": "Curve-reserve deterioration proxy; not proof of liquidity-provider intent or executable liquidity.",
        "not_lp_withdrawal_evidence": True,
    }
    if (
        int(liquidity_train.sum()) >= 200
        and int(liquidity_test.sum()) >= 50
        and len(np.unique(liquidity_target[liquidity_train])) == 2
    ):
        liquidity_model = make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            LGBMClassifier(
                n_estimators=80,
                max_depth=3,
                num_leaves=7,
                min_child_samples=40,
                n_jobs=1,
                verbosity=-1,
                random_state=89,
            ),
        )
        liquidity_model.fit(X[liquidity_train], liquidity_target[liquidity_train])
        liquidity_probability = liquidity_model.predict_proba(X[liquidity_test])[:, 1]
        joblib.dump(
            liquidity_model,
            artifact_dir / "lightgbm_reserve_deterioration_proxy_15m.joblib",
            compress=3,
        )
        liquidity_result["oos"] = _binary_metrics(
            liquidity_target[liquidity_test], liquidity_probability
        )
        liquidity_result["status"] = "fitted_research_proxy_only"
    else:
        liquidity_result["status"] = "insufficient_class_support"
        liquidity_result["oos"] = {"n": int(liquidity_test.sum())}

    risk_adjusted_score = expected_return_prediction + np.minimum(quantile_predictions["q10"], 0.0)
    risk_adjusted_order = np.argsort(risk_adjusted_score)
    risk_adjusted_global = oos_indices[risk_adjusted_order[-len(expected_top) :]]
    stress_selected = {}
    for name, series in outcomes[target_name]["sensitivity"].items():
        selected = series[expected_top_global]
        stress_selected[name] = _mark_summary(selected)

    feature_associations = []
    for index, name in enumerate(MODEL_FEATURES):
        values = X[test_mask, index]
        valid = np.isfinite(values) & np.isfinite(returns[test_mask])
        if int(valid.sum()) < 30 or np.nanstd(values[valid]) == 0:
            continue
        correlation = spearmanr(values[valid], returns[test_mask][valid]).statistic
        feature_associations.append(
            {
                "feature": name,
                "n": int(valid.sum()),
                "spearman_rho_with_future_curve_mark": _finite_number(correlation),
            }
        )
    feature_associations.sort(
        key=lambda item: abs(item["spearman_rho_with_future_curve_mark"] or 0.0), reverse=True
    )

    oos_days = {}
    for day in np.unique(np.floor(times[test_mask] / 86400).astype(np.int64)):
        day_mask = test_mask & (np.floor(times / 86400).astype(np.int64) == day)
        stamp = datetime.fromtimestamp(int(day) * 86400, UTC).date().isoformat()
        oos_days[stamp] = _mark_summary(returns[day_mask])

    total_oos = int(test_time.sum())
    executable_target = {
        "status": "unavailable",
        "probability_profitable_executable_exit": None,
        "verified_executable_exit_labels": 0,
        "reason": "The dataset has reserve-state curve marks but no token-specific unsigned sell simulation or verified executed exit outcomes.",
    }
    duration_target = {
        "status": "unavailable",
        "expected_holding_duration_seconds": None,
        "reason": "Sparse fixed-horizon reserve snapshots do not identify a point-in-time executable exit or censoring time.",
    }
    economic_targets = {
        "oos_label_population": {
            "total_launches": total_oos,
            "known_15m_curve_marks": int(test_mask.sum()),
            "unknown_or_stale_15m_marks": int((test_time & ~known).sum()),
            "known_mark_coverage": float(test_mask.sum() / total_oos) if total_oos else None,
            "known_mark_subset_is_not_the_full_launch_population": True,
        },
        "expected_net_return_proxy": expected_return_result,
        "expected_downside_proxy": {
            "target": "conditional 10th percentile of proxy-adjusted curve mark return",
            "existing_quantile_model_oos": regression["q10"],
            "risk_adjusted_rank_formula": "mean_return_prediction + min(q10_prediction, 0); fixed diagnostic formula, not optimized on this holdout",
            "risk_adjusted_top_decile": _mark_summary(returns[risk_adjusted_global]),
        },
        "catastrophic_loss_proxy": catastrophe_result,
        "reserve_sufficiency_proxy": reserve_model_result,
        "liquidity_deterioration_proxy": liquidity_result,
        "profitable_executable_exit": executable_target,
        "expected_holding_duration": duration_target,
        "expected_return_rank_top_decile_cost_stress": stress_selected,
        "oos_by_utc_day": oos_days,
        "point_in_time_feature_associations": {
            "interpretation": "Descriptive Spearman associations on the previously inspected OOS marked subset; non-causal and not a fresh validation set.",
            "features": feature_associations,
        },
        "wallet_feature_ablation": {
            "interpretation": "Diagnostic comparison of early wallet aggregates and creator launch count within the capture; no wallet profit, funding graph or identity-cluster history is available.",
            "oos_reuse_warning": "Same previously inspected holdout; exploratory only.",
            "results": wallet_ablation,
        },
        "period_and_selection_limit": "The same October cohort/holdout has appeared in earlier experiments; all added heads and feature associations are exploratory and do not qualify a strategy.",
    }

    horizon_summary = {}
    for horizon, values in outcomes.items():
        series = values["proxy_adjusted_curve_mark_return_0_05"]
        valid_oos = test_time & np.isfinite(series)
        sample = series[valid_oos]
        reserve = values["reserve_feasibility"][valid_oos]
        fee_source = values["fee_source"][valid_oos]
        horizon_summary[horizon] = {
            "known_oos_marks": int(valid_oos.sum()),
            "observed_sell_fee_rows_oos": int((fee_source == 0).sum()),
            "post_entry_transaction_fee_proxy_rows_oos": int((fee_source == 1).sum()),
            "entry_buy_fee_fallback_rows_oos": int((fee_source == 2).sum()),
            "unknown_oos_marks": int((test_time & ~np.isfinite(series)).sum()),
            "observed_real_reserve_sufficient_for_0_05_sol_position": int((reserve == 1).sum()),
            "observed_real_reserve_insufficient_for_0_05_sol_position": int((reserve == 0).sum()),
            "reserve_comparison_unknown": int((reserve < 0).sum()),
            "median_proxy_adjusted_curve_mark_return_at_0_05_sol": _finite_number(np.median(sample))
            if len(sample)
            else None,
            "mean_proxy_adjusted_curve_mark_return_at_0_05_sol": _finite_number(np.mean(sample))
            if len(sample)
            else None,
            "positive_rate": _finite_number(np.mean(sample > 0)) if len(sample) else None,
        }

    # Compare ML ranking with simple discovery-time heuristics on the exact
    # same untouched OOS rows and labels. These are baselines, not strategies.
    oos_indices = np.flatnonzero(test_mask)
    discovery_baselines = {}
    for name, column, descending in (
        ("all_discoveries_no_selection", None, True),
        ("first_minute_unique_buyers", "unique_buyers_60", True),
        ("first_minute_buy_volume", "buy_volume_sol_60", True),
        ("buyer_diversity_low_hhi", "buyer_hhi", False),
    ):
        if column is None:
            chosen = oos_indices
        else:
            raw = data[column].to_numpy().astype(np.float64)[oos_indices]
            valid = np.isfinite(raw)
            candidates = oos_indices[valid]
            if not len(candidates):
                discovery_baselines[name] = {"n": 0, "mean_curve_mark": None}
                continue
            count = max(1, int(np.ceil(len(candidates) * 0.10)))
            order = np.argsort(raw[valid])
            if descending:
                order = order[::-1]
            chosen = candidates[order[:count]]
        values = returns[chosen]
        discovery_baselines[name] = {
            "n": int(len(values)),
            "mean_proxy_adjusted_curve_mark": float(np.mean(values)),
            "median_proxy_adjusted_curve_mark": float(np.median(values)),
            "positive_rate": float(np.mean(values > 0)),
            "catastrophic_rate_le_minus_50pct": float(np.mean(values <= -0.5)),
        }

    position_and_fee_sensitivity = {}
    for key, series in outcomes["15m"]["sensitivity"].items():
        selected = series[test_mask & np.isfinite(series)]
        position_and_fee_sensitivity[key] = {
            "oos_marks": int(len(selected)),
            "mean_proxy_adjusted_curve_mark": _finite_number(np.mean(selected))
            if len(selected)
            else None,
            "median_proxy_adjusted_curve_mark": _finite_number(np.median(selected))
            if len(selected)
            else None,
            "positive_rate": _finite_number(np.mean(selected > 0)) if len(selected) else None,
        }

    report = {
        "created_at": datetime.now(UTC).isoformat(),
        "run_id": run_id,
        "model_spec_version": MODEL_SPEC_VERSION,
        "source": "Slinky21/Pumpfun_v2_dataset",
        "source_revision": "c4ee64e1e85ef2db1d2272f6fbaab76136175d94",
        "source_license": "CC-BY-4.0",
        "status": "research_only_not_promoted",
        "feature_cutoff": "First 60 seconds after verified create event only.",
        "feature_limitations": [
            "Direction is unknown for many transactions and no explicit sell-side rows were found in the processed cohorts; seller, sell-pressure and creator-sell features are excluded from training.",
            "Unknown-side events contribute reserve-state marks and total classified-event counts only; they are never counted as buys or sells.",
        ],
        "entry_assumption": "Delayed curve-state entry 60-62 seconds after create; no fill or sellability claim.",
        "exit_assumption": "Observed reserve state at fixed horizon, no more than 30 seconds stale; constant-product curve marks only. Outcomes are not executable trade returns.",
        "position_sizes": FIXED_POSITION_SIZES,
        "selected_training_stake_for_model_labels_sol": 0.05,
        "fee_model": {
            "buy_fee": "Observed combined protocol and creator fee basis points from identified buy rows.",
            "sell_fee": "No explicit sell-side fee rows were found for the marked cohort; net-return labels use the latest combined fee basis points from any observed transaction after entry, or the entry buy fee if unavailable, as a documented proxy.",
            "proxy_status": "Estimate only; never treated as verified sell fee or sellability evidence.",
            "network_cost_per_transaction_sol": NETWORK_FEE_PER_TX_SOL,
            "network_cost_source": "Existing pinned PumpDataFun transaction sample median used by the pre-existing research harness; cross-source estimate, not a Pumpfun V2 observed fee.",
            "priority_fee": "Unavailable in the V2 trade records and not included.",
            "failed_transaction_cost": "Unavailable for this source slice and not included in supervised marks.",
        },
        "label_semantics": {
            "target": "Positive proxy-adjusted constant-product curve mark at 15m for a 0.05 SOL all-in hypothetical position.",
            "sellability": "Not established. Real reserve sufficiency is reported separately; even a sufficient reserve comparison is not an unsigned transaction simulation or proof of executable sellability.",
            "reserve_gate": "Training labels retain valid timestamped curve marks even when the modeled position exceeds observed real SOL reserves. Those rows are price-movement observations only and are counted separately as reserve-insufficient.",
        },
        "split": {
            "method": "Chronological 70/30 by launch time with 3662-second purge before OOS boundary.",
            "boundary_epoch": boundary,
            "training_start_epoch": float(np.nanmin(times[train_time])),
            "training_end_epoch": float(np.nanmax(times[train_time])),
            "oos_start_epoch": float(np.nanmin(times[test_time])),
            "oos_end_epoch": float(np.nanmax(times[test_time])),
            "train_examples_with_known_15m_outcome": int(train_mask.sum()),
            "oos_examples_with_known_15m_outcome": int(test_mask.sum()),
            "purged_train_examples": int(
                (np.isfinite(times) & (times < boundary) & ~train_time).sum()
            ),
        },
        "outcomes_by_horizon": horizon_summary,
        "positive_proxy_adjusted_curve_mark_models_15m": results,
        "economic_targets": economic_targets,
        "matched_discovery_baselines_15m": discovery_baselines,
        "position_and_sell_fee_stress_sensitivity_15m": position_and_fee_sensitivity,
        "net_return_quantile_models_15m": regression,
        "catastrophic_loss": {
            "definition": "Proxy-adjusted constant-product curve mark <= -50% at 15m, fixed 0.05 SOL stake.",
            "training_rows": int(train_mask.sum()),
            "oos_event_rate": float(cat[test_mask].mean()),
            "note": "A dedicated catastrophic classifier requires sufficient events; this run reports observed OOS rate only. This is not a realized loss rate.",
        },
        "promotion_decision": {
            "status": "rejected_for_promotion",
            "reasons": [
                "This historical holdout has already been inspected across multiple challengers.",
                "Verified token-specific executable-exit labels are unavailable.",
                "No model has at least 100 independent completed executable paper outcomes.",
                "The source has no observed sell-fee rows; sell-fee and network assumptions remain incomplete.",
            ],
            "strict_risk_gates_unchanged": True,
        },
        "artifacts": str(artifact_dir.relative_to(LAB)),
        "elapsed_seconds": round(time.monotonic() - started, 2),
        "disclaimer": "Model scores predict historical proxy-adjusted curve marks only. They are not executable or realized profits, do not establish sellability, and are not promoted to serving or paper-order eligibility.",
    }
    target = artifact_dir / "report.json"
    target.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    latest = REPORT_DIR / "latest.json"
    temp = latest.with_suffix(".tmp")
    temp.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    temp.replace(latest)
    _append_jsonl(
        RUN_HISTORY,
        {
            "run_id": run_id,
            "created_at": report["created_at"],
            "status": report["status"],
            "oos_samples": economic_targets["oos_label_population"]["known_15m_curve_marks"],
            "oos_mark_coverage": economic_targets["oos_label_population"]["known_mark_coverage"],
            "expected_return_mae": expected_return_result["oos"]["mean_absolute_error"],
            "expected_return_top_decile_median": expected_top_summary[
                "median_proxy_adjusted_curve_mark"
            ],
            "catastrophe_auc": catastrophe_result["oos"].get("auc"),
            "promotion_status": report["promotion_decision"]["status"],
        },
    )
    _write_progress(run_id, "complete_research_only_not_promoted", 4, 4)
    return report


def _calibration(actual: np.ndarray, probability: np.ndarray) -> list[dict]:
    result = []
    bins = np.linspace(0, 1, 11)
    for lower, upper in zip(bins[:-1], bins[1:], strict=True):
        mask = (probability >= lower) & (probability < upper if upper < 1 else probability <= upper)
        if mask.any():
            result.append(
                {
                    "lower": float(lower),
                    "upper": float(upper),
                    "n": int(mask.sum()),
                    "mean_prediction": float(probability[mask].mean()),
                    "observed_positive_rate": float(actual[mask].mean()),
                }
            )
    return result


if __name__ == "__main__":
    try:
        result = run()
    except Exception as exc:
        previous_progress = _read_json(PROGRESS, {})
        _append_jsonl(
            FAILED_RUNS,
            {
                "attempted_at": datetime.now(UTC).isoformat(),
                "run_id": previous_progress.get("run_id"),
                "last_phase": previous_progress.get("phase"),
                "error_type": type(exc).__name__,
            },
        )
        _write_progress(
            datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ"),
            f"failed:{type(exc).__name__}",
        )
        print(json.dumps({"status": "failed", "error_type": type(exc).__name__}), flush=True)
        raise
    print(json.dumps(result, indent=2, allow_nan=False), flush=True)
