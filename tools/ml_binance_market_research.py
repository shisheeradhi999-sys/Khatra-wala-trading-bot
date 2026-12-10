"""Offline, non-commercial market-regime and daily-crypto research.

Uses only checksummed Binance Vision daily Spot klines. The source license is
CC-BY-NC-SA-4.0; derived features/models remain research-only, are not loaded by
the API, and must not be used for live or commercial signal generation.
"""
# ruff: noqa: E402 -- native model libraries are imported after thread caps.

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import time
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path

for _name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS"):
    os.environ[_name] = "1"

import numpy as np
import polars as pl
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, f1_score, log_loss, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

try:
    from .acquire_binance_vision_daily import (
        HEADER,
        LICENSE,
        MANIFEST,
        ROOT,
        _archive_row_count,
        _parse_checksum,
        _timestamp_ms,
    )
    from .ml_support import can_start_research, resource_status
except ImportError:  # Run directly from tools/ on Windows.
    from acquire_binance_vision_daily import (
        HEADER,
        LICENSE,
        MANIFEST,
        ROOT,
        _archive_row_count,
        _parse_checksum,
        _timestamp_ms,
    )
    from ml_support import can_start_research, resource_status

LAB = ROOT / "outputs" / "ml_lab"
RUNS = LAB / "runs" / "binance_vision"
FEATURE_FILE = LAB / "binance_vision_daily_features.parquet"
FEATURES = (
    "ret_1d",
    "ret_7d",
    "ret_30d",
    "vol_7d",
    "vol_30d",
    "range_pct",
    "log_quote_volume",
    "quote_volume_z30",
    "log_trade_count",
    "taker_buy_ratio",
    "btc_ret_1d",
    "btc_ret_7d",
    "btc_ret_30d",
    "btc_vol_30d",
    "eth_ret_1d",
    "eth_ret_7d",
    "eth_ret_30d",
    "eth_vol_30d",
    "sol_ret_1d",
    "sol_ret_7d",
    "sol_ret_30d",
    "sol_vol_30d",
)
ROUND_TRIP_COSTS = {"base_20bps": 0.002, "stress_50bps": 0.005, "stress_100bps": 0.01}
MIN_RAM_BYTES = 3 * 1024**3


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_archive_rows(manifest: dict) -> tuple[list[dict], dict]:
    if manifest.get("license") != LICENSE:
        raise RuntimeError(
            "Binance data license metadata does not match the required non-commercial license"
        )
    if manifest.get("failures"):
        raise RuntimeError("Binance data acquisition manifest contains missing/failed archives")
    records: list[dict] = []
    quality = {
        symbol: {"archives": 0, "archive_rows": 0, "invalid_rows": 0}
        for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT")
    }
    seen: set[tuple[str, date]] = set()
    for item in manifest.get("archives", []):
        symbol = item["symbol"]
        archive = (ROOT / item["archive"]).resolve()
        if ROOT.resolve() not in archive.parents or not archive.is_file():
            raise RuntimeError("A manifest archive path is missing or outside the project")
        checksum_path = archive.with_name(archive.name + ".CHECKSUM")
        if not checksum_path.is_file():
            raise RuntimeError("A downloaded archive lacks its vendor checksum file")
        expected = _parse_checksum(checksum_path.read_bytes(), archive.name)
        actual = _sha256(archive)
        if expected != actual or expected != item.get("sha256"):
            raise RuntimeError("A downloaded Binance archive failed checksum verification")
        payload = archive.read_bytes()
        member_name = f"{symbol}-1d-{item['month']}.csv"
        row_count, _, _ = _archive_row_count(payload, member_name)
        if row_count != item.get("rows"):
            raise RuntimeError("A Binance archive row count differs from its acquisition manifest")
        quality[symbol]["archives"] += 1
        quality[symbol]["archive_rows"] += row_count
        with zipfile.ZipFile(io.BytesIO(payload)) as zipped:
            with zipped.open(member_name) as raw:
                reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8", newline=""))
                first = next(reader, None)
                if first == HEADER:
                    pass
                elif first:
                    reader = iter([first, *reader])
                else:
                    continue
                for row in reader:
                    if len(row) != len(HEADER):
                        quality[symbol]["invalid_rows"] += 1
                        continue
                    try:
                        stamp = _timestamp_ms(row[0])
                        day = datetime.fromtimestamp(stamp / 1000, UTC).date()
                        opened, high, low, close, volume = map(float, row[1:6])
                        quote_volume = float(row[7])
                        trades = int(row[8])
                        taker_buy_base = float(row[9])
                        taker_buy_quote = float(row[10])
                        if (
                            min(opened, high, low, close) <= 0
                            or volume < 0
                            or quote_volume < 0
                            or trades < 0
                        ):
                            raise ValueError("nonpositive or negative market field")
                        if high < max(opened, close, low) or low > min(opened, close, high):
                            raise ValueError("inconsistent OHLC bounds")
                        if taker_buy_base < 0 or taker_buy_quote < 0:
                            raise ValueError("negative taker buy volume")
                    except (ValueError, OverflowError):
                        quality[symbol]["invalid_rows"] += 1
                        continue
                    key = (symbol, day)
                    if key in seen:
                        raise RuntimeError(
                            f"Duplicate daily observation detected for {symbol} {day.isoformat()}"
                        )
                    seen.add(key)
                    records.append(
                        {
                            "symbol": symbol,
                            "date": day,
                            "open": opened,
                            "high": high,
                            "low": low,
                            "close": close,
                            "volume": volume,
                            "quote_volume": quote_volume,
                            "trade_count": trades,
                            "taker_buy_base_volume": taker_buy_base,
                            "taker_buy_quote_volume": taker_buy_quote,
                            "source_archive": item["archive"],
                        }
                    )
    if not records or sum(part["invalid_rows"] for part in quality.values()):
        raise RuntimeError("The verified Binance dataset contains zero data or invalid rows")
    frame = pl.DataFrame(records).sort("symbol", "date")
    actual_counts = frame.group_by("symbol").len().to_dicts()
    for row in actual_counts:
        quality[row["symbol"]]["unique_daily_observations"] = row["len"]
    quality["global"] = {
        "unique_daily_observations": frame.height,
        "duplicate_observations": 0,
        "missing_calendar_days_within_symbol_range": {},
        "first_observation_by_symbol": {},
        "last_observation_by_symbol": {},
    }
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        dates = frame.filter(pl.col("symbol") == symbol)["date"].to_list()
        if not dates:
            raise RuntimeError(f"No observations were acquired for {symbol}")
        expected_days = (dates[-1] - dates[0]).days + 1
        quality["global"]["missing_calendar_days_within_symbol_range"][symbol] = (
            expected_days - len(dates)
        )
        quality["global"]["first_observation_by_symbol"][symbol] = dates[0].isoformat()
        quality["global"]["last_observation_by_symbol"][symbol] = dates[-1].isoformat()
    return records, quality


def _features_and_labels(records: list[dict]) -> pl.DataFrame:
    frame = (
        pl.DataFrame(records)
        .sort("symbol", "date")
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1).over("symbol") - 1).alias("ret_1d"),
            (pl.col("close") / pl.col("close").shift(7).over("symbol") - 1).alias("ret_7d"),
            (pl.col("close") / pl.col("close").shift(30).over("symbol") - 1).alias("ret_30d"),
            ((pl.col("high") - pl.col("low")) / pl.col("close")).alias("range_pct"),
            pl.col("quote_volume").log1p().alias("log_quote_volume"),
            pl.col("trade_count").log1p().alias("log_trade_count"),
            (pl.col("taker_buy_quote_volume") / pl.col("quote_volume")).alias("taker_buy_ratio"),
            pl.col("close").shift(-1).over("symbol").alias("next_close"),
            pl.col("open").shift(-1).over("symbol").alias("next_open"),
            pl.col("date").shift(-1).over("symbol").alias("next_date"),
        )
        .with_columns(
            pl.col("ret_1d")
            .rolling_std(window_size=7, min_samples=5)
            .over("symbol")
            .alias("vol_7d"),
            pl.col("ret_1d")
            .rolling_std(window_size=30, min_samples=20)
            .over("symbol")
            .alias("vol_30d"),
            pl.col("log_quote_volume")
            .rolling_mean(window_size=30, min_samples=20)
            .over("symbol")
            .alias("qv_mean30"),
            pl.col("log_quote_volume")
            .rolling_std(window_size=30, min_samples=20)
            .over("symbol")
            .alias("qv_std30"),
        )
        .with_columns(
            ((pl.col("log_quote_volume") - pl.col("qv_mean30")) / pl.col("qv_std30")).alias(
                "quote_volume_z30"
            ),
            (pl.col("next_close") / pl.col("next_open")).alias("next_intraday_gross_return_ratio"),
            (pl.col("next_date") - pl.col("date")).dt.total_days().alias("next_day_gap"),
        )
    )
    wide = (
        frame.select("date", "symbol", "close")
        .pivot(on="symbol", index="date", values="close", aggregate_function="last")
        .sort("date")
    )
    market_exprs = []
    for symbol, prefix in (("BTCUSDT", "btc"), ("ETHUSDT", "eth"), ("SOLUSDT", "sol")):
        for lag, suffix in ((1, "1d"), (7, "7d"), (30, "30d")):
            market_exprs.append(
                (pl.col(symbol) / pl.col(symbol).shift(lag) - 1).alias(f"{prefix}_ret_{suffix}")
            )
        one_day = pl.col(symbol) / pl.col(symbol).shift(1) - 1
        market_exprs.append(
            one_day.rolling_std(window_size=30, min_samples=20).alias(f"{prefix}_vol_30d")
        )
    wide = wide.with_columns(market_exprs)
    frame = frame.join(
        wide.select("date", *[c for c in wide.columns if c != "date"]), on="date", how="left"
    )
    frame = frame.with_columns(
        *[
            ((pl.col("next_intraday_gross_return_ratio") * (1 - ROUND_TRIP_COSTS[name])) - 1).alias(
                f"next_net_{name}"
            )
            for name in ROUND_TRIP_COSTS
        ],
    )
    # Seven-day BTC regime target is defined from future BTC closes; feature
    # columns above contain only prices known through the decision day's close.
    btc_close = wide.select("date", pl.col("BTCUSDT").alias("btc_close"))
    btc_regime = (
        btc_close.with_columns(
            pl.col("btc_close").shift(-7).alias("btc_close_7d_future"),
            pl.col("date").shift(-7).alias("btc_regime_label_date"),
        )
        .with_columns(
            (pl.col("btc_close_7d_future") / pl.col("btc_close") - 1).alias("btc_future_ret_7d")
        )
        .with_columns(
            pl.when(pl.col("btc_future_ret_7d") > 0.05)
            .then(pl.lit("bull"))
            .when(pl.col("btc_future_ret_7d") < -0.05)
            .then(pl.lit("bear"))
            .otherwise(pl.lit("sideways"))
            .alias("btc_regime_next_7d")
        )
        .select("date", "btc_regime_next_7d", "btc_future_ret_7d")
    )
    frame = frame.join(btc_regime, on="date", how="left")
    valid_gap = pl.col("next_day_gap") == 1
    frame = frame.with_columns(
        pl.when(valid_gap)
        .then(pl.col("next_net_base_20bps") > 0)
        .otherwise(None)
        .alias("next_day_positive_net_20bps"),
        pl.when(valid_gap)
        .then(pl.col("next_net_base_20bps"))
        .otherwise(None)
        .alias("next_day_net_return_20bps"),
    )
    return frame


def _models():
    from catboost import CatBoostClassifier
    from lightgbm import LGBMClassifier
    from xgboost import XGBClassifier

    return {
        "logistic": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            StandardScaler(),
            LogisticRegression(C=0.1, max_iter=300, class_weight="balanced", random_state=121),
        ),
        "lightgbm": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            LGBMClassifier(
                n_estimators=80,
                max_depth=3,
                num_leaves=7,
                min_child_samples=30,
                n_jobs=1,
                verbosity=-1,
                random_state=121,
            ),
        ),
        "xgboost": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            XGBClassifier(
                n_estimators=80,
                max_depth=3,
                min_child_weight=20,
                learning_rate=0.04,
                reg_lambda=3.0,
                n_jobs=1,
                tree_method="hist",
                eval_metric="logloss",
                random_state=121,
            ),
        ),
        "catboost": make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            CatBoostClassifier(
                iterations=80,
                depth=3,
                learning_rate=0.04,
                l2_leaf_reg=5,
                thread_count=1,
                verbose=False,
                allow_writing_files=False,
                random_seed=121,
            ),
        ),
    }


def _daily_strategy_stats(frame: pl.DataFrame, selected: np.ndarray) -> dict:
    rows = frame.select("date", "symbol", "next_net_base_20bps").to_dicts()
    grouped: dict[date, list[float]] = {}
    for index, row in enumerate(rows):
        value = row["next_net_base_20bps"]
        if selected[index] and value is not None and np.isfinite(value):
            grouped.setdefault(row["date"], []).append(float(value))
    date_list = sorted({row["date"] for row in rows if row["next_net_base_20bps"] is not None})
    daily = np.array([float(np.mean(grouped[d])) if d in grouped else 0.0 for d in date_list])
    equity = np.cumprod(1 + daily)
    peak = np.maximum.accumulate(np.concatenate(([1.0], equity)))[1:]
    drawdown = equity / peak - 1 if len(equity) else np.array([])
    active = daily[daily != 0]
    gains = float(active[active > 0].sum()) if len(active) else 0.0
    losses = float(-active[active < 0].sum()) if len(active) else 0.0
    return {
        "oos_days": int(len(daily)),
        "active_days": int(len(active)),
        "active_day_win_rate": float(np.mean(active > 0)) if len(active) else None,
        "compound_return": float(equity[-1] - 1) if len(equity) else None,
        "maximum_drawdown": float(drawdown.min()) if len(drawdown) else None,
        "profit_factor": gains / losses if losses > 0 else None,
        "mean_active_day_net_return": float(active.mean()) if len(active) else None,
        "mean_daily_net_return_including_cash": float(daily.mean()) if len(daily) else None,
        "daily_returns_for_report": [float(value) for value in daily],
    }


def _block_bootstrap_mean_ci(
    values: list[float], *, block_days: int = 7, rounds: int = 500
) -> dict:
    data = np.asarray(values, dtype=np.float64)
    if len(data) < block_days:
        return {"low_95": None, "high_95": None, "method": "insufficient_for_7_day_block_bootstrap"}
    blocks = [data[index : index + block_days] for index in range(len(data) - block_days + 1)]
    count = int(np.ceil(len(data) / block_days))
    rng = np.random.default_rng(121)
    means = np.empty(rounds)
    for iteration in range(rounds):
        sample = np.concatenate([blocks[i] for i in rng.integers(0, len(blocks), count)])[
            : len(data)
        ]
        means[iteration] = sample.mean()
    return {
        "low_95": float(np.quantile(means, 0.025)),
        "high_95": float(np.quantile(means, 0.975)),
        "method": f"7-day moving-block bootstrap, {rounds} resamples",
    }


def run() -> dict:
    started = time.monotonic()
    status = resource_status(LAB)
    if not can_start_research(
        LAB,
        available=status["disk_free_bytes"],
        available_ram=status["available_ram_bytes"],
        footprint=status["project_bytes"],
    ):
        raise RuntimeError("Binance research paused by resource policy")
    if status["available_ram_bytes"] < MIN_RAM_BYTES:
        raise RuntimeError("Binance research paused: at least 3 GiB available RAM is required")
    if not MANIFEST.is_file():
        raise RuntimeError("Verified Binance Vision acquisition manifest is missing")
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    records, quality = _load_archive_rows(manifest)
    data = _features_and_labels(records)
    if data.height < 2_000:
        raise RuntimeError("Daily history is too short for time-separated model evaluation")
    data.write_parquet(FEATURE_FILE, compression="zstd")

    # Split on distinct UTC dates; purge training examples whose next-day
    # outcome could overlap the first untouched validation decision date.
    unique_dates = sorted(data["date"].unique().to_list())
    boundary_index = int(len(unique_dates) * 0.70)
    boundary = unique_dates[boundary_index]
    date_series = data["date"].to_list()
    decision_dates = np.array([np.datetime64(d.isoformat()) for d in date_series])
    boundary_np = np.datetime64(boundary.isoformat())
    train_mask = decision_dates < boundary_np - np.timedelta64(1, "D")
    test_mask = decision_dates >= boundary_np
    feature_matrix = data.select(FEATURES).to_numpy().astype(np.float64)
    feature_matrix[~np.isfinite(feature_matrix)] = np.nan
    labels_raw = data["next_day_positive_net_20bps"].to_list()
    labels = np.array(
        [(-1 if value is None else int(value)) for value in labels_raw], dtype=np.int8
    )
    returns_raw = data["next_day_net_return_20bps"].to_list()
    returns = np.array(
        [np.nan if value is None else float(value) for value in returns_raw], dtype=np.float64
    )
    known = np.isfinite(returns) & (labels >= 0)
    train = train_mask & known
    test = test_mask & known
    if train.sum() < 1_000 or test.sum() < 300:
        raise RuntimeError(
            f"Insufficient daily asset observations after purge: train={train.sum()}, OOS={test.sum()}"
        )
    if len(np.unique(labels[train])) < 2 or len(np.unique(labels[test])) < 2:
        raise RuntimeError("Daily net direction target has fewer than two classes in train or OOS")

    RUNS.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    output = RUNS / run_id
    output.mkdir()
    results = {}
    models = _models()
    # Use native row order directly; this excludes future bars with no next-day
    # target and keeps shared dates grouped for daily portfolio accounting.
    for name, model in models.items():
        model.fit(feature_matrix[train], labels[train])
        probability = model.predict_proba(feature_matrix[test])[:, 1]
        actual = labels[test]
        oos_returns = returns[test]
        auc = float(roc_auc_score(actual, probability))
        brier = float(brier_score_loss(actual, probability))
        loss = float(log_loss(actual, probability, labels=[0, 1]))
        selected_count = max(1, int(np.ceil(len(probability) * 0.10)))
        order = np.argsort(probability)[-selected_count:]
        ranked = oos_returns[order]
        threshold_stats = _daily_strategy_stats(data.filter(pl.Series(test)), probability >= 0.5)
        strategy_daily = threshold_stats.pop("daily_returns_for_report")
        threshold_stats["mean_daily_net_return_bootstrap_95"] = _block_bootstrap_mean_ci(
            strategy_daily
        )
        random_means = []
        rng = np.random.default_rng(121)
        for _ in range(200):
            random_means.append(
                float(np.mean(rng.choice(oos_returns, size=selected_count, replace=False)))
            )
        results[name] = {
            "validation": {
                "n": int(len(actual)),
                "positive_net_rate": float(actual.mean()),
                "auc": auc,
                "brier": brier,
                "log_loss": loss,
            },
            "oos_top_decile_ranked_mark": {
                "n": int(selected_count),
                "mean_net_return_after_20bps_assumption": float(ranked.mean()),
                "median_net_return_after_20bps_assumption": float(np.median(ranked)),
                "positive_rate": float(np.mean(ranked > 0)),
            },
            "oos_threshold_0_5_long_flat_mark_replay": threshold_stats,
            "matched_random_top_decile_mean_net_return_after_20bps_assumption": {
                "mean": float(np.mean(random_means)),
                "p05": float(np.quantile(random_means, 0.05)),
                "p95": float(np.quantile(random_means, 0.95)),
            },
            "cost_sensitivity": {},
        }
        # Costs are applied to the same OOS gross return; no model is retuned.
        raw_oos = (
            data.filter(pl.Series(test))
            .select("date", "symbol", "next_intraday_gross_return_ratio")
            .to_dicts()
        )
        signal = probability >= 0.5
        for cost_name, total_cost in ROUND_TRIP_COSTS.items():
            costed = np.array(
                [
                    (row["next_intraday_gross_return_ratio"] * (1 - total_cost) - 1)
                    if row["next_intraday_gross_return_ratio"] is not None
                    else np.nan
                    for row in raw_oos
                ],
                dtype=np.float64,
            )
            selected = costed[signal & np.isfinite(costed)]
            results[name]["cost_sensitivity"][cost_name] = {
                "signals": int(len(selected)),
                "mean_signal_net_return": float(selected.mean()) if len(selected) else None,
                "median_signal_net_return": float(np.median(selected)) if len(selected) else None,
                "positive_rate": float(np.mean(selected > 0)) if len(selected) else None,
            }
        import joblib

        joblib.dump(model, output / f"{name}_next_day_direction.joblib", compress=3)

    # The BTC regime model predicts a seven-day forward class with a full
    # seven-day purge. Labels use future data only and never enter features.
    market_features = (
        data.select("date", *FEATURES).unique(subset=["date"], keep="first").sort("date")
    )
    regime_rows = (
        data.select("date", "btc_regime_next_7d", "btc_future_ret_7d")
        .unique(subset=["date"], keep="first")
        .sort("date")
    )
    regime = market_features.join(regime_rows, on="date", how="inner")
    regime_labels = regime["btc_regime_next_7d"].to_list()
    regime_valid = np.array([value is not None for value in regime_labels])
    regime_dates = np.array([np.datetime64(d.isoformat()) for d in regime["date"].to_list()])
    regime_train = regime_valid & (regime_dates < boundary_np - np.timedelta64(7, "D"))
    regime_test = regime_valid & (regime_dates >= boundary_np)
    regime_x = regime.select(FEATURES).to_numpy().astype(np.float64)
    regime_x[~np.isfinite(regime_x)] = np.nan
    regime_y = np.array(["missing" if item is None else item for item in regime_labels])
    regime_model_metrics = {"status": "not_fit_insufficient_class_coverage"}
    if (
        regime_train.sum() >= 500
        and regime_test.sum() >= 100
        and len(np.unique(regime_y[regime_train])) >= 2
    ):
        from lightgbm import LGBMClassifier

        regime_model = make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            LGBMClassifier(
                objective="multiclass",
                n_estimators=80,
                max_depth=3,
                num_leaves=7,
                min_child_samples=30,
                n_jobs=1,
                verbosity=-1,
                random_state=121,
            ),
        )
        regime_model.fit(regime_x[regime_train], regime_y[regime_train])
        predicted = regime_model.predict(regime_x[regime_test])
        classes = list(regime_model[-1].classes_)
        regime_model_metrics = {
            "status": "research_only_not_promoted",
            "training_examples": int(regime_train.sum()),
            "oos_examples": int(regime_test.sum()),
            "classes": classes,
            "oos_macro_f1": float(
                f1_score(regime_y[regime_test], predicted, average="macro", labels=classes)
            ),
            "oos_accuracy": float(np.mean(predicted == regime_y[regime_test])),
            "majority_class_oos_baseline_accuracy": float(
                max(np.mean(regime_y[regime_test] == label) for label in classes)
            ),
        }
        import joblib

        joblib.dump(regime_model, output / "lightgbm_btc_regime_next_7d.joblib", compress=3)

    # A transparent no-selection baseline keeps all capital in cash (zero).
    # The all-market comparator is equal-weight exposure to the three symbols
    # for each next-day open-to-close interval, using the same assumed costs.
    oos_data = (
        data.filter(pl.Series(test))
        .select("date", "next_net_base_20bps")
        .group_by("date")
        .agg(pl.col("next_net_base_20bps").mean().alias("mean_net"))
        .sort("date")
    )
    market_daily = np.array([float(value or 0.0) for value in oos_data["mean_net"].to_list()])
    market_curve = np.cumprod(1 + market_daily)
    baseline_metrics = {
        "no_trade_cash": {"compound_return": 0.0, "maximum_drawdown": 0.0},
        "equal_weight_all_available_assets_each_day": {
            "oos_days": int(len(market_daily)),
            "compound_return": float(market_curve[-1] - 1) if len(market_curve) else None,
            "maximum_drawdown": float(
                np.min(
                    market_curve / np.maximum.accumulate(np.concatenate(([1.0], market_curve)))[1:]
                    - 1
                )
            )
            if len(market_curve)
            else None,
            "mean_daily_net_return": float(market_daily.mean()) if len(market_daily) else None,
        },
    }

    # Fit sample metrics by symbol and future BTC regime are diagnostic only.
    oos_frame = data.filter(pl.Series(test))
    by_symbol = {}
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        values = (
            oos_frame.filter(pl.col("symbol") == symbol)["next_day_net_return_20bps"]
            .drop_nulls()
            .to_numpy()
        )
        by_symbol[symbol] = {
            "n": int(len(values)),
            "mean_net_return_mark": float(values.mean()) if len(values) else None,
            "median_net_return_mark": float(np.median(values)) if len(values) else None,
            "positive_rate": float(np.mean(values > 0)) if len(values) else None,
        }
    report = {
        "created_at": datetime.now(UTC).isoformat(),
        "run_id": run_id,
        "status": "noncommercial_research_only_not_promoted",
        "source": "Binance Vision public Spot daily klines",
        "source_terms_url": manifest["source_terms_url"],
        "license": LICENSE,
        "source_archive_count": manifest["archive_count"],
        "source_rows": manifest["daily_rows"],
        "source_bytes_compressed": manifest["raw_bytes"],
        "source_checksums_verified": manifest["checksums_verified"],
        "quality": quality,
        "processed_feature_rows": data.height,
        "feature_cutoff": "At UTC daily candle close only; all model features use current/past candles.",
        "target": "Next UTC daily candle open-to-close return after an assumed round-trip friction deduction.",
        "round_trip_cost_assumptions": ROUND_TRIP_COSTS,
        "cost_limitations": [
            "Fees and slippage are assumptions, not account-specific realized costs.",
            "Daily OHLCV cannot establish order-book execution, liquidity, latency, or intrabar stop behavior.",
            "No futures, leverage, funding payments or short sales are simulated.",
        ],
        "features": list(FEATURES),
        "time_split": {
            "method": "Chronological 70/30 by UTC date; 1-day purge for next-day asset outcomes and 7-day purge for BTC regime model.",
            "oos_start": boundary.isoformat(),
            "train_rows": int(train.sum()),
            "oos_rows": int(test.sum()),
            "train_unique_days": int(len({date_series[i] for i in np.flatnonzero(train)})),
            "oos_unique_days": int(len({date_series[i] for i in np.flatnonzero(test)})),
        },
        "daily_return_models": results,
        "btc_regime_model_next_7d": regime_model_metrics,
        "oos_by_symbol": by_symbol,
        "oos_baselines": baseline_metrics,
        "model_selection_note": "Several challengers were compared on the same OOS period; results are exploratory, not an untouched final test or a promotion basis.",
        "license_restrictions": [
            "Personal, non-commercial, non-production historical research only.",
            "Do not use these source data or derivatives for live execution, commercial order generation, or signal distribution.",
            "Attribution: Binance Vision public market data; derivatives remain under CC BY-NC-SA 4.0.",
        ],
        "artifacts": str(output.relative_to(LAB)).replace("\\", "/"),
        "feature_file": str(FEATURE_FILE.relative_to(LAB)).replace("\\", "/"),
        "elapsed_seconds": round(time.monotonic() - started, 2),
        "disclaimer": "Research marks are hypothetical and do not establish realized returns or future profitability. This non-commercial dataset and its derivatives are not integrated with the serving or paper-order decision paths.",
    }
    report_path = output / "report.json"
    report_path.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    latest = RUNS / "latest.json"
    temp = latest.with_suffix(".tmp")
    temp.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    temp.replace(latest)
    return report


if __name__ == "__main__":
    result = run()
    print(
        json.dumps(
            {
                key: result[key]
                for key in (
                    "run_id",
                    "status",
                    "source_rows",
                    "processed_feature_rows",
                    "time_split",
                    "daily_return_models",
                    "btc_regime_model_next_7d",
                    "oos_by_symbol",
                    "oos_baselines",
                    "elapsed_seconds",
                )
            },
            indent=2,
            allow_nan=False,
        )
    )
