"""Offline paper research. All money values in SOL, all timestamps in UTC seconds."""
# ruff: noqa: E402 -- thread limits must precede native numerical library imports.

import argparse
import hashlib
import json
import os
import shutil
import time
from datetime import UTC, datetime

for var in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS"):
    os.environ[var] = "1"

import joblib
import numpy as np
import polars as pl
import xgboost as xgb
from catboost import CatBoostClassifier
from lightgbm import LGBMClassifier, LGBMRegressor

try:
    from .ml_prepare import LAB
    from .ml_support import can_start_research, resource_status
except ImportError:  # Run directly from tools/ on Windows.
    from ml_prepare import LAB
    from ml_support import can_start_research, resource_status
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, log_loss, mean_pinball_loss, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

# Classic Pump.fun curve fee (official schedule). The constant-product curve
# itself supplies price impact; do not add a second arbitrary slippage haircut.
# Network fee is the measured median landed fee in the pinned PumpDataFun curve
# shard. Failed attempts are charged the shard's measured failed-transaction median.
FEE = 0.0125
NETWORK = 0.000028528
FAILED_NETWORK = 0.0000057
SIZES = (0.3, 0.6, 1.0)
COLS = ["log_price", "log_real_reserve", "log_virtual_reserve", "launch_momentum"]
BASE = int(datetime(2026, 6, 26, tzinfo=UTC).timestamp())
CUT = int(datetime(2026, 7, 4, tzinfo=UTC).timestamp())
PROMOTION_MIN_COMPLETED = 100
PROMOTION_MIN_PROFIT_FACTOR = 1.5
PROMOTION_MAX_DRAWDOWN = 0.20
PROMOTION_MIN_INDEPENDENT_MONTHS = 2
PROMOTION_MIN_PERIOD_ATTEMPTS = 30


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, allow_nan=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def uniform(mint, salt):
    return (
        int.from_bytes(hashlib.blake2s((mint + salt).encode(), digest_size=4).digest(), "big")
        / 2**32
    )


def eligible(d):
    # Only point-in-time classic SOL curve geometry shared by all sources.
    valid = (pl.col("p0") > 0) & (pl.col("p1") > 0) & (pl.col("r1") > 0) & (pl.col("v1") > 0)
    valid &= (pl.col("v1") - pl.col("r1") - 30).abs() < 0.1
    valid &= (pl.col("v1") ** 2 / pl.col("p1") / 32190000000 - 1).abs() < 0.05
    return d.filter(valid).sort("t", "mint")


def matrix(d):
    return np.column_stack(
        [np.log(d["p1"]), np.log1p(d["r1"]), np.log(d["v1"]), np.log(d["p1"] / d["p0"])]
    )


def outcomes(d, k, stake):
    """Observed curve P/L, known only when entry and exit reserves are measured."""
    n = len(d)
    p, v, r = (d[f"{c}2"].to_numpy() for c in "pvr")
    ep, ev, er = (d[f"{c}{k}"].to_numpy() for c in "pvr")
    entry_eligible = (
        np.isfinite(p) & np.isfinite(v) & np.isfinite(r) & (p > 0) & (v > 0) & (r > stake)
    )
    spend = stake / (1 + FEE)
    with np.errstate(divide="ignore", invalid="ignore"):
        tokens = spend / p / (1 + spend / v)
        gross = tokens * ep
        proceeds = gross / (1 + gross / ev) * (1 - FEE)
    priced = (
        entry_eligible
        & np.isfinite(ep)
        & np.isfinite(ev)
        & np.isfinite(er)
        & (ep > 0)
        & (ev > 0)
        & (er >= proceeds)
        & np.isfinite(proceeds)
    )
    # NaN means unavailable market evidence, never a negative return label.
    pnl = np.full(n, np.nan, dtype=np.float64)
    pnl[priced] = proceeds[priced] - stake - 2 * NETWORK
    return pnl, entry_eligible, priced


def book(d, mask, k, start):
    stake = min(0.05, start * 0.05)
    pnls, order_eligible, priced = outcomes(d, k, stake)
    cash = peak = start
    drawdown = 0.0
    pending = []
    returns = []
    failures = unknown = 0
    completed_exits = 0

    def close(t):
        nonlocal peak, drawdown, cash
        while pending and pending[0][0] <= t:
            _, refund, pnl = pending.pop(0)
            cash += refund + pnl
            equity = cash + sum(row[1] for row in pending)
            peak = max(peak, equity)
            drawdown = max(drawdown, 1 - equity / peak)

    for i in np.flatnonzero(mask):
        if not order_eligible[i]:
            continue
        # Feature decision is at the completed 1-minute observation; the
        # simulated fill uses the completed 2-minute mark.
        t = d["t"][int(i)] + 120
        close(t)
        reserve = stake + 2 * NETWORK
        if len(pending) >= 2 or cash < reserve:
            continue
        if uniform(d["mint"][int(i)], "entry-stress") < 0.10:
            cash -= FAILED_NETWORK
            returns.append(-FAILED_NETWORK)
            failures += 1
            peak = max(peak, cash + sum(row[1] for row in pending))
            drawdown = max(drawdown, 1 - (cash + sum(row[1] for row in pending)) / peak)
            continue
        cash -= reserve
        # Missing exit marks are a separately counted worst-case zero-proceeds
        # stress, not a training label or a claim that the token is unsellable.
        pnl = float(pnls[i]) if priced[i] else -stake - 2 * NETWORK
        exit_failed = priced[i] and uniform(d["mint"][int(i)], "exit-stress") < 0.10
        if exit_failed:
            pnl = -stake - 2 * NETWORK
        elif priced[i]:
            completed_exits += 1
        pending.append((t + (k - 2) * 60, reserve, pnl))
        pending.sort()
        returns.append(pnl)
        unknown += int(not priced[i])
    close(float("inf"))
    gross_profit = float(sum(value for value in returns if value > 0))
    gross_loss = float(-sum(value for value in returns if value < 0))
    return dict(
        start_sol=start,
        end_sol=cash,
        net_sol=cash - start,
        return_fraction=cash / start - 1,
        max_drawdown=drawdown,
        attempts=len(returns),
        unfilled_entries=failures,
        unavailable_exits=unknown,
        win_rate=sum(x > 0 for x in returns) / len(returns) if returns else None,
        expectancy_sol=np.mean(returns).item() if returns else None,
        gross_profit_sol=gross_profit,
        gross_loss_sol=gross_loss,
        profit_factor=gross_profit / gross_loss if gross_loss > 0 else None,
        # Only outcomes with timestamped marks and reserve sufficiency count as
        # observed completed exits. Stress-assumed losses never qualify here.
        completed_exits=completed_exits,
    )


def classifiers():
    for depth in (2, 4):
        yield (
            f"lightgbm_{depth}",
            LGBMClassifier(
                max_depth=depth,
                num_leaves=2**depth,
                n_estimators=65,
                n_jobs=1,
                verbosity=-1,
                random_state=71,
            ),
        )
        yield (
            f"xgboost_{depth}",
            xgb.XGBClassifier(
                n_estimators=65, max_depth=depth, n_jobs=1, tree_method="hist", random_state=71
            ),
        )
        yield (
            f"catboost_{depth}",
            CatBoostClassifier(
                iterations=65,
                depth=depth,
                thread_count=1,
                verbose=False,
                allow_writing_files=False,
                random_seed=71,
            ),
        )
    for reg in (0.1, 1.0):
        yield (
            f"logistic_{reg}",
            make_pipeline(StandardScaler(), LogisticRegression(C=reg, max_iter=180)),
        )


def metrics(y, p):
    return dict(
        brier=float(brier_score_loss(y, p)),
        auc=float(roc_auc_score(y, p)) if len(np.unique(y)) == 2 else None,
        log_loss=float(log_loss(y, p, labels=[0, 1])),
    )


def promotion_gate(
    candidate: dict,
    independent_periods: list[dict],
    *,
    verified_sellability: bool,
) -> dict:
    """Fail-closed qualification for isolated paper promotion, not live entry."""
    reasons = []
    if candidate.get("completed_exits", 0) < PROMOTION_MIN_COMPLETED:
        reasons.append("fewer_than_100_independent_completed_simulations")
    profit_factor = candidate.get("profit_factor")
    if profit_factor is None or profit_factor < PROMOTION_MIN_PROFIT_FACTOR:
        reasons.append("profit_factor_below_1_5_or_unavailable")
    if candidate.get("net_sol", 0) <= 0:
        reasons.append("non_positive_net_simulated_result")
    if candidate.get("max_drawdown", 1) > PROMOTION_MAX_DRAWDOWN:
        reasons.append("drawdown_exceeds_20_percent_or_unavailable")
    positive_periods = [
        period
        for period in independent_periods
        if period.get("completed_exits", 0) >= PROMOTION_MIN_PERIOD_ATTEMPTS
        and period.get("net_sol", 0) > 0
    ]
    if len(positive_periods) < PROMOTION_MIN_INDEPENDENT_MONTHS:
        reasons.append("fewer_than_two_positive_independent_months")
    if not verified_sellability:
        reasons.append("token_specific_sellability_not_verified")
    return {
        "qualified": not reasons,
        "status": "qualified_for_isolated_paper_testing" if not reasons else "rejected",
        "reasons": reasons,
        "requirements": {
            "minimum_completed_simulations": PROMOTION_MIN_COMPLETED,
            "minimum_profit_factor": PROMOTION_MIN_PROFIT_FACTOR,
            "maximum_drawdown": PROMOTION_MAX_DRAWDOWN,
            "minimum_positive_independent_months": PROMOTION_MIN_INDEPENDENT_MONTHS,
            "minimum_observed_exits_per_month": PROMOTION_MIN_PERIOD_ATTEMPTS,
            "token_specific_sellability_required": True,
        },
    }


def run(auto=False):
    tic = time.monotonic()
    data = {
        s: eligible(pl.read_parquet(LAB / f"{s}.parquet")) for s in ("june", "october", "local")
    }
    # Deduplicate cross-source mints chronologically. Exclude the unfinished last seven minutes.
    for i, s in enumerate(data):
        if i:
            older = pl.concat([data[j].select("mint") for j in list(data)[:i]]).unique()
            data[s] = data[s].join(older, on="mint", how="anti").sort("t", "mint")
    data["local"] = data["local"].filter(pl.col("t") < time.time() - 420)
    j = data["june"]
    train = j.filter(pl.col("t") + 420 < BASE)
    val = j.filter((pl.col("t") >= BASE + 420) & (pl.col("t") + 420 < CUT))
    tests = {
        "july": j.filter(pl.col("t") >= CUT + 420),
        "october": data["october"],
        "haise": data["local"],
    }
    if auto:
        # Each challenger receives a new future block not evaluated by a prior experiment.
        prev = json.loads((LAB / "latest.json").read_text())
        active = json.loads((LAB / "serving.json").read_text())
        incumbent = json.loads((LAB / "runs" / active["run"] / "report.json").read_text())
        fresh = data["local"].filter(pl.col("t") > prev["data_through"] + 420)
        if len(fresh) < 1500 or fresh["t"].max() - fresh["t"].min() < 86400:
            return
        split = float(fresh["t"].quantile(0.5))
        val = fresh.filter(pl.col("t") + 420 < split)
        tests = {"new_haise": fresh.filter(pl.col("t") >= split + 420)}
        train = pl.concat(
            [j, data["october"], data["local"].filter(pl.col("t") <= prev["data_through"])],
            how="vertical_relaxed",
        )
    if not len(val) or not len(train):
        raise ValueError("Empty chronological fold")
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    folder = LAB / "runs" / run_id
    folder.mkdir(parents=True)
    save(LAB / "progress.json", {"phase": "fitting", "run": run_id, "started_at": time.time()})
    x = matrix(train)
    vx = matrix(val)
    train_pnl, train_order_eligible, train_priced = outcomes(train, 4, 0.05)
    val_pnl, val_order_eligible, val_priced = outcomes(val, 4, 0.05)
    train_known = train_order_eligible & train_priced
    val_known = val_order_eligible & val_priced
    if train_known.sum() < 100 or val_known.sum() < 100:
        raise ValueError(
            "Insufficient chronological observations with measured entry and exit marks"
        )
    y = train_pnl[train_known] > 0
    vy = val_pnl[val_known] > 0
    models = {}
    scores = {}
    pred = {}
    for name, model in classifiers():
        model.fit(x[train_known], y.astype(int))
        joblib.dump(model, folder / (name + ".joblib"))
        models[name] = model
        pred[name] = model.predict_proba(vx)[:, 1]
        scores[name] = metrics(vy, pred[name][val_known])
    # Freeze each family's hyperparameter on chronological validation only.
    members = [
        min((n for n in scores if n.startswith(f)), key=lambda n: scores[n]["brier"])
        for f in ("logistic", "lightgbm", "xgboost", "catboost")
    ]
    pred["ensemble"] = np.mean([pred[n] for n in members], axis=0)
    scores["ensemble"] = metrics(vy, pred["ensemble"][val_known])
    winner = min([*members, "ensemble"], key=lambda n: scores[n]["brier"])
    # Selection thresholds absolute at inference; optimization and exits use validation only.
    trials = []
    for q in (0.8, 0.95):
        threshold = float(np.quantile(pred[winner][val_known], q))
        for k in (4, 7):
            result = book(val, pred[winner] >= threshold, k, 1.0)
            trials.append(dict(threshold=threshold, k=k, **result))
    best = max(trials, key=lambda z: z["net_sol"])
    k = best["k"]
    threshold = best["threshold"]
    policy = {
        "winner": winner,
        "members": members,
        "threshold": threshold,
        "k": k,
        "features": COLS,
    }
    save(folder / "policy.json", policy)
    # Targets are fit only on observed outcomes. Missing marks are never assigned
    # a price-return label and unavailable risk targets remain explicitly absent.
    pnl, entry_eligible, priced = outcomes(train, k, 0.05)
    gross = train[f"p{k}"].to_numpy() / train["p2"].to_numpy()
    drain = train[f"r{k}"].to_numpy() < 0.3 * train["r2"].to_numpy()
    if priced.sum() < 100:
        raise ValueError("Insufficient price pairs")
    aux = {}
    target_samples = {}
    for label, values in (
        # Catastrophic loss means at least a 50% mark-price decline. This is a
        # research threshold, not a fraud label or proof of sellability.
        ("catastrophe", gross <= 0.5),
        ("reserve_collapse", drain),
        ("priced_profit", pnl > 0),
    ):
        model = LGBMClassifier(
            n_jobs=1, n_estimators=50, max_depth=3, verbosity=-1, random_state=71
        )
        measured = (
            entry_eligible & np.isfinite(train[f"r{k}"].to_numpy())
            if label == "reserve_collapse"
            else priced
        )
        fit_end = float(train["t"].max()) + 420
        target_samples[label] = {
            "n": int(measured.sum()),
            "positives": int(values[measured].sum()),
            "fit_end": fit_end,
        }
        if len(np.unique(values[measured])) < 2:
            continue
        model.fit(x[measured], values[measured].astype(int))
        aux[label] = model
    for label, q in (("mean", None), ("q10", 0.1), ("q50", 0.5), ("q90", 0.9)):
        model = LGBMRegressor(
            n_jobs=1,
            n_estimators=65,
            max_depth=3,
            verbosity=-1,
            objective="regression" if q is None else "quantile",
            alpha=q or 0.9,
            random_state=71,
        )
        model.fit(x[priced], pnl[priced] / 0.05)
        aux[label] = model
    # Interval-censored first observed >=70% real-curve-reserve decline.
    # Missing later marks are right-censored at the last observed point.
    r2 = train["r2"].to_numpy()
    r4 = train["r4"].to_numpy()
    r7 = train["r7"].to_numpy()
    observed4 = np.isfinite(r4) & (r4 >= 0)
    observed7 = np.isfinite(r7) & (r7 >= 0)
    usable = (r2 > 0) & (observed4 | observed7)
    hit4 = observed4 & (r4 <= 0.3 * r2)
    hit7 = observed7 & (r7 <= 0.3 * r2)
    lower = np.where(
        hit4,
        0.001,
        np.where(
            hit7 & observed4, 120.001, np.where(hit7, 0.001, np.where(observed4, 120.0, 300.0))
        ),
    )
    upper = np.where(hit4, 120.0, np.where(hit7, 300.0, np.inf))
    dm = xgb.DMatrix(x[usable], nthread=1)
    dm.set_float_info("label_lower_bound", lower[usable])
    dm.set_float_info("label_upper_bound", upper[usable])
    aft = xgb.train({"objective": "survival:aft", "max_depth": 2, "nthread": 1, "seed": 71}, dm, 40)
    aft.save_model(folder / "reserve_survival.ubj")
    for name, model in aux.items():
        joblib.dump(model, folder / (name + ".joblib"))
    import sys

    from ml_weights import export

    sys.path.insert(0, str(LAB.parents[1] / "src"))
    from haise_hunter.ml_runtime import probability, raw_score

    serving = {
        n: export(models[n], n, folder) for n in (members if winner == "ensemble" else [winner])
    }
    extra = {n: export(m, n, folder) for n, m in aux.items()}
    probe = vx[:: max(1, len(vx) // 100)]
    for n, weights in serving.items():
        np.testing.assert_allclose(
            [probability(weights, row) for row in probe],
            models[n].predict_proba(probe)[:, 1],
            atol=2e-5,
        )
    for n, weights in extra.items():
        clf = n in ("catastrophe", "reserve_collapse", "priced_profit")
        np.testing.assert_allclose(
            [(probability if clf else raw_score)(weights, row) for row in probe],
            aux[n].predict_proba(probe)[:, 1] if clf else aux[n].predict(probe),
            atol=2e-5,
        )
    save(folder / "inference.json", {"models": serving, "targets": extra})
    diagnostics = {}
    comparisons = {}
    qualifications = {}

    def predict(a):
        if winner == "ensemble":
            return np.mean([models[n].predict_proba(a)[:, 1] for n in members], axis=0)
        return models[winner].predict_proba(a)[:, 1]

    all_good = best["net_sol"] > 0
    for source, d in tests.items():
        if not len(d):
            all_good = False
            continue
        a = matrix(d)
        probs = predict(a)
        signals = probs >= threshold
        returns, order_eligible, priced = outcomes(d, k, 0.05)
        rate = (pred[winner][val_known] >= threshold).mean()
        masks = {
            "model": signals,
            "random": np.array([uniform(m, "baseline") < rate for m in d["mint"]]),
            "discovery": np.ones(len(d), bool),
            "no_trade": np.zeros(len(d), bool),
        }
        if auto:
            from haise_hunter.ml_runtime import forecast, weights_for

            old = weights_for(incumbent["run"])
            previous_signals = np.array(
                [
                    forecast(old, *row)["prob_positive_priced_outcome"]
                    >= incumbent["policy"]["threshold"]
                    for row in d.select("p0", "p1", "v1", "r1").iter_rows()
                ]
            )
            masks["prior_model"] = previous_signals
        if source in ("haise", "new_haise"):
            import sqlite3

            with sqlite3.connect(
                (LAB.parents[1] / "haise.db").as_uri() + "?mode=ro", uri=True
            ) as conn:
                rows = conn.execute("""select mint,strategy_id,min(unixepoch(signal_at)) from shadow_research_episodes
                    where observation_mode='forward_live' and episode_kind='strategy_signal' group by mint,strategy_id""")
                mapping = {}
                for mint, name, t in rows:
                    mapping.setdefault(name, {})[mint] = t
            for name, signals_by_mint in mapping.items():
                masks["rule_" + name] = np.array(
                    [
                        0 <= signals_by_mint.get(m, -1) - t <= 60
                        for m, t in d.select("mint", "t").iter_rows()
                    ]
                )
        comparisons[source] = {
            n: [book(d, mask, k, size) for size in SIZES] for n, mask in masks.items()
        }
        if auto:
            comparisons[source]["prior_model"] = [
                book(d, previous_signals, incumbent["policy"]["k"], size) for size in SIZES
            ]
        picked = comparisons[source]["model"][-1]
        daily = {}
        for day in np.unique(np.floor(d["t"].to_numpy() / 86400)):
            sub = np.floor(d["t"].to_numpy() / 86400) == day
            daily[str(int(day))] = book(d.filter(pl.Series(sub)), signals[sub], k, 1.0)["net_sol"]
        days = np.array(list(daily.values()))
        lower95 = (
            float(
                np.quantile(
                    np.random.default_rng(71).choice(days, (1000, len(days))).mean(axis=1), 0.025
                )
            )
            if len(days) >= 7
            else None
        )
        # Require independent periods, positive lower bound, and superiority to controls.
        timestamps = d["t"].to_numpy()
        month_labels = np.array(
            [datetime.fromtimestamp(float(stamp), UTC).strftime("%Y-%m") for stamp in timestamps]
        )
        monthly_periods = []
        for month in sorted(np.unique(month_labels)):
            month_mask = month_labels == month
            month_book = book(d.filter(pl.Series(month_mask)), signals[month_mask], k, 1.0)
            monthly_periods.append({"period": month, **month_book})
        qualification = promotion_gate(
            picked,
            monthly_periods,
            verified_sellability=False,
        )
        if lower95 is None or lower95 <= 0:
            qualification["reasons"].append("positive_daily_bootstrap_lower_bound_not_established")
        if picked["net_sol"] <= max(
            comparisons[source][n][-1]["net_sol"] for n in masks if n != "model"
        ):
            qualification["reasons"].append(
                "does_not_outperform_all_no_trade_random_and_discovery_baselines"
            )
        qualification["qualified"] = not qualification["reasons"]
        if not qualification["qualified"]:
            qualification["status"] = "rejected"
        qualifications[source] = qualification
        all_good &= qualification["qualified"]
        result = {
            "mints": len(d),
            "signals": int(signals.sum()),
            "entry_eligible": int(order_eligible.sum()),
            "observed_pairs": int(priced.sum()),
            "utc_days": len(days),
            "daily_lower95_sol": lower95,
            "independent_months": monthly_periods,
            "promotion_qualification": qualification,
            "target_horizon": k,
            "target_horizon_priced_pairs": metrics(returns[priced] > 0, probs[priced])
            if priced.sum()
            else None,
            "return_mae": float(
                np.mean(abs(aux["mean"].predict(a[priced]) - returns[priced] / 0.05))
            )
            if priced.sum()
            else None,
        }
        if priced.any():
            conditional = returns[priced & signals]
            result["selected_price_pairs"] = len(conditional)
            result["selected_priced_expectancy_sol"] = (
                float(conditional.mean()) if len(conditional) else None
            )
        for n, q in (("q10", 0.1), ("q50", 0.5), ("q90", 0.9)):
            result[n + "_pinball"] = float(
                mean_pinball_loss(returns[priced] / 0.05, aux[n].predict(a[priced]), alpha=q)
            )
        if priced.any():
            for n, field in (("catastrophe", "p"), ("reserve_collapse", "r")):
                if n not in aux or float(d["t"].min()) <= target_samples[n]["fit_end"]:
                    continue
                end = d[f"{field}{k}"].to_numpy()
                initial = d[field + "2"].to_numpy()
                known = priced & np.isfinite(end) & (initial > 0)
                target = end <= (0.5 if n == "catastrophe" else 0.3) * initial
                result[n] = metrics(target[known], aux[n].predict_proba(a[known])[:, 1])
            if "priced_profit" in aux:
                result["priced_profit"] = metrics(
                    returns[priced] > 0, aux["priced_profit"].predict_proba(a[priced])[:, 1]
                )
        diagnostics[source] = result
        d.select("mint", "t").with_columns(
            pl.Series("prob_positive_priced_outcome", probs),
            pl.Series("selected", signals),
            pl.Series("modelled_pnl_sol", returns),
        ).write_parquet(folder / (source + "_scores.parquet"))
    report = dict(
        run=run_id,
        completed_at=time.time(),
        seconds=round(time.monotonic() - tic, 2),
        train_mints=len(train),
        validation_mints=len(val),
        validation_models=scores,
        supervised_samples={
            "training_rows": int(train_known.sum()),
            "training_positive_rows": int(y.sum()),
            "training_positive_rate": float(y.mean()),
            "validation_rows": int(val_known.sum()),
            "validation_positive_rows": int(vy.sum()),
            "validation_positive_rate": float(vy.mean()),
            "labels": "net positive after documented curve fee and measured network fee, conditional on known entry and exit marks",
        },
        validation_policies=trials,
        policy=policy,
        test=diagnostics,
        portfolios=comparisons,
        status="isolated_paper_candidate" if all_good else "rejected",
        promotion_decision={
            "status": "qualified_for_isolated_paper_testing" if all_good else "rejected",
            "criteria": {
                "completed_simulations": PROMOTION_MIN_COMPLETED,
                "profit_factor": PROMOTION_MIN_PROFIT_FACTOR,
                "maximum_drawdown": PROMOTION_MAX_DRAWDOWN,
                "positive_independent_months": PROMOTION_MIN_INDEPENDENT_MONTHS,
                "minimum_simulations_per_month": PROMOTION_MIN_PERIOD_ATTEMPTS,
                "verified_token_sellability": True,
                "positive_bootstrap_lower_bound": True,
                "outperform_no_trade_random_discovery": True,
            },
            "source_evaluations": qualifications,
            "execution_evidence": "No token-specific sellability simulation was verified by this mark-based dataset.",
        },
        target_samples=target_samples,
        survival_examples=dm.num_row(),
        outcome_definition="net-positive curve exit conditional on measured 2m entry and selected 4m/7m exit marks; unknown outcomes excluded from supervised labels",
        cost_assumptions={
            "pump_fun_curve_fee_per_side": FEE,
            "constant_product_price_impact": "calculated from observed virtual reserves; no extra slippage multiplier",
            "landed_network_fee_sol": NETWORK,
            "failed_network_fee_sol": FAILED_NETWORK,
            "portfolio_execution_failure_stress_rate": 0.10,
            "failure_stress_is_assumption_not_estimated_probability": True,
            "unavailable_exit_portfolio_stress": "zero proceeds; excluded from supervised labels",
        },
        data_through=float(data["local"]["t"].max() or 0),
        local_mints=len(data["local"]),
    )
    shutil.copyfile(LAB / "local.parquet", folder / "local_snapshot.parquet")
    shutil.copyfile(LAB / "sources.json", folder / "sources.json")
    save(
        folder / "input_hashes.json",
        {
            p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in [LAB / (s + ".parquet") for s in data]
        },
    )
    save(folder / "report.json", report)
    save(LAB / "latest.json", report)
    if not auto:
        save(LAB / "serving.json", {"run": run_id, "status": report["status"]})
    elif comparisons["new_haise"]["prior_model"][-1]["net_sol"] <= 0:
        # Autonomous research can demote its incumbent, never install a challenger.
        save(LAB / "serving.json", {"run": incumbent["run"], "status": "rejected"})
    save(LAB / "progress.json", {"phase": "completed", "run": run_id})
    print(run_id, report["status"], len(train), report["seconds"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--auto", action="store_true")
    args = parser.parse_args()
    if not can_start_research(LAB):
        status = resource_status(LAB)
        parser.error(
            "training paused by resource policy: "
            + ", ".join(status["blocked_reasons"])
            + "; requires 50 GiB free, 8 GiB scratch, 2 GiB available RAM, and project size <= 100 GiB"
        )
    run(args.auto)
