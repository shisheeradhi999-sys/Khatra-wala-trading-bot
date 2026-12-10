"""Exploratory, fixed-rule sensitivity on previously studied launch cohorts."""

from __future__ import annotations

import hashlib
from pathlib import Path

import duckdb
import numpy as np
from profitability_evidence import LAB, STAKE, clustered, summarize

NETWORK = 0.000028528


def evaluate(
    path: Path = LAB / "pumpfun_v2_features_marks_v2.parquet",
    flow: Path = LAB.parent / "research_reports/named_pump_flow_v1.parquet",
):
    conn = duckdb.connect()
    conn.execute("set threads=1")
    conn.execute("set memory_limit='256MB'")
    # The hash assigns random priority before outcomes are examined. No mints or addresses leave disk.
    cols = """t0, p0, last_price_sol_30, last_price_sol_60, min_price_sol_60, max_price_sol_60,
        unique_buyers_60, unique_buyers_30, unique_buyers_30_to_60, buy_volume_sol_30, buy_volume_sol_30_to_60,
        buyer_hhi,top_buyer_volume_share,entry_age_s,entry_x_sol,entry_y_tokens,entry_real_sol,entry_fee_bps"""
    for h in ("5m", "15m", "30m", "60m"):
        cols += "," + ",".join(
            f"{k}_{h}" for k in ("x", "y", "real", "age", "sell_fee_bps", "fee_proxy_bps")
        )
    table = conn.execute(
        "select "
        + cols
        + ",hash('HAISE-control-v1',mint) random_priority,buy_sol,sell_sol,noncreator_buyers,sellers,ambiguous_rows "
        + "from read_parquet(?) as features left join read_parquet(?) as flow using(mint) order by t0,mint",
        [str(path), str(flow)],
    ).fetchnumpy()
    conn.close()

    def a(name):
        return np.ma.asarray(table[name]).astype(float).filled(np.nan)

    t = a("t0")
    hour = (t // 3600).astype(int)
    day = (t // 86400).astype(int)
    p0, p30, p60, low, high = (
        a(n)
        for n in (
            "p0",
            "last_price_sol_30",
            "last_price_sol_60",
            "min_price_sol_60",
            "max_price_sol_60",
        )
    )
    b0, b1, b = (a(n) for n in ("unique_buyers_30", "unique_buyers_30_to_60", "unique_buyers_60"))
    v0, v1 = a("buy_volume_sol_30"), a("buy_volume_sol_30_to_60")
    age, x, y, res, fee = (
        a(n)
        for n in ("entry_age_s", "entry_x_sol", "entry_y_tokens", "entry_real_sol", "entry_fee_bps")
    )
    priority = table["random_priority"]
    entry_ok = (
        (age >= 60) & (age <= 62) & (x > 0) & (y > 0) & (res >= STAKE) & (fee >= 0) & (fee < 10000)
    )
    # Restrict modeled SOL costs to standard curves with matching native reserve offsets.
    entry_ok &= np.abs(x - res - 30) < 0.002

    def marked(h, seconds):
        xe, ye, re, ae = (a(f"{k}_{h}") for k in ("x", "y", "real", "age"))
        sf = a(f"sell_fee_bps_{h}")
        proxy = a(f"fee_proxy_bps_{h}")
        sf = np.where(np.isfinite(sf), sf, np.where(np.isfinite(proxy), proxy, fee))
        ok = (
            entry_ok
            & (ae >= seconds - 30)
            & (ae <= seconds)
            & (xe > 0)
            & (np.abs(xe - re - 30) < 0.002)
            & (ye > 0)
            & (sf >= 0)
            & (sf < 10000)
        )
        with np.errstate(invalid="ignore", divide="ignore"):
            spent = STAKE / (1 + fee / 10000)
            quantity = y * spent / (x + spent)
            proceeds = xe * quantity / (ye + quantity) * (1 - sf / 10000)
            gross_multiple = (xe / ye) / (x / y)
        return np.where(
            ok & (re >= proceeds), (proceeds - 2 * NETWORK) / STAKE - 1, np.nan
        ), np.where(ok, gross_multiple, np.nan)

    horizons = {
        h: marked(h, s) for h, s in (("5m", 362), ("15m", 962), ("30m", 1862), ("60m", 3662))
    }
    ret, ratio = horizons["15m"]

    def stats(mask, values=ret):
        idx = np.flatnonzero(mask)
        known = idx[np.isfinite(values[idx])]
        v = values[known]
        # Point-in-time next-admission schedule; unknown marks are disclosed separately.
        equity = peak = 1.0
        dd = 0.0
        until = 0
        unknown = 0
        used = 0
        for i in idx:
            if t[i] < until:
                continue
            until = t[i] + 962
            if np.isfinite(values[i]):
                equity += min(0.05, 0.05 * equity) * values[i]
                peak = max(equity, peak)
                dd = max(dd, 1 - equity / peak)
                used += 1
            else:
                unknown += 1
        return dict(
            signals=len(idx),
            observed=summarize(v),
            missing_fraction=1 - len(known) / len(idx) if len(idx) else None,
            day_cluster=clustered(zip(day[known], v, strict=True)),
            conditional_sequential_drawdown=dd if used else None,
            serial_measured=used,
            serial_unknown_assumed_flat_for_dd=unknown,
        )

    def compare(trigger, eligible):
        cases = trigger & eligible
        baseline = np.zeros(len(t), dtype=bool)
        for h in np.unique(hour[cases]):
            pool = np.flatnonzero(eligible & (hour == h))
            n = np.count_nonzero(cases[pool])
            baseline[pool[np.argsort(priority[pool], kind="stable")[:n]]] = True
        return dict(strategy=stats(cases), matched_random=stats(baseline), cash=0)

    price = (p0 > 0) & (p30 > 0) & (p60 > 0)
    rules = {
        "early_launch_momentum": (p60 > p0, price),
        "buyer_growth_acceleration": (b1 > b0, (b0 >= 1) & (b1 >= 0)),
        "buy_volume_acceleration": (v1 > v0, (v0 > 0) & (v1 >= 0)),
        "momentum_continuation": ((p30 > p0) & (p60 > p30), price),
        "pullback_recovery": ((p30 < p0) & (p60 > p0), price),
        "mean_reversion": (p60 < p0, price),
        "multi_timeframe_confirmation": ((p60 > p30) & (p60 > p0), price),
    }
    results = {k: compare(*rule) for k, rule in rules.items()}
    buy, sell, actors, sellers, unknown = (
        a(k) for k in ("buy_sol", "sell_sol", "noncreator_buyers", "sellers", "ambiguous_rows")
    )
    both = (buy > 0) & (sell > 0) & (unknown == 0)
    results["named_instruction_buy_pressure"] = compare(buy > sell, both)
    results["distinct_noncreator_accumulation_proxy"] = compare(
        (actors >= 3) & (actors > sellers) & (buy > sell), both
    )
    # Do not label short snapshots as longer market-regime history. Use ONLY the prior completed UTC hour.
    signs = np.where(price, np.sign(p60 - p0), np.nan)
    hist = {}
    for h in np.unique(hour):
        v = signs[(hour == h) & np.isfinite(signs) & (t + 60 < (h + 1) * 3600)]
        if len(v) >= 20:
            hist[h] = float(np.mean(v))
    regime = np.array([hist.get(h - 1, np.nan) for h in hour])
    results["regime_filtered_momentum"] = compare(
        (regime > 0) & (p60 > p0), price & np.isfinite(regime)
    )
    feature_arrays = {
        "first_minute_buyers": b,
        "largest_buyer_share": a("top_buyer_volume_share"),
        "first_minute_price_multiple": np.divide(
            p60, p0, out=np.full_like(p60, np.nan), where=p0 > 0
        ),
    }

    def describe(mask):
        return {
            "mints": int(np.count_nonzero(mask)),
            "feature_medians": {
                k: float(np.median(v[mask & np.isfinite(v)]))
                if np.any(mask & np.isfinite(v))
                else None
                for k, v in feature_arrays.items()
            },
        }

    tails = {str(n): describe(ratio >= n) for n in (2, 5, 10, 50, 100)}
    tails["half_or_worse"] = describe(ratio <= 0.5)
    tails["missing_ratio"] = describe(~np.isfinite(ratio))
    mask = price & (p60 > p0)
    fixed = {k: summarize(v[0][mask]) for k, v in horizons.items()}
    r5 = horizons["5m"][0]
    # Only use a known 5m observation to choose a subsequent scheduled exit.
    # Next check at +15m avoids granting a fill at the mark that triggered the decision.
    r30 = horizons["30m"][0]
    conditional = np.where(np.isfinite(r5), np.where(r5 < 0, ret, r30), np.nan)
    fixed["negative_5m_exit_at_15m_else_30m"] = summarize(conditional[mask])
    partial = (ret + r30) / 2 - NETWORK / STAKE
    fixed["half_15m_half_30m_full_size_impact_conservative_proxy"] = summarize(partial[mask])
    r60 = horizons["60m"][0]
    # Trigger on a completed observation and allow execution only at a later scheduled mark.
    vol = np.divide(high - low, p0, out=np.full_like(p0, np.nan), where=p0 > 0)
    liquidity5 = a("real_5m")
    adaptive = {
        "take_profit_above_25pct_at_5m_exit_15m_else_30m": np.where(
            np.isfinite(r5), np.where(r5 > 0.25, ret, r30), np.nan
        ),
        "trailing_20pct_from_5m_or_entry_peak_exit_30m_else_60m": np.where(
            np.isfinite(r5) & np.isfinite(ret),
            np.where(1 + ret < 0.8 * np.maximum(1, 1 + r5), r30, r60),
            np.nan,
        ),
        "volatility_band_entry_range_stop_at_5m_exit_15m_else_30m": np.where(
            np.isfinite(r5) & (vol > 0), np.where(r5 < -vol, ret, r30), np.nan
        ),
        "reserve_halved_at_5m_exit_15m_else_30m": np.where(
            np.isfinite(r5) & np.isfinite(liquidity5),
            np.where(liquidity5 < res / 2, ret, r30),
            np.nan,
        ),
        "half_15m_half_30m": partial,
    }
    paired = {}
    for name, policy in adaptive.items():
        comparator = r60 if name.startswith("trailing") else r30
        valid = mask & np.isfinite(policy) & np.isfinite(comparator)
        difference = policy[valid] - comparator[valid]
        paired[name] = {
            "all_signals": int(np.count_nonzero(mask)),
            "policy_marks": summarize(policy[mask]),
            "same_mints_policy": summarize(policy[valid]),
            "same_mints_fixed_exit": summarize(comparator[valid]),
            "paired_lift": summarize(difference),
            "lift_day_cluster": clustered(zip(day[valid], difference, strict=True)),
        }
    with path.open("rb") as source:
        sha256 = hashlib.file_digest(source, "sha256").hexdigest()
    return {
        "source_sha256": sha256,
        "rows": len(t),
        "utc_dates": int(len(np.unique(day))),
        "entry_reserve_and_timing_count": int(np.count_nonzero(entry_ok)),
        "priced_15m_count": int(np.count_nonzero(np.isfinite(ret))),
        "gross_ratio_15m_count": int(np.count_nonzero(np.isfinite(ratio))),
        "rules": results,
        "tails_15m_gross_endpoint": tails,
        "exit_sensitivity": fixed,
        "paired_exit_sensitivity": paired,
        "limitations": "Reused development data. Time-zero inclusion preserves missing and failed observations. Labels require fresh delayed entry and exit state. Proxy sell fees where unavailable. No order book, fill, upper path extreme, continuous stop, or guaranteed exit. Serial drawdown conditional on treating missing returns as flat; economically unidentified.",
    }
