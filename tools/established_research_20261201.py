"""Frozen buyer-absorption test on new hourly meme-coin archives; research only."""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime

import numpy as np

try:
    from .historical_20261201 import OUT, connection, guard, write
    from .historical_replay_20261201 import interval, stats
except ImportError:
    from historical_20261201 import OUT, connection, guard, write
    from historical_replay_20261201 import interval, stats

SYMBOLS = ("WIFUSDT", "BONKUSDT", "DOGEUSDT", "SHIBUSDT")


def replay(bars, i, delay, cost, policy, budget, min_order=0):
    """Closed-candle decisions; delayed opens. Missing prices never imply a successful sale."""
    result = {"t": float(bars[i, 0]), "entered": False, "net": None, "status": "no_entry"}
    j = i + delay + 1
    if j >= len(bars) or bars[j, 0] != bars[i, 0] + 3600 * (delay + 1):
        return {**result, "status": "entry_missing"}
    cap = bars[j - 2, 5] * 0.01  # lagged turnover capacity proxy, not claimed order-book depth
    spent = min(budget, cap)
    if spent < min_order or spent <= 0:
        return {**result, "status": "minimum_order_or_capacity"}
    entry = bars[j, 1]
    units = spent / (entry * (1 + cost))
    remaining = units
    cash = 0.0
    fills = []
    pending = {}
    tp = False
    stopped = False
    deadline = j + 24
    result.update(
        entered=True, entry_at=float(bars[j, 0]), spent=float(spent), quantity=float(units)
    )
    for k in range(j, min(deadline + 1, len(bars))):
        if bars[k, 0] != bars[j, 0] + (k - j) * 3600:
            result["status"] = "path_gap"
            break
        fraction = 1.0 if k == deadline else pending.pop(k, 0.0)
        if fraction:
            intended = min(remaining, units * fraction)
            sell_units = min(intended, 0.01 * bars[max(0, k - 2), 5] / bars[k, 1])
            gross = sell_units * bars[k, 1]
            if gross >= min_order and gross > 0:
                received = gross * (1 - cost)
                cash += received
                remaining -= sell_units
                fills.append(
                    {
                        "at": float(bars[k, 0]),
                        "cash": float(received),
                        "fraction": float(sell_units / units),
                    }
                )
            if remaining <= units * 1e-12:
                break
        if policy != "fixed_24h" and k + 2 <= deadline and not stopped:
            mark = bars[k, 4] / entry - 1
            if mark <= -0.1:
                pending = {k + 2: 1.0}
                stopped = True
            elif mark >= 0.08 and not tp:
                pending[k + 2] = 0.5
                tp = True
    completed = remaining <= units * 1e-12
    return {
        **result,
        "net": float(cash / spent - 1) if completed else None,
        "cash_return": float(cash / spent - 1),
        "cash_received": float(cash),
        "remaining_fraction": float(remaining / units),
        "fills": fills,
        "exit_at": float(fills[-1]["at"]) if completed else float(bars[j, 0] + 24 * 3600),
        "status": "completed" if completed else "unknown_remaining_exit",
        "take_profit_trigger": tp,
        "stop_trigger": stopped,
    }


def candidates(tapes, start, end):
    eligible = []
    signals = []
    for symbol, bars in tapes.items():
        if symbol not in SYMBOLS:
            continue
        for i in range(24, len(bars)):
            t = bars[i, 0]
            # Administrative embargo ensures the fixed maximum window stays inside the split.
            if not start <= t < end - 28 * 3600:
                continue
            segment = bars[i - 24 : i + 1]
            if np.any(np.diff(segment[:, 0]) != 3600):
                continue
            recent = bars[i - 5 : i + 1, 5].sum()
            previous = bars[i - 11 : i - 5, 5].sum()
            if recent <= 0 or previous <= 0:
                continue
            pressure = bars[i - 5 : i + 1, 6].sum() / recent
            change = bars[i, 4] / bars[i - 24, 4] - 1
            row = {
                "symbol": symbol,
                "i": i,
                "t": float(t),
                "pressure": float(pressure),
                "volume_ratio": float(recent / previous),
                "return_24h": float(change),
            }
            eligible.append(row)
            if pressure >= 0.55 and recent > previous and change <= 0:
                signals.append(row)

    def thin(rows):
        last = {}
        out = []
        for r in sorted(rows, key=lambda r: (r["t"], r["symbol"])):
            if r["t"] - last.get(r["symbol"], -1e20) < 28 * 3600:
                continue
            last[r["symbol"]] = r["t"]
            out.append(r)
        return out

    signals = thin(signals)
    groups = defaultdict(list)
    for r in eligible:
        groups[(r["symbol"], int(r["t"] // (7 * 86400)), int(r["t"] // 3600) % 24)].append(r)
    controls = []
    paired = []
    used = defaultdict(list)
    for case in signals:
        group = groups[(case["symbol"], int(case["t"] // (7 * 86400)), int(case["t"] // 3600) % 24)]
        options = [r for r in group if all(abs(r["t"] - t) >= 28 * 3600 for t in used[r["symbol"]])]
        if not options:
            continue
        choice = min(
            options,
            key=lambda r: hashlib.sha256(
                repr(("absorption-control-v1", case["t"], r["symbol"], r["t"])).encode()
            ).digest(),
        )
        paired.append(case)
        controls.append(choice)
        used[choice["symbol"]].append(choice["t"])
    return signals, paired, controls, thin(eligible)


def account(rows, tapes, delay, cost, policy, capital, min_order):
    cash = peak = capital
    positions = []
    blocked = Counter()
    n = 0
    closed = 0
    dd = 0.0
    stake = capital * 0.05
    exposure_seconds = 0.0

    def settle(at):
        nonlocal cash, peak, dd, closed
        kept = []
        for r in positions:
            pending = []
            for f in r["pending"]:
                if f["at"] <= at:
                    cash += f["cash"]
                else:
                    pending.append(f)
            r["pending"] = pending
            if not pending and r["net"] is not None:
                closed += 1
            else:
                kept.append(r)
        positions[:] = kept
        equity = cash + sum(
            r["spent"] * (r["remaining_fraction"] + sum(f["fraction"] for f in r["pending"]))
            for r in kept
        )
        peak = max(peak, equity)
        dd = max(dd, 1 - equity / peak)

    for r in sorted(rows, key=lambda r: (r["t"], r["symbol"])):
        settle(r["t"] + (delay + 1) * 3600)
        if dd >= 0.1:
            blocked["drawdown_guard"] += 1
            continue
        if len(positions) >= 2 or any(p["symbol"] == r["symbol"] for p in positions):
            blocked["exposure_or_same_asset"] += 1
            continue
        if cash < stake:
            blocked["cash_limit"] += 1
            continue
        trade = replay(tapes[r["symbol"]], r["i"], delay, cost, policy, stake, min_order)
        if not trade["entered"]:
            blocked[trade["status"]] += 1
            continue
        n += 1
        cash -= trade["spent"]
        positions.append({**trade, "symbol": r["symbol"], "pending": list(trade["fills"])})
        end = trade["exit_at"] if trade["net"] is not None else tapes[r["symbol"]][-1, 0] + 3600
        exposure_seconds += trade["spent"] / capital * (end - trade["entry_at"])
    settle(float("inf"))
    return {
        "initial_usd": capital,
        "cash_usd": cash,
        "return_known_cash": cash / capital - 1,
        "drawdown": dd,
        "entered": n,
        "closed": closed,
        "unresolved_positions": len(positions),
        "unresolved_cost_basis": sum(r["spent"] * r["remaining_fraction"] for r in positions),
        "blocked": dict(blocked),
        "exposure_fraction_hours": exposure_seconds / 3600,
        "min_order_usd_assumption": min_order,
    }


def run(split):
    guard()
    started = time.time()
    protocol = (OUT / "protocol.json").read_bytes()
    ph = hashlib.sha256(protocol).hexdigest()
    if split == "test":
        if (
            not (OUT / "established_development.json").exists()
            or not (OUT / "established_validation.json").exists()
        ):
            raise RuntimeError("Development and validation must complete before opening test")
        exposure = OUT / "historical_test_exposure.jsonl"
        if exposure.exists():
            raise RuntimeError("Test already accessed. Do not silently reuse a holdout.")
        expected = json.loads((OUT / "source_manifest.json").read_text())["sealed_test_sha256"]
        if hashlib.sha256((OUT / "test_sealed.parquet").read_bytes()).hexdigest() != expected:
            raise RuntimeError("Holdout changed")
        exposure.write_text(
            json.dumps(
                {
                    "opened_at": datetime.now(UTC).isoformat(),
                    "protocol_sha256": ph,
                    "file_sha256": expected,
                    "rules_fixed_before_data_acquisition": True,
                }
            )
            + "\n"
        )
    q = connection()
    paths = [str(OUT / "development.parquet")]
    if split in ("validation", "test"):
        paths.append(str(OUT / "validation.parquet"))
    if split == "test":
        paths.append(str(OUT / "test_sealed.parquet"))
    rows = q.execute(
        "select symbol,t,o,h,l,c,volume,buy_volume from read_parquet(?) order by symbol,t", [paths]
    ).fetchall()
    q.close()
    tapes = defaultdict(list)
    for r in rows:
        tapes[r[0]].append(r[1:])
    tapes = {k: np.array(v, dtype=float) for k, v in tapes.items()}
    dates = {
        "development": ("2026-07-01", "2026-09-01"),
        "validation": ("2026-09-01", "2026-10-01"),
        "test": ("2026-10-01", "2026-11-01"),
    }
    start, end = [datetime.fromisoformat(t).replace(tzinfo=UTC).timestamp() for t in dates[split]]
    signals, paired, controls, ordinary = candidates(tapes, start, end)
    sol = tapes["SOLUSDT"]
    starti = np.searchsorted(sol[:, 0], start)
    sol_price = float(sol[starti, 1])
    cash_reference = sol_price
    results = {}
    ledgers = []
    portfolios = {}
    for delay in (1, 3):
        for cost_bps in (15, 50):
            for policy in ("fixed_24h", "half_profit_8pct_stop_10pct_rest_24h"):
                key = f"delay{delay}_fee{cost_bps}_{policy}"
                arms = {}
                for name, decisions in [
                    ("absorption", signals),
                    ("paired_absorption", paired),
                    ("matched_random", controls),
                    ("ordinary_eligible", ordinary),
                ]:
                    evaluated = []
                    for r in decisions:
                        trade = {
                            **r,
                            **replay(
                                tapes[r["symbol"]],
                                r["i"],
                                delay,
                                cost_bps / 10000,
                                policy,
                                cash_reference * 0.05,
                            ),
                        }
                        if trade.get("net") is not None:
                            a = np.searchsorted(sol[:, 0], trade["entry_at"])
                            b = np.searchsorted(sol[:, 0], trade["exit_at"])
                            if (
                                b < len(sol)
                                and sol[a, 0] == trade["entry_at"]
                                and sol[b, 0] == trade["exit_at"]
                            ):
                                trade["sol_passive_return"] = float(
                                    sol[b, 1]
                                    / sol[a, 1]
                                    * (1 - cost_bps / 10000)
                                    / (1 + cost_bps / 10000)
                                    - 1
                                )
                        evaluated.append(trade)
                    arms[name] = {
                        **stats(evaluated),
                        "day_cluster": interval(evaluated),
                        "by_symbol": {
                            s: stats([r for r in evaluated if r["symbol"] == s]) for s in SYMBOLS
                        },
                    }
                    known = [r for r in evaluated if r.get("sol_passive_return") is not None]
                    arms[name]["mean_above_same_exposure_SOL"] = (
                        float(np.mean([r["net"] - r["sol_passive_return"] for r in known]))
                        if known
                        else None
                    )
                    if delay == 1 and cost_bps == 15:
                        ledgers.extend({**r, "policy": policy, "arm": name} for r in evaluated)
                results[key] = arms
                if delay == 1 and cost_bps == 15:
                    portfolios[policy] = {
                        arm: [
                            {
                                "capital_reference_sol": cap,
                                **account(
                                    decisions,
                                    tapes,
                                    delay,
                                    cost_bps / 10000,
                                    policy,
                                    sol_price * cap,
                                    min_order,
                                ),
                            }
                            for cap in (0.3, 0.6, 1.0)
                            for min_order in (5.0, 10.0)
                        ]
                        for arm, decisions in [
                            ("absorption", signals),
                            ("matched_random", controls),
                        ]
                    }
    buyhold = {}
    for symbol, bars in tapes.items():
        a = np.searchsorted(bars[:, 0], start)
        b = np.searchsorted(bars[:, 0], end) - 1
        buyhold[symbol] = float(bars[b, 4] / bars[a, 1] * (1 - 0.0015) / (1 + 0.0015) - 1)
    write(f"established_{split}_ledger.json", ledgers)
    write(
        f"established_{split}.json",
        {
            "split": split,
            "protocol_sha256": ph,
            "seconds": time.time() - started,
            "start": dates[split][0],
            "end_exclusive": dates[split][1],
            "signal_episodes": len(signals),
            "paired": len(paired),
            "unmatched": len(signals) - len(paired),
            "initial_SOL_USD_reference": sol_price,
            "results": results,
            "portfolios": portfolios,
            "buy_and_hold_after_base_costs": buyhold,
            "cash_return": 0.0,
            "limitations": [
                "Four curated surviving meme coins, not the complete historical token universe.",
                "Taker buyer pressure is not distinct-wallet accumulation or on-chain liquidity growth.",
                "Turnover-based capacity cap is not reconstructed order-book depth or verified sellability.",
                "Missing paths retain inventory; minimum-order scenarios are illustrative, not verified historical venue filters.",
                "No intrabar stop assumed: trigger at close, then next-hour-delayed open; gaps and partial fills handled explicitly.",
                "Confidence intervals are day-cluster descriptive and unadjusted across policy variants.",
                "Personal noncommercial Binance-derived research, excluded from runtime/paper decisions.",
                "Historical test is new for this rule and these hourly assets; not prospective market evidence.",
            ],
        },
    )
    print(
        json.dumps(
            {
                "split": split,
                "signals": len(signals),
                "paired": len(paired),
                "seconds": time.time() - started,
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("split", choices=("development", "validation", "test"))
    run(parser.parse_args().split)
