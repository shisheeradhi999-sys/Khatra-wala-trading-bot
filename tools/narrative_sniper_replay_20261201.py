"""Discovery-only control for the narrative sniper hypothesis. Reads existing Parquet."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import shutil
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import numpy as np

try:
    from .historical_replay_20261201 import (
        NETWORK,
        chronological_cash,
        interval,
        launch_state,
        stats,
    )
except ImportError:
    from historical_replay_20261201 import (
        NETWORK,
        chronological_cash,
        interval,
        launch_state,
        stats,
    )

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs/research_reports/narrative_sniper_20261201"
SOURCE = OUT.parent / "historical_20261201"
POLICIES = (
    "fixed_180s",
    "fixed_300s",
    "full_25pct",
    "half_25pct",
    "full_2x",
    "trail_20pct",
    "liquidity_half",
)
SCENARIOS = ((30, 125), (90, 200))
TARGETS = (2, 5, 10, 50, 100)
PROTOCOL = {
    "scope": "ordinary discovery exit-policy ceiling on reused dates; no linked social labels",
    "portfolio_sol": 1,
    "stake_sol": 0.05,
    "decision_s_after_launch": 60,
    "delay_s_per_leg_and_fee_floor_bps": SCENARIOS,
    "priority_plus_network_sol_per_leg": NETWORK,
    "observation_grid_s_after_entry": list(range(15, 300, 15)),
    "trigger": "size-specific net curve proceeds from visible reserve state, execute only after delay",
    "hold_limit_s": 300,
    "observation_tolerance_s": 30,
    "policies": POLICIES,
    "no_trade_return": 0,
    "missing_exit": "unresolved, capital remains locked. Separate zero-recovery stress scenario.",
    "matched_random_control": "deterministic half-sample within each UTC hour, ranked by SHA-256",
    "limitations": "Chronological 60/40 day split. Both periods previously inspected for other studies. Launch-only, no narrative labels, no validated inclusion or executable fills.",
}


def replay(tape, t, delay, fee_floor, policy, budget=0.05):
    result = {"t": t, "entered": False, "net": None, "status": "no_entry"}
    entry, reason = launch_state(tape, t + 60 + delay)
    if entry is None:
        return {**result, "status": reason}
    if entry[4] < budget:
        return {**result, "status": "insufficient_entry_native_reserve"}
    effective = (budget - NETWORK) / (1 + max(fee_floor, entry[5]) / 10_000)
    quantity = entry[3] * effective / (entry[2] + effective)
    remaining = quantity
    sold = removed = proceeds = 0.0
    fills, fee_events = [], []
    failures = Counter()
    thresholds = {}
    peak_multiple = 0.0
    taken_partial = False
    seen_timestamp = -math.inf

    def quote(state, amount):
        x, y, real = state[2] - removed, state[3] + sold, state[4] - removed
        if min(x, y) <= 0 or real < 0:
            return None
        gross = x * amount / (y + amount)
        net = gross * (1 - max(fee_floor, state[5]) / 10_000) - NETWORK
        return (gross, net) if gross <= real and net > 0 else None

    def sell(target, amount):
        nonlocal remaining, sold, removed, proceeds
        state, why = launch_state(tape, target)
        if state is None:
            failures[why] += 1
            return False
        values = quote(state, amount)
        if values is None:
            failures["observed_state_infeasible"] += 1
            fee_events.append({"at": float(state[0]), "cash": -NETWORK})
            proceeds -= NETWORK
            return False
        gross, net = values
        remaining -= amount
        sold += amount
        removed += gross
        proceeds += net
        fills.append(
            {"at": float(state[0]), "cash": float(net), "fraction": float(amount / quantity)}
        )
        return True

    # A snapshot records what could be quoted at that time. It never records a fill.
    for after in PROTOCOL["observation_grid_s_after_entry"]:
        if policy.startswith("fixed") and policy != "fixed_300s":
            break
        state, _ = launch_state(tape, entry[0] + after)
        if state is None or state[0] <= seen_timestamp or state[0] >= entry[0] + 300:
            continue
        seen_timestamp = state[0]
        value = quote(state, remaining)
        multiple = (proceeds + value[1]) / budget if value else 0
        peak_multiple = max(peak_multiple, multiple)
        for threshold in TARGETS:
            if multiple >= threshold and threshold not in thresholds:
                thresholds[threshold] = float(state[0] - entry[0])
        execute_at = state[0] + delay
        if execute_at + PROTOCOL["observation_tolerance_s"] > entry[0] + 300:
            continue
        take_full = (
            (policy == "full_25pct" and multiple >= 1.25)
            or (policy == "full_2x" and multiple >= 2)
            or (
                policy == "trail_20pct"
                and peak_multiple >= 1.25
                and multiple <= 0.8 * peak_multiple
            )
            or (policy == "liquidity_half" and state[4] < entry[4] / 2)
        )
        if take_full:
            if sell(execute_at, remaining):
                break
            # The failed attempt occupies the execution window before another decision.
            seen_timestamp = execute_at + PROTOCOL["observation_tolerance_s"]
        elif policy == "half_25pct" and multiple >= 1.25 and not taken_partial:
            taken_partial = sell(execute_at, quantity / 2)
            seen_timestamp = execute_at + PROTOCOL["observation_tolerance_s"]
    if remaining > quantity * 1e-12:
        sell(entry[0] + (180 if policy == "fixed_180s" else 300), remaining)
    complete = remaining <= quantity * 1e-12
    return {
        **result,
        "entered": True,
        "entry_at": float(entry[0]),
        "budget": budget,
        "fills": fills,
        "fee_events": fee_events,
        "net": float(proceeds / budget - 1) if complete else None,
        "cash_return": float(proceeds / budget - 1),
        "failures": dict(failures),
        "observed_size_specific_threshold_times": thresholds,
        "status": "completed" if complete else "unknown_remaining_exit",
    }


def run(output_dir: Path):
    output_dir.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(output_dir).free < 50 * 1024**3:
        raise RuntimeError("50 GiB free storage required")
    protocol_path = output_dir / "replay_protocol.json"
    with protocol_path.open("x", encoding="utf-8") as f:
        json.dump({**PROTOCOL, "registered_at": datetime.now(UTC).isoformat()}, f, indent=2)
    q = duckdb.connect(config={"memory_limit": "512MB", "threads": "2"})
    tape_path = str(SOURCE / "launch_tape.parquet")
    cursor = q.execute(
        "select mint,available,ts,x,y,reserve,fee_basis_points+creator_fee_basis_points,events_per_signature<>1 "
        "from read_parquet(?) where available is not null order by mint,available,slot,tx_index",
        [tape_path],
    )
    tapes = defaultdict(list)
    while batch := cursor.fetchmany(30_000):
        for mint, *row in batch:
            tapes[mint].append(row)
    tapes = {mint: np.array(rows, dtype=float) for mint, rows in tapes.items()}
    cohort = q.execute(
        "select mint,t0 from read_parquet(?) order by t0,mint",
        [str(SOURCE / "launch_cohort.parquet")],
    ).fetchall()
    q.close()
    days = sorted({int(t // 86400) for _, t in cohort})
    cutoff = days[int(len(days) * 0.6)] * 86400
    by_hour = defaultdict(list)
    for row in cohort:
        by_hour[int(row[1] // 3600)].append(row)
    random_mints = {
        mint
        for group in by_hour.values()
        for mint, _ in sorted(
            group, key=lambda x: hashlib.sha256(("narrative-exit-v1:" + x[0]).encode()).digest()
        )[: max(1, len(group) // 2)]
    }
    output = {
        "split_at_utc": datetime.fromtimestamp(cutoff, UTC).isoformat(),
        "launches": len(cohort),
        "policies": {},
    }
    for delay, fee in SCENARIOS:
        for policy in POLICIES:
            records = [(mint, replay(tapes.get(mint), t, delay, fee, policy)) for mint, t in cohort]
            arms = {}
            for split, selected in (
                ("development", [(m, r) for m, r in records if r["t"] < cutoff]),
                ("later_reused", [(m, r) for m, r in records if r["t"] >= cutoff]),
            ):
                ordinary = [r for _, r in selected]
                row = {
                    "ordinary_discovery": {
                        **stats(ordinary),
                        "day_cluster_interval": interval(ordinary),
                    },
                    "hour_matched_random": stats([r for m, r in selected if m in random_mints]),
                    "no_trade": PROTOCOL["no_trade_return"],
                    "one_sol_ledger": chronological_cash(
                        [{"mint": m, "t": r["t"], "result": r} for m, r in selected],
                        lambda row, stake: row["result"],
                        1.0,
                        60,
                        delay,
                    ),
                }
                if policy == "fixed_300s":
                    row["observed_net_multiple_thresholds"] = {
                        multiple: {
                            "count": sum(
                                multiple in r["observed_size_specific_threshold_times"]
                                for r in ordinary
                                if r["entered"]
                            ),
                            "median_s": float(np.median(hits))
                            if (
                                hits := [
                                    r["observed_size_specific_threshold_times"][multiple]
                                    for r in ordinary
                                    if r["entered"]
                                    and multiple in r["observed_size_specific_threshold_times"]
                                ]
                            )
                            else None,
                        }
                        for multiple in TARGETS
                    }
                arms[split] = row
            output["policies"][f"{delay}s_{fee}bps_{policy}"] = arms
            print(f"{delay}s {fee}bps {policy}", flush=True)
    (output_dir / "historical_exit_results.json").write_text(
        json.dumps(output, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=OUT)
    run(parser.parse_args().output_dir)
