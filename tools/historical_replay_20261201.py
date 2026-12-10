"""Predeclared chronological research. Hypothetical returns, never operational orders."""

from __future__ import annotations

import hashlib
import heapq
import json
import math
import time
from collections import Counter, defaultdict

import numpy as np

try:
    from .historical_20261201 import OUT, connection, guard, write
except ImportError:
    from historical_20261201 import OUT, connection, guard, write

NETWORK = 0.000028528
POLICIES = (
    "fixed_180s",
    "fixed_300s",
    "half_at_180s_rest_300s",
    "half_if_25pct_mark_at_60s_execute_30s_later_rest_300s",
)


def chronological_cash(decisions, simulate, capital, decision_offset, latency, minimum=0):
    """Reserve capital at decision time. No future close can finance an earlier decision."""
    cash = peak = capital
    drawdown = 0.0
    positions = {}
    queue = []
    sequence = 0
    blocked = Counter()
    entered = closed = 0
    stopped = False
    stake = min(0.05, 0.05 * capital) if decision_offset != 3600 else 0.05 * capital
    for i, row in enumerate(decisions):
        heapq.heappush(queue, (row["t"] + decision_offset, 1, i, "decision", i, row))
        sequence = max(sequence, i + 1)
    while queue:
        at, _, _, kind, identifier, payload = heapq.heappop(queue)
        if kind == "decision":
            row = payload
            asset = row.get("mint", row.get("symbol"))
            if stopped:
                blocked["drawdown_guard"] += 1
                continue
            if stake < minimum:
                blocked["minimum_order"] += 1
                continue
            if len(positions) >= 2 or any(p["asset"] == asset for p in positions.values()):
                blocked["exposure_or_pending_reservation"] += 1
                continue
            if cash < stake:
                blocked["cash_limit"] += 1
                continue
            cash -= stake
            positions[identifier] = {"asset": asset, "cost": stake, "filled": False}
            trade = simulate(row, stake)
            if not trade.get("entered"):
                blocked[trade["status"]] += 1
                events = [(at + latency + 30, "refund", stake)]
            else:
                spend = trade.get("spent", trade.get("budget", stake))
                events = [(trade["entry_at"], "entry", {"spent": spend})]
                events.extend(
                    (
                        f["at"],
                        "cashflow",
                        {"cash": f["cash"], "cost_released": spend * f["fraction"]},
                    )
                    for f in trade["fills"]
                )
                events.extend(
                    (f["at"], "cashflow", {"cash": f["cash"], "cost_released": 0.0})
                    for f in trade.get("fee_events", [])
                )
            for when, event, data in events:
                if when < at:
                    raise ValueError("Noncausal execution event")
                sequence += 1
                heapq.heappush(queue, (when, 0, sequence, event, identifier, data))
        elif kind == "refund":
            cash += payload
            positions.pop(identifier)
        elif kind == "entry":
            p = positions[identifier]
            cash += p["cost"] - payload["spent"]
            p["cost"] = payload["spent"]
            p["filled"] = True
            entered += 1
        else:
            p = positions[identifier]
            cash += payload["cash"]
            p["cost"] -= payload["cost_released"]
            if p["cost"] <= stake * 1e-10:
                positions.pop(identifier)
                closed += 1
        equity = cash + sum(p["cost"] for p in positions.values())
        peak = max(peak, equity)
        drawdown = max(drawdown, 1 - equity / peak)
        stopped = stopped or drawdown >= 0.1
    return {
        "initial_capital": capital,
        "cash": cash,
        "cash_return": cash / capital - 1,
        "unresolved_cost_basis": sum(p["cost"] for p in positions.values()),
        "entered": entered,
        "completed": closed,
        "unresolved_positions": len(positions),
        "cost_basis_drawdown": drawdown,
        "drawdown_guard_triggered": stopped,
        "blocked": dict(blocked),
        "interpretation": "Capital reserved at decision, fills/refunds/cashflows processed by event time; missing exits keep capital locked. Unresolved assets retain cost basis for accounting, not a claim of liquidation value. Cash-only result is a zero-recovery stress bound if inventory remains.",
    }


def stats(rows):
    values = np.array([r["net"] for r in rows if r.get("net") is not None], dtype=float)
    wins = values[values > 0]
    losses = values[values < 0]
    return {
        "decisions": len(rows),
        "entered": sum(r.get("entered", False) for r in rows),
        "completed": len(values),
        "unknown_after_entry": sum(r.get("entered", False) and r.get("net") is None for r in rows),
        "mean": float(np.mean(values)) if len(values) else None,
        "median": float(np.median(values)) if len(values) else None,
        "win_rate": float(np.mean(values > 0)) if len(values) else None,
        "profit_factor": float(sum(wins) / -sum(losses)) if len(losses) else None,
        "mean_without_largest_3": float(np.mean(np.sort(values)[:-3])) if len(values) > 3 else None,
        "two_x_net_marks": int(sum(values >= 1)),
        "half_loss_marks": int(sum(values <= -0.5)),
        "entered_zero_recovery_lower_bound_mean": float(
            np.mean([r["cash_return"] for r in rows if r.get("entered")])
        )
        if any(r.get("entered") for r in rows)
        else None,
        "statuses": dict(Counter(r.get("status", "completed") for r in rows)),
    }


def interval(rows):
    groups = defaultdict(list)
    for r in rows:
        if r.get("net") is not None:
            groups[int(r["t"] // 86400)].append(r["net"])
    if len(groups) < 2:
        return {"days": len(groups), "ci95": None}
    sums = np.array([sum(v) for v in groups.values()])
    counts = np.array([len(v) for v in groups.values()])
    idx = np.random.default_rng(20261201).integers(0, len(sums), size=(2000, len(sums)))
    means = sums[idx].sum(axis=1) / counts[idx].sum(axis=1)
    return {
        "days": len(groups),
        "ci95": np.quantile(means, [0.025, 0.975]).tolist(),
        "descriptive_not_multiple_testing_adjusted": True,
    }


def launch_state(tape, target, tolerance=30):
    if tape is None:
        return None, "missing_tape"
    j = np.searchsorted(tape[:, 0], target)
    if j == len(tape):
        return None, "missing_observation"
    row = tape[j]
    available, ts, x, y, reserve, fee, ambiguous = row
    if available - target > tolerance or not 0 <= available - ts <= 30:
        return None, "observation_gap"
    if ambiguous or not (x > 0 and y > 0 and reserve >= 0 and abs(x - reserve - 30) < 0.002):
        return None, "unsupported_or_ambiguous_state"
    if not math.isfinite(fee) or not 0 <= fee < 10000:
        return None, "unknown_fee"
    return row, None


def launch_trade(tape, t, delay, fee_bps, policy, budget=0.05):
    result = {"t": t, "entered": False, "net": None, "status": "no_entry"}
    entry, reason = launch_state(tape, t + 60 + delay)
    if entry is None:
        return {**result, "status": reason}
    if entry[4] < budget:
        return {**result, "status": "insufficient_entry_native_reserve"}
    fee = max(fee_bps, entry[5]) / 10000
    effective = (budget - NETWORK) / (1 + fee)
    if effective <= 0:
        return {**result, "status": "below_cost_floor"}
    quantity = entry[3] * effective / (entry[2] + effective)
    remaining = quantity
    cash = 0.0
    sold = 0.0
    pool_removed = 0.0
    attempts = 0
    failures = []
    fills = []
    fee_events = []
    result.update(
        entered=True,
        entry_at=float(entry[0]),
        entry_x=float(entry[2]),
        entry_y=float(entry[3]),
        quantity=float(quantity),
        budget=budget,
    )

    def sell(fraction, target):
        nonlocal remaining, cash, sold, pool_removed, attempts
        state, why = launch_state(tape, target)
        if state is None:
            failures.append(why)
            return
        amount = min(remaining, quantity * fraction)
        x, y, real = state[2] - pool_removed, state[3] + sold, state[4] - pool_removed
        if not (x > 0 and y > 0 and real >= 0):
            failures.append("counterfactual_state_unavailable")
            return
        gross = x * amount / (y + amount)
        net = gross * (1 - max(fee_bps, state[5]) / 10000) - NETWORK
        attempts += 1
        if gross > real or net <= 0:
            cash -= NETWORK
            fee_events.append({"at": float(state[0]), "cash": -NETWORK, "fraction": 0.0})
            failures.append("insufficient_exit_reserve_or_fee")
            return
        remaining -= amount
        cash += net
        sold += amount
        pool_removed += gross
        fills.append(
            {"at": float(state[0]), "fraction": float(amount / quantity), "cash": float(net)}
        )

    et = entry[0]
    if policy == "fixed_180s":
        sell(1, et + 180)
    elif policy == "fixed_300s":
        sell(1, et + 300)
    elif policy == "half_at_180s_rest_300s":
        sell(0.5, et + 180)
        sell(1, et + 300)
    else:
        check, _ = launch_state(tape, et + 60)
        if check is not None and (check[2] / check[3]) / (entry[2] / entry[3]) >= 1.25:
            sell(0.5, check[0] + 30)
        sell(1, et + 300)
    complete = remaining <= quantity * 1e-12
    result.update(
        net=float(cash / budget - 1) if complete else None,
        cash_return=float(cash / budget - 1),
        cash_received=float(cash),
        remaining_fraction=float(remaining / quantity),
        fills=fills,
        fee_events=fee_events,
        attempts=attempts,
        status="completed" if complete else "unknown_remaining_exit",
        failures=failures,
        exit_at=max((f["at"] for f in fills), default=float(et + 330)),
    )
    return result


def survival(decisions, tapes, delay, fee, policy, capital):
    cash = peak = capital
    open_positions = []
    closed = 0
    unknown = 0
    admitted = 0
    dd = 0.0
    reasons = Counter()
    stake = min(0.05, 0.05 * capital)

    def settle(at):
        nonlocal cash, closed, peak, dd
        remaining = []
        for r in open_positions:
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
                remaining.append(r)
        open_positions[:] = remaining
        # Unresolved inventory carried at original proportional cost, never presumed executable.
        accounting = cash + sum(
            stake * r["remaining_fraction"] + sum(stake * f["fraction"] for f in r["pending"])
            for r in remaining
        )
        peak = max(peak, accounting)
        dd = max(dd, 1 - accounting / peak)

    for r in sorted(decisions, key=lambda r: (r["t"], r["mint"])):
        settle(r["t"] + 60 + delay)
        if dd >= 0.1:
            reasons["drawdown_guard"] += 1
            continue
        if len(open_positions) >= 2:
            reasons["capital_locked_or_position_limit"] += 1
            continue
        if cash < stake + 0.0001:
            reasons["cash_limit"] += 1
            continue
        trade = launch_trade(tapes.get(r["mint"]), r["t"], delay, fee, policy, stake)
        if not trade["entered"]:
            reasons["no_entry"] += 1
            continue
        cash -= stake
        admitted += 1
        if trade["net"] is None:
            unknown += 1
        # Failed modeled transactions charge their separate fee at the ending attempt horizon.
        pending = list(trade["fills"])
        pending.extend(trade["fee_events"])
        open_positions.append({**trade, "pending": pending})
    settle(float("inf"))
    return {
        "initial_sol": capital,
        "cash_sol": cash,
        "unresolved_cost_basis_sol": sum(stake * r["remaining_fraction"] for r in open_positions),
        "completed": closed,
        "admitted": admitted,
        "unknown_exit_positions": unknown,
        "open_unresolved": len(open_positions),
        "realized_and_cost_basis_drawdown": dd,
        "zero_recovery_terminal_return_bound": cash / capital - 1,
        "blocked": dict(reasons),
        "interpretation": "Unknown inventory locks a position slot; no capital recycling through missing exits. Cost-basis equity is not liquidation equity. Zero recovery is stress only.",
    }


def launch():
    guard()
    start = time.time()
    q = connection()
    q.from_parquet(str(OUT / "launch_tape.parquet")).create_view("tape")
    # Feature inclusion uses receipt availability; sell flags and duplicate ambiguity do not become buys.
    feature_sql = """with first_minute as (
      select * from tape where ts<=t0+60 and available<=t0+60 and available>=ts
    ), per_wallet as (
      select mint,trade_user,first(creator) creator,
        sum(side*quantity) inventory,sum(side*sol) flow,
        count(*) filter(where side=-1) sales
      from first_minute where side<>0 and events_per_signature=1 and trade_user is not null
        and quantity>0 and sol>0 and abs(x-reserve-30)<0.002
      group by mint,trade_user
    ), owners as (
      select mint,count(*) filter(where trade_user<>creator and inventory>0) accumulators,
        count(*) filter(where trade_user<>creator and inventory<0) distributors,
        sum(flow) filter(where trade_user<>creator) noncreator_flow,
        sum(sales) filter(where trade_user=creator) creator_sales from per_wallet group by mint
    ), quality as (
      select mint,count(*) n,count(*) filter(where side=0 or events_per_signature<>1 or quantity is null or quantity<=0 or sol is null or sol<=0 or trade_user is null or x is null or reserve is null or abs(x-reserve-30)>=0.002) bad from first_minute group by mint
    ) select c.mint,c.t0, o.accumulators,o.distributors,o.noncreator_flow,coalesce(o.creator_sales,0),coalesce(q.n,0),coalesce(q.bad,0),c.creator is not null
      from read_parquet(?) c left join owners o using(mint) left join quality q using(mint) order by c.t0,c.mint"""
    features = q.execute(feature_sql, [str(OUT / "launch_cohort.parquet")]).fetchall()
    data = q.execute(
        "select mint,available,ts,x,y,reserve,fee_basis_points+creator_fee_basis_points fee,events_per_signature<>1 ambiguous from tape where available is not null order by mint,available,slot,tx_index"
    ).fetchall()
    tapes = defaultdict(list)
    for row in data:
        tapes[row[0]].append(row[1:])
    del data
    tapes = {k: np.array(v, dtype=float) for k, v in tapes.items()}
    q.close()
    days = sorted({int(r[1] // 86400) for r in features})
    cutoff = days[max(1, int(len(days) * 0.6))]
    eligible = []
    signals = []
    for mint, t, buyers, sellers, flow, creator_sales, n, bad, known in features:
        if not (known and n > 0 and bad == 0 and buyers is not None):
            continue
        row = {"mint": mint, "t": t, "accumulators": buyers, "distributors": sellers, "flow": flow}
        eligible.append(row)
        if (
            buyers >= 3
            and buyers > sellers
            and flow is not None
            and flow > 0
            and creator_sales == 0
        ):
            signals.append(row)
    groups = defaultdict(list)
    for r in eligible:
        groups[int(r["t"] // 3600)].append(r)
    controls = []
    for hour, n in Counter(int(r["t"] // 3600) for r in signals).items():
        controls.extend(
            sorted(
                groups[hour],
                key=lambda r: hashlib.sha256(
                    ("inventory-control-v1:" + r["mint"]).encode()
                ).digest(),
            )[:n]
        )
    results = {}
    ledger = []
    for delay in (30, 90):
        for fee in (125, 200):
            for policy in POLICIES:
                key = f"delay{delay}_fee{fee}_{policy}"
                arms = {}
                for name, decisions in (
                    ("net_accumulation", signals),
                    ("matched_random", controls),
                    ("ordinary_eligible_discovery", eligible),
                ):
                    evaluated = [
                        {**r, **launch_trade(tapes.get(r["mint"]), r["t"], delay, fee, policy)}
                        for r in decisions
                    ]
                    arms[name] = {}
                    for split, keep in [
                        ("development", lambda r: int(r["t"] // 86400) < cutoff),
                        ("later_reused_dates", lambda r: int(r["t"] // 86400) >= cutoff),
                    ]:
                        selected = [r for r in evaluated if keep(r)]
                        arms[name][split] = {**stats(selected), "day_cluster": interval(selected)}
                    if delay == 30 and fee == 125:
                        ledger.extend({**r, "policy": policy, "arm": name} for r in evaluated)
                results[key] = arms
    portfolios = {}
    for policy in POLICIES:
        portfolios[policy] = {
            arm: [
                survival(
                    [r for r in decisions if int(r["t"] // 86400) >= cutoff],
                    tapes,
                    30,
                    125,
                    policy,
                    capital,
                )
                for capital in (0.3, 0.6, 1)
            ]
            for arm, decisions in [("net_accumulation", signals), ("matched_random", controls)]
        }
    write("launch_ledger.json", ledger)
    write(
        "launch_results.json",
        {
            "seconds": time.time() - start,
            "sample_launches": len(features),
            "feature_eligible": len(eligible),
            "signals": len(signals),
            "dates": days,
            "later_split_start_day": cutoff,
            "results": results,
            "portfolios": portfolios,
            "cash_return": 0.0,
            "assumptions": [
                "Reused historical dates: no untouched confirmation claim.",
                "Availability timestamps gate features. First observed delayed states only; no forward-filled gaps.",
                "Native offset validation is conditional SOL evidence because deposited table lacks quote mint.",
                "Conservative exogenous reserve marks: no credit for own entry raising later prices; prior partial sales deplete later modeled reserves.",
                "Unknown exits omitted only from conditional statistics, retained in coverage and zero-recovery bounds. No simulated fills count as proven sellability.",
                "16 policy/cost/delay variants are exploratory; confidence intervals are descriptive, not discovery-adjusted.",
            ],
        },
    )
    print(
        json.dumps(
            {
                "family": "net_inventory",
                "seconds": time.time() - start,
                "sample": len(features),
                "eligible": len(eligible),
                "signals": len(signals),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    launch()
