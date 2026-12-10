"""One-day canonical-pool flow reversal study; historical marks, not executable fills."""

from __future__ import annotations

import hashlib
import time
from collections import defaultdict

import numpy as np

try:
    from .historical_20261201 import LAB, OUT, connection, guard, write
    from .historical_replay_20261201 import NETWORK, stats
except ImportError:
    from historical_20261201 import LAB, OUT, connection, guard, write
    from historical_replay_20261201 import NETWORK, stats

WSOL = "So11111111111111111111111111111111111111112"


def extract():
    dest = OUT / "pool_tape.parquet"
    if dest.exists() and (OUT / "pool_source_quality.json").exists():
        return
    q = connection()
    # Restrict to documented SOL-quote orientation, preserve separate venues and pool identity.
    sql = """select mint,pool,ts,slot,idx,seq,wallet,side,token_amount::double quantity,
       sol_lamports/1e9 sol,r1 y,(r2+r3)/1e9 x,r2/1e9 reserve_sol,fee_lamports,tip_lamports
      from read_parquet(?) where hash(mint)%32=0 and venue='pumpswap' and not failed
      and migration_pool and quote_mint=? and pool_base_mint=mint and pool_quote_mint=?
      and r1>0 and r2>=0 and r3 is not null and r2+r3>0
      and token_amount>0 and sol_lamports>0 and side in ('buy','sell')
      qualify row_number() over(partition by slot,idx,seq order by ts)=1"""
    if not dest.exists():
        q.execute(
            "copy (" + sql + ") to ? (format parquet,compression zstd)",
            [str(dest), str(LAB / "raw/pumpdata-2026-10-15-*-of-00004.parquet"), WSOL, WSOL],
        )
    failures = q.execute(
        """select failed,count(*) row_count,count(distinct(slot,idx)) transactions,
        median(fee_lamports)/1e9 median_network_sol from read_parquet(?)
        where hash(mint)%32=0 and venue='pumpswap' group by failed""",
        [str(LAB / "raw/pumpdata-2026-10-15-*-of-00004.parquet")],
    ).fetchall()
    write(
        "pool_source_quality.json",
        {
            "sampled_attempts": [
                dict(
                    zip(
                        ("failed", "rows", "distinct_transactions", "median_network_sol"),
                        r,
                        strict=True,
                    )
                )
                for r in failures
            ],
            "rows": q.execute("select count(*) from read_parquet(?)", [str(dest)]).fetchone()[0],
            "scope": "Source reports pre-trade vault balances and virtual quote reserve. Sampled failed transactions are not assigned a known pool. Fees are transaction-wide, not per swap. No receipt-time data available.",
        },
    )
    q.close()


def mark(tape, target):
    j = np.searchsorted(tape[:, 0], target)
    if j >= len(tape) or tape[j, 0] - target > 30:
        return None
    return tape[j]


def replay(tape, t, delay, fee, policy, budget=0.05):
    result = {"t": t, "entered": False, "net": None, "status": "entry_unavailable"}
    a = mark(tape, t + delay)
    if a is None:
        return result
    if a[3] < budget:
        return {**result, "status": "insufficient_native_reserve"}
    amount = (budget - NETWORK) / (1 + fee)
    q = a[2] * amount / (a[1] + amount)
    remaining = q
    cash = 0.0
    removed = 0.0
    sold = 0.0
    fills = []
    failed_fees = 0
    fee_events = []
    requests = (
        [(a[0] + 900, 1.0)]
        if policy == "fixed_15m"
        else [(a[0] + 1800, 1.0)]
        if policy == "fixed_30m"
        else [(a[0] + 900, 0.5), (a[0] + 1800, 1.0)]
    )
    for target, fraction in requests:
        r = mark(tape, target)
        if r is None:
            continue
        x, y, real = r[1] - removed, r[2] + sold, r[3] - removed
        if x <= 0 or y <= 0:
            continue
        units = min(remaining, q * fraction)
        gross = x * units / (y + units)
        net = gross * (1 - fee) - NETWORK
        if gross > real or net <= 0:
            cash -= NETWORK
            failed_fees += 1
            fee_events.append({"at": float(r[0]), "cash": -NETWORK, "fraction": 0.0})
            continue
        remaining -= units
        sold += units
        removed += gross
        cash += net
        fills.append({"at": float(r[0]), "cash": float(net), "fraction": float(units / q)})
    complete = remaining <= q * 1e-12
    return {
        **result,
        "entered": True,
        "entry_at": float(a[0]),
        "budget": budget,
        "fee_events": fee_events,
        "net": float(cash / budget - 1) if complete else None,
        "cash_return": float(cash / budget - 1),
        "remaining_fraction": float(remaining / q),
        "fills": fills,
        "status": "completed" if complete else "unknown_remaining_exit",
        "modeled_failed_exit_fees": failed_fees,
    }


def run():
    guard()
    start = time.time()
    extract()
    q = connection()
    q.from_parquet(str(OUT / "pool_tape.parquet")).create_view("tape")
    sql = """with wallet_bins as (
      select mint,pool,floor(ts/300)::bigint bucket,wallet,
       sum(case when side='buy' then quantity else -quantity end) net_tokens
       from tape group by all
    ), owners as (
      select mint,pool,bucket,count(*) filter(where net_tokens>0) accumulators
       from wallet_bins group by all
    ), bins as (
      select mint,pool,floor(ts/300)::bigint bucket,
       sum(case when side='buy' then sol else -sol end) net_sol,
       arg_min(reserve_sol,(ts,slot,idx,seq)) opening_real,arg_max(reserve_sol,(ts,slot,idx,seq)) closing_real,
       arg_min(x*y,(ts,slot,idx,seq)) opening_k,arg_max(x*y,(ts,slot,idx,seq)) closing_k,
       min(ts) first_ts,max(ts) last_ts
      from tape group by all
    ), b as (
      select b.*,o.accumulators,
        lag(net_sol) over w previous_flow,lag(opening_real) over w previous_real,
        lag(opening_k) over w previous_k,lag(bucket) over w previous_bucket
        from bins b join owners o using(mint,pool,bucket)
        window w as(partition by mint,pool order by bucket)
    ) select mint,pool,(bucket+1)*300 t,accumulators,net_sol,previous_flow,closing_real,previous_real,closing_k/previous_k retention
       from b where previous_bucket=bucket-1 and previous_k>0 and last_ts>=(bucket+1)*300-30 order by t,mint"""
    rows = q.execute(sql).fetchall()
    data = q.execute(
        "select pool,ts,x,y,reserve_sol from tape qualify row_number() over(partition by pool,ts order by slot,idx,seq)=1 order by pool,ts"
    ).fetchall()
    q.close()
    tapes = defaultdict(list)
    for r in data:
        tapes[r[0]].append(r[1:])
    tapes = {k: np.array(v, dtype=float) for k, v in tapes.items()}
    if not rows:
        write("pool_results.json", {"signals": 0, "blocker": "No consecutive usable pool bins"})
        return
    day = int(rows[0][2] // 86400) * 86400
    eligible = []
    signal = []
    for mint, pool, t, owners, flow, prior, real, priorreal, k in rows:
        if not day + 600 <= t < day + 86400 - 2100:
            continue
        row = {
            "mint": mint,
            "pool": pool,
            "t": float(t),
            "net_accumulators": owners,
            "net_buying_sol": flow,
            "prior_net_buying_sol": prior,
            "native_sol": real,
            "reserve_product_ratio": k,
        }
        eligible.append(row)
        if owners >= 3 and flow > 0 and prior < 0 and real >= priorreal and k >= 0.99:
            signal.append(row)
    last = {}
    selected = []
    for r in signal:
        if r["t"] - last.get(r["mint"], -1e20) < 2700:
            continue
        last[r["mint"]] = r["t"]
        selected.append(r)
    groups = defaultdict(list)
    for r in eligible:
        groups[int(r["t"] // 3600)].append(r)
    controls = []
    used = defaultdict(list)
    for case in selected:
        choices = [
            r
            for r in groups[int(case["t"] // 3600)]
            if all(abs(r["t"] - t) >= 2700 for t in used[r["mint"]])
        ]
        if not choices:
            continue
        choice = min(
            choices,
            key=lambda r: hashlib.sha256(
                repr(("pool-flow-control-v1", case["mint"], case["t"], r["mint"], r["t"])).encode()
            ).digest(),
        )
        controls.append(choice)
        used[choice["mint"]].append(choice["t"])
    results = {}
    ledger = []
    for delay in (30, 90):
        for fee in (0.005, 0.0125):
            for policy in ("fixed_15m", "fixed_30m", "half_15m_rest_30m"):
                key = f"delay{delay}_fee{int(fee * 10000)}_{policy}"
                arms = {}
                for name, decisions in [("flow_reversal", selected), ("matched_random", controls)]:
                    outcomes = [
                        {**r, **replay(tapes[r["pool"]], r["t"], delay, fee, policy)}
                        for r in decisions
                    ]
                    arms[name] = {}
                    for label, keep in [
                        ("first_half", lambda r: r["t"] < day + 43200),
                        ("later_half_reused_date", lambda r: r["t"] >= day + 43200),
                    ]:
                        subset = [r for r in outcomes if keep(r)]
                        arms[name][label] = {
                            **stats(subset),
                            "distinct_mints": len({r["mint"] for r in subset}),
                            "independent_dates": 1,
                        }
                    if delay == 30 and fee == 0.005:
                        ledger.extend({**r, "arm": name, "policy": policy} for r in outcomes)
                results[key] = arms
    write("pool_ledger.json", ledger)
    write(
        "pool_results.json",
        {
            "seconds": time.time() - start,
            "eligible_pool_windows": len(eligible),
            "signals": len(selected),
            "unique_signal_mints": len({r["mint"] for r in selected}),
            "controls": len(controls),
            "results": results,
            "cash_return": 0.0,
            "limitations": [
                "One previously examined UTC date, not independent confirmation. Repeated tokens are correlated.",
                "Native and reserve-product retention do not identify deposits versus LP fees or virtual-reserve adjustments.",
                "No independently verified creator/funding or human-identity labels for all pools.",
                "Source states precede trades and have no detection timestamp; latency and fees are modeled.",
                "Missing exits remain unresolved; historical failure frequency is separately reported, not assumed to match a future bot.",
                "No decision or order interface; no runtime portfolio balances changed.",
            ],
        },
    )
    print(
        {"family": "pool_flow_reversal", "seconds": time.time() - start, "signals": len(selected)},
        flush=True,
    )


if __name__ == "__main__":
    run()
