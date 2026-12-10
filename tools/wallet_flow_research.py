"""Observable wallet round trips and a strictly later wallet-history comparison on the public one-day tape."""

import hashlib
from collections import Counter, defaultdict
from statistics import median

import duckdb
from profitability_evidence import LAB, summarize

WSOL = "So11111111111111111111111111111111111111112"


def delayed_follow(first_buys, path):
    by_hour = defaultdict(list)
    for r in first_buys:
        by_hour[r[0] // 3600].append(r)
    picks = []
    used = set()
    for r in first_buys:
        if r[3] and r[1] not in used:
            picks.append(r)
            used.add(r[1])

    def priority(r):
        return hashlib.sha256(repr(("wallet-delay-v1", r[:3])).encode()).digest()

    selected = sorted(picks, key=priority)[:80]
    control = []
    used = set()
    for hour, count in Counter(r[0] // 3600 for r in selected).items():
        for r in sorted(by_hour[hour], key=priority):
            if r[1] in used:
                continue
            control.append(r)
            used.add(r[1])
            count -= 1
            if not count:
                break
    decisions = [
        (i, r[0], r[1], label)
        for label, group in (("follow", selected), ("random", control))
        for i, r in enumerate(group)
    ]
    if not decisions:
        return {"signals": 0}
    q = duckdb.connect()
    q.execute("set threads=1")
    q.execute("set memory_limit='256MB'")
    q.execute("create table candidates(id int,t bigint,mint varchar,arm varchar)")
    q.executemany("insert into candidates values(?,?,?,?)", decisions)
    # Select the first reported state at/after each delay, before evaluating its validity.
    q.execute(
        """create temp table tape as select ts,mint,slot,idx,seq,r1/1e9 x,r2 y,r3/1e9 reserve
        from read_parquet(?) where mint in(select mint from candidates) and venue='curve'
        and not failed and quote_mint=? and r1>0 and r2>0 and r3>=0
        qualify row_number() over(partition by mint,ts order by slot,idx,seq)=1""",
        [path, WSOL],
    )
    results = {}
    for delay in (30, 90):
        rows = q.execute(
            """with entries as (
            select c.*,s.ts et,s.x,s.y,s.reserve from candidates c asof left join tape s
            on c.mint=s.mint and c.t+? <= s.ts
         ) select a.arm,a.t,a.et,a.x,a.y,a.reserve,b.ts,b.x,b.y,b.reserve
         from entries a asof left join tape b on a.mint=b.mint and a.et+300<=b.ts""",
            [delay],
        ).fetchall()
        vals = defaultdict(list)
        for arm, t, et, x, y, r, xt, ex, ey, er in rows:
            marked = None
            if (
                et is not None
                and xt is not None
                and et <= t + delay + 30
                and xt <= et + 330
                and r >= 0.05
                and abs(x - r - 30) < 0.002
                and abs(ex - er - 30) < 0.002
            ):
                spent = 0.05 / 1.0125
                quantity = y * spent / (x + spent)
                proceeds = 0.9875 * ex * quantity / (ey + quantity)
                if er >= proceeds:
                    marked = (proceeds - 2 * 0.000028528) / 0.05 - 1
            vals[arm].append(marked)
        results[str(delay)] = {
            arm: dict(decisions=len(v), marks=summarize(v)) for arm, v in vals.items()
        }
    q.close()
    return dict(
        eligible_distinct_mints=len(picks),
        max_sample=80,
        latency_seconds=results,
        cash_return=0.0,
        assumptions="Point-in-time first buys on a new mint after three distinct previously closed mints and positive observed cashflow. Single-day sample. One mint per arm; UTC-hour matched. Native curve reserve marks 30s tolerance, 5m hold, 1.25% each side, network fees. Unknown exits retained; no fills.",
    )


def evaluate():
    q = duckdb.connect()
    q.execute("set memory_limit='256MB'")
    q.execute("set threads=1")
    # Stable sampling across every shard of the day; selected by public address before seeing profit.
    path = str(LAB / "raw/pumpdata-2026-10-15-*-of-00004.parquet")
    records = q.execute(
        """select ts,slot,idx,seq,wallet,mint,side,failed,multi_hop,quote_mint,sol_lamports,quote_amount,
        token_amount,fee_lamports,tip_lamports,venue from read_parquet(?) where hash(wallet)%1024=0 order by slot,idx,seq""",
        [path],
    ).fetchall()
    q.close()
    counts = Counter()
    open_lots = {}
    excluded = set()
    out = []
    seen = set()
    failed_fee = 0
    wallets = set()
    first_buys = []
    history = defaultdict(list)
    visited = set()
    tx_counts = Counter((r[1], r[2]) for r in records)
    for (
        ts,
        slot,
        idx,
        _seq,
        w,
        m,
        side,
        fail,
        multi,
        quote,
        sol,
        amount,
        qty,
        fee,
        tip,
        venue,
    ) in records:
        wallets.add(w)
        k = (w, m)
        if fail:
            counts["failed_rows"] += 1
            if (slot, idx) not in seen and fee is not None:
                failed_fee += fee
            seen.add((slot, idx))
            continue
        if k in excluded:
            continue
        if (
            tx_counts[slot, idx] != 1
            or multi is not False
            or quote != WSOL
            or side not in {"buy", "sell"}
            or not amount
            or amount <= 0
            or not qty
            or fee is None
            or tip is None
            or sol != amount
        ):
            excluded.add(k)
            open_lots.pop(k, None)
            counts["complex_or_incomplete_pairs_excluded"] += 1
            continue
        if k not in open_lots:
            if side == "sell":
                excluded.add(k)
                counts["unknown_opening_inventory"] += 1
                continue
            open_lots[k] = [0, 0, 0, ts, slot]
            if k not in visited and venue == "curve":
                older = [r for r in history[w] if r[5] < slot]
                first_buys.append(
                    (ts, m, w, len({r[1] for r in older}) >= 3 and sum(r[6] for r in older) > 0)
                )
            visited.add(k)
        lot = open_lots[k]
        cash = amount + fee + tip if side == "buy" else amount - fee - tip
        if side == "buy":
            lot[0] += qty
            lot[1] += cash
        else:
            if qty > lot[0]:
                excluded.add(k)
                open_lots.pop(k)
                counts["inconsistent_inventory"] += 1
                continue
            lot[0] -= qty
            lot[2] += cash
            if lot[0] == 0:
                out.append(
                    (
                        w,
                        m,
                        lot[3],
                        ts,
                        lot[4],
                        slot,
                        (lot[2] - lot[1]) / 1e9,
                        (lot[2] - lot[1]) / lot[1],
                    )
                )
                open_lots.pop(k)
                history[w].append(out[-1])
    # Compare only on future, previously untraded mints. Histories are scored by completion slot.
    by_wallet = defaultdict(list)
    for r in out:
        by_wallet[r[0]].append(r)
    groups = defaultdict(list)
    for history in by_wallet.values():
        history.sort(key=lambda r: r[5])
        for i, r in enumerate(history):
            prior = [s for s in history[:i] if s[5] < r[4]]
            if len({s[1] for s in prior}) < 3 or r[1] in {s[1] for s in prior}:
                continue
            groups[
                "prior_positive" if sum(s[6] for s in prior) > 0 else "prior_nonpositive"
            ].append(r)
    return dict(
        credit="pumpdatafun, 2026-10-15 public trade sample, CC BY 4.0",
        sample="DuckDB hash(wallet)%1024=0 across all four shards",
        wallets=len(wallets),
        tape_rows=len(records),
        closed_cycles=len(out),
        distinct_closed_wallets=len(by_wallet),
        closed_mints=len({r[1] for r in out}),
        open_incomplete_pairs=len(open_lots),
        quality_counts=dict(counts),
        closed_cycle_cashflow_sol=sum(r[6] for r in out),
        closed_cycle_returns=summarize(r[7] for r in out),
        median_holding_seconds=median(r[3] - r[2] for r in out) if out else None,
        failed_transaction_fees_sol_excluded_from_cycle_pnl=failed_fee / 1e9,
        delayed_curve_replay=delayed_follow(first_buys, path),
        later_new_mint_results={
            k: dict(
                cycles=len(v), wallets=len({r[0] for r in v}), returns=summarize(r[7] for r in v)
            )
            for k, v in groups.items()
        },
        limitations="Event-attributed SOL amounts with transaction fees and tips deducted once on single-row transactions. The tape cannot establish initial inventory, transfers, airdrops, every route or venue fee inclusion. Failed fees disclosed separately. Cohort comparison is on source traders' outcomes, not a delayed follower's fill or lifetime profit. One market date.",
    )
