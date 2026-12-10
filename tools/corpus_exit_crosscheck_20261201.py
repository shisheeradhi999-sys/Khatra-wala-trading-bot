"""Replicate the fixed earlier-exit comparison on the older local corpus.

Price-only upper-quality diagnostic: actual real reserves and execution are unavailable.
Uses end-of-bucket availability, requires fresh trade counts and reserve/price unit agreement.
"""

import json
import time
from collections import defaultdict
from datetime import UTC, datetime

import numpy as np

try:
    from .historical_20261201 import LAB, OUT, connection, guard, write
    from .historical_replay_20261201 import NETWORK, interval, stats
except ImportError:
    from historical_20261201 import LAB, OUT, connection, guard, write
    from historical_replay_20261201 import NETWORK, interval, stats


def run():
    guard()
    started = time.time()
    protocol = OUT / "corpus_replication_protocol.json"
    if protocol.exists():
        raise RuntimeError("Preserve existing replication")
    protocol.write_text(
        json.dumps(
            {
                "registered_at": datetime.now(UTC).isoformat(),
                "scope": "Cross-period replication of the already fixed 3m/5m/half-3m-rest-5m exit policies, not another optimized entry rule.",
                "sample": "hash(mint)%64=0 across all local corpus tokens; no migration/survival filter",
                "entry": "first snapshot available at detection+90s, maximum 30s gap; feature availability is bucket end, not start",
                "freshness": "trade_count>0 and positive finite price matching raw virtual SOL/token ratio /1000 within 3%; no forward-filled idle prices",
                "costs": "1.25% each side and 0.000028528SOL per attempt, .05SOL; no depth/price-impact claim",
                "limits": "Previously used June/July corpus; missing real liquidity means even positive price marks cannot qualify a strategy.",
            },
            indent=2,
        )
    )
    q = connection()
    q.execute(
        "create temp table cohort as select mint,min(epoch(detected_at)) t0 from read_parquet(?) where hash(mint)%64=0 group by mint",
        [str(LAB / "raw/tokens.parquet")],
    )
    cohort = q.execute("select mint,t0 from cohort order by t0").fetchall()
    rows = q.execute(
        """select s.mint,epoch(bucket_start)+bucket_seconds available,price_sol_eob,v_sol_eob,v_tokens_eob,trade_count
       from read_parquet(?) s join cohort c using(mint)
       where epoch(bucket_start)+bucket_seconds between c.t0 and c.t0+600
       order by mint,available""",
        [str(LAB / "raw/snapshots.parquet")],
    ).fetchall()
    q.close()
    grouped = defaultdict(list)
    for r in rows:
        grouped[r[0]].append(r[1:])
    tapes = {k: np.array(v, dtype=float) for k, v in grouped.items()}
    days = sorted({int(t // 86400) for _, t in cohort})
    cut = days[int(0.6 * len(days))] * 86400

    def mark(tape, target):
        if tape is None:
            return None
        i = np.searchsorted(tape[:, 0], target)
        if i == len(tape):
            return None
        t, p, x, y, trades = tape[i]
        if (
            t - target > 30
            or not (p > 0 and x > 0 and y > 0 and trades > 0)
            or not np.isfinite(p)
            or abs((x / y / 1000) / p - 1) > 0.03
        ):
            return None
        # Same bucket end with conflicting observations is not a usable quote.
        if i + 1 < len(tape) and tape[i + 1, 0] == t and tape[i + 1, 1] != p:
            return None
        return t, p

    ledger = []
    for mint, t in cohort:
        tape = tapes.get(mint)
        entry = mark(tape, t + 90)
        for policy in ("fixed_180s", "fixed_300s", "half_at_180s_rest_300s"):
            row = {
                "mint": mint,
                "t": t,
                "policy": policy,
                "net": None,
                "entered": entry is not None,
                "status": "entry_price_unavailable",
            }
            if entry:
                et, p = entry
                units = (0.05 - NETWORK) / (p * 1.0125)
                remaining = units
                cash = 0.0
                schedule = (
                    [(180, 1.0)]
                    if policy == "fixed_180s"
                    else [(300, 1.0)]
                    if policy == "fixed_300s"
                    else [(180, 0.5), (300, 1.0)]
                )
                for duration, fraction in schedule:
                    exit = mark(tape, et + duration)
                    if exit is None:
                        continue
                    amount = min(remaining, units * fraction)
                    cash += amount * exit[1] * 0.9875 - NETWORK
                    remaining -= amount
                complete = remaining <= units * 1e-12
                row.update(
                    net=cash / 0.05 - 1 if complete else None,
                    cash_return=cash / 0.05 - 1,
                    status="priced_no_liquidity_evidence" if complete else "exit_price_unavailable",
                )
            ledger.append(row)
    results = {}
    for policy in ("fixed_180s", "fixed_300s", "half_at_180s_rest_300s"):
        results[policy] = {}
        for split, predicate in [
            ("earlier_reused_dates", lambda r: r["t"] < cut),
            ("later_reused_dates", lambda r: r["t"] >= cut),
        ]:
            rs = [r for r in ledger if r["policy"] == policy and predicate(r)]
            results[policy][split] = {**stats(rs), "day_cluster": interval(rs)}
    write("corpus_exit_ledger.json", ledger)
    write(
        "corpus_exit_results.json",
        {
            "seconds": time.time() - started,
            "sample_tokens": len(cohort),
            "snapshots_scanned_in_sample_window": len(rows),
            "later_split_epoch": cut,
            "results": results,
            "qualification": "No executable performance inference: no real reserve, order-book or quote evidence. This checks directional exit timing only.",
            "attribution": "Slinky21/Pumpfun_Memecoin_Corpus; existing pinned revision 13bec2bf3089d56d50c35e602616d1b993bb37f5, MIT metadata.",
        },
    )
    print(
        json.dumps(
            {"tokens": len(cohort), "observations": len(rows), "seconds": time.time() - started}
        )
    )


if __name__ == "__main__":
    run()
