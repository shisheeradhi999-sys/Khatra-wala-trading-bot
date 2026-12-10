"""Independent event-timeline accounting verification of the frozen research decisions.

Reuses saved decision ledgers; no selection, parameter tuning, or holdout re-search.
Writes a separate review; preserves the original experiment outputs.
"""

import json
from collections import defaultdict

import numpy as np

try:
    from . import established_research_20261201 as established
    from . import historical_replay_20261201 as launch
    from . import pool_research_20261201 as pools
    from .historical_20261201 import OUT, connection, guard, write
except ImportError:
    import established_research_20261201 as established
    import historical_replay_20261201 as launch
    import pool_research_20261201 as pools
    from historical_20261201 import OUT, connection, guard, write


def grouped(q, sql, path):
    values = defaultdict(list)
    for row in q.execute(sql, [path]).fetchall():
        values[row[0]].append(row[1:])
    return {k: np.array(v, dtype=float) for k, v in values.items()}


def run():
    guard()
    q = connection()
    result = {}
    tape = grouped(
        q,
        "select mint,available,ts,x,y,reserve,fee_basis_points+creator_fee_basis_points,events_per_signature<>1 from read_parquet(?) where available is not null order by mint,available,slot,tx_index",
        str(OUT / "launch_tape.parquet"),
    )
    ledger = json.loads((OUT / "launch_ledger.json").read_text())
    cut = json.loads((OUT / "launch_results.json").read_text())["later_split_start_day"] * 86400
    result["launch"] = {}
    for policy in launch.POLICIES:
        result["launch"][policy] = {}
        for arm in ("net_accumulation", "matched_random"):
            decisions = [
                r for r in ledger if r["policy"] == policy and r["arm"] == arm and r["t"] >= cut
            ]
            result["launch"][policy][arm] = [
                launch.chronological_cash(
                    decisions,
                    lambda r, b, tape=tape, policy=policy: launch.launch_trade(
                        tape.get(r["mint"]), r["t"], 30, 125, policy, b
                    ),
                    capital,
                    60,
                    30,
                )
                for capital in (0.3, 0.6, 1.0)
            ]
    paired = {}
    fixed = {
        (r["mint"], r["t"]): r
        for r in ledger
        if r["arm"] == "net_accumulation" and r["policy"] == "fixed_300s" and r["t"] >= cut
    }
    for policy in launch.POLICIES:
        pairs = []
        for r in ledger:
            if r["arm"] != "net_accumulation" or r["policy"] != policy or r["net"] is None:
                continue
            f = fixed.get((r["mint"], r["t"]))
            if f is not None and f["net"] is not None:
                pairs.append({"t": r["t"], "net": r["net"] - f["net"]})
        paired[policy] = {
            "paired_mints": len(pairs),
            "mean_policy_minus_fixed_300s": float(np.mean([r["net"] for r in pairs]))
            if pairs
            else None,
            "interval": launch.interval(pairs),
        }
    result["paired_exit_differences"] = paired
    del tape
    # Test-set reads here verify accounting on already-registered decisions only.
    # Record the second access explicitly; do not relabel it an untouched new test.
    with (OUT / "historical_test_exposure.jsonl").open("a") as f:
        f.write(
            json.dumps(
                {
                    "purpose": "Event-ledger accounting verification only, fixed saved decisions; no tuning or new strategy evaluation"
                }
            )
            + "\n"
        )
    tapes = grouped(
        q,
        "select symbol,t,o,h,l,c,volume,buy_volume from read_parquet(?) order by symbol,t",
        [str(OUT / f"{name}.parquet") for name in ("development", "validation", "test_sealed")],
    )
    ledger = json.loads((OUT / "established_test_ledger.json").read_text())
    sol = json.loads((OUT / "established_test.json").read_text())["initial_SOL_USD_reference"]
    result["established_test"] = {}
    for policy in ("fixed_24h", "half_profit_8pct_stop_10pct_rest_24h"):
        result["established_test"][policy] = {}
        for arm in ("absorption", "matched_random"):
            decisions = [r for r in ledger if r["policy"] == policy and r["arm"] == arm]
            result["established_test"][policy][arm] = [
                {
                    "capital_reference_sol": capital,
                    "min_order_usd": minimum,
                    **launch.chronological_cash(
                        decisions,
                        lambda r, b, policy=policy, minimum=minimum: established.replay(
                            tapes[r["symbol"]], r["i"], 1, 0.0015, policy, b, minimum
                        ),
                        capital * sol,
                        3600,
                        3600,
                        minimum,
                    ),
                }
                for capital in (0.3, 0.6, 1.0)
                for minimum in (5.0, 10.0)
            ]
    del tapes
    tapes = grouped(
        q,
        "select pool,ts,x,y,reserve_sol from read_parquet(?) qualify row_number() over(partition by pool,ts order by slot,idx,seq)=1 order by pool,ts",
        str(OUT / "pool_tape.parquet"),
    )
    ledger = json.loads((OUT / "pool_ledger.json").read_text())
    cut = int(min(r["t"] for r in ledger) // 86400) * 86400 + 43200
    result["pool"] = {}
    for policy in ("fixed_15m", "fixed_30m", "half_15m_rest_30m"):
        result["pool"][policy] = {}
        for arm in ("flow_reversal", "matched_random"):
            decisions = [
                r for r in ledger if r["policy"] == policy and r["arm"] == arm and r["t"] >= cut
            ]
            result["pool"][policy][arm] = [
                launch.chronological_cash(
                    decisions,
                    lambda r, b, policy=policy: pools.replay(
                        tapes[r["pool"]], r["t"], 30, 0.005, policy, b
                    ),
                    capital,
                    0,
                    30,
                )
                for capital in (0.3, 0.6, 1.0)
            ]
    write("accounting_verification.json", result)
    q.close()
    print(
        "Causal capital reservations, partial cashflows, locked unknown inventory and 10% drawdown guard replayed for all three families."
    )


if __name__ == "__main__":
    run()
