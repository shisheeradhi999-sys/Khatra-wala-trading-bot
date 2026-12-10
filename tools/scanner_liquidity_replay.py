"""Replay the two deposited scanner days: first signal per mint, logged venue, delayed observations."""

import csv
import hashlib
from bisect import bisect_left
from collections import defaultdict
from datetime import datetime

from profitability_evidence import REPORTS, clustered, summarize


def replay():
    from statistics import median

    market = defaultdict(dict)
    ambiguous = set()
    for path in sorted((REPORTS / "kamat_20043302").glob("scanner_*.csv")):
        with path.open(encoding="utf8") as f:
            for row in csv.DictReader(f):
                t = datetime.fromisoformat(row["timestamp"]).timestamp()
                k = row["mint"], row["dexId"]

                obs = tuple(
                    float(row[key]) if row[key] else None for key in ("priceUsd", "liquidity")
                )
                if t in market[k] and market[k][t] != obs:
                    ambiguous.add((k, t))
                market[k][t] = obs
    histories = defaultdict(list)
    for k, points in market.items():
        histories[k[0]].extend((t, k[1]) for t in points if (k, t) not in ambiguous)
    rules = {
        name: []
        for name in ("liquidity_growth", "liquidity_breakout", "post_migration_momentum_proxy")
    }
    for (mint, venue), mapping in market.items():
        tape = sorted(
            (t, p, liquidity)
            for t, (p, liquidity) in mapping.items()
            if ((mint, venue), t) not in ambiguous and p and p > 0
        )
        times = [r[0] for r in tape]
        curves = [t for t, d in histories[mint] if d == "pumpfun"]
        for i in range(1, len(tape)):
            t, p, liq = tape[i]
            pt, prior, old = tape[i - 1]
            if t - pt > 420:
                continue
            for name in rules:
                if name == "post_migration_momentum_proxy":
                    if venue != "pumpswap" or not curves or min(curves) >= pt:
                        continue
                    sig = p > prior
                else:
                    if not liq or not old:
                        continue
                    sig = liq > old and (name == "liquidity_growth" or p > prior)
                # Entry at next observation. Exit first observation five minutes later; cap both gaps.
                j = i + 1
                ret = None
                delay = None
                if j < len(tape) and 0 < times[j] - t <= 420:
                    z = bisect_left(times, times[j] + 300)
                    if z < len(tape) and times[z] - times[j] <= 600:
                        ret = tape[z][1] / tape[j][1] * (1 - 0.0125) / (1 + 0.0125) - 1
                        delay = times[j] - t
                rules[name].append((t, mint, venue, sig, ret, delay))
    result = {}
    for name, universe in rules.items():
        groups = defaultdict(list)
        cases = []
        used = set()
        for row in sorted(universe):
            groups[(int(row[0] // 3600), row[2])].append(row)
            if row[3] and row[1] not in used:
                cases.append(row)
                used.add(row[1])
        controls = []
        used = set()
        unmatched = 0
        paired = []
        for case in cases:
            pool = [r for r in groups[(int(case[0] // 3600), case[2])] if r[1] not in used]
            if not pool:
                unmatched += 1
                continue
            control = min(
                pool, key=lambda r: hashlib.sha256(repr((case[1], r[:3])).encode()).digest()
            )
            controls.append(control)
            used.add(control[1])
            paired.append(case)

        def describe(rs):
            delay = [r[5] for r in rs if r[5] is not None]
            return dict(
                observations=len(rs),
                unique_mints=len({r[1] for r in rs}),
                marked=summarize(r[4] for r in rs),
                clustered=clustered((int(r[0] // 86400), r[4]) for r in rs),
                median_observed_entry_delay_seconds=median(delay) if delay else None,
            )

        result[name] = dict(
            signals=describe(cases),
            matched_cases=describe(paired),
            random=describe(controls),
            unmatched=unmatched,
        )
    return dict(
        results=result,
        scope="CC BY 4.0 Kamat April scanner data. First trigger per mint, same-venue and UTC-hour matched random controls, 1.25% per-side cost sensitivity. Depth, spread, transaction fees and pool identity unavailable. A venue transition is only a migration proxy. Quantized liquidity bins; two dates are insufficient to validate.",
    )
