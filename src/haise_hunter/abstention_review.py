"""One frozen comparison on already-recorded forecasts. No execution or training capabilities."""

import hashlib
import json
import random
import sqlite3
from collections import defaultdict
from contextlib import closing
from datetime import datetime
from pathlib import Path
from statistics import mean


def review(lab: Path, now: float) -> dict:
    folder = lab.parent / "research_reports"
    protocol = folder / "forward_abstention_v1.protocol.json"
    ledger = lab / "forward.sqlite3"
    if not protocol.exists() or not ledger.exists():
        return {"state": "protocol_or_ledger_unavailable"}
    blob = protocol.read_bytes()
    plan = json.loads(blob)
    start = datetime.fromisoformat(plan["registered_at"]).timestamp()
    end = start + 30 * 86400
    target = folder / "forward_abstention_v1.final.json"
    if target.exists():
        return json.loads(target.read_bytes())
    where = "outcome_version='curve_marks_v2' and run=? and k=4 and decision>? and decision<=?"
    args = (plan["run"], start, min(now, end))
    with closing(
        sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    ) as db:
        if now < end + 420:
            count = db.execute("select count(*) from prediction where " + where, args).fetchone()[0]
            return {
                "state": "collecting_blinded",
                "forecasts": count,
                "registration": plan["registered_at"],
                "review_after_epoch": end + 420,
            }
        rs = list(
            db.execute(
                "select mint,decision,chosen,scores,result,pnl from prediction where "
                + where
                + " order by decision,mint",
                args,
            )
        )
    hours = defaultdict(list)
    for r in rs:
        hours[int(r[1] // 3600)].append(r)
    policies = {k: [] for k in ("positive_mean_filter", "incumbent", "matched_random")}
    for bucket in hours.values():
        selected = [r for r in bucket if r[2] and json.loads(r[3]).get("mean", 0) > 0]
        policies["positive_mean_filter"].extend(selected)
        policies["incumbent"].extend(r for r in bucket if r[2])
        policies["matched_random"].extend(
            sorted(bucket, key=lambda r: hashlib.sha256(("control-v1:" + r[0]).encode()).digest())[
                : len(selected)
            ]
        )
    stats = {}
    daily = {}
    for name, rows in policies.items():
        days = defaultdict(list)
        for r in rows:
            if r[4] == "mark_based_exit" and r[5] is not None:
                days[int(r[1] // 86400)].append(r[5] / 0.05)
        vals = [v for vs in days.values() for v in vs]
        losses = -sum(v for v in vals if v < 0)
        stats[name] = dict(
            decisions=len(rows),
            marked=len(vals),
            distinct_days=len(days),
            coverage=len(vals) / len(rows) if rows else None,
            mean_return=mean(vals) if vals else None,
            win_rate=sum(v > 0 for v in vals) / len(vals) if vals else None,
            profit_factor=sum(v for v in vals if v > 0) / losses if losses else None,
        )
        daily[name] = days
    a, b = (daily[k] for k in ("positive_mean_filter", "matched_random"))
    days = sorted(set(a) | set(b))
    lower = None
    if len(days) >= 2:
        rng = random.Random(30112026)
        means = []
        deltas = []
        for _ in range(2000):
            block = rng.choices(days, k=len(days))
            sizes = [sum(len(x.get(d, ())) for d in block) for x in (a, b)]
            if min(sizes) == 0:
                continue
            av = [
                sum(sum(x.get(d, ())) for d in block) / n
                for x, n in zip((a, b), sizes, strict=True)
            ]
            means.append(av[0])
            deltas.append(av[0] - av[1])
        if means:
            lower = [sorted(seq)[int(0.025 * len(seq))] for seq in (means, deltas)]
    result = {
        "state": "reviewed_withheld",
        "outcomes": stats,
        "cash_return": 0.0,
        "cluster_lower_95_mean_and_lift": lower,
        "protocol_sha256": hashlib.sha256(blob).hexdigest(),
        "qualification": "Executable exits and portfolio drawdown unavailable from this mark ledger. No promotion.",
        "forecast_count": len(rs),
    }
    temp = target.with_suffix(".tmp")
    temp.write_text(json.dumps(result, indent=2), encoding="utf8")
    temp.replace(target)
    return result
