"""Attribute fees, impact and timing only when the currently stored anchors reproduce original P/L."""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from statistics import mean, median

from profitability_evidence import LAB, REPORTS, STAKE, readonly, summarize


def analyze():
    groups = {True: [], False: []}
    mismatch = {True: 0, False: 0}
    plan = json.loads((REPORTS / "forward_abstention_v1.protocol.json").read_bytes())
    cutoff = datetime.fromisoformat(plan["registered_at"]).timestamp()
    with readonly(LAB / "forward.sqlite3") as db:
        sealed = db.execute(
            "select count(*) from sqlite_master where name='prediction_mark_evidence'"
        ).fetchone()[0]
        fields = "e.p ep,e.v ev,e.ts et,x.p xp,x.v xv,x.ts xt"
        join_evidence = ""
        if sealed:
            fields = "coalesce(z.ep,e.p) ep,coalesce(z.ev,e.v) ev,coalesce(z.et,e.ts) et,coalesce(z.xp,x.p) xp,coalesce(z.xv,x.v) xv,coalesce(z.xt,x.ts) xt"
            join_evidence = "left join prediction_mark_evidence z on z.mint=p.mint and z.run=p.run"
        rows = db.execute(
            f"""select p.chosen,p.pnl,p.decision,l.t,l.p0,{fields}
            from prediction p join launch l using(mint) left join mark e on e.mint=p.mint and e.k=2
            left join mark x on x.mint=p.mint and x.k=p.k {join_evidence}
            where p.outcome_version='curve_marks_v2' and p.result='mark_based_exit' and p.pnl is not null
            and p.decision<=? and p.run=?""",
            (cutoff, plan["run"]),
        )
        for r in rows:
            group = bool(r["chosen"])
            if (
                not all(r[k] and r[k] > 0 for k in ("p0", "ep", "ev", "xp", "xv"))
                or not r["decision"] < r["et"] < r["xt"]
            ):
                mismatch[group] += 1
                continue
            gross = r["xp"] / r["ep"] - 1
            after_fees = (1 + gross) * 0.9875 / 1.0125 - 1
            spend = STAKE / 1.0125
            tokens = spend / r["ep"] / (1 + spend / r["ev"])
            quote = tokens * r["xp"]
            calc = (quote / (1 + quote / r["xv"]) * 0.9875 - 2 * 0.000028528) / STAKE - 1
            if abs(calc - r["pnl"] / STAKE) > 1e-8:
                mismatch[group] += 1
                continue
            groups[group].append(
                (
                    gross,
                    after_fees - gross,
                    calc - after_fees,
                    calc,
                    r["et"] - r["decision"],
                    r["ep"] / r["p0"] - 1,
                    r["xt"] - r["et"],
                )
            )
    result = {}
    for k, rs in groups.items():
        result["selected" if k else "unselected"] = {
            "reconciled": len(rs),
            "unreconciled_or_updated_anchors": mismatch[k],
        }
        if rs:
            cols = list(zip(*rs, strict=True))
            result["selected" if k else "unselected"].update(
                gross_curve_mark=summarize(cols[0]),
                mean_trading_fee_drag=mean(cols[1]),
                mean_impact_and_network_drag=mean(cols[2]),
                net=summarize(cols[3]),
                median_seconds_decision_to_entry_mark=median(cols[4]),
                median_gross_change_local_discovery_to_entry_mark=median(cols[5]),
                median_mark_holding_seconds=median(cols[6]),
            )
    return result


if __name__ == "__main__":
    with Path(sys.argv[1]).open("x", encoding="utf8") as f:
        json.dump(analyze(), f, indent=2)
