"""Reproduce public paper results and compare observed HAISE marks. Never write a trading DB."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import random
import sqlite3
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import mean, median, stdev

import numpy as np
from scipy.stats import mannwhitneyu, spearmanr

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "outputs/research_reports"
LAB = ROOT / "outputs/ml_lab"
STAKE = 0.05
SEED = 30112026


def readonly(path):
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("pragma query_only=on")
    db.execute("begin")
    return db


def summarize(values):
    vals = [float(x) for x in values if x is not None and math.isfinite(x)]
    wins, losses = [v for v in vals if v > 0], [v for v in vals if v < 0]
    if not vals:
        return {"marks": 0}
    return {
        "marks": len(vals),
        "mean": mean(vals),
        "median": median(vals),
        "win_rate": len(wins) / len(vals),
        "average_win": mean(wins) if wins else None,
        "average_loss": mean(losses) if losses else None,
        "profit_factor": sum(wins) / -sum(losses) if losses else None,
        "mean_over_trade_sd": mean(vals) / stdev(vals)
        if len(vals) > 1 and stdev(vals) > 0
        else None,
    }


def clustered(rows):
    """Descriptive day-cluster interval; never assume trades on the same date are independent."""
    by_day = defaultdict(list)
    for day, v in rows:
        if v is not None:
            by_day[day].append(v)
    totals = [(sum(v), len(v)) for v in by_day.values()]
    if len(totals) < 2:
        return {"days": len(totals), "interval": None}
    rng = random.Random(SEED)
    avgs = []
    for _ in range(2000):
        sample = rng.choices(totals, k=len(totals))
        avgs.append(sum(v for v, n in sample) / sum(n for v, n in sample))
    return {"days": len(totals), "interval": np.quantile(avgs, [0.025, 0.975]).tolist()}


def deposited():
    folder = REPORTS / "kamat_20043302"
    for line in (folder / "checksums.txt").read_text().splitlines():
        if line and not line.startswith("#"):
            digest, name = line.split()
            if hashlib.sha256((folder / name).read_bytes()).hexdigest() != digest:
                raise ValueError("Study checksum mismatch")
    trades = []
    with (folder / "trades.csv").open(encoding="utf8") as f:
        for r in csv.DictReader(f):
            end = datetime.fromisoformat(r["date"])
            entry = end - timedelta(minutes=float(r["heldMin"].removesuffix("min")))
            ret = float(r["pnl"].rstrip("%")) / 100
            trades.append((end, entry, ret, ret * float(r["solIn"].split()[0])))

    def hours(key):
        bad = [r[2] for r in trades if r[key].hour in {2, 13, 23}]
        other = [r[2] for r in trades if r[key].hour not in {2, 13, 23}]
        u, p = mannwhitneyu(bad, other, alternative="two-sided")
        return dict(
            bad_n=len(bad), bad_mean=mean(bad), other_mean=mean(other), u=float(u), p=float(p)
        )

    rejects = defaultdict(list)
    with (folder / "rejection_outcomes.csv").open(encoding="utf8") as f:
        for r in csv.DictReader(f):
            key = (r["mint"], r["rejectTs"], r["rejectReason"])
            age = (
                datetime.fromisoformat(r["sampleTs"]) - datetime.fromisoformat(r["rejectTs"])
            ).total_seconds()
            if 0 <= age <= 86400 and float(r["priceUsd"]) > 0:
                rejects[key].append((r["sampleTs"], float(r["priceUsd"])))
    ordered = sorted(trades, key=lambda r: r[2], reverse=True)
    return dict(
        data_credit="Arati Uday Kamat, Zenodo 20043302, CC BY 4.0",
        returns=summarize(r[2] for r in trades),
        percent_sum=100 * sum(r[2] for r in trades),
        sized_pnl_sol=sum(r[3] for r in trades),
        drop_top_return_trades={
            k: dict(
                percent_sum=sum(r[2] for r in ordered[k:]) * 100,
                pnl_sol=sum(r[3] for r in ordered[k:]),
            )
            for k in (1, 3, 5)
        },
        published_exit_hour=hours(0),
        estimated_entry_hour=hours(1),
        hour_groups={h: summarize(r[2] for r in trades if r[0].hour == h) for h in range(24)},
        day_cluster=clustered((r[0].date(), r[2]) for r in trades),
        rejection_24h=dict(
            samples=sum(map(len, rejects.values())),
            events=len(rejects),
            lost_half=sum(min(p for t, p in v) <= min(v)[1] / 2 for v in rejects.values()),
        ),
        fees_spread_and_executable_depth="unverified in deposit",
    )


def forward():
    protocol = json.loads((REPORTS / "forward_abstention_v1.protocol.json").read_text())
    start = datetime.fromisoformat(protocol["registered_at"]).timestamp()
    with readonly(LAB / "forward.sqlite3") as db:
        rs = [
            dict(r)
            for r in db.execute(
                """select p.*,l.t launch_time from prediction p join launch l using(mint)
               where outcome_version='curve_marks_v2' and run=? and k=4 and decision<=? order by decision,mint""",
                (protocol["run"], start),
            )
        ]
        future_count = db.execute(
            """select count(*) from prediction where outcome_version='curve_marks_v2'
            and run=? and k=4 and decision>? and decision<=?""",
            (protocol["run"], start, start + 30 * 86400),
        ).fetchone()[0]
    for r in rs:
        r["value"] = (
            r["pnl"] / STAKE if r["result"] == "mark_based_exit" and r["pnl"] is not None else None
        )
        r["scores"] = json.loads(r["scores"])
        r["hour"] = int(r["decision"] // 3600)

    def metrics(group):
        done = [r for r in group if r["result"] is not None]
        marked = [r for r in done if r["value"] is not None]
        return dict(
            forecasts=len(group),
            mature=len(done),
            reasons=dict(Counter(r["result"] for r in done)),
            marked=summarize(r["value"] for r in marked),
            missing_fraction=1 - len(marked) / len(done) if done else None,
            day_cluster=clustered((r["hour"] // 24, r["value"]) for r in marked),
        )

    def matched(rows, predicate):
        buckets = defaultdict(list)
        for r in rows:
            buckets[r["hour"]].append(r)
        selected = []
        control = []
        for bucket in buckets.values():
            cases = [r for r in bucket if predicate(r)]
            selected.extend(cases)
            control.extend(
                sorted(
                    bucket,
                    key=lambda r: hashlib.sha256(("control-v1:" + r["mint"]).encode()).digest(),
                )[: len(cases)]
            )
        return {"policy": metrics(selected), "matched_random": metrics(control)}

    past = [r for r in rs if r["decision"] <= start]
    mature = [r for r in past if r["value"] is not None]
    p = np.array([r["scores"]["prob_positive_priced_outcome"] for r in mature])
    y = np.array([float(r["value"] > 0) for r in mature])
    selected = [r for r in past if r["chosen"]]
    delay = [r["decision"] - r["launch_time"] for r in past]
    return dict(
        run=protocol["run"],
        outcome_definition="Modeled 0.05 SOL marks, round-trip fee, impact and network costs included. Unknowns retained.",
        overall=metrics(past),
        historical_policy=matched(past, lambda r: r["chosen"]),
        unselected=metrics([r for r in past if not r["chosen"]]),
        negative_expected_mean_in_chosen=sum(r["scores"]["mean"] <= 0 for r in selected),
        historical_chosen=len(selected),
        calibration=dict(
            brier=float(np.mean((p - y) ** 2)),
            brier_skill_against_descriptive_base_rate=float(1 - np.mean((p - y) ** 2) / np.var(y))
            if np.var(y) > 0
            else None,
            probability_return_spearman=float(spearmanr(p, [r["value"] for r in mature]).statistic),
        )
        if len(y) > 1
        else {},
        decision_seconds_after_local_discovery_quantiles=np.quantile(delay, [0, 0.5, 1]).tolist()
        if delay
        else [],
        prospective=dict(
            registration=protocol["registered_at"],
            forecasts=future_count,
            status="awaiting_single_final_review",
            final_result_file="forward_abstention_v1.final.json",
        ),
        cash_return=0.0,
    )


def capital(paths=3000, days=30):
    """Intraday clustered empirical scenario using the actual 1 SOL book only."""
    with readonly(ROOT / "haise.db") as db:
        rows = list(
            db.execute("""select id,mint,opened_at,closed_at,principal_sol,realized_pnl_sol
            from research_portfolio_positions where portfolio_id='C' and state='closed' order by opened_at,id""")
        )
    if not rows:
        return {"reason": "no_closed_positions"}
    blocks = defaultdict(list)
    for r in rows:
        op = datetime.fromisoformat(r["opened_at"])
        cl = datetime.fromisoformat(r["closed_at"])
        if op.date() != cl.date():
            return {"reason": "cross_day_position_requires_longer_block"}
        blocks[op.date()].extend(
            [
                (op, 1, r["id"], r["mint"], r["principal_sol"], r["realized_pnl_sol"]),
                (cl, 0, r["id"], r["mint"], r["principal_sol"], r["realized_pnl_sol"]),
            ]
        )
    blocks = [sorted(b) for b in blocks.values()]
    ans = {}
    for extra in (0, 0.02):
        rnd = random.Random(SEED)
        ends = []
        dds = []
        peaks = []
        stopped = 0
        bankrupt = 0
        for _ in range(paths):
            equity = peak = cash = 1.0
            dd = 0.0
            halt = False
            for events in rnd.choices(blocks, k=days):
                active = {}
                for _, opening, i, m, stake, pnl in events:
                    if opening:
                        size = min(stake, 0.05 * equity)
                        if (
                            halt
                            or size <= 0
                            or size > cash
                            or len(active) >= 2
                            or m in [v[0] for v in active.values()]
                        ):
                            continue
                        active[i] = (m, size)
                        cash -= size
                    elif i in active:
                        _, size = active.pop(i)
                        delta = size * (pnl / stake - extra)
                        equity += delta
                        cash += size + delta
                        peak = max(peak, equity)
                        dd = max(dd, 1 - equity / peak)
                        halt = halt or dd >= 0.1
                if active:
                    raise ValueError("unclosed sampled day")
            ends.append(equity)
            dds.append(dd)
            peaks.append(peak)
            stopped += halt
            bankrupt += equity <= 0
        ans[str(extra)] = dict(
            terminal_p05_p50_p95=np.quantile(ends, [0.05, 0.5, 0.95]).tolist(),
            drawdown_p50_p95=np.quantile(dds, [0.5, 0.95]).tolist(),
            guard_stop_share=stopped / paths,
            exhaustion_share=bankrupt / paths,
            reached={t: sum(v >= t for v in peaks) / paths for t in (2, 5, 10, 25, 50, 100, 300)},
        )
    return dict(
        paths=paths,
        resampled_active_days=days,
        observed_days=len(blocks),
        observed_closed_records=len(rows),
        independent_mints=len({r["mint"] for r in rows}),
        recorded_pnl=sum(r["realized_pnl_sol"] for r in rows),
        assumptions="Within-day chronology retained; one position per mint, two simultaneous, 5% equity capped at .05 SOL, halt at 10% realized-equity drawdown. Fees in source P/L. Intratrade drawdown unobserved. Day selection conditional on activity. No inference about unobserved tails.",
        scenarios=ans,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise SystemExit("Choose a new result path to preserve prior research")
    report = dict(
        as_of=datetime.now(UTC).isoformat(),
        external_replication=deposited(),
        live_forecasts=forward(),
        capital=capital(),
    )
    from forecast_cost_attribution import analyze
    from launch_hypotheses import evaluate
    from scanner_liquidity_replay import replay
    from wallet_flow_research import evaluate as wallets

    report["historical_launches"] = evaluate()
    report["cost_attribution"] = analyze()
    report["scanner_liquidity"] = replay()
    report["wallet_cohort"] = wallets()
    with args.output.open("x", encoding="utf8") as f:
        json.dump(report, f, indent=2, allow_nan=False)


if __name__ == "__main__":
    main()
