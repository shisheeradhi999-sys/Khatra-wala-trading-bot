"""Read-only market input and isolated prospective ML paper research."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import re
import sqlite3
import struct
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from importlib import import_module
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    # Training scripts are launched by file path, where Python puts `tools/`
    # rather than the project root on sys.path. Add the trusted project root
    # before importing its namespace package so refresh subprocesses can load
    # the same read-only support helpers as the main application.
    sys.path.insert(0, str(ROOT))

ml_support = import_module("tools.ml_support")

LAB = ROOT / "outputs/ml_lab"
LOG = logging.getLogger(__name__)
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{12}Z")
LEARNING_RUNTIME = {
    "state": "not_started",
    "last_review_at": None,
    "last_notification_at": None,
    "last_notification_status": "not_attempted",
    "last_notification_adapter_status": "unavailable",
    "notification_retry_delay_s": 60,
    "last_error_type": None,
}
_RESOURCE_STATUS_LOCK = threading.Lock()
_RESOURCE_STATUS_CACHE: dict[str, object] = {}
_RESOURCE_STATUS_CACHE_AT = 0.0
_RESOURCE_STATUS_CACHE_TTL_S = 300.0


def _current_resource_guard() -> dict[str, object]:
    """Cache a live resource measurement so dashboard polls do not rescan the tree."""
    global _RESOURCE_STATUS_CACHE, _RESOURCE_STATUS_CACHE_AT
    now = time.monotonic()
    if _RESOURCE_STATUS_CACHE and now - _RESOURCE_STATUS_CACHE_AT < _RESOURCE_STATUS_CACHE_TTL_S:
        return dict(_RESOURCE_STATUS_CACHE)
    with _RESOURCE_STATUS_LOCK:
        now = time.monotonic()
        if (
            not _RESOURCE_STATUS_CACHE
            or now - _RESOURCE_STATUS_CACHE_AT >= _RESOURCE_STATUS_CACHE_TTL_S
        ):
            try:
                measured = ml_support.resource_status(LAB)
                _RESOURCE_STATUS_CACHE = {
                    **measured,
                    "observed_at": datetime.now(UTC).isoformat(),
                    "measurement_status": "current",
                }
            except Exception as exc:
                _RESOURCE_STATUS_CACHE = {
                    "research_allowed": False,
                    "blocked_reasons": ["resource_measurement_failed"],
                    "measurement_status": type(exc).__name__,
                    "observed_at": datetime.now(UTC).isoformat(),
                }
            _RESOURCE_STATUS_CACHE_AT = now
        return dict(_RESOURCE_STATUS_CACHE)


def raw_score(weights, x):
    kind = weights["type"]
    if kind == "linear":
        return weights["intercept"] + sum(a * b for a, b in zip(weights["coef"], x, strict=True))
    if kind == "oblivious":
        x = struct.unpack(f"{len(x)}f", struct.pack(f"{len(x)}f", *x))
        return weights["bias"] + weights["scale"] * sum(
            leaves[sum((1 << j) for j, (i, b) in enumerate(splits) if x[i] > b)]
            for splits, leaves in weights["trees"]
        )
    if weights["strict"]:
        x = struct.unpack(f"{len(x)}f", struct.pack(f"{len(x)}f", *x))
    total = weights["bias"]
    for node in weights["trees"]:
        while isinstance(node, list):
            i, b, left, right = node
            go_left = x[i] < b if weights["strict"] else x[i] <= b
            node = left if go_left else right
        total += node
    return total


def probability(weights, x):
    z = raw_score(weights, x)
    return 1 / (1 + math.exp(-z)) if z >= 0 else math.exp(z) / (1 + math.exp(z))


def load_json(path, default):
    try:
        return json.loads(path.read_bytes())
    except (FileNotFoundError, ValueError):
        return default


@lru_cache(maxsize=2)
def weights_for(run):
    if not RUN_ID.fullmatch(run):
        raise ValueError("Invalid experiment identifier")
    return json.loads((LAB / "runs" / run / "inference.json").read_bytes())


def forecast(weights, p0, p, v, r):
    if not all(isinstance(z, (float, int)) and math.isfinite(z) and z > 0 for z in (p0, p, v, r)):
        return None
    if abs(v - r - 30) >= 0.1 or abs(v * v / p / 32190000000 - 1) >= 0.05:
        return None
    x = [math.log(p), math.log1p(r), math.log(v), math.log(p / p0)]
    score = sum(probability(w, x) for w in weights["models"].values()) / len(weights["models"])
    result = {"prob_positive_priced_outcome": score}
    for name, w in weights["targets"].items():
        result[name] = (
            probability
            if name in ("catastrophe", "reserve_collapse", "priced_profit")
            else raw_score
        )(w, x)
    lo, hi = result["q10"], result["q90"]
    result["quantile_reward_risk"] = hi / -lo if lo < 0 < hi and lo <= result["q50"] <= hi else None
    return result


def _epoch(stamp):
    dt = datetime.fromisoformat(stamp)
    return (dt if dt.tzinfo else dt.replace(tzinfo=UTC)).timestamp()


def init(db):
    db.executescript("""
      create table if not exists state(key text primary key,value text);
      create table if not exists launch(mint text primary key,t real,p0 real);
      create index if not exists ml_launch_time on launch(t);
      create table if not exists mark(mint text,k integer,ts real,p real,v real,r real,primary key(mint,k));
      create table if not exists prediction(mint text,run text,at real,decision real,k integer,
        chosen integer,approved integer,scores text,result text,pnl real,
        outcome_version text not null default 'legacy_stress_v1', primary key(mint,run));
      create index if not exists ml_pending on prediction(result,decision);
      create index if not exists ml_prediction_at on prediction(at);
      create table if not exists prediction_mark_evidence(
        mint text, run text, recorded_at real, model text, stake_sol real,
        trading_fee_per_side real, network_fee_sol_per_side real,
        et real, ep real, ev real, er real, xt real, xp real, xv real, xr real,
        primary key(mint,run));
      create table if not exists paper(run text,mint text,start real,stake real,pnl real,
        primary key(run,mint,start));
    """)
    columns = {row[1] for row in db.execute("pragma table_info(prediction)")}
    if "outcome_version" not in columns:
        db.execute(
            "alter table prediction add column outcome_version text not null default 'legacy_stress_v1'"
        )


def runtime_status() -> dict:
    return dict(LEARNING_RUNTIME)


async def _wait_for_stop_or_timeout(stop_event: asyncio.Event | None, timeout_s: float) -> bool:
    """Sleep until the next bounded research tick, or wake promptly for shutdown."""
    if stop_event is None:
        await asyncio.sleep(timeout_s)
        return False
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=timeout_s)
    except TimeoutError:
        return False
    return True


def tick(source, now=None, allow_paper=False):
    now = time.time() if now is None else now
    serving = load_json(LAB / "serving.json", {})
    if not serving:
        return
    run = serving["run"]
    weights = weights_for(run)
    report = load_json(LAB / "runs" / run / "policy.json", {})
    with (
        contextlib.closing(
            sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=1)
        ) as src,
        contextlib.closing(sqlite3.connect(LAB / "forward.sqlite3")) as db,
        db,
    ):
        init(db)
        cursor = db.execute("select value from state where key='cursor'").fetchone()
        if cursor:
            last = int(cursor[0])
        else:
            since = datetime.fromtimestamp(now - 480, UTC).replace(tzinfo=None).isoformat(sep=" ")
            last = (
                src.execute(
                    "select min(id) from token_observations where observed_at>=?", (since,)
                ).fetchone()[0]
                or (
                    src.execute("select coalesce(max(id),0)+1 from token_observations").fetchone()[
                        0
                    ]
                )
            ) - 1
        for idx, m, kind, stamp, raw in src.execute(
            """select id,mint,event_type,observed_at,case when event_type='create'
          then json_extract(derived_metrics,'$.pump_curve') else json_extract(observed_values,'$.pump_curve') end
          from token_observations where id>? order by id limit 500""",
            (last,),
        ):
            last = idx
            if not raw:
                continue
            curve = json.loads(raw)
            if not isinstance(curve, dict) or curve.get("status") != "observed":
                continue
            ts = _epoch(stamp)
            p = curve.get("price_sol_estimate")
            if ts > now:
                # Keep cursor order: the row may be clock-skewed or just ahead
                # of this tick, and must be reconsidered on the next pass.
                last = idx - 1
                break
            if not p or p <= 0:
                continue
            if kind == "create":
                db.execute("insert or ignore into launch values(?,?,?)", (m, ts, p))
            elif (
                kind == "market_snapshot"
                and not curve.get("complete")
                and curve.get("token_decimals") == 6
            ):
                launch = db.execute("select t from launch where mint=?", (m,)).fetchone()
                if not launch:
                    continue
                obtained = _epoch(curve["observed_at"]) if curve.get("observed_at") else None
                if obtained is None or not 0 <= ts - obtained <= 10:
                    continue
                k = 1 + math.floor((ts - launch[0]) / 60)
                if k not in (1, 2, 4, 7):
                    continue
                db.execute(
                    """insert into mark values(?,?,?,?,?,?) on conflict(mint,k) do update set
                       ts=excluded.ts,p=excluded.p,v=excluded.v,r=excluded.r where excluded.ts>=mark.ts""",
                    (
                        m,
                        k,
                        ts,
                        p,
                        curve["virtual_sol_reserves_raw"] / 1e9,
                        curve["real_sol_reserve_sol"],
                    ),
                )
        db.execute("insert or replace into state values('cursor',?)", (str(last),))
        # A process that was offline misses the decision. Never backdate a prediction.
        retired = db.execute(
            "select sum(pnl),count(*) from (select pnl from prediction where run=? and chosen=1 and outcome_version='curve_marks_v2' and pnl is not null order by at desc limit 100)",
            (run,),
        ).fetchone()
        key = "retired_" + run
        if retired[1] >= 100 and retired[0] <= 0:
            db.execute("insert or ignore into state values(?, 'yes')", (key,))
        approved = (
            allow_paper
            and serving["status"] == "isolated_paper_candidate"
            and not db.execute("select 1 from state where key=?", (key,)).fetchone()
        )
        for m, _t, p0, p, v, r in db.execute(
            """select l.mint,t,p0,p,v,r from launch l join mark using(mint)
            where k=1 and t between ? and ? and not exists(select 1 from prediction g where g.mint=l.mint)""",
            (now - 70, now - 60),
        ):
            result = forecast(weights, p0, p, v, r)
            if result is None:
                continue
            chosen = result["prob_positive_priced_outcome"] >= report["threshold"]
            db.execute(
                """insert into prediction(mint,run,at,decision,k,chosen,approved,scores,result,pnl,outcome_version)
                   values(?,?,?,?,?,?,?,?,null,null,'curve_marks_v2')""",
                (m, run, now, now, report["k"], chosen, approved, json.dumps(result)),
            )
        for m, version, at, k in db.execute(
            "select mint,run,at,k from prediction where result is null and outcome_version='curve_marks_v2'"
        ).fetchall():
            rows = {
                i: (ts, p, v, r)
                for i, ts, p, v, r in db.execute(
                    "select k,ts,p,v,r from mark where mint=? and ts>? and ts<=?", (m, at, now)
                )
            }

            launch = db.execute("select t from launch where mint=?", (m,)).fetchone()
            if not launch:
                continue
            launch_at = launch[0]
            stake = 0.05
            if 2 not in rows:
                if now < launch_at + 120 + 30:
                    continue
                state, pnl = "entry_mark_unavailable", None
            elif rows[2][3] <= stake:
                state, pnl = "entry_curve_reserve_below_size", None
            elif k not in rows:
                if now < launch_at + k * 60 + 30:
                    continue
                state, pnl = "exit_mark_unavailable", None
            else:
                _, p, v, _ = rows[2]
                _, ep, ev, er = rows[k]
                spend = stake / 1.0125
                tokens = spend / p / (1 + spend / v)
                gross = tokens * ep
                proceeds = gross / (1 + gross / ev) * (1 - 0.0125)
                if er < proceeds:
                    state, pnl = "exit_curve_reserve_below_output", None
                else:
                    state, pnl = "mark_based_exit", proceeds - stake - 2 * 0.000028528
            db.execute(
                """insert into prediction_mark_evidence values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    m,
                    version,
                    now,
                    "curve_marks_v2",
                    stake,
                    0.0125,
                    0.000028528,
                    *rows.get(2, (None,) * 4),
                    *rows.get(k, (None,) * 4),
                ),
            )
            db.execute(
                "update prediction set result=?,pnl=? where mint=? and run=?",
                (state, pnl, m, version),
            )
        db.execute("insert or replace into state values('last_tick',?)", (str(now),))
        db.execute(
            "insert or replace into state values('admission',?)",
            ("eligible" if approved else "withheld",),
        )


def _state_timestamp(value: object) -> float:
    if isinstance(value, int | float) and math.isfinite(float(value)):
        return float(value)
    if isinstance(value, str):
        try:
            number = float(value)
            if math.isfinite(number):
                return number
        except ValueError:
            pass
        return _timestamp_or_zero(value)
    return 0.0


def status():
    r = load_json(LAB / "latest.json", {})
    progress = load_json(LAB / "progress.json", {})
    now_epoch = time.time()
    maintenance = load_json(LAB / "maintenance.json", {})
    maintenance_at = _state_timestamp(maintenance.get("last_check"))
    maintenance_age = max(0.0, now_epoch - maintenance_at) if maintenance_at else None
    maintenance = {
        **maintenance,
        "snapshot_age_seconds": maintenance_age,
        "resource_snapshot_stale": maintenance_age is None or maintenance_age > 6 * 3600,
        "current_resource_measurement_is_separate": True,
    }
    sources = load_json(LAB / "sources.json", [])
    pumpfun_v2_sources = load_json(LAB / "pumpfun_v2_sources.json", [])
    if isinstance(pumpfun_v2_sources, list):
        sources.extend(pumpfun_v2_sources)
    else:
        pumpfun_v2_sources = []
    v2_progress = load_json(LAB / "pumpfun_v2_progress.json", {})
    v2_progress_at = _state_timestamp(v2_progress.get("updated_at"))
    v2_progress_age = max(0.0, now_epoch - v2_progress_at) if v2_progress_at else None
    current_resources = _current_resource_guard()
    v2_wait_phase = v2_progress.get("phase") in {
        "waiting_for_3_gib_available_ram",
        "waiting_for_resource_guard",
    }
    v2_wait_current = bool(
        (
            v2_progress.get("phase") == "waiting_for_3_gib_available_ram"
            and current_resources.get("available_ram_bytes", 0) < 3 * 1024**3
        )
        or (
            v2_progress.get("phase") == "waiting_for_resource_guard"
            and current_resources.get("research_allowed") is not True
        )
    )
    v2_progress = {
        **v2_progress,
        "status_age_seconds": v2_progress_age,
        "status_snapshot_stale": v2_progress_age is None or v2_progress_age > 15 * 60,
        "resource_wait_current": v2_wait_current if v2_wait_phase else None,
        "resource_wait_is_stale": v2_wait_phase and not v2_wait_current,
    }
    pumpfun_v2 = {
        "coverage": load_json(LAB / "pumpfun_v2_coverage_marks_v2.json", {}),
        "experiment": load_json(LAB / "runs/pumpfun_v2/latest.json", {}),
        "progress": v2_progress,
    }
    binance_vision = {
        "acquisition": load_json(LAB / "binance_vision_daily_manifest.json", {}),
        "experiment": load_json(LAB / "runs/binance_vision/latest.json", {}),
        "maintenance": load_json(LAB / "binance_vision_maintenance.json", {}),
        "license_scope": "CC-BY-NC-SA-4.0 personal non-commercial research only; isolated from serving and paper-order decisions.",
    }
    live = {}
    forward = LAB / "forward.sqlite3"
    if forward.exists():
        with contextlib.closing(
            sqlite3.connect(forward.as_uri() + "?mode=ro", uri=True, timeout=0.25)
        ) as db:
            try:
                live = dict(db.execute("select key,value from state"))
                (
                    live["forecasts"],
                    live["mature"],
                    live["mark_based_exits"],
                    live["unavailable_mark_outcomes"],
                    live["legacy_stress_results"],
                    live["mark_based_net_pnl_sol"],
                ) = db.execute(
                    """select count(*),count(result),
                      count(case when outcome_version='curve_marks_v2' and result='mark_based_exit' then 1 end),
                      count(case when outcome_version='curve_marks_v2' and (result like '%unavailable%' or result like '%below%') then 1 end),
                      count(case when outcome_version!='curve_marks_v2' and result is not null then 1 end),
                      sum(case when outcome_version='curve_marks_v2' then pnl end)
                      from prediction"""
                ).fetchone()
                live["paper"] = [
                    dict(start_sol=s, settled_pnl=p, positions=n)
                    for s, p, n in db.execute(
                        "select start,sum(pnl),count(*) from paper group by start"
                    )
                ]
                latest = db.execute(
                    "select mint,run,at,scores,result from prediction order by at desc limit 1"
                ).fetchone()
                if latest:
                    live["latest_prediction"] = {
                        "mint": latest[0],
                        "model": latest[1],
                        "at": latest[2],
                        "scores": json.loads(latest[3]),
                        "result": latest[4],
                    }
            except sqlite3.OperationalError:
                live = {"state": "initializing"}
    return {
        "experiment": r,
        "progress": progress,
        "datasets": sources,
        "risk_model": load_json(LAB / "risk" / "latest.json", {}),
        "forward": live,
        "maintenance": maintenance,
        "current_resource_guard": current_resources,
        "learning": load_json(LAB / "learning_progress.json", {}),
        "learning_runtime": dict(LEARNING_RUNTIME),
        "serving": load_json(LAB / "serving.json", {}),
        "pumpfun_v2": pumpfun_v2,
        "binance_vision_research": binance_vision,
    }


def _timestamp_or_zero(value: str | None) -> float:
    if not value:
        return 0.0
    try:
        stamp = datetime.fromisoformat(value)
        return (stamp if stamp.tzinfo else stamp.replace(tzinfo=UTC)).timestamp()
    except (TypeError, ValueError):
        return 0.0


def v2_training_needed() -> bool:
    features = LAB / "pumpfun_v2_features_marks_v2.parquet"
    if not features.is_file():
        return False
    feature_mtime = features.stat().st_mtime
    report = load_json(LAB / "runs/pumpfun_v2/latest.json", {})
    model_spec_version = 2
    needs_training = not report or report.get("model_spec_version") != model_spec_version
    if report and feature_mtime > _timestamp_or_zero(report.get("created_at")):
        needs_training = True
    if not needs_training:
        return False

    limits = ml_support.resource_status(LAB)
    if not ml_support.can_start_research(
        LAB,
        available=limits["disk_free_bytes"],
        available_ram=limits["available_ram_bytes"],
        footprint=limits["project_bytes"],
    ):
        _write_v2_training_wait_state("waiting_for_resource_guard")
        return False
    if limits["available_ram_bytes"] < 3 * 1024**3:
        _write_v2_training_wait_state("waiting_for_3_gib_available_ram")
        return False
    return True


def _write_v2_training_wait_state(phase: str) -> None:
    path = LAB / "pumpfun_v2_progress.json"
    state = {
        "run_id": None,
        "phase": phase,
        "completed_models": 0,
        "total_models": 4,
        "required_model_spec_version": 2,
        "updated_at": datetime.now(UTC).isoformat(),
    }
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state, indent=2), encoding="utf-8")
    temporary.replace(path)


def _resource_deferral_is_persisted() -> bool:
    maintenance = load_json(LAB / "maintenance.json", {})
    v2_progress = load_json(LAB / "pumpfun_v2_progress.json", {})
    return maintenance.get("status") in {
        "deferred_low_memory",
        "deferred_low_storage",
        "deferred_project_storage_cap",
    } or v2_progress.get("phase") in {
        "waiting_for_3_gib_available_ram",
        "waiting_for_resource_guard",
    }


def binance_vision_update_needed(now: datetime | None = None) -> bool:
    """Bounded monthly, non-commercial historical refresh; never touches serving weights."""
    now = now or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    else:
        now = now.astimezone(UTC)
    manifest_path = LAB / "binance_vision_daily_manifest.json"
    report_path = LAB / "runs/binance_vision/latest.json"
    manifest = load_json(manifest_path, {})
    report = load_json(report_path, {})
    if not manifest:
        return False
    archive_months = [
        item.get("month")
        for item in manifest.get("archives", [])
        if isinstance(item.get("month"), str)
    ]
    latest_covered = max(archive_months, default="")
    previous_month = (now.date().replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
    if latest_covered < previous_month:
        # Binance says each new monthly archive is published on the first
        # Monday. Avoid repeatedly requesting a month that cannot yet exist.
        month_start = now.date().replace(day=1)
        first_monday = month_start + timedelta(days=(7 - month_start.weekday()) % 7)
        if now.date() < first_monday:
            return False
        attempt_path = LAB / "binance_vision_last_attempt.json"
        attempted = load_json(attempt_path, {})
        if (
            attempted
            and now.timestamp() - _timestamp_or_zero(attempted.get("updated_at")) < 24 * 3600
        ):
            return False
        return True
    if not report:
        return True
    return manifest_path.stat().st_mtime > _timestamp_or_zero(report.get("created_at"))


def _format_metric(value: object, spec: str = ".3f") -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "unavailable"
    if not math.isfinite(number):
        return "unavailable"
    return format(number, spec)


def message(command, state):
    r = state["experiment"]
    datasets = state["datasets"]
    if command == "/datasets":
        groups = {}
        for source in datasets:
            name = source.get("repo", "public dataset")
            group = groups.setdefault(
                name,
                {
                    "files": 0,
                    "bytes": 0,
                    "rows": 0,
                    "license": source.get("license", "unspecified"),
                },
            )
            group["files"] += 1
            group["bytes"] += source.get("bytes", 0)
            if isinstance(source.get("rows"), int):
                group["rows"] += source["rows"]
        text = (
            "Public research subsets (raw data stored separately from production SQLite)\n"
            + "\n".join(
                f"{name}: {g['files']} files, {g['rows']:,} rows, {g['bytes'] / 1048576:.1f} MiB; {g['license']}"
                for name, g in sorted(groups.items())
            )
        )
        binance = state.get("binance_vision_research", {}).get("acquisition", {})
        if binance:
            text += (
                f"\nBinance Vision BTC/ETH/SOL daily: {binance.get('archive_count', 0):,} checksummed archives, "
                f"{binance.get('daily_rows', 0):,} bars, {binance.get('raw_bytes', 0) / 1048576:.2f} MiB; "
                "CC-BY-NC-SA personal research only, not used for paper-order decisions."
            )
        return text
    if not r:
        return "No completed ML experiment."
    if command == "/training":
        f = state["forward"]
        v2 = state.get("pumpfun_v2", {})
        coverage_report = v2.get("coverage", {})
        coverage = coverage_report.get("coverage", {})
        v2_experiment = v2.get("experiment", {})
        v2_progress = v2.get("progress", {})
        v2_training = v2_experiment.get("split", {})
        maintenance_label = (
            "Last recorded retraining check"
            if state["maintenance"].get("resource_snapshot_stale")
            else "Retraining"
        )
        v2_line = (
            f"\nPumpfun V2 pipeline: {v2_progress.get('phase', 'not started')}; "
            f"{v2_progress.get('completed_models', 0)}/{v2_progress.get('total_models', 0)} models. "
            f"Feature cohorts: {coverage_report.get('completed_cohorts', 0)}/"
            f"{coverage_report.get('total_cohorts', 0)} ({coverage_report.get('status', 'not prepared')}). "
            f"Cohort: {coverage.get('launches', 0):,} deduplicated launches, "
            f"{coverage.get('trade_rows_after_join_and_dedup', 0):,} joined/deduped trade rows; "
            f"V2 15m labels train/OOS {v2_training.get('train_examples_with_known_15m_outcome', 0):,}/"
            f"{v2_training.get('oos_examples_with_known_15m_outcome', 0):,}; "
            f"challenger status {v2_experiment.get('status', 'features only / not trained')} (not promoted)."
        )
        text = (
            f"Training {state['progress'].get('phase', 'unknown')} | {r['train_mints']:,} candidate mints, {r.get('supervised_samples', {}).get('training_rows', 0):,} measured training labels, {r.get('supervised_samples', {}).get('validation_rows', 0):,} measured validation labels | {r['seconds']:.1f}s\n"
            f"Prospective forecasts {f.get('forecasts', 0)}, finalized observations {f.get('mature', 0)}, measured mark exits {f.get('mark_based_exits', 0)}, unavailable marks {f.get('unavailable_mark_outcomes', 0)}. {maintenance_label}: {state['maintenance'].get('status', 'waiting for first check')}."
            + f"\nForward net mark P/L: {f.get('mark_based_net_pnl_sol', 0) or 0:+.5f} SOL; historical stress-v1 records kept separately: {f.get('legacy_stress_results', 0)}."
            + v2_line
        )
        learning = state.get("learning", {})
        if learning:
            forward_metrics = learning.get("forward_metrics", {})
            marked = forward_metrics.get("marked_outcomes", {})
            text += (
                f"\nAutonomous learning review: {learning.get('learning_status', 'waiting')}; "
                f"{marked.get('count', 0)} recent matured curve marks, "
                f"{forward_metrics.get('unavailable_or_reserve_blocked_count', 0)} unavailable/reserve-blocked. "
                f"Selected mark outcomes: {forward_metrics.get('chosen_marked_outcomes', {}).get('count', 0)}; "
                f"mean {_format_metric(forward_metrics.get('chosen_marked_outcomes', {}).get('mean_mark_return'), '+.1%')}. "
                f"Unselected mean {_format_metric(forward_metrics.get('unchosen_marked_outcomes', {}).get('mean_mark_return'), '+.1%')}. "
                f"q10 observed coverage {_format_metric(marked.get('q10_observed_coverage'), '.1%')}. "
                f"Model status {learning.get('active_model_status', 'not configured')}; "
                f"hypotheses {len(learning.get('research_hypotheses', []))}. "
                "Unknown exits remain excluded; marks are not executable profits."
            )
        binance = state.get("binance_vision_research", {}).get("experiment", {})
        if binance:
            split = binance.get("time_split", {})
            text += (
                f"\nSeparate Binance non-commercial study: {split.get('train_rows', 0):,} train / "
                f"{split.get('oos_rows', 0):,} OOS asset-days; not a production or paper model."
            )
        return text
    if command == "/models":
        lines = ["Return model validation Brier (lower is better; measured-price subset)"] + [
            f"{n}  {_format_metric(v.get('brier'), '.5f')}"
            for n, v in r.get("validation_models", {}).items()
        ]
        risk = state.get("risk_model", {})
        if risk:
            oos = risk.get("out_of_sample", {})
            lines.append(
                f"Offline curve-risk model: {risk.get('selected_by_validation_brier')} | OOS Brier {_format_metric(oos.get('brier'), '.5f')}, AUC {_format_metric(oos.get('auc'))}, Brier skill {_format_metric(oos.get('brier_skill_vs_base_rate'), '.1%')}; research only, not entry permission."
            )
        v2 = state.get("pumpfun_v2", {}).get("experiment", {})
        if v2:
            models = v2.get("positive_proxy_adjusted_curve_mark_models_15m", {})
            if models:
                lines.append(
                    "Pumpfun V2 15m curve-mark challengers (chronological OOS; proxy-adjusted marks, not executable returns): "
                    + "; ".join(
                        f"{name} AUC {_format_metric(metrics.get('validation', {}).get('auc'))}, Brier {_format_metric(metrics.get('validation', {}).get('brier'), '.4f')}, "
                        f"top-decile curve mark {_format_metric(metrics.get('oos_ranked_top_decile', {}).get('mean_proxy_adjusted_curve_mark'), '+.1%')}"
                        for name, metrics in models.items()
                    )
                    + ". None are promoted to paper execution."
                )
        binance = state.get("binance_vision_research", {}).get("experiment", {})
        if binance:
            daily = binance.get("daily_return_models", {})
            lines.append(
                "Binance Vision non-commercial next-day challengers (isolated, not promoted): "
                + "; ".join(
                    f"{name} AUC {_format_metric(metrics.get('validation', {}).get('auc'))}"
                    for name, metrics in daily.items()
                )
                + ". Source terms prohibit commercial/live signal use."
            )
        economic = v2.get("economic_targets", {})
        if economic:
            expected = economic.get("expected_net_return_proxy", {}).get("oos", {})
            risk = economic.get("catastrophic_loss_proxy", {}).get("oos", {})
            executable = economic.get("profitable_executable_exit", {})
            lines.append(
                "Pumpfun V2 economic heads (same previously inspected OOS; exploratory only): "
                f"expected-mark MAE {_format_metric(expected.get('mean_absolute_error'))}, "
                f"catastrophic-mark AUC {risk.get('auc') if risk.get('auc') is not None else 'unavailable'}, "
                f"executable-exit probability {executable.get('status', 'unavailable')}. "
                "These heads predict curve-mark proxies, not executable outcomes."
            )
        learning = state.get("learning", {})
        if learning:
            marked = learning.get("forward_metrics", {}).get("marked_outcomes", {})
            lines.append(
                "Forward error review: "
                f"n={marked.get('count', 0)}, MAE={marked.get('mean_absolute_prediction_error')}, "
                f"Brier={marked.get('brier_score_on_marked_outcomes')}, "
                f"Brier skill={_format_metric(marked.get('brier_skill_vs_observed_base_rate'))}, "
                f"mark PF proxy={marked.get('observation_profit_factor_proxy')}, "
                f"q10 coverage={_format_metric(marked.get('q10_observed_coverage'), '.1%')}; "
                "unavailable exits are reported separately and no model is auto-promoted by this review."
            )
        return "\n".join(lines)
    lines = [
        f"PAPER RESEARCH | {r['policy']['winner']} | {r['status']}",
        "Isolated historical scenarios; unavailable exits are zero-proceeds stress, not observed fills.",
    ]
    for s, comp in r["portfolios"].items():
        b = comp["model"][-1]
        discovery = comp.get("discovery", [{}])[-1]
        random = comp.get("random", [{}])[-1]
        win = b["win_rate"]
        expect = b["expectancy_sol"]
        lines.append(
            f"{s} model: {b['attempts']} attempts, {b['net_sol']:+.4f} SOL; discovery {discovery.get('net_sol', 0):+.4f}, matched-random {random.get('net_sol', 0):+.4f}"
            + (f", wins {win:.1%}, expectancy {expect:+.5f} SOL" if win is not None else "")
        )
    if state["forward"].get("latest_prediction"):
        last = state["forward"]["latest_prediction"]
        marks = last["scores"]
        lines.append(
            f"Latest frozen forecast {last['mint'][:10]}: P(net-positive | observed curve marks) {_format_metric(marks.get('prob_positive_priced_outcome'), '.1%')}, estimated mean {_format_metric(marks.get('mean'), '+.1%')}, 10th/90th percentiles {_format_metric(marks.get('q10'), '+.1%')}/{_format_metric(marks.get('q90'), '+.1%')}; hypothetical only."
        )
    v2 = state.get("pumpfun_v2", {}).get("experiment", {})
    if v2:
        lines.append(
            "Pumpfun V2 challenger OOS ranked curve-mark results (not executable profits):"
        )
        for name, metrics in v2.get("positive_proxy_adjusted_curve_mark_models_15m", {}).items():
            ranked = metrics["oos_ranked_top_decile"]
            random_result = metrics["matched_random_top_decile_mean_proxy_adjusted_curve_mark"]
            lines.append(
                f"{name}: n={ranked.get('n', 0)}, proxy-adjusted curve mark {_format_metric(ranked.get('mean_proxy_adjusted_curve_mark'), '+.1%')}; "
                f"matched random mean {_format_metric(random_result.get('mean_proxy_adjusted_curve_mark'), '+.1%')}; AUC {_format_metric(metrics.get('validation', {}).get('auc'))}."
            )
        baselines = v2.get("matched_discovery_baselines_15m", {})
        if baselines:
            lines.append(
                "Discovery baselines: "
                + "; ".join(
                    f"{name} {_format_metric(result.get('mean_proxy_adjusted_curve_mark'), '+.1%')}"
                    for name, result in baselines.items()
                    if result.get("mean_proxy_adjusted_curve_mark") is not None
                )
                + "."
            )
        lines.append(
            "Model comparison is exploratory; the holdout has been evaluated for multiple challengers and no candidate is promoted."
        )
    economic = v2.get("economic_targets", {})
    if economic:
        expected = economic.get("expected_net_return_proxy", {}).get("oos", {})
        risk = economic.get("catastrophic_loss_proxy", {}).get("oos", {})
        lines.append(
            "Economic research heads (mark-only, reused holdout): "
            f"expected-mark MAE {_format_metric(expected.get('mean_absolute_error'))}, "
            f"catastrophic-mark AUC {risk.get('auc') if risk.get('auc') is not None else 'unavailable'}; "
            "executable exit evidence unavailable, so these are not executable profits."
        )
    binance = state.get("binance_vision_research", {}).get("experiment", {})
    if binance:
        lines.append(
            "Separate non-commercial BTC/ETH/SOL daily OOS market research (not HAISE paper orders):"
        )
        for name, metrics in binance.get("daily_return_models", {}).items():
            validation = metrics.get("validation", {})
            strategy = metrics.get("oos_threshold_0_5_long_flat_mark_replay", {})
            lines.append(
                f"{name}: AUC {_format_metric(validation.get('auc'))}, Brier {_format_metric(validation.get('brier'), '.4f')}, "
                f"marked compound {_format_metric(strategy.get('compound_return'), '+.1%')}, "
                f"max drawdown {_format_metric(strategy.get('maximum_drawdown'), '.1%')}."
            )
    learning = state.get("learning", {})
    if learning:
        forward = learning.get("forward_metrics", {})
        marked = forward.get("marked_outcomes", {})
        chosen = forward.get("chosen_marked_outcomes", {})
        lines.append(
            "Prospective learning status: "
            f"{learning.get('learning_status', 'waiting')}; {marked.get('count', 0)} marked outcomes, "
            f"{forward.get('unavailable_or_reserve_blocked_count', 0)} unavailable/reserve-blocked; "
            f"selected cohort n={chosen.get('count', 0)}, mean mark {_format_metric(chosen.get('mean_mark_return'), '+.1%')}, "
            f"unselected mean {_format_metric(forward.get('unchosen_marked_outcomes', {}).get('mean_mark_return'), '+.1%')}, "
            f"mark PF proxy {_format_metric(chosen.get('observation_profit_factor_proxy'))}. "
            "Hypothetical marks only; no executable profit claim."
        )
    comparison = state.get("learning_runtime", {}).get("frozen_comparison", {})
    if comparison:
        lines.append(
            f"Frozen positive-mean comparison: {comparison['state']}, {comparison.get('forecasts', comparison.get('forecast_count', 0))} prospective forecasts."
        )
    return "\n".join(lines)


async def research_loop(source, notify, control_flag, stop_event: asyncio.Event | None = None):
    if not source or not (LAB / "latest.json").exists():
        LEARNING_RUNTIME["state"] = "disabled_missing_source_or_experiment"
        return
    source = Path(source).resolve()
    from haise_hunter.ml_paths import research_database_path

    if source != research_database_path():
        LEARNING_RUNTIME["state"] = "disabled_database_path_mismatch"
        return  # This lab's datasets and ledger are bound to this instance.
    LEARNING_RUNTIME["state"] = "running"
    LEARNING_RUNTIME["last_error_type"] = None
    # Keep forward observation collection responsive at startup. Heavy model
    # maintenance and the bounded ledger review run on their normal cadence,
    # rather than immediately on every restart where they can delay graceful
    # shutdown. Persisted deferrals are rechecked at the next bounded cadence.
    last_check = time.monotonic()
    last_learning_review = time.monotonic()
    notification_retry_delay_s = 60
    notification_retry_after = 0.0
    notice_after = 0.0
    from haise_hunter.abstention_review import review as frozen_review
    from haise_hunter.ml_samples import public_reader, sample

    reader = public_reader()
    last_sample = 0.0
    comparison_due = 0.0
    process = None
    process_kind = None

    async def review_and_notify() -> dict:
        nonlocal notification_retry_delay_s, notification_retry_after
        from haise_hunter.learning_review import run_review

        learning = await asyncio.to_thread(run_review)
        LEARNING_RUNTIME["last_review_at"] = datetime.now(UTC).isoformat()
        announcement_path = LAB / "learning_announced.json"
        announced = load_json(announcement_path, {})
        signature = learning.get("signature")
        if signature and announced.get("signature") != signature:
            if (
                LEARNING_RUNTIME["last_notification_status"]
                in {"not_confirmed_by_telegram_adapter", "adapter_error"}
                and time.monotonic() < notification_retry_after
            ):
                return learning
            LEARNING_RUNTIME["last_notification_status"] = "sending"
            current = await asyncio.to_thread(status)
            try:
                delivered = await notify(
                    message("/training", current) + "\n" + message("/models", current),
                    f"training:learning-review:{signature}",
                )
            except Exception:
                LEARNING_RUNTIME["last_notification_status"] = "adapter_error"
                LEARNING_RUNTIME["last_notification_adapter_status"] = "adapter_exception"
                LEARNING_RUNTIME["last_notification_at"] = datetime.now(UTC).isoformat()
                raise
            adapter = getattr(notify, "__self__", None)
            status_lookup = getattr(adapter, "notification_status", None)
            adapter_status = (
                status_lookup(f"training:learning-review:{signature}")
                if callable(status_lookup)
                else None
            )
            allowed_adapter_statuses = {
                "delivered",
                "suppressed_configuration",
                "suppressed_category",
                "suppressed_quiet_hours",
                "suppressed_persistent_dedupe",
                "suppressed_duplicate_pending",
                "suppressed_in_memory_cooldown",
                "suppressed_rate_limit",
                "upstream_unconfirmed",
                "destination_unconfirmed",
                "upstream_error",
            }
            LEARNING_RUNTIME["last_notification_adapter_status"] = (
                adapter_status if adapter_status in allowed_adapter_statuses else "unavailable"
            )
            LEARNING_RUNTIME["last_notification_at"] = datetime.now(UTC).isoformat()
            previously_delivered = not delivered and adapter_status in {
                "suppressed_persistent_dedupe",
                "suppressed_in_memory_cooldown",
            }
            LEARNING_RUNTIME["last_notification_status"] = (
                "delivered"
                if delivered
                else "previously_delivered_deduplicated"
                if previously_delivered
                else "not_confirmed_by_telegram_adapter"
            )
            if delivered or previously_delivered:
                notification_retry_delay_s = 60
                notification_retry_after = 0.0
            else:
                notification_retry_after = time.monotonic() + notification_retry_delay_s
                notification_retry_delay_s = min(notification_retry_delay_s * 2, 3600)
            LEARNING_RUNTIME["notification_retry_delay_s"] = notification_retry_delay_s
            if delivered or previously_delivered:
                temp = announcement_path.with_suffix(".tmp")
                temp.write_text(
                    json.dumps(
                        {"signature": signature, "announced_at": datetime.now(UTC).isoformat()}
                    ),
                    encoding="utf-8",
                )
                temp.replace(announcement_path)
        return learning

    try:
        while True:
            if stop_event is not None and stop_event.is_set():
                break
            try:
                active = (
                    load_json(LAB / "serving.json", {}).get("status") == "isolated_paper_candidate"
                )
                enabled = active and not any(
                    await asyncio.gather(
                        *(
                            control_flag(k)
                            for k in (
                                "paused",
                                "killed",
                                "reconcile_required",
                                "consecutive_loss_shutdown",
                            )
                        )
                    )
                )
                await asyncio.to_thread(tick, source, allow_paper=enabled)
                if time.monotonic() >= comparison_due:
                    comparison_due = time.monotonic() + 900
                    LEARNING_RUNTIME["frozen_comparison"] = await asyncio.to_thread(
                        frozen_review, LAB, time.time()
                    )
                # Do not cancel an asyncio.to_thread call during application
                # teardown: cancellation cannot stop its worker thread, and
                # asyncio's executor shutdown would then wait for it implicitly.
                if stop_event is not None and stop_event.is_set():
                    break
                if time.monotonic() - last_sample >= 16:
                    last_sample = time.monotonic()
                    await sample(reader, LAB / "forward.sqlite3")
                    if stop_event is not None and stop_event.is_set():
                        break
                review_due = time.monotonic() - last_learning_review >= 21600
                notification_retry_due = (
                    LEARNING_RUNTIME["last_notification_status"]
                    in {"not_confirmed_by_telegram_adapter", "adapter_error"}
                    and time.monotonic() >= notification_retry_after
                )
                if review_due or notification_retry_due:
                    last_learning_review = time.monotonic()
                    await review_and_notify()
                if time.monotonic() >= notice_after:
                    notice_after = time.monotonic() + 120
                    state = await asyncio.to_thread(status)
                    r = state["experiment"]
                    if load_json(LAB / "announced.json", {}).get("run") != r["run"]:
                        if await notify(
                            message("/training", state) + "\n" + message("/edge", state),
                            f"training:{r['run']}",
                        ):
                            (LAB / "announced.json").write_text(json.dumps({"run": r["run"]}))
                if process and process.returncode is not None:
                    finished_process = process
                    finished_kind = process_kind
                    process = None
                    process_kind = None
                    if finished_kind == "binance_vision" and finished_process.returncode == 0:
                        binance_report = load_json(LAB / "runs/binance_vision/latest.json", {})
                        run_id = binance_report.get("run_id")
                        announced = load_json(LAB / "binance_vision_announced.json", {})
                        if run_id and announced.get("run_id") != run_id:
                            model_results = binance_report.get("daily_return_models", {})
                            best = max(
                                model_results.items(),
                                key=lambda item: item[1].get("validation", {}).get("auc", 0.0),
                                default=("none", {"validation": {"auc": 0.0}}),
                            )
                            replay = best[1].get("oos_threshold_0_5_long_flat_mark_replay", {})
                            message_text = (
                                "Binance Vision non-commercial research update complete. "
                                f"Best challenger {best[0]} AUC {best[1].get('validation', {}).get('auc', 0.0):.3f}; "
                                f"fixed-threshold OOS marked replay {replay.get('compound_return', 0.0):+.1%}, "
                                f"drawdown {replay.get('maximum_drawdown', 0.0):.1%}. "
                                "This dataset and its derivatives are personal CC-BY-NC-SA research only; "
                                "no model is promoted or connected to paper-order decisions."
                            )
                            if await notify(message_text, f"binance-vision-research:{run_id}"):
                                announcement = LAB / "binance_vision_announced.json"
                                temp = announcement.with_suffix(".tmp")
                                temp.write_text(
                                    json.dumps(
                                        {
                                            "run_id": run_id,
                                            "announced_at": datetime.now(UTC).isoformat(),
                                        }
                                    )
                                )
                                temp.replace(announcement)
                    elif finished_kind == "binance_vision" and finished_process.returncode != 0:
                        LOG.warning(
                            "Binance Vision research maintenance failed (exit %s)",
                            finished_process.returncode,
                        )
                    if finished_process.returncode == 0:
                        await review_and_notify()
                refresh_interval = 900 if _resource_deferral_is_persisted() else 21600
                if (
                    not process
                    and time.monotonic() - last_check >= refresh_interval
                    and not (stop_event is not None and stop_event.is_set())
                ):
                    last_check = time.monotonic()
                    exe = Path(sys.executable)
                    if exe.is_file():
                        if binance_vision_update_needed():
                            job = "tools/ml_binance_maintenance.py"
                            process_kind = "binance_vision"
                        elif v2_training_needed():
                            job = "tools/ml_v2_experiment.py"
                            process_kind = "pumpfun_v2"
                        else:
                            job = "tools/ml_refresh.py"
                            process_kind = "base_refresh"
                        process = await asyncio.create_subprocess_exec(
                            str(exe),
                            str(ROOT / job),
                            cwd=ROOT,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                        )
            except Exception as exc:
                LEARNING_RUNTIME["last_error_type"] = type(exc).__name__
                LOG.warning("ML research update failed (%s)", type(exc).__name__)
            if await _wait_for_stop_or_timeout(stop_event, 4):
                break
    finally:
        LEARNING_RUNTIME["state"] = "stopped"
        await reader.rpc.aclose()
        if process and process.returncode is None:
            process.terminate()
            await process.wait()
