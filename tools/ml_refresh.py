"""One bounded maintenance cycle invoked by the running application only."""

import json
import sqlite3
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path

from ml_support import research_database_path, resource_status

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "outputs/ml_lab"
RESOURCES = {}


def failure_diagnostics(exc: BaseException) -> dict[str, object]:
    """Keep enough traceback context to diagnose failures without storing messages/secrets."""
    frames = traceback.extract_tb(exc.__traceback__)[-12:]
    safe_frames = []
    for frame in frames:
        try:
            filename = Path(frame.filename).resolve().relative_to(ROOT).as_posix()
        except (OSError, ValueError):
            filename = Path(frame.filename).name
        safe_frames.append(
            {
                "file": filename,
                "line": int(frame.lineno),
                "function": frame.name[:120],
            }
        )
    details: dict[str, object] = {
        "exception_type": type(exc).__name__,
        "traceback_frames": safe_frames,
    }
    if isinstance(exc, ModuleNotFoundError) and isinstance(exc.name, str):
        details["missing_module"] = exc.name[:160]
    return details


def refresh():
    global RESOURCES
    report = json.loads((LAB / "latest.json").read_bytes())
    RESOURCES = resource_status(LAB)
    if not RESOURCES["research_allowed"]:
        blocked = RESOURCES["blocked_reasons"]
        if "insufficient_available_ram" in blocked or "available_ram_unverified" in blocked:
            return "deferred_low_memory"
        if "project_storage_cap" in blocked:
            return "deferred_project_storage_cap"
        return "deferred_low_storage"
    since = (
        datetime.fromtimestamp(report["data_through"] + 420, UTC)
        .replace(tzinfo=None)
        .isoformat(sep=" ")
    )
    source = research_database_path()
    with sqlite3.connect(source.as_uri() + "?mode=ro", uri=True) as db:
        count = db.execute(
            "select count(*) from (select id from token_observations where event_type='create' and observed_at>? limit 1500)",
            (since,),
        ).fetchone()[0]
    if count < 1500:
        return "waiting_for_new_launches"
    from ml_prepare import export_local

    tmp = LAB / "local-refresh.parquet"
    export_local(source, tmp)
    tmp.replace(LAB / "local.parquet")
    from ml_experiment import eligible, pl, run

    new = eligible(pl.read_parquet(LAB / "local.parquet")).filter(
        (pl.col("t") > report["data_through"] + 420) & (pl.col("t") < time.time() - 420)
    )
    if len(new) < 1500 or new["t"].max() - new["t"].min() < 86400:
        return "waiting_for_mature_decisions"
    if new.filter(pl.col("p2").is_not_null() & pl.col("p4").is_not_null()).height < 200:
        return "waiting_for_entry_and_exit_evidence"
    run(auto=True)
    return "challenger_evaluated"


if __name__ == "__main__":
    failure = None
    try:
        reason = refresh()
    except Exception as exc:
        reason = "failed_" + type(exc).__name__
        failure = failure_diagnostics(exc)
    temp = LAB / "maintenance.tmp"
    if not RESOURCES:
        RESOURCES = resource_status(LAB)
    report = {"last_check": time.time(), "status": reason, **RESOURCES}
    if failure is not None:
        report["failure_details"] = failure
    temp.write_text(json.dumps(report))
    temp.replace(LAB / "maintenance.json")
