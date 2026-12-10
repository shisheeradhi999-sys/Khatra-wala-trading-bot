"""Run bounded monthly Binance Vision personal-research refresh and evaluation."""

from __future__ import annotations

import json
from datetime import UTC, datetime

try:
    from .acquire_binance_vision_daily import LAB, acquire
    from .ml_binance_market_research import run as train
except ImportError:  # Run directly from tools/ on Windows.
    from acquire_binance_vision_daily import LAB, acquire
    from ml_binance_market_research import run as train

STATE = LAB / "binance_vision_maintenance.json"


def _write(status: str, *, details: dict | None = None) -> None:
    state = {
        "updated_at": datetime.now(UTC).isoformat(),
        "status": status,
        "details": details or {},
        "research_only": True,
    }
    temp = STATE.with_suffix(".tmp")
    temp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    temp.replace(STATE)


def run() -> dict:
    _write("acquiring_checksums_and_daily_archives")
    manifest = acquire()
    if manifest.get("failures"):
        _write(
            "waiting_for_verified_archives", details={"failure_count": len(manifest["failures"])}
        )
        return {
            "status": "waiting_for_verified_archives",
            "failure_count": len(manifest["failures"]),
        }
    _write(
        "training_offline_noncommercial_challengers",
        details={
            "daily_rows": manifest.get("daily_rows", 0),
            "archives": manifest.get("archive_count", 0),
        },
    )
    report = train()
    _write(
        "complete_research_only_not_promoted",
        details={
            "run_id": report.get("run_id"),
            "source_rows": report.get("source_rows", 0),
            "oos_rows": report.get("time_split", {}).get("oos_rows", 0),
        },
    )
    return {
        "status": "complete_research_only_not_promoted",
        "run_id": report.get("run_id"),
        "source_rows": report.get("source_rows", 0),
        "oos_rows": report.get("time_split", {}).get("oos_rows", 0),
    }


if __name__ == "__main__":
    try:
        print(json.dumps(run(), indent=2))
    except Exception as exc:
        _write(f"failed:{type(exc).__name__}")
        print(json.dumps({"status": "failed", "error_type": type(exc).__name__}))
        raise
