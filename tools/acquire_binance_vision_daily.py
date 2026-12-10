"""Acquire a bounded, checksummed Binance Vision daily-spot research slice.

Binance Vision terms restrict these datasets and derivatives to non-commercial
use. This downloader keeps the source data and model research isolated from
HAISE's serving and paper-trading decision paths.
"""

from __future__ import annotations

import csv
import hashlib
import json
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

try:
    from .ml_support import ROOT, can_start_research, resource_status
except ImportError:  # Run directly from tools/ on Windows.
    from ml_support import ROOT, can_start_research, resource_status

LAB = ROOT / "outputs" / "ml_lab"
RAW = LAB / "raw" / "binance_vision" / "spot" / "1d"
MANIFEST = LAB / "binance_vision_daily_manifest.json"
BASE = "https://data.binance.vision/data/spot/monthly/klines"
LICENSE = "CC-BY-NC-SA-4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by-nc-sa/4.0/"
TERMS_URL = "https://github.com/binance/binance-public-data/blob/master/TERMS_AND_CONDITIONS.md"
HEADER = [
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_asset_volume",
    "number_of_trades",
    "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume",
    "ignore",
]
MAX_PROJECT_BYTES = 100 * 1024**3
MIN_FREE_DISK_BYTES = 50 * 1024**3
MIN_RAM_BYTES = 2 * 1024**3


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_checksum(payload: bytes, archive_name: str) -> str:
    match = re.fullmatch(rb"\s*([0-9a-fA-F]{64})\s+(.+?)\s*", payload)
    if not match or Path(match.group(2).decode("utf-8")).name != archive_name:
        raise ValueError("Malformed or mismatched vendor SHA-256 checksum")
    return match.group(1).decode("ascii").lower()


def _timestamp_ms(value: int | str) -> int:
    """Spot archive timestamps changed from milliseconds to microseconds in 2025."""
    stamp = int(value)
    return stamp // 1000 if stamp >= 100_000_000_000_000 else stamp


def _month_pairs(end_month: date) -> list[tuple[int, int]]:
    months = []
    year, month = 2020, 1
    while (year, month) <= (end_month.year, end_month.month):
        months.append((year, month))
        month = 1 if month == 12 else month + 1
        if month == 1:
            year += 1
    return months


def _download_bytes(url: str, *, attempts: int = 4) -> bytes:
    error = None
    for attempt in range(attempts):
        try:
            request = Request(url, headers={"User-Agent": "HAISE-personal-research/1.0"})
            with urlopen(request, timeout=25) as response:
                return response.read()
        except HTTPError as exc:
            if exc.code == 404:
                raise
            error = exc
        except (TimeoutError, URLError, OSError) as exc:
            error = exc
        if attempt + 1 < attempts:
            time.sleep(0.5 * (2**attempt))
    raise RuntimeError(f"Archive request failed after {attempts} attempts: {type(error).__name__}")


def _archive_row_count(payload: bytes, expected_name: str) -> tuple[int, int, int]:
    import io

    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        bad = archive.testzip()
        if bad is not None:
            raise ValueError("Corrupt ZIP member")
        names = archive.namelist()
        if len(names) != 1 or names[0] != expected_name:
            raise ValueError("Unexpected CSV member in archive")
        with archive.open(names[0]) as stream:
            reader = csv.reader(io.TextIOWrapper(stream, encoding="utf-8", newline=""))
            first = next(reader, None)
            if first is None:
                raise ValueError("Empty daily kline file")
            if first != HEADER:
                # Binance monthly files use either the official header or
                # headerless rows; permit only a correctly shaped first row.
                if len(first) != len(HEADER):
                    raise ValueError("Unexpected daily kline schema")
                try:
                    int(first[0])
                except ValueError:
                    raise ValueError("Unknown daily kline header") from None
                rows = 1
                open_ms = _timestamp_ms(first[0])
                close_ms = _timestamp_ms(first[6])
                for row in reader:
                    if len(row) != len(HEADER):
                        raise ValueError("Daily kline row has unexpected width")
                    rows += 1
                    open_ms = min(open_ms, _timestamp_ms(row[0]))
                    close_ms = max(close_ms, _timestamp_ms(row[6]))
                return rows, open_ms, close_ms
            rows = 0
            open_ms = None
            close_ms = None
            for row in reader:
                if len(row) != len(HEADER):
                    raise ValueError("Daily kline row has unexpected width")
                rows += 1
                stamp = _timestamp_ms(row[0])
                end = _timestamp_ms(row[6])
                open_ms = stamp if open_ms is None else min(open_ms, stamp)
                close_ms = end if close_ms is None else max(close_ms, end)
            if rows == 0 or open_ms is None or close_ms is None:
                raise ValueError("Daily kline file has no observations")
            return rows, open_ms, close_ms


def _tasks(end_month: date) -> list[tuple[str, int, int]]:
    pairs = _month_pairs(end_month)
    result = []
    for symbol in ("BTCUSDT", "ETHUSDT"):
        result.extend((symbol, year, month) for year, month in pairs)
    # Binance's public spot history begins with its SOL/USDT listing in Aug 2020.
    result.extend(("SOLUSDT", year, month) for year, month in pairs if (year, month) >= (2020, 8))
    return result


def _fetch_one(task: tuple[str, int, int]) -> dict:
    symbol, year, month = task
    ym = f"{year:04d}-{month:02d}"
    name = f"{symbol}-1d-{ym}.zip"
    base = f"{BASE}/{symbol}/1d"
    archive_url = f"{base}/{name}"
    checksum_url = f"{archive_url}.CHECKSUM"
    destination = RAW / symbol / name
    checksum_path = destination.with_name(destination.name + ".CHECKSUM")
    destination.parent.mkdir(parents=True, exist_ok=True)

    # A cached archive is reused only after rechecking both its source checksum
    # and its internal CSV structure; partial files never count as complete.
    checksum_payload = _download_bytes(checksum_url)
    expected_sha = _parse_checksum(checksum_payload, name)
    cached_ok = destination.is_file() and checksum_path.is_file()
    if cached_ok:
        cached_ok = _sha256(destination) == expected_sha
    if cached_ok:
        payload = destination.read_bytes()
    else:
        payload = _download_bytes(archive_url)
        if hashlib.sha256(payload).hexdigest() != expected_sha:
            raise ValueError(f"Vendor checksum mismatch for {name}")
        temp = destination.with_suffix(destination.suffix + ".part")
        temp.write_bytes(payload)
        temp.replace(destination)
        checksum_path.write_bytes(checksum_payload)

    rows, first_ms, last_ms = _archive_row_count(payload, f"{symbol}-1d-{ym}.csv")
    return {
        "symbol": symbol,
        "month": ym,
        "archive": str(destination.relative_to(ROOT)).replace("\\", "/"),
        "url": archive_url,
        "sha256": expected_sha,
        "bytes": len(payload),
        "rows": rows,
        "first_open_utc": datetime.fromtimestamp(first_ms / 1000, UTC).isoformat(),
        "last_close_utc": datetime.fromtimestamp(last_ms / 1000, UTC).isoformat(),
        "cached_verified": cached_ok,
        "status": "verified",
    }


def acquire() -> dict:
    LAB.mkdir(parents=True, exist_ok=True)
    limits = resource_status(LAB)
    if not can_start_research(
        LAB,
        available=limits["disk_free_bytes"],
        available_ram=limits["available_ram_bytes"],
        footprint=limits["project_bytes"],
    ):
        raise RuntimeError(
            "Data acquisition paused by storage/RAM policy: " + ", ".join(limits["blocked_reasons"])
        )
    if (
        limits["disk_free_bytes"] < MIN_FREE_DISK_BYTES
        or limits["project_bytes"] >= MAX_PROJECT_BYTES
    ):
        raise RuntimeError(
            "Data acquisition paused by the 50 GiB free-space / 100 GiB project budget"
        )
    if limits["available_ram_bytes"] < MIN_RAM_BYTES:
        raise RuntimeError("Data acquisition paused: at least 2 GiB available RAM is required")

    now = datetime.now(UTC).date()
    end_month = date(now.year - 1, 12, 1) if now.month == 1 else date(now.year, now.month - 1, 1)
    tasks = _tasks(end_month)
    results: list[dict] = []
    failures = []
    with ThreadPoolExecutor(max_workers=4, thread_name_prefix="binance-vision") as pool:
        futures = {pool.submit(_fetch_one, task): task for task in tasks}
        for future in as_completed(futures):
            task = futures[future]
            try:
                results.append(future.result())
            except Exception as exc:  # Keep exact error text out of user-facing output.
                failures.append({"task": task, "error_type": type(exc).__name__})

    results.sort(key=lambda row: (row["symbol"], row["month"]))
    previous = {}
    if MANIFEST.is_file():
        try:
            previous = json.loads(MANIFEST.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            previous = {}
    manifest = {
        "created_at": datetime.now(UTC).isoformat(),
        "source": "Binance Vision public Spot daily klines",
        "source_repository": "https://github.com/binance/binance-public-data",
        "source_terms_url": TERMS_URL,
        "license": LICENSE,
        "license_url": LICENSE_URL,
        "license_restrictions": [
            "Non-commercial research and personal non-production historical backtesting only.",
            "Do not use these datasets or derived models for live execution, commercial automated order generation, or signal distribution.",
            "This source and its derivatives are kept outside HAISE serving and paper-order decision paths.",
        ],
        "coverage_requested": {
            "BTCUSDT": "2020-01 through last completed month",
            "ETHUSDT": "2020-01 through last completed month",
            "SOLUSDT": "2020-08 earliest verified Binance Vision spot month through last completed month",
            "interval": "1d",
        },
        "archives": results,
        "failures": failures,
        "source_checksum_algorithm": "SHA-256 per official .CHECKSUM file",
        "checksums_verified": sum(row["status"] == "verified" for row in results),
        "archive_count": len(results),
        "raw_bytes": sum(row["bytes"] for row in results),
        "daily_rows": sum(row["rows"] for row in results),
        "preserved_previous_manifest": previous.get("created_at"),
    }
    if failures:
        # Keep the last complete verified manifest intact. An unavailable
        # monthly archive is an acquisition attempt, not a replacement dataset.
        attempt = {
            "updated_at": datetime.now(UTC).isoformat(),
            "status": "incomplete_preserved_previous_manifest",
            "requested_archive_count": len(tasks),
            "verified_this_attempt": len(results),
            "failures": failures,
        }
        attempt_path = LAB / "binance_vision_last_attempt.json"
        temp_attempt = attempt_path.with_suffix(".tmp")
        temp_attempt.write_text(json.dumps(attempt, indent=2), encoding="utf-8")
        temp_attempt.replace(attempt_path)
        return manifest
    temp = MANIFEST.with_suffix(".tmp")
    temp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    temp.replace(MANIFEST)
    attempt_path = LAB / "binance_vision_last_attempt.json"
    attempt = {"updated_at": datetime.now(UTC).isoformat(), "status": "complete", "failures": []}
    temp_attempt = attempt_path.with_suffix(".tmp")
    temp_attempt.write_text(json.dumps(attempt, indent=2), encoding="utf-8")
    temp_attempt.replace(attempt_path)
    return manifest


if __name__ == "__main__":
    result = acquire()
    print(
        json.dumps(
            {
                key: result[key]
                for key in (
                    "created_at",
                    "coverage_requested",
                    "checksums_verified",
                    "archive_count",
                    "raw_bytes",
                    "daily_rows",
                    "failures",
                    "license",
                )
            },
            indent=2,
        )
    )
