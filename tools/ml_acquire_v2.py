"""Acquire a pinned, bounded Pumpfun V2 research slice from Hugging Face.

Raw downloads stay in the ML lab, separate from production SQLite. The default
selection is the available Oct 1–8, 2026 create and trade shards; it does not
download the 363 GB dataset wholesale.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

try:
    from .ml_support import ROOT, can_download, free_bytes, project_bytes
except ImportError:  # Executed as a script from tools/ on Windows.
    from ml_support import ROOT, can_download, free_bytes, project_bytes

LAB = ROOT / "outputs/ml_lab"
RAW = LAB / "raw/pumpfun_v2"
REPO = "Slinky21/Pumpfun_v2_dataset"
REVISION = "c4ee64e1e85ef2db1d2272f6fbaab76136175d94"
LICENSE = "CC-BY-4.0"
ATTRIBUTION = "Data provided by Slink21. Pumpfun Solana Dataset (2026)."
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"
TREE_PREFIX = "p01_2026-08_to_2026-11/2026-10_d01-12"
FILE_DATE = re.compile(r"^(create|trade)_(\d{8})T\d{6}\.parquet$")
CHUNK_BYTES = 8 * 1024 * 1024


def select_shards(items: Sequence[dict], start: str, end: str) -> list[dict]:
    selected = []
    for item in items:
        match = FILE_DATE.fullmatch(Path(item.get("path", "")).name)
        if not match or not start <= match.group(2) <= end:
            continue
        lfs = item.get("lfs")
        if not isinstance(lfs, dict) or not re.fullmatch(r"[0-9a-f]{64}", str(lfs.get("oid", ""))):
            continue
        size = item.get("size")
        if not isinstance(size, int) or size <= 0:
            continue
        selected.append({**item, "kind": match.group(1), "sha256": lfs["oid"]})
    return sorted(selected, key=lambda x: x["path"])


def _get_json(url: str) -> list[dict]:
    request = Request(url, headers={"User-Agent": "haise-research/1.0"})
    with urlopen(request, timeout=45) as response:
        value = json.load(response)
    if not isinstance(value, list):
        raise RuntimeError("Hugging Face returned an unexpected dataset file listing")
    return value


def _digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _write_manifest(records: list[dict]) -> None:
    path = LAB / "pumpfun_v2_sources.json"
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(records, indent=2), encoding="utf-8")
    temp.replace(path)


def _download_one(item: dict) -> dict:
    relative = item["path"]
    target = RAW / item["kind"] / Path(relative).name
    target.parent.mkdir(parents=True, exist_ok=True)
    expected_size = int(item["size"])
    expected_digest = item["sha256"]
    if target.exists():
        if target.stat().st_size != expected_size or _digest(target) != expected_digest:
            raise RuntimeError(f"Existing research source failed integrity check: {target.name}")
    else:
        part = target.with_suffix(target.suffix + ".part")
        current = part.stat().st_size if part.exists() else 0
        if current > expected_size:
            raise RuntimeError(f"Partial download is larger than its source: {part.name}")
        if current == expected_size:
            if _digest(part) != expected_digest:
                raise RuntimeError(
                    f"Completed partial download failed integrity check: {part.name}"
                )
        else:
            url_path = quote(relative, safe="/")
            url = f"https://huggingface.co/datasets/{REPO}/resolve/{REVISION}/{url_path}"
            headers = {"User-Agent": "haise-research/1.0"}
            if current:
                headers["Range"] = f"bytes={current}-"
            request = Request(url, headers=headers)
            digest = hashlib.sha256()
            if current:
                with part.open("rb") as prefix:
                    while chunk := prefix.read(CHUNK_BYTES):
                        digest.update(chunk)
            try:
                with urlopen(request, timeout=60) as response:
                    append = current > 0 and response.status == 206
                    if current and not append:
                        current = 0
                        digest = hashlib.sha256()
                    mode = "ab" if append else "wb"
                    received = current
                    with part.open(mode) as output:
                        while chunk := response.read(CHUNK_BYTES):
                            output.write(chunk)
                            digest.update(chunk)
                            received += len(chunk)
                    if received != expected_size:
                        raise RuntimeError(
                            f"Incomplete shard {target.name}: {received} of {expected_size} bytes"
                        )
                    if digest.hexdigest() != expected_digest:
                        raise RuntimeError(f"SHA-256 mismatch for {target.name}")
            except (HTTPError, URLError, TimeoutError) as exc:
                raise RuntimeError(
                    f"Public dataset request failed for {target.name}: {type(exc).__name__}"
                ) from exc
        part.replace(target)
    return {
        "repo": REPO,
        "revision": REVISION,
        "file": relative,
        "local_file": str(target.relative_to(ROOT)),
        "bytes": expected_size,
        "sha256": expected_digest,
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "license_url": LICENSE_URL,
        "verified_at": datetime.now(UTC).isoformat(),
    }


def acquire(start: str = "20261001", end: str = "20261008", dry_run: bool = False) -> dict:
    if not re.fullmatch(r"20\d{6}", start) or not re.fullmatch(r"20\d{6}", end) or start > end:
        raise ValueError("Dates must use YYYYMMDD with the start no later than the end")
    base = f"https://huggingface.co/api/datasets/{REPO}/tree/{REVISION}/{TREE_PREFIX}"
    listing = []
    for topic in ("create", "trade"):
        listing.extend(_get_json(f"{base}/{topic}?expand=true"))
    selected = select_shards(listing, start, end)
    kinds = {item["kind"] for item in selected}
    if not selected or kinds != {"create", "trade"}:
        raise RuntimeError("The pinned source did not return both create and trade Parquet shards")
    total = sum(int(item["size"]) for item in selected)
    missing = sum(
        int(item["size"])
        for item in selected
        if not (RAW / item["kind"] / Path(item["path"]).name).exists()
    )
    footprint = project_bytes(ROOT)
    free = free_bytes(RAW)
    if not can_download(RAW, missing, available=free, footprint=footprint):
        raise RuntimeError(
            "Download paused by storage policy: retain 50 GiB free and keep the project below 100 GiB"
        )
    plan = {
        "repo": REPO,
        "revision": REVISION,
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "selected_files": len(selected),
        "selected_bytes": total,
        "missing_bytes": missing,
        "project_bytes_before": footprint,
        "disk_free_before": free,
        "dates": [start, end],
    }
    if dry_run:
        return plan

    existing_path = LAB / "pumpfun_v2_sources.json"
    prior = json.loads(existing_path.read_text("utf-8")) if existing_path.exists() else []
    by_path = {row["file"]: row for row in prior if row.get("repo") == REPO}
    for item in selected:
        record = _download_one(item)
        by_path[record["file"]] = record
        _write_manifest(list(by_path.values()))
        print(f"verified {record['file']} ({record['bytes']:,} bytes)", flush=True)
    plan["verified_files"] = len(selected)
    plan["project_bytes_after"] = project_bytes(ROOT)
    plan["disk_free_after"] = free_bytes(RAW)
    plan["manifest"] = str((LAB / "pumpfun_v2_sources.json").relative_to(ROOT))
    plan["completed_at"] = datetime.now(UTC).isoformat()
    plan["elapsed_seconds"] = round(time.monotonic() - _START, 1)
    return plan


_START = time.monotonic()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-date", default="20261001", help="Inclusive YYYYMMDD")
    parser.add_argument("--through-date", default="20261008", help="Inclusive YYYYMMDD")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    print(json.dumps(acquire(args.from_date, args.through_date, args.dry_run), indent=2))
