"""Small path and disk guards shared by isolated ML command-line processes."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIN_FREE_BYTES = 50 * 1024**3
RESEARCH_SCRATCH_BYTES = 8 * 1024**3
MAX_PROJECT_BYTES = 100 * 1024**3
MIN_AVAILABLE_RAM_BYTES = 2 * 1024**3


def free_bytes(path: str | Path) -> int:
    target = Path(path)
    while not target.exists() and target != target.parent:
        target = target.parent
    return shutil.disk_usage(target).free


def project_bytes(path: str | Path = ROOT) -> int:
    """Return project footprint without reading file contents or following links."""
    root = Path(path).resolve()
    total = 0
    pending = [root]
    while pending:
        current = pending.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    try:
                        if entry.is_symlink():
                            continue
                        if entry.is_dir(follow_symlinks=False):
                            pending.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            total += entry.stat(follow_symlinks=False).st_size
                    except OSError:
                        continue
        except OSError:
            continue
    return total


def available_ram_bytes() -> int | None:
    """Read available memory when the optional, cross-platform psutil is installed."""
    try:
        import psutil

        return int(psutil.virtual_memory().available)
    except (ImportError, OSError, AttributeError):
        return None


def can_start_research(
    path: str | Path,
    available: int | None = None,
    available_ram: int | None = None,
    footprint: int | None = None,
) -> bool:
    free = free_bytes(path) if available is None else available
    ram = available_ram_bytes() if available_ram is None else available_ram
    size = project_bytes(ROOT) if footprint is None else footprint
    return (
        free >= MIN_FREE_BYTES + RESEARCH_SCRATCH_BYTES
        and size + RESEARCH_SCRATCH_BYTES <= MAX_PROJECT_BYTES
        and ram is not None
        and ram >= MIN_AVAILABLE_RAM_BYTES
    )


def resource_status(
    path: str | Path = ROOT,
    *,
    available: int | None = None,
    available_ram: int | None = None,
    footprint: int | None = None,
) -> dict[str, int | bool | list[str]]:
    free = free_bytes(path) if available is None else available
    ram = available_ram_bytes() if available_ram is None else available_ram
    size = project_bytes(ROOT) if footprint is None else footprint
    blocked = []
    if free < MIN_FREE_BYTES + RESEARCH_SCRATCH_BYTES:
        blocked.append("insufficient_free_disk")
    if size + RESEARCH_SCRATCH_BYTES > MAX_PROJECT_BYTES:
        blocked.append("project_storage_cap")
    if ram is None:
        blocked.append("available_ram_unverified")
    elif ram < MIN_AVAILABLE_RAM_BYTES:
        blocked.append("insufficient_available_ram")
    return {
        "disk_free_bytes": free,
        "project_bytes": size,
        "available_ram_bytes": ram or 0,
        "minimum_free_disk_bytes": MIN_FREE_BYTES,
        "reserved_scratch_bytes": RESEARCH_SCRATCH_BYTES,
        "maximum_project_bytes": MAX_PROJECT_BYTES,
        "minimum_available_ram_bytes": MIN_AVAILABLE_RAM_BYTES,
        "research_allowed": not blocked,
        "blocked_reasons": blocked,
    }


def can_download(
    path: str | Path,
    download_bytes: int,
    available: int | None = None,
    footprint: int | None = None,
) -> bool:
    if download_bytes < 0:
        return False
    free = free_bytes(path) if available is None else available
    size = project_bytes(ROOT) if footprint is None else footprint
    return free >= MIN_FREE_BYTES + download_bytes and size + download_bytes <= MAX_PROJECT_BYTES


def research_database_path() -> Path:
    configured = os.environ.get("HAISE_ML_DATABASE_PATH")
    return Path(configured).expanduser().resolve() if configured else (ROOT / "haise.db").resolve()
