"""Create and restore SQLite backups through SQLite's online backup API."""

from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path
from urllib.parse import quote

from sqlalchemy.engine import make_url

from haise_hunter.config import get_settings


def backup_database(source_path: Path, destination_path: Path) -> None:
    _copy_database(source_path, destination_path)


def restore_database(backup_path: Path, destination_path: Path) -> None:
    _copy_database(backup_path, destination_path)


def inspect_database_files(root: Path) -> list[dict[str, object]]:
    """Read-only inventory for the configured database and project-owned SQLite files."""
    root = root.expanduser().resolve()
    configured_url = make_url(get_settings().database_url)
    configured_path = None
    if configured_url.drivername.startswith("sqlite") and configured_url.database not in (
        None,
        ":memory:",
    ):
        configured_path = Path(configured_url.database).expanduser()
        if not configured_path.is_absolute():
            configured_path = root / configured_path
        configured_path = configured_path.resolve()

    candidates: set[Path] = set()
    for base in (root, root / ".runtime", root / "work", root / "backups"):
        if not base.exists():
            continue
        for path in base.rglob("*"):
            if any(part in {".venv", ".git", "__pycache__"} for part in path.parts):
                continue
            if path.is_file() and path.suffix.lower() in {".db", ".sqlite", ".sqlite3"}:
                candidates.add(path.resolve())

    inventory: list[dict[str, object]] = []
    for path in sorted(candidates):
        stat = path.stat()
        item: dict[str, object] = {
            "path": str(path),
            "configured_candidate": path == configured_path,
            "file_identity": {
                "device": stat.st_dev,
                "inode": stat.st_ino,
                "size_bytes": stat.st_size,
                "modified_ns": stat.st_mtime_ns,
            },
            "integrity": None,
            "position_count": None,
        }
        source_uri = f"file:{quote(path.as_posix(), safe='/:')}?mode=ro"
        try:
            with sqlite3.connect(source_uri, uri=True, timeout=2) as database:
                tables = {
                    row[0]
                    for row in database.execute("SELECT name FROM sqlite_master WHERE type='table'")
                }
                item["position_count"] = (
                    database.execute("SELECT COUNT(*) FROM positions").fetchone()[0]
                    if "positions" in tables
                    else None
                )
                item["integrity"] = database.execute("PRAGMA quick_check").fetchone()[0]
        except sqlite3.Error as exc:
            item["inspection_error"] = type(exc).__name__
        inventory.append(item)
    return inventory


def _copy_database(source_path: Path, destination_path: Path) -> None:
    source = source_path.expanduser().resolve(strict=True)
    destination = destination_path.expanduser().resolve()
    if source == destination:
        raise ValueError("source and destination must be different files")
    if destination.exists():
        raise FileExistsError(f"refusing to overwrite existing destination: {destination}")
    if not destination.parent.is_dir():
        raise FileNotFoundError(f"destination directory does not exist: {destination.parent}")

    source_uri = f"file:{quote(source.as_posix(), safe='/:')}?mode=ro"
    created = False
    try:
        with sqlite3.connect(source_uri, uri=True) as source_db:
            with sqlite3.connect(destination) as destination_db:
                created = True
                source_db.backup(destination_db)
                result = destination_db.execute("PRAGMA integrity_check").fetchone()
                if result != ("ok",):
                    raise sqlite3.DatabaseError(f"SQLite integrity check failed: {result}")
    except Exception:
        if created and destination.exists():
            destination.unlink()
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="operation", required=True)
    for operation in ("backup", "restore"):
        command = subparsers.add_parser(operation)
        command.add_argument("source", type=Path)
        command.add_argument("destination", type=Path)
    inspect = subparsers.add_parser("inspect", help="read-only inventory of project SQLite files")
    inspect.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    if args.operation == "inspect":
        print(json.dumps(inspect_database_files(args.root), indent=2))
        return
    if args.operation == "backup":
        backup_database(args.source, args.destination)
    else:
        restore_database(args.source, args.destination)
    print(f"{args.operation} complete: {args.destination.resolve()}")


if __name__ == "__main__":
    main()
