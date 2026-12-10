"""Resolve the effective database URL and anchor relative SQLite files."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from pathlib import Path

from dotenv import dotenv_values
from sqlalchemy.engine import URL, make_url


@dataclass(frozen=True)
class DatabaseConfiguration:
    source: str
    url: str
    driver: str
    database_path: str | None


def resolve_database_configuration(
    project_root: Path, *, process_environment: Mapping[str, str] | None = None
) -> DatabaseConfiguration:
    root = project_root.expanduser().resolve()
    environment = os.environ if process_environment is None else process_environment
    values = dotenv_values(root / ".env", encoding="utf-8")

    if "DATABASE_URL" in environment:
        raw_url = environment["DATABASE_URL"]
        source = "process"
    elif values.get("DATABASE_URL") is not None:
        raw_url = str(values["DATABASE_URL"])
        source = "dotenv"
    else:
        raw_url = URL.create(
            "sqlite+aiosqlite", database=(root / "haise.db").as_posix()
        ).render_as_string(hide_password=False)
        source = "default"

    if not isinstance(raw_url, str) or not raw_url.strip():
        raise ValueError("DATABASE_URL is empty")

    url = make_url(raw_url.strip())
    database_path: Path | None = None
    if url.drivername.startswith("sqlite"):
        if url.database in (None, ":memory:"):
            raise ValueError("persistent SQLite path required")
        database_path = Path(url.database).expanduser()
        if not database_path.is_absolute():
            database_path = root / database_path
        database_path = database_path.resolve()
        url = url.set(database=str(database_path))

    return DatabaseConfiguration(
        source=source,
        url=url.render_as_string(hide_password=False),
        driver=url.drivername,
        database_path=str(database_path) if database_path is not None else None,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--include-url", action="store_true", help=argparse.SUPPRESS)
    arguments = parser.parse_args()
    try:
        result = resolve_database_configuration(arguments.root)
    except Exception as exc:
        sys.stderr.write(f"database configuration resolution failed ({type(exc).__name__})\n")
        return 2
    output = asdict(result)
    if not arguments.include_url:
        output.pop("url")
    sys.stdout.write(json.dumps(output, separators=(",", ":")) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
