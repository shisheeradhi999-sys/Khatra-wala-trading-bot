import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from haise_hunter.config import get_settings
from haise_hunter.migrations import (
    v0002_position_strategy_id,
    v0003_position_management_evidence,
    v0004_wallet_watchlist_state,
    v0005_shadow_research,
    v0006_shadow_liquidity_change,
    v0007_shadow_research_quality,
    v0008_shadow_cost_v3,
    v0009_anchor_provenance,
    v0010_research_price_provenance,
    v0011_research_portfolios,
    v0012_dashboard_query_indexes,
    v0013_token_event_times,
    v0014_wallet_discovery,
    v0015_shadow_research_sampling_index,
)
from haise_hunter.models import Base

settings = get_settings()


def create_database_engine(database_url: str):
    """Create a pooled engine with safe SQLite lock waiting and foreign keys."""
    from sqlalchemy.engine import make_url

    url = make_url(database_url)
    connect_args = {"timeout": 30.0} if url.drivername.startswith("sqlite") else {}
    database_engine = create_async_engine(
        database_url,
        pool_pre_ping=True,
        connect_args=connect_args,
    )
    if url.drivername.startswith("sqlite"):

        @event.listens_for(database_engine.sync_engine, "connect")
        def _configure_sqlite_connection(dbapi_connection, _connection_record) -> None:
            cursor = dbapi_connection.cursor()
            try:
                cursor.execute("PRAGMA busy_timeout=30000")
                cursor.execute("PRAGMA foreign_keys=ON")
            finally:
                cursor.close()

    return database_engine


engine = create_database_engine(settings.database_url)
SessionFactory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


class DatabaseAlreadyInUseError(RuntimeError):
    """Raised when another HAISE process holds the same SQLite database lock."""


class DatabaseInstanceLock:
    """Cross-process advisory lock tied to one absolute SQLite database path."""

    def __init__(self, database_path: Path) -> None:
        self.database_path = database_path.resolve()
        self.lock_path = self.database_path.with_name(f".{self.database_path.name}.haise.lock")
        self._file: Any = None

    def acquire(self, *, instance_id: str, project_fingerprint: str) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        file_handle = self.lock_path.open("a+b")
        try:
            file_handle.seek(0, os.SEEK_END)
            if file_handle.tell() == 0:
                file_handle.write(b" ")
                file_handle.flush()
            file_handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(file_handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(file_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            owner_data = ""
            try:
                file_handle.seek(0)
                owner_data = file_handle.read(2048).decode("utf-8", errors="replace").strip()
            except OSError:
                # Windows can deny reads through a second handle while another
                # process holds the byte-range lock; report an unknown owner.
                pass
            file_handle.close()
            owner_pid = None
            try:
                owner_pid = json.loads(owner_data).get("pid")
            except (json.JSONDecodeError, AttributeError):
                pass
            raise DatabaseAlreadyInUseError(
                "SQLite database is already locked by another HAISE instance "
                f"(recorded pid={owner_pid or 'unknown'}); database={self.database_path}"
            ) from exc

        metadata = {
            "pid": os.getpid(),
            "instance_id": instance_id,
            "project_fingerprint": project_fingerprint,
            "acquired_at": datetime.now(UTC).isoformat(),
        }
        file_handle.seek(0)
        file_handle.truncate()
        file_handle.write(json.dumps(metadata, separators=(",", ":")).encode("utf-8"))
        file_handle.flush()
        os.fsync(file_handle.fileno())
        self._file = file_handle

    @property
    def held(self) -> bool:
        return self._file is not None

    def release(self) -> None:
        file_handle = self._file
        self._file = None
        if file_handle is None:
            return
        try:
            file_handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(file_handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(file_handle.fileno(), fcntl.LOCK_UN)
        finally:
            file_handle.close()


def sqlite_database_path(database_url: str) -> Path | None:
    """Resolve the configured SQLite database path without exposing URL credentials."""
    from sqlalchemy.engine import make_url

    url = make_url(database_url)
    if not url.drivername.startswith("sqlite") or not url.database or url.database == ":memory:":
        return None
    path = Path(url.database).expanduser()
    return path.resolve() if path.is_absolute() else (Path.cwd() / path).resolve()


database_instance_lock = (
    DatabaseInstanceLock(path) if (path := sqlite_database_path(settings.database_url)) else None
)


def database_file_identity() -> dict[str, Any]:
    from sqlalchemy.engine import make_url

    url = make_url(settings.database_url)
    if not url.drivername.startswith("sqlite"):
        return {
            "driver": url.drivername,
            "database_name": url.database,
            "path": None,
            "file_identity": None,
            "exists": None,
        }
    path = sqlite_database_path(settings.database_url)
    if path is None:
        return {
            "driver": url.drivername,
            "database_name": ":memory:",
            "path": None,
            "file_identity": None,
            "exists": True,
        }
    try:
        stat = path.stat()
    except OSError:
        return {
            "driver": url.drivername,
            "database_name": path.name,
            "path": str(path),
            "file_identity": None,
            "exists": False,
        }
    return {
        "driver": url.drivername,
        "database_name": path.name,
        "path": str(path),
        "file_identity": {
            "device": stat.st_dev,
            "inode": stat.st_ino,
            "size_bytes": stat.st_size,
            "modified_ns": stat.st_mtime_ns,
        },
        "exists": path.is_file(),
    }


async def initialize_database() -> None:
    if engine.dialect.name == "sqlite":
        async with engine.connect() as connection:
            await connection.exec_driver_sql("PRAGMA journal_mode=WAL")
            await connection.exec_driver_sql("PRAGMA synchronous=NORMAL")
            await connection.exec_driver_sql("PRAGMA busy_timeout=30000")
            await connection.commit()
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
        await connection.execute(
            text(
                "CREATE TABLE IF NOT EXISTS schema_migrations "
                "(revision VARCHAR(128) PRIMARY KEY, applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)"
            )
        )
        applied = {
            row[0]
            for row in await connection.execute(text("SELECT revision FROM schema_migrations"))
        }
        if v0002_position_strategy_id.revision not in applied:
            await connection.run_sync(v0002_position_strategy_id.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0002_position_strategy_id.revision},
            )
        if v0003_position_management_evidence.revision not in applied:
            await connection.run_sync(v0003_position_management_evidence.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0003_position_management_evidence.revision},
            )
        if v0004_wallet_watchlist_state.revision not in applied:
            await connection.run_sync(v0004_wallet_watchlist_state.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0004_wallet_watchlist_state.revision},
            )
        if v0005_shadow_research.revision not in applied:
            await connection.run_sync(v0005_shadow_research.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0005_shadow_research.revision},
            )
            applied.add(v0005_shadow_research.revision)
        if v0006_shadow_liquidity_change.revision not in applied:
            await connection.run_sync(v0006_shadow_liquidity_change.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0006_shadow_liquidity_change.revision},
            )
            applied.add(v0006_shadow_liquidity_change.revision)
        if v0007_shadow_research_quality.revision not in applied:
            await connection.run_sync(v0007_shadow_research_quality.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0007_shadow_research_quality.revision},
            )
            applied.add(v0007_shadow_research_quality.revision)
        if v0008_shadow_cost_v3.revision not in applied:
            await connection.run_sync(v0008_shadow_cost_v3.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0008_shadow_cost_v3.revision},
            )
            applied.add(v0008_shadow_cost_v3.revision)
        if v0009_anchor_provenance.revision not in applied:
            await connection.run_sync(v0009_anchor_provenance.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0009_anchor_provenance.revision},
            )
            applied.add(v0009_anchor_provenance.revision)
        if v0010_research_price_provenance.revision not in applied:
            await connection.run_sync(v0010_research_price_provenance.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0010_research_price_provenance.revision},
            )
            applied.add(v0010_research_price_provenance.revision)
        if v0011_research_portfolios.revision not in applied:
            await connection.run_sync(v0011_research_portfolios.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0011_research_portfolios.revision},
            )
            applied.add(v0011_research_portfolios.revision)
        if v0012_dashboard_query_indexes.revision not in applied:
            await connection.run_sync(v0012_dashboard_query_indexes.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0012_dashboard_query_indexes.revision},
            )
            applied.add(v0012_dashboard_query_indexes.revision)
        if v0013_token_event_times.revision not in applied:
            await connection.run_sync(v0013_token_event_times.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0013_token_event_times.revision},
            )
            applied.add(v0013_token_event_times.revision)
        if v0014_wallet_discovery.revision not in applied:
            await connection.run_sync(v0014_wallet_discovery.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0014_wallet_discovery.revision},
            )
            applied.add(v0014_wallet_discovery.revision)
        if v0015_shadow_research_sampling_index.revision not in applied:
            await connection.run_sync(v0015_shadow_research_sampling_index.upgrade)
            await connection.execute(
                text("INSERT INTO schema_migrations (revision) VALUES (:revision)"),
                {"revision": v0015_shadow_research_sampling_index.revision},
            )
            applied.add(v0015_shadow_research_sampling_index.revision)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionFactory() as session:
        yield session


async def close_database() -> None:
    await engine.dispose()
