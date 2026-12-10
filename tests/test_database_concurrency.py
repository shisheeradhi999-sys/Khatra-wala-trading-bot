import asyncio

import pytest
from sqlalchemy import text

from haise_hunter.database import create_database_engine


@pytest.mark.asyncio
async def test_sqlite_busy_timeout_serializes_concurrent_writers(tmp_path) -> None:
    database_path = (tmp_path / "concurrent-writers.db").as_posix()
    engine = create_database_engine(f"sqlite+aiosqlite:///{database_path}")
    async with engine.begin() as connection:
        await connection.execute(text("CREATE TABLE values_seen (value INTEGER PRIMARY KEY)"))

    async with engine.connect() as connection:
        busy_timeout = await connection.scalar(text("PRAGMA busy_timeout"))
        foreign_keys = await connection.scalar(text("PRAGMA foreign_keys"))
    assert busy_timeout == 30_000
    assert foreign_keys == 1

    async with engine.connect() as first_writer:
        await first_writer.exec_driver_sql("BEGIN IMMEDIATE")
        await first_writer.execute(text("INSERT INTO values_seen (value) VALUES (1)"))

        async def second_writer() -> None:
            async with engine.begin() as connection:
                await connection.execute(text("INSERT INTO values_seen (value) VALUES (2)"))

        pending_write = asyncio.create_task(second_writer())
        await asyncio.sleep(0.2)
        await first_writer.commit()
        await asyncio.wait_for(pending_write, timeout=5)

    async with engine.connect() as connection:
        values = (
            (await connection.execute(text("SELECT value FROM values_seen ORDER BY value")))
            .scalars()
            .all()
        )
    assert values == [1, 2]
    await engine.dispose()
