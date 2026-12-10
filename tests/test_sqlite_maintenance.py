import sqlite3

import pytest

from haise_hunter.database_maintenance import backup_database, restore_database


def test_sqlite_backup_and_restore_preserve_committed_rows(tmp_path) -> None:
    source = tmp_path / "source.db"
    backup = tmp_path / "backup.db"
    restored = tmp_path / "restored.db"
    with sqlite3.connect(source) as connection:
        connection.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, value TEXT)")
        connection.execute("INSERT INTO events (value) VALUES ('committed')")

    backup_database(source, backup)
    restore_database(backup, restored)

    with sqlite3.connect(restored) as connection:
        assert connection.execute("SELECT value FROM events").fetchone() == ("committed",)
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def test_sqlite_backup_refuses_overwrite_and_same_path(tmp_path) -> None:
    source = tmp_path / "source.db"
    existing = tmp_path / "existing.db"
    with sqlite3.connect(source):
        pass
    with sqlite3.connect(existing):
        pass
    with pytest.raises(ValueError, match="different files"):
        backup_database(source, source)
    with pytest.raises(FileExistsError, match="overwrite"):
        backup_database(source, existing)


def test_sqlite_restore_refuses_existing_destination(tmp_path) -> None:
    source = tmp_path / "source.db"
    destination = tmp_path / "destination.db"
    with sqlite3.connect(source):
        pass
    with sqlite3.connect(destination):
        pass
    with pytest.raises(FileExistsError):
        restore_database(source, destination)
