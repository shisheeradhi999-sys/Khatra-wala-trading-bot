import json

import pytest

from haise_hunter.database import (
    DatabaseAlreadyInUseError,
    DatabaseInstanceLock,
    database_file_identity,
)


def test_sqlite_instance_lock_rejects_a_second_owner_and_releases(tmp_path) -> None:
    database_path = tmp_path / "instance.db"
    first = DatabaseInstanceLock(database_path)
    second = DatabaseInstanceLock(database_path)

    first.acquire(instance_id="first", project_fingerprint="project")
    assert first.held is True
    with pytest.raises(DatabaseAlreadyInUseError, match="already locked"):
        second.acquire(instance_id="second", project_fingerprint="project")

    first.release()
    with first.lock_path.open("rb") as handle:
        metadata = json.loads(handle.read().decode("utf-8"))
    assert metadata["instance_id"] == "first"
    assert metadata["project_fingerprint"] == "project"
    second.acquire(instance_id="second", project_fingerprint="project")
    assert second.held is True
    second.release()
    assert first.held is False
    assert second.held is False


def test_database_file_identity_reports_exact_sqlite_path_without_mutating_it(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import database

    database_path = tmp_path / "existing.db"
    database_path.write_bytes(b"sqlite-test-file")
    original_mtime = database_path.stat().st_mtime_ns
    monkeypatch.setattr(
        database.settings,
        "database_url",
        f"sqlite+aiosqlite:///{database_path.as_posix()}",
    )

    identity = database_file_identity()

    assert identity["exists"] is True
    assert identity["path"] == str(database_path.resolve())
    assert identity["file_identity"]["size_bytes"] == len(b"sqlite-test-file")
    assert database_path.stat().st_mtime_ns == original_mtime
