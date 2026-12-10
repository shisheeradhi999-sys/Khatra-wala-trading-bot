from pathlib import Path

from sqlalchemy.engine import make_url

from haise_hunter.database_config import resolve_database_configuration


def test_database_default_is_absolute_and_project_anchored(tmp_path: Path) -> None:
    configuration = resolve_database_configuration(tmp_path, process_environment={})

    assert configuration.source == "default"
    assert configuration.driver == "sqlite+aiosqlite"
    assert configuration.database_path == str((tmp_path / "haise.db").resolve())
    assert Path(make_url(configuration.url).database) == (tmp_path / "haise.db").resolve()


def test_process_database_url_precedes_dotenv_and_relative_path_anchors_to_project(
    tmp_path: Path,
) -> None:
    (tmp_path / ".env").write_text(
        "DATABASE_URL=sqlite+aiosqlite:///dotenv.sqlite3\n", encoding="utf-8"
    )

    configuration = resolve_database_configuration(
        tmp_path,
        process_environment={"DATABASE_URL": "sqlite+aiosqlite:///process.sqlite3"},
    )

    assert configuration.source == "process"
    assert configuration.database_path == str((tmp_path / "process.sqlite3").resolve())


def test_dotenv_database_url_is_selected_when_process_environment_is_unset(
    tmp_path: Path,
) -> None:
    (tmp_path / ".env").write_text(
        "DATABASE_URL=sqlite+aiosqlite:///configured.sqlite3\n", encoding="utf-8"
    )

    configuration = resolve_database_configuration(tmp_path, process_environment={})

    assert configuration.source == "dotenv"
    assert configuration.database_path == str((tmp_path / "configured.sqlite3").resolve())


def test_memory_database_is_rejected_for_application_runtime(tmp_path: Path) -> None:
    import pytest

    with pytest.raises(ValueError, match="persistent SQLite path required"):
        resolve_database_configuration(
            tmp_path,
            process_environment={"DATABASE_URL": "sqlite+aiosqlite:///:memory:"},
        )
