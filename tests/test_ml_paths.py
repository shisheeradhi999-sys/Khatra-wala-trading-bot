from haise_hunter.ml_paths import PROJECT_ROOT, research_database_path


def test_research_db_defaults_to_existing_project_database(monkeypatch):
    monkeypatch.delenv("HAISE_ML_DATABASE_PATH", raising=False)
    assert research_database_path() == (PROJECT_ROOT / "haise.db").resolve()


def test_research_db_can_point_to_persistent_cloud_volume(monkeypatch, tmp_path):
    path = tmp_path / "persistent" / "haise.db"
    monkeypatch.setenv("HAISE_ML_DATABASE_PATH", str(path))
    assert research_database_path() == path.resolve()
