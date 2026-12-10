"""Canonical paths shared by the service and offline ML refresh subprocesses."""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def research_database_path() -> Path:
    """Resolve the instance DB path without reading or logging any credentials."""
    configured = os.environ.get("HAISE_ML_DATABASE_PATH")
    if configured:
        return Path(configured).expanduser().resolve()
    return (PROJECT_ROOT / "haise.db").resolve()
