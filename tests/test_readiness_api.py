from __future__ import annotations

import asyncio
from types import SimpleNamespace

from haise_hunter.api import operational_readiness


class _ReadinessSession:
    def __init__(self) -> None:
        self.queries: list[str] = []

    def get_bind(self) -> SimpleNamespace:
        return SimpleNamespace(dialect=SimpleNamespace(name="sqlite"))

    async def scalar(self, statement: object) -> int:
        query = str(statement)
        self.queries.append(query)
        return 1 if query == "SELECT 1" else 0


def test_readiness_avoids_full_file_and_research_table_scans() -> None:
    session = _ReadinessSession()

    report = asyncio.run(operational_readiness(session))

    assert "PRAGMA quick_check" not in session.queries
    assert not any("shadow_research" in query for query in session.queries)
    assert report["runtime_evidence"]["database_reachable"] is True
    assert report["runtime_evidence"]["forward_strategy_evaluations"] is None
    assert report["runtime_evidence"]["research_horizon_records"] is None
    data_integrity = next(item for item in report["items"] if item["name"] == "Data integrity")
    assert data_integrity["status"] == "INSUFFICIENT EVIDENCE"
    assert "full-file integrity was not scanned" in data_integrity["evidence"]
