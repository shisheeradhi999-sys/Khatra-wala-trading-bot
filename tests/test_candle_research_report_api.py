from __future__ import annotations

import json

import pytest


@pytest.mark.asyncio
async def test_candle_replay_api_returns_persisted_historical_report(tmp_path, monkeypatch) -> None:
    from haise_hunter import api

    monkeypatch.setattr(api, "_project_root", tmp_path)
    report_path = (
        tmp_path
        / "outputs"
        / "ml_lab"
        / "technical_research"
        / "pumpfun_v2_1m_candle_rules_v2.json"
    )
    report_path.parent.mkdir(parents=True)
    report_path.write_text(
        json.dumps({"status": "completed_exploratory_mark_research", "results": {}}),
        encoding="utf-8",
    )

    result = await api.research_candle_replay()

    assert result["status"] == "report_available"
    assert result["historical_only"] is True
    assert result["execution_eligible"] is False
    assert result["report"]["results"] == {}


@pytest.mark.asyncio
async def test_candle_replay_api_reports_not_run_without_creating_files(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    monkeypatch.setattr(api, "_project_root", tmp_path)

    result = await api.research_candle_replay()

    assert result["status"] == "not_run"
    assert result["historical_only"] is True
    assert result["execution_eligible"] is False
    assert not list(tmp_path.rglob("*.json"))
