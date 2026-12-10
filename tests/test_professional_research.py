from __future__ import annotations

import json

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.models import Base, SystemState
from haise_hunter.professional_research import (
    INITIAL_SOURCES,
    KNOWLEDGE_KEY,
    read_professional_knowledge,
    seed_professional_knowledge,
)


@pytest.mark.asyncio
async def test_professional_source_catalog_seeds_once_and_persists_without_overwriting(
    tmp_path,
) -> None:
    db = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'knowledge.db').as_posix()}")
    async with db.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(db, expire_on_commit=False)
    async with factory() as session:
        assert await seed_professional_knowledge(session) is True
        await session.commit()
    async with factory() as session:
        assert await seed_professional_knowledge(session) is False
        sources = await read_professional_knowledge(session)
        row = await session.get(SystemState, KNOWLEDGE_KEY)
    assert len(sources) == len(INITIAL_SOURCES)
    assert {source["author"] for source in sources} >= {
        "Steve Nison",
        "John Bollinger",
        "Larry Connors",
    }
    assert all(source.get("source_url", "").startswith("https://") for source in sources)
    assert all("assumptions_and_limitations" in source for source in sources)
    assert json.loads(row.value)[0]["id"] == "bollinger-band-rules"
    await db.dispose()


def test_research_workers_report_source_candle_and_wallet_evidence_without_inventing_it() -> None:
    from haise_hunter.research_workers import evaluate_research_workers

    report = evaluate_research_workers(
        {
            "professional_sources": INITIAL_SOURCES,
            "candle_observation_count": 0,
            "technical_summary_count": 0,
            "tracked_wallet_count": 4,
            "observed_wallet_trade_count": 0,
            "complete_wallet_trade_count": 0,
        }
    )
    workers = {item["id"]: item for item in report["workers"]}
    assert workers["professional_trader_researcher"]["state"] == "sources_persisted"
    assert workers["professional_trader_researcher"]["evidence"]["sources"] == len(INITIAL_SOURCES)
    assert workers["chart_analyst"]["state"] == "awaiting_eligible_dex_pools"
    assert workers["smart_money_analyst"]["state"] == "awaiting_public_wallet_history"
    assert workers["smart_money_analyst"]["evidence"]["tracked_public_wallets"] == 4
    assert workers["smart_money_analyst"]["evidence"]["records_with_complete_cost_fields"] == 0


def test_research_critic_preserves_small_positive_sol_expectancy() -> None:
    from haise_hunter.research_workers import evaluate_research_workers

    result = evaluate_research_workers(
        {
            "experiments": [
                {
                    "result": {
                        "out_of_sample": {
                            "closed_mark_trades": 100,
                            "net_expectancy_sol_per_closed_mark_trade": 0.0004,
                        }
                    }
                }
            ]
        }
    )
    critic = next(item for item in result["workers"] if item["id"] == "critic")
    assert critic["evidence"]["passes_initial_screen"] == 1
    review = critic["evidence"]["reviews"][0]
    assert review["profitability_qualification"] is False
    assert review["checks"]["matched_random_baseline"] == "unknown"
    assert review["checks"]["executable_exit_evidence"] == "unknown"


def test_adversarial_review_detects_baseline_underperformance_and_unknown_exits() -> None:
    from haise_hunter.research_workers import adversarial_review

    review = adversarial_review(
        {
            "point_in_time_audited": True,
            "out_of_sample": {
                "closed_mark_trades": 150,
                "net_expectancy_sol_per_closed_mark_trade": 0.001,
            },
            "matched_random_baseline_out_of_sample": {
                "net_expectancy_sol_per_closed_mark_trade": 0.002,
            },
        }
    )
    assert review["checks"]["minimum_independent_trade_count"] == "pass"
    assert review["checks"]["beats_matched_random"] == "fail"
    assert review["checks"]["executable_exit_evidence"] == "unknown"
    assert review["checks"]["point_in_time_audit"] == "pass"
    assert review["profitability_qualification"] is False
