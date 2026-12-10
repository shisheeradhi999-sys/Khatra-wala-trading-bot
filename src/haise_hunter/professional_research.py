"""Persistent provenance-first catalog for trader-derived research ideas."""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from haise_hunter.models import SystemState

KNOWLEDGE_KEY = "professional_research_knowledge_v1"

# Paraphrased summaries and research hypotheses only.  Source text and
# unverified performance claims are intentionally not copied into the database.
INITIAL_SOURCES: list[dict[str, Any]] = [
    {
        "id": "bollinger-band-rules",
        "author": "John Bollinger",
        "title": "Bollinger Band Rules",
        "source_url": "https://www.bollingerbands.com/bollinger-band-rules",
        "publication_date": None,
        "source_kind": "author-maintained official rules page",
        "review_status": "reviewed",
        "summary": "A band touch is not a stand-alone reversal instruction; closes outside a band initially indicate continuation, and the bands provide context rather than a complete trading system.",
        "programmable_hypothesis": "Compare a completed-bar close outside a 20-period, 2-standard-deviation band plus an independent trend filter with a matched breakout baseline.",
        "market_scope_in_source": "General charting guidance; no Solana meme-coin validation.",
        "assumptions_and_limitations": [
            "No performance guarantee",
            "Parameters are conventional defaults, not optimized Solana settings",
            "Requires at least 20 completed bars",
        ],
        "license_note": "Only a short original paraphrase and source metadata are stored; source reuse terms were not inferred.",
    },
    {
        "id": "lo-mamaysky-wang-technical-analysis",
        "author": "Andrew W. Lo, Harry Mamaysky, Jiang Wang",
        "title": "Foundations of Technical Analysis: Computational Algorithms, Statistical Inference, and Empirical Implementation",
        "source_url": "https://www.nber.org/system/files/working_papers/w7613/w7613.pdf",
        "publication_date": "2000-03",
        "source_kind": "NBER working paper",
        "review_status": "reviewed",
        "summary": "The paper formalizes chart-pattern recognition and statistical testing; its equity-market empirical results are not evidence of a crypto or memecoin edge.",
        "programmable_hypothesis": "Pre-register one pattern detector and compare its chronological incremental net-return value with price/market-regime baselines.",
        "market_scope_in_source": "U.S. equities, historical sample ending in 1996.",
        "assumptions_and_limitations": [
            "Historical market and period differ from Solana DEX markets",
            "Patterns need point-in-time definitions",
            "Statistical information does not imply profitable execution",
        ],
        "license_note": "Bibliographic metadata and a short paraphrase only; no paper text is stored.",
    },
    {
        "id": "connors-improved-r2",
        "author": "Larry Connors",
        "title": "The Improved R2 Strategy",
        "source_url": "https://tradingmarkets.com/recent/the_improved_r2_strategy_84_correct_with_just_6_rules_-674361",
        "publication_date": "2007-02-21",
        "source_kind": "author article hosted by TradingMarkets",
        "review_status": "reviewed",
        "summary": "The article specifies a daily equity-index mean-reversion setup using a long-term trend filter, falling short-period RSI and an RSI-based exit.",
        "programmable_hypothesis": "Test an RSI(2) pullback only on sufficiently liquid established assets and only after translating the daily equity setup into a separate, preregistered timeframe; do not directly transfer its thresholds to meme coins.",
        "market_scope_in_source": "Daily U.S. equity index / SPY examples.",
        "assumptions_and_limitations": [
            "Original universe is materially different from Solana tokens",
            "Hosted article includes author-reported historical results that are not independently verified here",
            "No strategy is enabled by this catalog entry",
        ],
        "license_note": "Rules are paraphrased; no article text is stored.",
    },
    {
        "id": "nison-candlestick-context",
        "author": "Steve Nison",
        "title": "Candlestick patterns in context (interview reference)",
        "source_url": "https://traders.com/documentation/feedbk_docs/2003/04/Abstracts_new/Interview/interview.html",
        "publication_date": "2003-04",
        "source_kind": "published interview reference",
        "review_status": "reviewed_reference_only",
        "summary": "The interview emphasizes interpreting a candle pattern with surrounding price context such as support; this is a research framing, not evidence of predictive value.",
        "programmable_hypothesis": "Measure the incremental value of a precisely defined completed-bar engulfing pattern conditioned on prior support versus the same pattern without context.",
        "market_scope_in_source": "General technical-analysis discussion; not a Solana study.",
        "assumptions_and_limitations": [
            "The reference is not a complete strategy specification",
            "Pattern definitions must be preregistered locally",
        ],
        "license_note": "Short paraphrase only.",
    },
    {
        "id": "minervini-vcp-reference",
        "author": "Mark Minervini",
        "title": "VCP source discovery reference",
        "source_url": "https://www.minervini.com/1MTPreview.pdf",
        "publication_date": None,
        "source_kind": "official site preview; underlying magazine material is not fully open research data",
        "review_status": "reference_only_rules_not_extracted",
        "summary": "The accessible preview references volatility contraction and pivot concepts but is not treated as a complete, license-cleared rule specification.",
        "programmable_hypothesis": None,
        "market_scope_in_source": "Equities.",
        "assumptions_and_limitations": [
            "No code-level VCP detector is claimed",
            "No crypto transfer is assumed",
            "Full text and licensing were not established",
        ],
        "license_note": "No source text stored.",
    },
    {
        "id": "raschke-official-reading-reference",
        "author": "Linda Bradford Raschke",
        "title": "Official educational material reference",
        "source_url": "https://lindaraschke.net/wp-content/uploads/EBook_Updated.pdf",
        "publication_date": None,
        "source_kind": "author site PDF; rights status not established",
        "review_status": "reference_only_rules_not_extracted",
        "summary": "The official site provides an educational PDF; no detailed rules are stored until their rights and complete entry/exit specification are reviewed.",
        "programmable_hypothesis": None,
        "market_scope_in_source": "General trading education.",
        "assumptions_and_limitations": [
            "No source text stored",
            "No Raschke strategy is currently implemented from this reference",
        ],
        "license_note": "Public access is not treated as a license to reproduce.",
    },
    {
        "id": "wyckoff-method-reference",
        "author": "Richard D. Wyckoff (method as presented by Wyckoff Analytics)",
        "title": "Wyckoff Method educational exposition",
        "source_url": "https://www.wyckoffanalytics.com/wp-content/uploads/2022/06/Wyckoff-Method-Wyckoff-Analytics-English-V2.pdf",
        "publication_date": "2022-06 (document path; exact edition date not verified)",
        "source_kind": "third-party educational exposition, not an original Wyckoff publication",
        "review_status": "reviewed_reference_only",
        "summary": "The material discusses supply/demand and accumulation/distribution schematics; this application does not infer those regimes from a small OHLCV sample.",
        "programmable_hypothesis": None,
        "market_scope_in_source": "General market-analysis education.",
        "assumptions_and_limitations": [
            "Source is not primary",
            "No objective phase classifier is implemented",
            "Avoid discretionary labels without validated point-in-time definitions",
        ],
        "license_note": "Paraphrase only; redistribution rights were not inferred.",
    },
]


async def seed_professional_knowledge(session: AsyncSession) -> bool:
    """Insert the initial, non-destructive source catalog once per database."""
    row = await session.get(SystemState, KNOWLEDGE_KEY)
    if row is not None:
        return False
    session.add(
        SystemState(
            key=KNOWLEDGE_KEY,
            value=json.dumps(INITIAL_SOURCES, separators=(",", ":")),
        )
    )
    await session.flush()
    return True


async def read_professional_knowledge(session: AsyncSession) -> list[dict[str, Any]]:
    row = await session.get(SystemState, KNOWLEDGE_KEY)
    if row is None:
        return []
    try:
        data = json.loads(row.value)
    except (TypeError, json.JSONDecodeError):
        return []
    return [item for item in data if isinstance(item, dict)] if isinstance(data, list) else []
