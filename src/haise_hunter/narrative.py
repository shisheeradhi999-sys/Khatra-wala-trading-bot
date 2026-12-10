"""Isolated, evidence-first social catalyst research.

The module deliberately stores its observations in a small sidecar SQLite
database. It never creates orders, paper positions, or writes to the production
market database. Public social identity and token-name matches are leads, not
proof that an announcement is authentic or associated with a token.
"""

from __future__ import annotations

import asyncio
import email.utils
import hashlib
import html
import json
import logging
import math
import re
import shutil
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median
from typing import Any
from urllib.parse import urlencode

import httpx
import websockets

from haise_hunter.j7_feed import PLATFORMS, run_j7_feed
from haise_hunter.j7_session import J7SessionStore
from haise_hunter.local_narrative_ai import classifier_status, semantic_topic_candidates

logger = logging.getLogger(__name__)

COINDESK_RSS_URL = "https://www.coindesk.com/arc/outboundfeeds/rss/"
BLUESKY_RESOLVE_URL = "https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle"
JETSTREAM_URL = "wss://jetstream.us-west.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
RSS_SOURCE = "coindesk_rss"
NARRATIVE_HORIZONS_SECONDS = (1, 5, 15, 30, 60)
MAX_EVENT_TEXT_CHARS = 2400
MAX_RSS_BYTES = 600_000
MAX_STORE_BYTES = 250 * 1024 * 1024
MAX_EVENT_ROWS = 100_000
MIN_FREE_BYTES = 50 * 1024**3
CATALOG_LIMIT = 5000
PENDING_MATCH_LIMIT = 200
MAX_TRACKED_SOURCES = 20
MAX_SOURCE_HANDLE_LENGTH = 253

TOPIC_TERMS: dict[str, tuple[str, ...]] = {
    "solana": ("solana", "$sol", "pump.fun", "pumpfun", "spl token", "sol token"),
    "meme": ("memecoin", "meme coin", "meme token", "dog coin", "viral meme"),
    "listing": ("listing", "lists", "listed", "delisting", "trading pair"),
    "regulation": ("sec", "regulation", "regulatory", "lawsuit", "court ruling"),
    "market": ("bitcoin", "$btc", "ethereum", "$eth", "crypto market", "etf"),
    "ai_technology": ("artificial intelligence", "openai", "anthropic", "ai model", "robotics"),
    "culture": ("viral", "meme", "internet culture", "trend", "trending"),
    "security": ("hack", "exploit", "security incident", "vulnerability", "breach"),
}

# Broad technology and culture terms above are useful descriptors, but alone do
# not make a post relevant to a crypto-market research feed. Keep the relevance
# gate separate from topic classification so configured-source posts remain
# stored for provenance and latency analysis without becoming market catalysts.
MARKET_RELEVANCE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (label, re.compile(pattern, re.IGNORECASE))
    for label, pattern in (
        ("solana", r"\bsolana\b|\bpump\s*\.\s*fun\b|\bpumpfun\b|\bspl[- ]?tokens?\b"),
        (
            "crypto_market",
            r"\bcrypto(?:currency)?\b|\bblockchain\b|\bon[- ]chain\b|\bweb3\b|"
            r"\bdefi\b|\bdecentralized finance\b|\bdex\b|\bmemecoins?\b|"
            r"\bmeme coins?\b|\baltcoins?\b|\bstablecoins?\b|\btoken launches?\b|"
            r"\btoken markets?\b|\bwallet address(?:es)?\b|\bsmart contracts?\b",
        ),
        ("major_crypto_asset", r"\bbitcoin\b|\bethereum\b|(?<![A-Za-z0-9])\$(?:BTC|ETH|SOL)\b"),
        (
            "crypto_venue",
            r"\b(?:Coinbase|Binance|Kraken|Bybit|OKX|KuCoin|Bitget|Gate\.io|Upbit)\b",
        ),
    )
)

PRIMARY_HYPOTHESIS: dict[str, Any] = {
    "hypothesis_id": "NARRATIVE_H1_EXACT_MINT_MENTION_V1",
    "registered_before_prospective_collection": True,
    "statement": (
        "A non-stale public post by an explicitly tracked Bluesky account that contains an exact "
        "Solana mint address is followed by a different short-horizon observed SOL price path "
        "than contemporaneous ordinary HAISE discoveries."
    ),
    "population": "Prospective posts received after registration; one event per (DID, post URI, mint).",
    "entry_time": "Local event detection time; entry is an observed-price anchor only, never a fill.",
    "primary_horizon_seconds": 60,
    "secondary_horizons_seconds": list(NARRATIVE_HORIZONS_SECONDS),
    "matching": "Only exact base58 mint text; name/ticker matches remain exploratory and unverified.",
    "comparison": (
        "Contemporaneous tokens already observed by HAISE within the preceding 5 minutes, "
        "excluding the mentioned mint; deterministic sample, labeled not proven unrelated."
    ),
    "costs": "No executable route/sellability is available in this engine; executable net return is unknown.",
    "decision_rule": (
        "No strategy promotion. Require at least 100 unique token-event pairs, 80% time-aligned "
        "60-second marks, a positive cost-stressed mark comparison with uncertainty excluding zero, "
        "and independently verified sellability before any further profitability claim."
    ),
    "abandonment": (
        "Abandon the H1 edge claim if the 100-pair sample is not reached within 180 days, "
        "coverage remains below 80%, or the predeclared comparison is non-positive."
    ),
    "limitations": [
        "Configured source identity resolution does not establish expertise, intent, or authenticity.",
        "Price observations are marks, not executable proceeds.",
        "The 180-day collection window and criteria are not evidence of future profitability.",
    ],
}

EXPLORATORY_HYPOTHESES: tuple[dict[str, Any], ...] = (
    {
        "hypothesis_id": "NARRATIVE_B_LAUNCH_ASSOCIATION_V1",
        "classification": "exploratory",
        "statement": "Newly launched tokens with a timestamped narrative association have different subsequent observed mark paths than contemporaneous ordinary discoveries.",
        "required_evidence": [
            "prospective association",
            "matched ordinary discoveries",
            "time-aligned price marks",
            "liquidity coverage",
        ],
        "current_limitations": [
            "The configured-source feed does not establish network-wide virality.",
            "Marks do not establish executable proceeds or sellability.",
        ],
    },
    {
        "hypothesis_id": "NARRATIVE_C_ATTENTION_ACCELERATION_V1",
        "classification": "exploratory",
        "statement": "An increase in independently observed public-source mentions is associated with subsequent token mark changes after detection.",
        "required_evidence": [
            "mention counts by unique source and token",
            "timestamped forward marks",
            "matched baseline",
        ],
        "current_limitations": [
            "Engagement counts and broad-platform coverage are unavailable; configured-source mention counts are only a narrow proxy."
        ],
    },
    {
        "hypothesis_id": "NARRATIVE_D_BUYER_CONFIRMATION_V1",
        "classification": "exploratory",
        "statement": "A narrative match combined with independently observed buyer growth has different subsequent outcomes from a narrative match alone.",
        "required_evidence": [
            "time-aligned unique buyer evidence",
            "narrative match",
            "market marks",
            "matched baseline",
        ],
        "current_limitations": [
            "PumpPortal trade subscription coverage may be incomplete or disabled; absent buyer evidence remains unknown."
        ],
    },
    {
        "hypothesis_id": "NARRATIVE_E_ESTABLISHED_VS_COPIES_V1",
        "classification": "exploratory",
        "statement": "Previously discovered narrative-associated tokens have different subsequent outcomes than newly launched tokens associated with the same narrative.",
        "required_evidence": [
            "point-in-time token discovery timestamps",
            "narrative cluster",
            "forward price and liquidity marks",
        ],
        "current_limitations": [
            "No claim of executable advantage is possible without route-level exit evidence."
        ],
    },
    {
        "hypothesis_id": "NARRATIVE_F_ATTENTION_SATURATION_V1",
        "classification": "exploratory",
        "statement": "A decline in configured-source mention activity after a measured peak is associated with subsequent deterioration in observed token marks or liquidity.",
        "required_evidence": [
            "timestamped per-source mention series",
            "forward price and liquidity marks",
            "minimum coverage",
        ],
        "current_limitations": [
            "Configured accounts are not a representative measure of total social attention."
        ],
    },
)


@dataclass(frozen=True)
class NarrativeEvent:
    platform: str
    provider: str
    external_id: str
    author_did: str | None
    author_handle: str | None
    published_at: datetime | None
    detected_at: datetime
    text: str
    event_kind: str
    source_uri: str | None = None
    reply: bool = False
    language: str | None = None
    media_alt_text: tuple[str, ...] = ()
    engagement: dict[str, int] | None = None
    provider_event_at: datetime | None = None
    preview_text: tuple[str, ...] = ()
    media_count: int = 0


def parse_j7_post(kind: str, row: dict[str, Any], received: datetime) -> NarrativeEvent | None:
    """Normalize an original feed event. Media patches and backlog never become catalysts."""
    if kind == "tweet" and row.get("type") in {"TWEET", "REPLY", "QUOTE", "RETWEET"}:
        platform = "x"
    elif kind == "external_message" and row.get("type") == "EXTERNAL":
        platform = PLATFORMS.get(str(row.get("platform")))
    else:
        return None
    author = row.get("author")
    handle = author.get("handle") if isinstance(author, dict) else None
    post_id = row.get("id")
    content = clean_text(row.get("text"))
    if not platform or not isinstance(handle, str) or not isinstance(post_id, str):
        return None
    if not handle.strip() or not post_id.strip() or len(post_id) > 256 or not content:
        return None
    value = row.get("createdAt")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            published = datetime.fromtimestamp(value / 1000, UTC)
        except (ValueError, OverflowError, OSError):
            published = None
    else:
        published = parse_timestamp(value)
    kind_label = str(row["type"]).lower()
    author_handle = handle.strip().lstrip("@").lower()
    source_uri = (
        f"https://x.com/{author_handle}/status/{post_id}"
        if platform == "x"
        and re.fullmatch(r"[a-z0-9_]{1,15}", author_handle)
        and post_id.isdecimal()
        else None
    )
    metrics = row.get("metrics")
    engagement = {
        name: metrics[name]
        for name in ("likes", "quotes", "replies", "retweets", "views")
        if isinstance(metrics, dict) and type(metrics.get(name)) is int and metrics[name] >= 0
    }
    media = row.get("media")
    media_count = sum(
        min(10, len(media[name]))
        for name in ("images", "videos")
        if isinstance(media, dict) and isinstance(media.get(name), list)
    )
    preview = tuple(
        value
        for section in ("card", "article")
        if isinstance(row.get(section), dict)
        for key in ("title", "description")
        if (value := clean_text(row[section].get(key), limit=220))
    )
    return NarrativeEvent(
        platform=platform,
        provider="j7tracker",
        external_id=f"{platform}:{post_id}",
        author_did=None,
        author_handle=author_handle,
        published_at=published,
        detected_at=received,
        text=content,
        event_kind=kind_label,
        source_uri=source_uri,
        reply=kind_label == "reply",
        engagement=engagement or None,
        preview_text=preview,
        media_count=media_count,
    )


def utc_now() -> datetime:
    return datetime.now(UTC)


def parse_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        candidate = value.strip()
        if not candidate:
            return None
        if candidate.endswith("Z"):
            candidate = candidate[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(candidate)
        except ValueError:
            try:
                parsed = email.utils.parsedate_to_datetime(candidate)
            except (TypeError, ValueError, OverflowError):
                return None
    elif isinstance(value, int | float):
        try:
            # Bluesky Jetstream v1 uses Unix microseconds.
            parsed = datetime.fromtimestamp(float(value) / 1_000_000, UTC)
        except (ValueError, OverflowError, OSError):
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def clean_text(value: Any, limit: int = MAX_EVENT_TEXT_CHARS) -> str:
    if not isinstance(value, str):
        return ""
    text = re.sub(r"(?is)<(script|style).*?>.*?</\1>", " ", value)
    text = re.sub(r"(?s)<[^>]+>", " ", text)
    text = html.unescape(text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


def market_relevance_evidence(text: str) -> dict[str, Any]:
    """Return deterministic crypto-market relevance evidence for public text.

    A configured source is not itself a relevance signal. Exact mint mentions
    are retained even without surrounding prose; generic consumer technology,
    shopping, AI, and culture terms do not pass this gate by themselves.
    """
    content = clean_text(text)
    matched = [label for label, pattern in MARKET_RELEVANCE_PATTERNS if pattern.search(content)]
    mints = list(exact_mint_mentions(content))
    if mints:
        matched.append("valid_solana_mint_address")
    unique = list(dict.fromkeys(matched))
    return {
        "market_relevant": bool(unique),
        "reason": "crypto_market_anchor_found" if unique else "no_crypto_market_anchor",
        "matched_anchors": unique,
        "valid_mint_mentions": mints[:10],
        "classification_method": "deterministic_lexical_gate_v1",
    }


def classify_topics(text: str) -> tuple[str, ...]:
    if not market_relevance_evidence(text)["market_relevant"]:
        return ()
    normalized = text.casefold()
    return tuple(
        topic
        for topic, terms in TOPIC_TERMS.items()
        if any(term.casefold() in normalized for term in terms)
    )


def topic_key(topics: tuple[str, ...], text: str) -> str | None:
    if not topics:
        return None
    # Keep clusters explainable and stable; do not describe them as an AI score.
    first = topics[0]
    normalized = re.sub(r"[^a-z0-9 ]", " ", text.casefold())
    words = [word for word in normalized.split() if len(word) > 3]
    return f"{first}:{words[0]}" if words else first


def parse_jetstream_message(
    raw: str | bytes, *, detected_at: datetime | None = None
) -> NarrativeEvent | None:
    try:
        envelope = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
        return None
    if not isinstance(envelope, dict):
        return None

    # Jetstream v2 wraps the commit under ``payload`` and uses an ISO-8601
    # ``time`` field. Continue accepting v1 records so persisted cursors and
    # replayed legacy frames remain compatible during migration.
    if isinstance(envelope.get("payload"), dict):
        commit = envelope["payload"]
        if not str(commit.get("$type", "")).endswith("#commit"):
            return None
        did = commit.get("did")
        provider_at = parse_timestamp(commit.get("time"))
    else:
        if envelope.get("kind") != "commit":
            return None
        commit = envelope.get("commit")
        did = envelope.get("did")
        provider_at = parse_timestamp(envelope.get("time_us"))

    if not isinstance(commit, dict) or commit.get("operation") != "create":
        return None
    collection = commit.get("collection")
    if collection != "app.bsky.feed.post":
        return None
    did = did if isinstance(did, str) and did.startswith("did:") else None
    record = commit.get("record")
    if not isinstance(record, dict) or did is None:
        return None
    rkey = commit.get("rkey")
    if not isinstance(rkey, str) or not rkey:
        return None
    texts = [clean_text(record.get("text"))]
    media_alt: list[str] = []
    embed = record.get("embed")
    if isinstance(embed, dict):
        images = embed.get("images")
        if isinstance(images, list):
            for image in images[:8]:
                if isinstance(image, dict):
                    alt = clean_text(image.get("alt"), 400)
                    if alt:
                        media_alt.append(alt)
        external = embed.get("external")
        if isinstance(external, dict):
            texts.extend(clean_text(external.get(field), 300) for field in ("title", "description"))
    text = " ".join(part for part in (*texts, *media_alt) if part)[:MAX_EVENT_TEXT_CHARS]
    language = None
    langs = record.get("langs")
    if isinstance(langs, list) and langs and isinstance(langs[0], str):
        language = langs[0][:16]
    published_at = parse_timestamp(record.get("createdAt")) or provider_at
    detected = (detected_at or utc_now()).astimezone(UTC)
    return NarrativeEvent(
        platform="bluesky",
        provider="bluesky_jetstream",
        external_id=f"at://{did}/app.bsky.feed.post/{rkey}",
        author_did=did,
        author_handle=None,
        published_at=published_at,
        detected_at=detected,
        text=text,
        event_kind="reply" if isinstance(record.get("reply"), dict) else "post",
        source_uri=f"https://bsky.app/profile/{did}/post/{rkey}",
        reply=isinstance(record.get("reply"), dict),
        language=language,
        media_alt_text=tuple(media_alt),
        engagement=None,
        provider_event_at=provider_at,
    )


def _rss_element_value(item: ET.Element, name: str) -> str:
    node = item.find(name)
    if node is None:
        node = item.find(f"{{http://www.w3.org/2005/Atom}}{name}")
    if node is None:
        return ""
    return str(node.text or node.attrib.get("href") or "")


def parse_rss_feed(
    xml_bytes: bytes, *, detected_at: datetime | None = None
) -> list[NarrativeEvent]:
    if (
        len(xml_bytes) > MAX_RSS_BYTES
        or b"<!DOCTYPE" in xml_bytes.upper()
        or b"<!ENTITY" in xml_bytes.upper()
    ):
        raise ValueError("RSS document exceeds the bounded feed policy")
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise ValueError("RSS document is not valid XML") from exc
    now = (detected_at or utc_now()).astimezone(UTC)
    items = root.findall("./channel/item")
    if not items:
        items = root.findall(".//{http://www.w3.org/2005/Atom}entry")
    events: list[NarrativeEvent] = []
    for item in items[:50]:
        title = clean_text(_rss_element_value(item, "title"), 300)
        description = clean_text(
            _rss_element_value(item, "description") or _rss_element_value(item, "summary"), 500
        )
        link = clean_text(_rss_element_value(item, "link"), 500)
        guid = clean_text(_rss_element_value(item, "guid"), 500) or link or title
        published = parse_timestamp(
            _rss_element_value(item, "pubDate")
            or _rss_element_value(item, "published")
            or _rss_element_value(item, "updated")
        )
        body = " — ".join(part for part in (title, description) if part)
        if not body or not guid:
            continue
        events.append(
            NarrativeEvent(
                platform="news_rss",
                provider=RSS_SOURCE,
                external_id=hashlib.sha256(guid.encode("utf-8")).hexdigest(),
                author_did=None,
                author_handle="CoinDesk RSS",
                published_at=published,
                detected_at=now,
                text=body,
                event_kind="news_item",
                source_uri=link or None,
            )
        )
    return events


def exact_mint_mentions(text: str) -> tuple[str, ...]:
    # Base58 address candidates are further decoded and length-checked before use.
    try:
        import base58
    except ImportError:  # pragma: no cover - dependency exists in the project venv
        return ()
    candidates = set(
        re.findall(
            r"(?<![1-9A-HJ-NP-Za-km-z])[1-9A-HJ-NP-Za-km-z]{32,44}(?![1-9A-HJ-NP-Za-km-z])", text
        )
    )
    valid: list[str] = []
    for value in candidates:
        try:
            if len(base58.b58decode(value)) == 32:
                valid.append(value)
        except ValueError:
            continue
    return tuple(sorted(valid))


def match_token_mentions(text: str, catalog: list[dict[str, Any]]) -> dict[str, Any]:
    """Return exact evidence and ambiguity without treating a text match as authenticity."""
    direct_mints = set(exact_mint_mentions(text))
    candidates: dict[str, set[str]] = {}
    normalized = text.casefold()
    for token in catalog:
        mint = token.get("mint")
        if not isinstance(mint, str):
            continue
        if mint in direct_mints:
            candidates.setdefault(mint, set()).add("exact_mint_mention")
        symbol = token.get("symbol")
        if isinstance(symbol, str) and 2 <= len(symbol) <= 12 and symbol.isascii():
            if re.search(
                rf"(?<![A-Za-z0-9])\${re.escape(symbol)}(?![A-Za-z0-9])", text, re.IGNORECASE
            ):
                candidates.setdefault(mint, set()).add("exact_dollar_symbol")
            elif len(symbol) >= 3:
                for match in re.finditer(
                    rf"(?<![A-Za-z0-9]){re.escape(symbol)}(?![A-Za-z0-9])",
                    text,
                    re.IGNORECASE,
                ):
                    context = text[max(0, match.start() - 48) : match.end() + 48]
                    if re.search(
                        r"\b(token|coin|memecoin|mint|launch(?:ed)?|pump(?:fun)?|dex|listing)\b",
                        context,
                        re.IGNORECASE,
                    ):
                        candidates.setdefault(mint, set()).add(
                            "contextual_symbol_candidate_unverified"
                        )
                        break
        name = token.get("name")
        if isinstance(name, str) and len(name.strip()) >= 4:
            name = name.strip()
            if re.search(rf"(?<!\w){re.escape(name)}(?!\w)", normalized, re.IGNORECASE):
                candidates.setdefault(mint, set()).add("exact_name_phrase")
    matched = [
        {"mint": mint, "evidence": sorted(evidence), "association_status": "unverified_text_match"}
        for mint, evidence in sorted(candidates.items())
    ]
    if not matched:
        return {"matches": [], "ambiguous": [], "unmatched": True}
    # A symbol/name collision is exposed as an ambiguity, never resolved by rank.
    mention_counts: Counter[str] = Counter()
    for item in matched:
        for evidence in item["evidence"]:
            if evidence != "exact_mint_mention":
                mention_counts[evidence] += 1
    ambiguous_evidence = {key for key, count in mention_counts.items() if count > 1}
    if ambiguous_evidence:
        ambiguous_mints = {
            item["mint"]
            for item in matched
            if ambiguous_evidence.intersection(item["evidence"])
            and "exact_mint_mention" not in item["evidence"]
        }
        matched = [item for item in matched if item["mint"] not in ambiguous_mints]
        ambiguous = sorted(ambiguous_mints)
    else:
        ambiguous = []
    return {"matches": matched, "ambiguous": ambiguous, "unmatched": False}


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


class _ClosingConnection(sqlite3.Connection):
    """SQLite's default context manager commits but does not close the handle."""

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> bool:
        try:
            return bool(super().__exit__(exc_type, exc, traceback))
        finally:
            self.close()


class NarrativeStore:
    """Bounded SQLite evidence store independent of the production market database."""

    def __init__(self, path: Path) -> None:
        self.path = path.resolve()
        self._lock = threading.RLock()

    def _connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.path, timeout=8.0, factory=_ClosingConnection)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=8000")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    def initialize(self) -> None:
        with self._lock, self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=NORMAL")
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS narrative_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS narrative_sources (
                    source_id INTEGER PRIMARY KEY,
                    platform TEXT NOT NULL,
                    handle TEXT NOT NULL,
                    did TEXT NOT NULL,
                    identity_state TEXT NOT NULL,
                    added_at TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    last_event_at TEXT,
                    last_error_type TEXT,
                    UNIQUE(platform, did)
                );
                CREATE TABLE IF NOT EXISTS narrative_events (
                    event_id INTEGER PRIMARY KEY,
                    platform TEXT NOT NULL,
                    provider TEXT NOT NULL,
                    external_id TEXT NOT NULL UNIQUE,
                    author_did TEXT,
                    author_handle TEXT,
                    event_kind TEXT NOT NULL,
                    source_uri TEXT,
                    published_at TEXT,
                    provider_event_at TEXT,
                    detected_at TEXT NOT NULL,
                    detection_latency_s REAL,
                    is_stale INTEGER NOT NULL,
                    reply INTEGER NOT NULL,
                    language TEXT,
                    content TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    media_alt_text_json TEXT NOT NULL,
                    engagement_json TEXT,
                    topics_json TEXT NOT NULL,
                    narrative_key TEXT,
                    repeated_content INTEGER NOT NULL DEFAULT 0,
                    relevance_evidence_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_narrative_events_detected
                    ON narrative_events(detected_at DESC);
                CREATE INDEX IF NOT EXISTS ix_narrative_events_published
                    ON narrative_events(published_at DESC);
                CREATE INDEX IF NOT EXISTS ix_narrative_events_topic
                    ON narrative_events(narrative_key, detected_at DESC);
                CREATE TABLE IF NOT EXISTS narrative_matches (
                    match_id INTEGER PRIMARY KEY,
                    event_id INTEGER NOT NULL REFERENCES narrative_events(event_id),
                    mint TEXT NOT NULL,
                    match_evidence_json TEXT NOT NULL,
                    association_status TEXT NOT NULL,
                    match_detected_at TEXT NOT NULL,
                    token_discovered_at TEXT,
                    token_source_created_at TEXT,
                    entry_mark_price_sol REAL,
                    entry_mark_observed_at TEXT,
                    entry_mark_source TEXT,
                    entry_mark_age_s REAL,
                    entry_liquidity_sol REAL,
                    entry_liquidity_observed_at TEXT,
                    entry_feasibility TEXT NOT NULL,
                    UNIQUE(event_id, mint)
                );
                CREATE INDEX IF NOT EXISTS ix_narrative_matches_mint_time
                    ON narrative_matches(mint, match_detected_at DESC);
                CREATE TABLE IF NOT EXISTS narrative_outcomes (
                    outcome_id INTEGER PRIMARY KEY,
                    match_id INTEGER NOT NULL REFERENCES narrative_matches(match_id),
                    horizon_seconds INTEGER NOT NULL,
                    target_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    observed_at TEXT,
                    source TEXT,
                    price_sol REAL,
                    liquidity_sol REAL,
                    gross_mark_return REAL,
                    estimated_net_mark_return REAL,
                    exit_feasibility TEXT NOT NULL,
                    executable_sellability_verified INTEGER NOT NULL DEFAULT 0,
                    unavailable_reason TEXT,
                    UNIQUE(match_id, horizon_seconds)
                );
                CREATE INDEX IF NOT EXISTS ix_narrative_outcomes_horizon_status
                    ON narrative_outcomes(horizon_seconds, status, target_at);
                CREATE TABLE IF NOT EXISTS narrative_provider_state (
                    provider TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    last_attempt_at TEXT,
                    last_success_at TEXT,
                    last_event_at TEXT,
                    events_received INTEGER NOT NULL DEFAULT 0,
                    last_error_type TEXT,
                    details_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE TABLE IF NOT EXISTS narrative_preregistrations (
                    hypothesis_id TEXT PRIMARY KEY,
                    registered_at TEXT NOT NULL,
                    protocol_json TEXT NOT NULL,
                    protocol_sha256 TEXT NOT NULL
                );
                """
            )
            protocol_json = _json(PRIMARY_HYPOTHESIS)
            db.execute(
                "INSERT OR IGNORE INTO narrative_preregistrations "
                "(hypothesis_id, registered_at, protocol_json, protocol_sha256) VALUES (?, ?, ?, ?)",
                (
                    PRIMARY_HYPOTHESIS["hypothesis_id"],
                    utc_now().isoformat(),
                    protocol_json,
                    hashlib.sha256(protocol_json.encode()).hexdigest(),
                ),
            )
            for protocol in EXPLORATORY_HYPOTHESES:
                protocol_json = _json(protocol)
                db.execute(
                    "INSERT OR IGNORE INTO narrative_preregistrations "
                    "(hypothesis_id, registered_at, protocol_json, protocol_sha256) VALUES (?, ?, ?, ?)",
                    (
                        protocol["hypothesis_id"],
                        utc_now().isoformat(),
                        protocol_json,
                        hashlib.sha256(protocol_json.encode()).hexdigest(),
                    ),
                )
            db.execute("PRAGMA user_version=1")

    def add_source(
        self, handle: str, did: str, *, identity_state: str = "handle_resolved"
    ) -> dict[str, Any]:
        normalized_handle = handle.strip().lower().lstrip("@")
        normalized_did = did.strip()
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,251}[a-z0-9]", normalized_handle):
            raise ValueError("Enter a valid Bluesky handle.")
        if not normalized_did.startswith(("did:plc:", "did:web:")):
            raise ValueError("Bluesky did not return a supported public identity.")
        with self._lock, self._connect() as db:
            existing = db.execute(
                "SELECT source_id FROM narrative_sources WHERE platform='bluesky' AND did=?",
                (normalized_did,),
            ).fetchone()
            count = db.execute("SELECT COUNT(*) FROM narrative_sources WHERE enabled=1").fetchone()[
                0
            ]
            if count >= MAX_TRACKED_SOURCES and existing is None:
                raise ValueError(f"At most {MAX_TRACKED_SOURCES} Bluesky sources can be monitored.")
            db.execute(
                "INSERT INTO narrative_sources(platform, handle, did, identity_state, added_at) "
                "VALUES ('bluesky', ?, ?, ?, ?) "
                "ON CONFLICT(platform, did) DO UPDATE SET handle=excluded.handle, enabled=1, "
                "identity_state=excluded.identity_state, last_error_type=NULL",
                (normalized_handle, normalized_did, identity_state, utc_now().isoformat()),
            )
        return {
            "platform": "bluesky",
            "handle": normalized_handle,
            "did": normalized_did,
            "identity_state": identity_state,
            "enabled": True,
        }

    def remove_source(self, did: str) -> bool:
        with self._lock, self._connect() as db:
            cursor = db.execute(
                "UPDATE narrative_sources SET enabled=0 WHERE platform='bluesky' AND did=? AND enabled=1",
                (did,),
            )
            return cursor.rowcount > 0

    def list_sources(self) -> list[dict[str, Any]]:
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT platform, handle, did, identity_state, added_at, enabled, last_event_at, last_error_type "
                "FROM narrative_sources ORDER BY added_at DESC"
            ).fetchall()
        return [dict(row) for row in rows]

    def enabled_sources(self) -> list[dict[str, Any]]:
        return [source for source in self.list_sources() if source["enabled"]]

    def record_provider_state(
        self,
        provider: str,
        state: str,
        *,
        attempt: bool = False,
        success: bool = False,
        event_at: datetime | None = None,
        error_type: str | None = None,
        details: dict[str, Any] | None = None,
        event_increment: int = 0,
    ) -> None:
        now = utc_now().isoformat()
        with self._lock, self._connect() as db:
            db.execute(
                "INSERT INTO narrative_provider_state(provider, state, last_attempt_at, last_success_at, "
                "last_event_at, events_received, last_error_type, details_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(provider) DO UPDATE SET state=excluded.state, "
                "last_attempt_at=COALESCE(excluded.last_attempt_at, narrative_provider_state.last_attempt_at), "
                "last_success_at=COALESCE(excluded.last_success_at, narrative_provider_state.last_success_at), "
                "last_event_at=COALESCE(excluded.last_event_at, narrative_provider_state.last_event_at), "
                "events_received=narrative_provider_state.events_received + excluded.events_received, "
                "last_error_type=excluded.last_error_type, details_json=excluded.details_json",
                (
                    provider,
                    state,
                    now if attempt else None,
                    now if success else None,
                    event_at.astimezone(UTC).isoformat() if event_at else None,
                    max(0, event_increment),
                    error_type,
                    _json(details or {}),
                ),
            )

    def get_meta(self, key: str) -> str | None:
        with self._lock, self._connect() as db:
            row = db.execute("SELECT value FROM narrative_meta WHERE key=?", (key,)).fetchone()
        return str(row[0]) if row else None

    def save_bluesky_cursor(self, cursor_us: int) -> None:
        """Persist a Jetstream event-time cursor monotonically.

        Jetstream v2 accepts Unix-microsecond timestamp cursors for live-tail
        resumption. The old v1 key is read once for migration; event insertion
        still precedes cursor advancement, so delivery remains at-least-once.
        """
        if cursor_us <= 0:
            return
        # Keep the existing key to preserve stored v1 event-time cursors; the
        # v2 endpoint accepts the same timestamp cursor for live resumption.
        key = "bluesky_jetstream_v1_cursor_us"
        with self._lock, self._connect() as db:
            row = db.execute("SELECT value FROM narrative_meta WHERE key=?", (key,)).fetchone()
            try:
                previous = int(row[0]) if row else 0
            except (TypeError, ValueError):
                previous = 0
            if cursor_us > previous:
                db.execute(
                    "INSERT INTO narrative_meta(key, value, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    (key, str(cursor_us), utc_now().isoformat()),
                )

    def record_event(
        self, event: NarrativeEvent, *, source_configured: bool = False
    ) -> tuple[int | None, bool]:
        content = clean_text(event.text)
        relevance = market_relevance_evidence(content)
        topics = classify_topics(content)
        if not topics and not source_configured:
            return None, False
        semantic_topics, semantic_error = (
            semantic_topic_candidates(content) if relevance["market_relevant"] else ([], None)
        )
        published_at = event.published_at.astimezone(UTC) if event.published_at else None
        detected_at = event.detected_at.astimezone(UTC)
        age_s = (detected_at - published_at).total_seconds() if published_at else None
        stale = age_s is None or age_s < -30 or age_s > 300
        content_hash = hashlib.sha256(re.sub(r"\s+", " ", content.casefold()).encode()).hexdigest()
        repeated = False
        with self._lock, self._connect() as db:
            duplicate_text = db.execute(
                "SELECT 1 FROM narrative_events WHERE content_hash=? AND detected_at>=? LIMIT 1",
                (content_hash, (detected_at - timedelta(days=7)).isoformat()),
            ).fetchone()
            repeated = duplicate_text is not None
            count = db.execute("SELECT COUNT(*) FROM narrative_events").fetchone()[0]
            size = self.path.stat().st_size if self.path.exists() else 0
            if count >= MAX_EVENT_ROWS or size >= MAX_STORE_BYTES:
                self.record_provider_state(
                    event.provider,
                    "storage_cap_reached",
                    error_type="narrative_storage_cap",
                    details={"event_rows": count, "storage_bytes": size},
                )
                return None, False
            cursor = db.execute(
                "INSERT OR IGNORE INTO narrative_events "
                "(platform, provider, external_id, author_did, author_handle, event_kind, source_uri, "
                "published_at, provider_event_at, detected_at, detection_latency_s, is_stale, reply, language, "
                "content, content_hash, media_alt_text_json, engagement_json, topics_json, narrative_key, "
                "repeated_content, relevance_evidence_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    event.platform,
                    event.provider,
                    event.external_id,
                    event.author_did,
                    event.author_handle,
                    event.event_kind,
                    event.source_uri,
                    published_at.isoformat() if published_at else None,
                    event.provider_event_at.isoformat() if event.provider_event_at else None,
                    detected_at.isoformat(),
                    round(age_s, 3) if age_s is not None else None,
                    int(stale),
                    int(event.reply),
                    event.language,
                    content,
                    content_hash,
                    _json(event.media_alt_text),
                    _json(event.engagement) if event.engagement is not None else None,
                    _json(topics),
                    topic_key(topics, content),
                    int(repeated),
                    _json(
                        {
                            **relevance,
                            "topic_terms": list(topics),
                            "semantic_topic_candidates": semantic_topics,
                            "semantic_classifier_error_type": semantic_error,
                            "semantic_scores_are_probabilities": False,
                            "source_identity_is_not_authenticity": True,
                            "token_matches_are_not_identity_proof": True,
                            **(
                                {
                                    "provider_preview_text": list(event.preview_text),
                                    "provider_preview_topics": list(
                                        classify_topics(" ".join(event.preview_text))
                                    ),
                                    "provider_media_count": event.media_count,
                                }
                                if event.preview_text or event.media_count
                                else {}
                            ),
                        }
                    ),
                    utc_now().isoformat(),
                ),
            )
            event_id = cursor.lastrowid if cursor.rowcount else None
        if event_id:
            self.record_provider_state(
                event.provider,
                "healthy",
                success=True,
                event_at=published_at,
                event_increment=1,
                details={"last_event_stale": stale, "topics": list(topics)},
            )
            if event.author_did:
                with self._lock, self._connect() as db:
                    db.execute(
                        "UPDATE narrative_sources SET last_event_at=?, last_error_type=NULL "
                        "WHERE platform='bluesky' AND did=?",
                        (detected_at.isoformat(), event.author_did),
                    )
        return event_id, bool(event_id)

    def recent_events(
        self,
        limit: int = 50,
        *,
        include_stale: bool = True,
        market_relevant_only: bool = False,
    ) -> list[dict[str, Any]]:
        bounded = min(200, max(1, int(limit)))
        conditions = []
        if not include_stale:
            conditions.append("is_stale=0")
        if market_relevant_only:
            # New rows have an explicit relevance bit. Legacy rows are rechecked
            # against their text below, so old generic technology posts do not
            # appear as catalysts after this filter is introduced.
            conditions.append(
                "(relevance_evidence_json LIKE '%\"market_relevant\":true%' "
                "OR relevance_evidence_json NOT LIKE '%\"market_relevant\"%')"
            )
        where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""
        query_limit = (
            min(MAX_EVENT_ROWS, max(bounded, bounded * 20)) if market_relevant_only else bounded
        )
        with self._lock, self._connect() as db:
            rows = db.execute(
                f"SELECT * FROM narrative_events {where_clause} ORDER BY detected_at DESC LIMIT ?",
                (query_limit,),
            ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            for key in (
                "media_alt_text_json",
                "engagement_json",
                "topics_json",
                "relevance_evidence_json",
            ):
                dest = key.removesuffix("_json")
                try:
                    item[dest] = json.loads(item.pop(key) or "null")
                except json.JSONDecodeError:
                    item[dest] = None
            if (
                market_relevant_only
                and not market_relevance_evidence(str(item.get("content") or ""))["market_relevant"]
            ):
                continue
            item["matched_tokens"] = self.matches_for_event(item["event_id"])
            result.append(item)
            if len(result) >= bounded:
                break
        return result

    def matches_for_event(self, event_id: int) -> list[dict[str, Any]]:
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT m.*, e.published_at, e.detected_at, e.detection_latency_s, "
                "e.engagement_json, e.repeated_content, e.author_did, e.author_handle "
                "FROM narrative_matches m JOIN narrative_events e USING(event_id) "
                "WHERE m.event_id=? ORDER BY m.match_id",
                (event_id,),
            ).fetchall()
            outcomes_by_match: dict[int, list[sqlite3.Row]] = {}
            if rows:
                placeholders = ",".join("?" for _ in rows)
                outcome_rows = db.execute(
                    "SELECT match_id, horizon_seconds, target_at, status, observed_at, source, price_sol, "
                    "liquidity_sol, gross_mark_return, estimated_net_mark_return, exit_feasibility, "
                    "executable_sellability_verified, unavailable_reason "
                    f"FROM narrative_outcomes WHERE match_id IN ({placeholders}) ORDER BY match_id, horizon_seconds",
                    tuple(row["match_id"] for row in rows),
                ).fetchall()
                for outcome in outcome_rows:
                    outcomes_by_match.setdefault(int(outcome["match_id"]), []).append(outcome)
        result = []
        for row in rows:
            item = dict(row)
            item["match_evidence"] = json.loads(item.pop("match_evidence_json"))
            engagement = item.pop("engagement_json")
            item["engagement"] = json.loads(engagement) if engagement else None
            outcomes = outcomes_by_match.get(int(item["match_id"]), [])
            item["hypothetical_outcomes"] = [
                {key: value for key, value in dict(outcome).items() if key != "match_id"}
                for outcome in outcomes
            ]
            observed_outcome_times = [
                parse_timestamp(outcome["observed_at"])
                for outcome in outcomes
                if outcome["status"] == "observed_mark" and outcome["observed_at"]
            ]
            event_detected = parse_timestamp(item.get("detected_at"))
            event_published = parse_timestamp(item.get("published_at"))
            completed = parse_timestamp(item.get("match_detected_at"))
            discovered = parse_timestamp(item.get("token_discovered_at"))
            source_created = parse_timestamp(item.get("token_source_created_at"))
            item["timing_evidence"] = {
                "published_at": event_published.isoformat() if event_published else None,
                "local_detected_at": event_detected.isoformat() if event_detected else None,
                "provider_to_local_detection_seconds": item.get("detection_latency_s"),
                "rule_match_completed_at": completed.isoformat() if completed else None,
                "detection_to_match_completion_seconds": (
                    round((completed - event_detected).total_seconds(), 3)
                    if completed and event_detected
                    else None
                ),
                "time_since_local_discovery_seconds": (
                    round((event_detected - discovered).total_seconds(), 3)
                    if discovered and event_detected and discovered <= event_detected
                    else None
                ),
                "time_since_source_creation_seconds": (
                    round((event_detected - source_created).total_seconds(), 3)
                    if source_created and event_detected and source_created <= event_detected
                    else None
                ),
                "first_executable_entry_at": None,
                "first_post_event_observed_mark_at": (
                    min(observed_outcome_times).isoformat() if observed_outcome_times else None
                ),
                "first_executable_exit_at": None,
                "entry_mark_observed_at": item.get("entry_mark_observed_at"),
                "entry_mark_is_not_a_fill": True,
            }
            item["evidence_availability"] = {
                "token_association": "unverified_text_match",
                "token_relevance": item["match_evidence"],
                "source_identity": (
                    "public_handle_resolved_only; source credibility and authenticity unverified"
                    if item.get("author_did")
                    else "publisher feed endpoint recorded; source credibility not independently assessed"
                ),
                "narrative_originality": (
                    "exact_text_repeat_flag_only; semantic novelty is not assessed"
                ),
                "repeated_content": bool(item.get("repeated_content")),
                "engagement_velocity": "unavailable"
                if item["engagement"] is None
                else "single_observation_only",
                "social_engagement_growth": "unavailable_from_public_feed_adapter",
                "artificial_engagement_or_coordination": "not_assessed",
                "developer_and_holder_risk_at_event": "not_attached_to_narrative_match",
                "independent_buyer_growth": "unavailable_from_this_match_record",
                "liquidity_and_market_depth": (
                    "provider_estimate_only; not executable depth"
                    if item.get("entry_liquidity_sol") is not None
                    else "unavailable"
                ),
                "price_appreciation_before_detection": "unavailable_from_single_entry_anchor",
                "executable_sellability": "not_verified",
            }
            result.append(item)
        return result

    def record_match(self, event_id: int, token: dict[str, Any], evidence: list[str]) -> int | None:
        matched_at = utc_now()
        discovered_at = parse_timestamp(token.get("discovered_at"))
        source_created_at = parse_timestamp(token.get("source_created_at"))
        mark_at = parse_timestamp(token.get("price_observed_at"))
        liquidity_at = parse_timestamp(token.get("liquidity_observed_at"))
        price = token.get("price_sol")
        with self._lock, self._connect() as db:
            row = db.execute(
                "SELECT detected_at, is_stale FROM narrative_events WHERE event_id=?", (event_id,)
            ).fetchone()
            if row is None:
                return None
            detected = parse_timestamp(row["detected_at"])
            stale_event = bool(row["is_stale"])
            mark_age = (detected - mark_at).total_seconds() if mark_at and detected else None
            liquidity_age = (
                (detected - liquidity_at).total_seconds() if liquidity_at and detected else None
            )
            mark_fresh = (
                isinstance(price, int | float)
                and price > 0
                and mark_at is not None
                and mark_age is not None
                and 0 <= mark_age <= 90
            )
            liquidity_fresh = (
                isinstance(token.get("liquidity_sol"), int | float)
                and token["liquidity_sol"] >= 0
                and liquidity_age is not None
                and 0 <= liquidity_age <= 90
            )
            # A known token snapshot from after the post cannot be backfilled into an entry.
            temporal_order_ok = (
                detected is not None and discovered_at is not None and detected >= discovered_at
            )
            feasibility = (
                "fresh_observed_mark_only"
                if mark_fresh and temporal_order_ok and not stale_event
                else "unavailable_or_not_time_aligned"
            )
            cursor = db.execute(
                "INSERT OR IGNORE INTO narrative_matches "
                "(event_id, mint, match_evidence_json, association_status, match_detected_at, "
                "token_discovered_at, token_source_created_at, entry_mark_price_sol, entry_mark_observed_at, "
                "entry_mark_source, entry_mark_age_s, entry_liquidity_sol, entry_liquidity_observed_at, entry_feasibility) "
                "VALUES (?, ?, ?, 'unverified_text_match', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    event_id,
                    token["mint"],
                    _json(evidence),
                    matched_at.isoformat(),
                    discovered_at.isoformat() if discovered_at else None,
                    source_created_at.isoformat() if source_created_at else None,
                    float(price) if mark_fresh and temporal_order_ok and not stale_event else None,
                    mark_at.isoformat()
                    if mark_fresh and temporal_order_ok and not stale_event
                    else None,
                    str(token.get("price_source") or "unavailable")
                    if mark_fresh and temporal_order_ok and not stale_event
                    else None,
                    round(mark_age, 3) if mark_age is not None else None,
                    float(token["liquidity_sol"])
                    if liquidity_fresh and temporal_order_ok and not stale_event
                    else None,
                    liquidity_at.isoformat()
                    if liquidity_fresh and temporal_order_ok and not stale_event
                    else None,
                    feasibility,
                ),
            )
            if not cursor.rowcount:
                return None
            match_id = cursor.lastrowid
            unavailable_reason = (
                "social_event_is_stale"
                if stale_event
                else "token_discovery_time_unavailable"
                if discovered_at is None
                else "token_discovered_after_social_event"
                if not temporal_order_ok
                else None
            )
            outcome_status = "unavailable" if unavailable_reason else "pending"
            for horizon in NARRATIVE_HORIZONS_SECONDS:
                target = detected + timedelta(seconds=horizon)
                db.execute(
                    "INSERT INTO narrative_outcomes(match_id, horizon_seconds, target_at, status, "
                    "exit_feasibility, unavailable_reason) VALUES (?, ?, ?, ?, 'unknown', ?)",
                    (match_id, horizon, target.isoformat(), outcome_status, unavailable_reason),
                )
            return int(match_id)

    def pending_matches(self) -> list[dict[str, Any]]:
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT m.*, e.detected_at, e.is_stale FROM narrative_matches m "
                "JOIN narrative_events e USING(event_id) "
                "WHERE EXISTS (SELECT 1 FROM narrative_outcomes o WHERE o.match_id=m.match_id AND o.status='pending') "
                "ORDER BY m.match_detected_at LIMIT ?",
                (PENDING_MATCH_LIMIT,),
            ).fetchall()
        return [dict(row) for row in rows]

    def record_market_mark(
        self,
        match_id: int,
        observed_at: datetime,
        price_sol: float | None,
        liquidity_sol: float | None,
        source: str,
    ) -> int:
        now = utc_now()
        updated = 0
        with self._lock, self._connect() as db:
            match = db.execute(
                "SELECT * FROM narrative_matches WHERE match_id=?", (match_id,)
            ).fetchone()
            if match is None:
                return 0
            target_rows = db.execute(
                "SELECT * FROM narrative_outcomes WHERE match_id=? AND status='pending' ORDER BY horizon_seconds",
                (match_id,),
            ).fetchall()
            entry = match["entry_mark_price_sol"]
            for outcome in target_rows:
                target = parse_timestamp(outcome["target_at"])
                if target is None:
                    continue
                horizon = int(outcome["horizon_seconds"])
                grace_s = max(2, horizon)
                stamp = observed_at.astimezone(UTC)
                if target <= stamp <= target + timedelta(seconds=grace_s):
                    gross = (
                        (float(price_sol) / float(entry) - 1.0)
                        if entry and price_sol and price_sol > 0
                        else None
                    )
                    status = "observed_mark" if gross is not None else "unavailable"
                    reason = None if gross is not None else "valid_entry_or_exit_mark_unavailable"
                    db.execute(
                        "UPDATE narrative_outcomes SET status=?, observed_at=?, source=?, price_sol=?, "
                        "liquidity_sol=?, gross_mark_return=?, exit_feasibility='not_verified', "
                        "executable_sellability_verified=0, unavailable_reason=? WHERE outcome_id=?",
                        (
                            status,
                            stamp.isoformat(),
                            source,
                            price_sol,
                            liquidity_sol,
                            gross,
                            reason,
                            outcome["outcome_id"],
                        ),
                    )
                    updated += 1
                elif now > target + timedelta(seconds=grace_s):
                    db.execute(
                        "UPDATE narrative_outcomes SET status='unavailable', exit_feasibility='unknown', "
                        "unavailable_reason='no_time_aligned_market_observation' WHERE outcome_id=?",
                        (outcome["outcome_id"],),
                    )
                    updated += 1
        return updated

    def expire_outcomes(self, now: datetime | None = None) -> int:
        current = (now or utc_now()).astimezone(UTC)
        changed = 0
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT outcome_id, target_at, horizon_seconds FROM narrative_outcomes WHERE status='pending' LIMIT 1000"
            ).fetchall()
            for row in rows:
                target = parse_timestamp(row["target_at"])
                grace_s = max(2, int(row["horizon_seconds"]))
                if target and current > target + timedelta(seconds=grace_s):
                    db.execute(
                        "UPDATE narrative_outcomes SET status='unavailable', unavailable_reason='no_time_aligned_market_observation' "
                        "WHERE outcome_id=? AND status='pending'",
                        (row["outcome_id"],),
                    )
                    changed += 1
        return changed

    def trending(self, since: datetime | None = None) -> list[dict[str, Any]]:
        cutoff = (since or utc_now() - timedelta(days=1)).astimezone(UTC).isoformat()
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT topics_json, detected_at, content FROM narrative_events "
                "WHERE detected_at>=? AND is_stale=0 ORDER BY detected_at DESC LIMIT 5000",
                (cutoff,),
            ).fetchall()
        counts: Counter[str] = Counter()
        latest: dict[str, str] = {}
        for row in rows:
            if not market_relevance_evidence(str(row["content"] or ""))["market_relevant"]:
                continue
            try:
                topics = json.loads(row["topics_json"])
            except json.JSONDecodeError:
                continue
            for topic in topics:
                counts[str(topic)] += 1
                latest[str(topic)] = max(latest.get(str(topic), ""), row["detected_at"])
        return [
            {
                "topic": topic,
                "event_count": count,
                "latest_detected_at": latest[topic],
                "score": None,
                "score_reason": "No calibrated narrative-impact score exists.",
            }
            for topic, count in counts.most_common(30)
        ]

    def edge_summary(self) -> dict[str, Any]:
        attention_dynamics = self.attention_dynamics()
        with self._lock, self._connect() as db:
            event_count = int(db.execute("SELECT COUNT(*) FROM narrative_events").fetchone()[0])
            fresh_events = int(
                db.execute("SELECT COUNT(*) FROM narrative_events WHERE is_stale=0").fetchone()[0]
            )
            relevant_counts = db.execute(
                "SELECT COUNT(*), "
                "SUM(CASE WHEN is_stale=0 THEN 1 ELSE 0 END) "
                "FROM narrative_events WHERE relevance_evidence_json LIKE '%\"market_relevant\":true%'"
            ).fetchone()
            annotated_count = int(
                db.execute(
                    "SELECT COUNT(*) FROM narrative_events "
                    "WHERE relevance_evidence_json LIKE '%\"market_relevant\":%'"
                ).fetchone()[0]
            )
            matches = int(db.execute("SELECT COUNT(*) FROM narrative_matches").fetchone()[0])
            unique_mints = int(
                db.execute("SELECT COUNT(DISTINCT mint) FROM narrative_matches").fetchone()[0]
            )
            outcomes = db.execute(
                "SELECT horizon_seconds, status, gross_mark_return, executable_sellability_verified "
                "FROM narrative_outcomes ORDER BY horizon_seconds"
            ).fetchall()
            event_latencies = db.execute(
                "SELECT provider, detection_latency_s, is_stale FROM narrative_events "
                "ORDER BY detected_at DESC LIMIT ?",
                (MAX_EVENT_ROWS,),
            ).fetchall()
        by_horizon: dict[int, list[sqlite3.Row]] = {}
        for outcome in outcomes:
            by_horizon.setdefault(int(outcome["horizon_seconds"]), []).append(outcome)
        summary = []
        for horizon in NARRATIVE_HORIZONS_SECONDS:
            items = by_horizon.get(horizon, [])
            observed = [
                float(item["gross_mark_return"])
                for item in items
                if item["status"] == "observed_mark" and item["gross_mark_return"] is not None
            ]
            summary.append(
                {
                    "horizon_seconds": horizon,
                    "matched_events": len(items),
                    "observed_marks": len(observed),
                    "unavailable": sum(item["status"] == "unavailable" for item in items),
                    "pending": sum(item["status"] == "pending" for item in items),
                    "mean_gross_mark_return": sum(observed) / len(observed) if observed else None,
                    "median_gross_mark_return": median(observed) if observed else None,
                    "sellability_verified": sum(
                        bool(item["executable_sellability_verified"]) for item in items
                    ),
                    "net_executable_return": None,
                }
            )
        latency_groups: dict[str, list[float]] = {}
        stale_by_provider: Counter[str] = Counter()
        total_by_provider: Counter[str] = Counter()
        for row in event_latencies:
            provider = str(row["provider"])
            total_by_provider[provider] += 1
            stale_by_provider[provider] += int(bool(row["is_stale"]))
            latency = row["detection_latency_s"]
            if isinstance(latency, int | float) and math.isfinite(latency) and latency >= 0:
                latency_groups.setdefault(provider, []).append(float(latency))
        latency_summary = []
        for provider in sorted(total_by_provider):
            samples = latency_groups.get(provider, [])
            latency_summary.append(
                {
                    "provider": provider,
                    "event_count": total_by_provider[provider],
                    "stale_event_count": stale_by_provider[provider],
                    "latency_sample_count": len(samples),
                    "min_seconds": min(samples) if samples else None,
                    "median_seconds": median(samples) if samples else None,
                    "mean_seconds": sum(samples) / len(samples) if samples else None,
                    "max_seconds": max(samples) if samples else None,
                    "basis": "provider publication timestamp to local receipt; nonnegative observations only",
                }
            )
        return {
            "research_only": True,
            "event_count": event_count,
            "fresh_events": fresh_events,
            "market_relevant_events": int(relevant_counts[0] or 0),
            "fresh_market_relevant_events": int(relevant_counts[1] or 0),
            "events_with_unclassified_legacy_relevance": max(0, event_count - annotated_count),
            "token_matches": matches,
            "unique_mints": unique_mints,
            "detection_latency_by_provider": latency_summary,
            "attention_dynamics": attention_dynamics,
            "hypotheses": self.hypotheses(),
            "outcomes_by_horizon": summary,
            "comparisons": {
                "random_matched_baseline": "awaiting sufficient time-aligned observations",
                "market_data_only": "awaiting prospective cohort",
                "existing_momentum": "not comparable until token/time anchors overlap",
                "no_trade": "no position is opened; cash exposure is zero",
            },
            "profitability_claim": "not_established",
            "warnings": [
                "Price observations are marks, not executable returns.",
                "Social identity does not prove post authenticity or token association.",
            ],
        }

    def attention_dynamics(self, now: datetime | None = None) -> dict[str, Any]:
        """Summarize recent configured-source attention without implying market-wide reach.

        Counts are grouped by the existing deterministic narrative key. The bounded
        sample is timestamp-normalized in Python so offset-bearing legacy timestamps
        cannot be compared lexicographically. Token references remain unverified.
        """
        current = (now or utc_now()).astimezone(UTC)
        current_start = current - timedelta(hours=1)
        previous_start = current - timedelta(hours=2)
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT event_id, provider, author_did, narrative_key, repeated_content, detected_at, content "
                "FROM narrative_events WHERE is_stale=0 ORDER BY detected_at DESC LIMIT 5000"
            ).fetchall()

        buckets: dict[str, dict[str, Any]] = {}
        selected_event_ids: list[int] = []
        relevant_rows = []
        source_window_count = 0
        for row in rows:
            detected = parse_timestamp(row["detected_at"])
            if detected is None:
                continue
            detected = detected.astimezone(UTC)
            if detected > current or detected < previous_start:
                continue
            source_window_count += 1
            if not market_relevance_evidence(str(row["content"] or ""))["market_relevant"]:
                continue
            relevant_rows.append(row)
            key = str(row["narrative_key"] or "unclassified")[:160]
            bucket = buckets.setdefault(
                key,
                {
                    "current_count": 0,
                    "previous_count": 0,
                    "current_sources": Counter(),
                    "current_repeated": 0,
                    "current_event_ids": [],
                    "latest_detected_at": None,
                },
            )
            is_current = detected >= current_start
            if is_current:
                bucket["current_count"] += 1
                source = str(row["author_did"] or row["provider"] or "unknown")
                bucket["current_sources"][source] += 1
                bucket["current_repeated"] += int(bool(row["repeated_content"]))
                bucket["current_event_ids"].append(int(row["event_id"]))
                selected_event_ids.append(int(row["event_id"]))
                stamp = detected.isoformat()
                if bucket["latest_detected_at"] is None or stamp > bucket["latest_detected_at"]:
                    bucket["latest_detected_at"] = stamp
            else:
                bucket["previous_count"] += 1

        mint_refs: dict[int, set[str]] = {}
        if selected_event_ids:
            with self._lock, self._connect() as db:
                for offset in range(0, len(selected_event_ids), 400):
                    chunk = selected_event_ids[offset : offset + 400]
                    placeholders = ",".join("?" for _ in chunk)
                    matches = db.execute(
                        f"SELECT event_id, mint, match_detected_at FROM narrative_matches "
                        f"WHERE event_id IN ({placeholders})",
                        chunk,
                    ).fetchall()
                    for event_id, mint, matched_at in matches:
                        at = parse_timestamp(matched_at)
                        if at is not None and at <= current:
                            mint_refs.setdefault(int(event_id), set()).add(mint)

        themes: list[dict[str, Any]] = []
        for key, bucket in buckets.items():
            current_count = int(bucket["current_count"])
            previous_count = int(bucket["previous_count"])
            min_events = 3
            enough = current_count >= min_events and previous_count >= min_events
            if previous_count >= min_events:
                acceleration_pct = round(
                    (current_count - previous_count) / previous_count * 100.0, 2
                )
                acceleration_state = "measurable"
            elif current_count >= min_events:
                acceleration_pct = None
                acceleration_state = "new_or_no_baseline"
            else:
                acceleration_pct = None
                acceleration_state = "insufficient_sample"

            sources: Counter[str] = bucket["current_sources"]
            source_total = sum(sources.values())
            source_hhi = (
                round(sum((count / source_total) ** 2 for count in sources.values()), 4)
                if source_total
                else None
            )
            repeated_share = (
                round(int(bucket["current_repeated"]) / current_count, 4)
                if current_count >= 5
                else None
            )
            event_mints = sum(
                len(mint_refs.get(event_id, ())) for event_id in bucket["current_event_ids"]
            )
            themes.append(
                {
                    "narrative_key": key,
                    "current_1h_mentions": current_count,
                    "previous_1h_mentions": previous_count,
                    "attention_change_pct": acceleration_pct,
                    "attention_change_state": acceleration_state,
                    "sample_state": "sufficient_for_descriptive_comparison"
                    if enough
                    else "insufficient_sample",
                    "unique_configured_sources_1h": len(sources),
                    "source_concentration_hhi_1h": source_hhi,
                    "repeated_content_share_1h": repeated_share,
                    "repeated_content_state": "measured"
                    if repeated_share is not None
                    else "insufficient_sample",
                    "unverified_mint_references_1h": event_mints,
                    "distinct_associated_mints_1h": len(
                        set().union(*(mint_refs.get(i, set()) for i in bucket["current_event_ids"]))
                    ),
                    "latest_detected_at": bucket["latest_detected_at"],
                }
            )
        themes.sort(
            key=lambda item: (
                item["current_1h_mentions"],
                item["unique_configured_sources_1h"],
                item["narrative_key"],
            ),
            reverse=True,
        )
        return {
            "window_seconds": 3600,
            "minimum_events_per_window": 3,
            "sampled_recent_events": len(relevant_rows),
            "source_events_sampled": source_window_count,
            "non_market_events_excluded": max(0, source_window_count - len(relevant_rows)),
            "themes": themes[:20],
            "state": "descriptive_only" if themes else "no_recent_events",
            "scope": "Only non-stale events from configured sources; not network-wide attention.",
            "limitations": [
                "Attention change is a count comparison, not a calibrated impact or profit score.",
                "Source concentration is calculated over configured authors only.",
                "Repeated-content share is available only with at least five current-window events.",
                "Mint references are text matches and remain unverified associations.",
                "Token crowding and market-wide narrative saturation are not established by this feed.",
            ],
        }

    def hypotheses(self) -> list[dict[str, Any]]:
        with self._lock, self._connect() as db:
            rows = db.execute(
                "SELECT hypothesis_id, registered_at, protocol_json, protocol_sha256 "
                "FROM narrative_preregistrations ORDER BY registered_at, hypothesis_id"
            ).fetchall()
        result = []
        for row in rows:
            try:
                protocol = json.loads(row["protocol_json"])
            except json.JSONDecodeError:
                protocol = {}
            result.append(
                {
                    "hypothesis_id": row["hypothesis_id"],
                    "classification": protocol.get(
                        "classification",
                        "primary_confirmatory"
                        if row["hypothesis_id"] == PRIMARY_HYPOTHESIS["hypothesis_id"]
                        else "exploratory",
                    ),
                    "registered_at": row["registered_at"],
                    "protocol_sha256": row["protocol_sha256"],
                    "protocol": protocol,
                    "evaluation_state": "awaiting_prospective_coverage",
                    "no_result_claimed": True,
                }
            )
        return result

    def status(self) -> dict[str, Any]:
        with self._lock, self._connect() as db:
            provider_rows = db.execute(
                "SELECT * FROM narrative_provider_state ORDER BY provider"
            ).fetchall()
            source_count = int(
                db.execute("SELECT COUNT(*) FROM narrative_sources WHERE enabled=1").fetchone()[0]
            )
            total_events = int(db.execute("SELECT COUNT(*) FROM narrative_events").fetchone()[0])
            fresh = int(
                db.execute("SELECT COUNT(*) FROM narrative_events WHERE is_stale=0").fetchone()[0]
            )
            latest = db.execute("SELECT MAX(detected_at) FROM narrative_events").fetchone()[0]
            registration = db.execute(
                "SELECT registered_at, protocol_sha256 FROM narrative_preregistrations WHERE hypothesis_id=?",
                (PRIMARY_HYPOTHESIS["hypothesis_id"],),
            ).fetchone()
            cursor_row = db.execute(
                "SELECT value FROM narrative_meta WHERE key='bluesky_jetstream_v1_cursor_us'"
            ).fetchone()
        cursor_at = None
        if cursor_row:
            try:
                cursor_at = datetime.fromtimestamp(int(cursor_row[0]) / 1_000_000, UTC).isoformat()
            except (TypeError, ValueError, OSError, OverflowError):
                cursor_at = None
        usage = shutil.disk_usage(self.path.parent if self.path.parent.exists() else Path.cwd())
        size = self.path.stat().st_size if self.path.exists() else 0
        return {
            "enabled": True,
            "storage_path": str(self.path),
            "storage_bytes": size,
            "event_storage_cap_bytes": MAX_STORE_BYTES,
            "row_cap": MAX_EVENT_ROWS,
            "free_disk_bytes": usage.free,
            "free_disk_guard_bytes": MIN_FREE_BYTES,
            "source_count": source_count,
            "events_total": total_events,
            "fresh_events": fresh,
            "latest_detected_at": latest,
            "bluesky_resume_cursor_at": cursor_at,
            "providers": [
                dict(row) | {"details": json.loads(row["details_json"])} for row in provider_rows
            ],
            "local_semantic_classifier": classifier_status(),
            "x_api": {
                "state": "not_connected",
                "reason": "X post reads are pay-per-use; no paid calls are enabled.",
            },
            "primary_hypothesis": {
                "hypothesis_id": PRIMARY_HYPOTHESIS["hypothesis_id"],
                "registered_at": registration["registered_at"] if registration else None,
                "protocol_sha256": registration["protocol_sha256"] if registration else None,
            },
        }


TokenCatalogProvider = Callable[[], Awaitable[list[dict[str, Any]]]]
TokenMarketProvider = Callable[[list[str]], Awaitable[dict[str, dict[str, Any]]]]
NotifyProvider = Callable[[str, str], Awaitable[bool]]


class NarrativeEngine:
    def __init__(
        self,
        store: NarrativeStore,
        *,
        token_catalog_provider: TokenCatalogProvider,
        token_market_provider: TokenMarketProvider,
        notify: NotifyProvider | None = None,
        enabled: bool = True,
        j7_access_token: str | None = None,
        j7_handles: tuple[str, ...] = (),
        j7_session_store: J7SessionStore | None = None,
        paper_signal: Callable[[int, NarrativeEvent], Awaitable[None]] | None = None,
        paper_worker: Callable[[], Awaitable[None]] | None = None,
        quote_signal: Callable[[int, NarrativeEvent], Awaitable[None]] | None = None,
        quote_worker: Callable[[], Awaitable[None]] | None = None,
        exact_catalog_provider: Callable[[list[str]], Awaitable[list[dict[str, Any]]]]
        | None = None,
    ) -> None:
        self.store = store
        self.token_catalog_provider = token_catalog_provider
        self.token_market_provider = token_market_provider
        self.notify = notify
        self.enabled = enabled
        self._j7_access_token = j7_access_token
        self._j7_session_store = j7_session_store
        self._j7_details: dict[str, Any] = {}
        self.paper_signal = paper_signal
        self.paper_worker = paper_worker
        self.quote_signal = quote_signal
        self.quote_worker = quote_worker
        self.exact_catalog_provider = exact_catalog_provider
        self._j7_handles = frozenset(
            handle.strip().lstrip("@").casefold() for handle in j7_handles if handle.strip()
        )
        self.running = False
        self.last_catalog_refresh_at: datetime | None = None
        self.last_error_type: str | None = None
        self.catalog: list[dict[str, Any]] = []
        self._stop = asyncio.Event()
        self._sources_changed = asyncio.Event()
        self._last_store_status = 0.0
        self._disk_guard_ok = True

    def source_list_changed(self) -> None:
        self._sources_changed.set()

    async def run(self) -> None:
        if not self.enabled:
            self.store.record_provider_state("narrative_engine", "disabled")
            return
        await asyncio.to_thread(self.store.initialize)
        disk = shutil.disk_usage(
            self.store.path.parent if self.store.path.parent.exists() else Path.cwd()
        )
        self._disk_guard_ok = disk.free >= MIN_FREE_BYTES
        if not self._disk_guard_ok:
            self.store.record_provider_state(
                "narrative_engine", "suspended_low_disk", error_type="minimum_free_disk_guard"
            )
            return
        self.running = True
        self._stop.clear()
        self.store.record_provider_state("narrative_engine", "running", success=True)
        tasks = [
            asyncio.create_task(self._rss_loop(), name="narrative-coindesk-rss"),
            asyncio.create_task(self._jetstream_loop(), name="narrative-bluesky-jetstream"),
            asyncio.create_task(self._catalog_loop(), name="narrative-token-catalog"),
            asyncio.create_task(self._outcome_loop(), name="narrative-outcome-recorder"),
        ]
        if self.paper_worker:
            tasks.append(asyncio.create_task(self.paper_worker(), name="narrative-paper-research"))
        if self.quote_worker:
            tasks.append(asyncio.create_task(self.quote_worker(), name="narrative-quote-research"))
        j7_configured = self._j7_session_store is not None or bool(self._j7_access_token)
        if j7_configured and self._j7_handles:
            tasks.append(
                asyncio.create_task(
                    run_j7_feed(
                        self._j7_access_token,
                        self._on_j7_post,
                        self._j7_status,
                        session_store=self._j7_session_store,
                        watched_handles=self._j7_handles,
                    ),
                    name="narrative-j7tracker",
                )
            )
        else:
            await self._j7_status(
                "needs_watched_handles" if j7_configured else "needs_access_token", {}
            )
        try:
            await self._stop.wait()
        finally:
            self.running = False
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.store.record_provider_state("narrative_engine", "stopped")

    async def stop(self) -> None:
        self._stop.set()
        self._sources_changed.set()

    async def _j7_status(self, state: str, details: dict[str, Any]) -> None:
        self._j7_details.update(details)
        await asyncio.to_thread(
            self.store.record_provider_state,
            "j7tracker",
            state,
            details=self._j7_details.copy(),
            success=state in {"authenticated_awaiting_live", "renewed"},
        )

    async def _on_j7_post(self, kind: str, data: dict[str, Any], received: datetime) -> None:
        event = parse_j7_post(kind, data, received)
        if event is None or event.author_handle not in self._j7_handles:
            return
        event_id, inserted = await asyncio.to_thread(
            self.store.record_event, event, source_configured=True
        )
        if inserted and event_id is not None and event.event_kind != "retweet":
            await self._j7_status("receiving", {})
            if self.paper_signal:
                await self.paper_signal(event_id, event)
            if self.quote_signal:
                await self.quote_signal(event_id, event)
            await self._match_event(event_id, event)

    async def _rss_loop(self, interval_s: float = 60.0) -> None:
        while not self._stop.is_set():
            self.store.record_provider_state(RSS_SOURCE, "connecting", attempt=True)
            try:
                async with httpx.AsyncClient(
                    timeout=httpx.Timeout(10.0, connect=5.0),
                    follow_redirects=True,
                    max_redirects=3,
                    headers={"User-Agent": "HAISE-Narrative-Research/1.0 (read-only public RSS)"},
                ) as client:
                    response = await client.get(COINDESK_RSS_URL)
                    response.raise_for_status()
                    if len(response.content) > MAX_RSS_BYTES or response.url.host not in {
                        "www.coindesk.com",
                        "coindesk.com",
                    }:
                        raise ValueError("RSS response exceeded fixed source policy")
                    events = parse_rss_feed(response.content)
                    inserted = 0
                    for event in events:
                        _event_id, did_insert = await asyncio.to_thread(
                            self.store.record_event, event
                        )
                        inserted += int(did_insert)
                    self.store.record_provider_state(
                        RSS_SOURCE,
                        "healthy" if events else "empty_feed",
                        success=True,
                        event_increment=0,
                        details={
                            "items_received": len(events),
                            "items_persisted": inserted,
                            "feed_source_timestamped": True,
                        },
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error_type = type(exc).__name__
                self.store.record_provider_state(
                    RSS_SOURCE, "unhealthy", error_type=type(exc).__name__
                )
                logger.warning("Narrative RSS poll failed (%s)", type(exc).__name__)
            await asyncio.sleep(interval_s)

    async def _jetstream_loop(self) -> None:
        retry_s = 2.0
        while not self._stop.is_set():
            sources = await asyncio.to_thread(self.store.enabled_sources)
            dids = sorted({source["did"] for source in sources})
            if not dids:
                self.store.record_provider_state(
                    "bluesky_jetstream", "waiting_for_configured_accounts"
                )
                self._sources_changed.clear()
                try:
                    await asyncio.wait_for(self._sources_changed.wait(), timeout=30.0)
                except TimeoutError:
                    pass
                continue
            params: list[tuple[str, str]] = [
                ("collections", "app.bsky.feed.post"),
                ("kinds", "commit"),
            ]
            params.extend(("dids", did) for did in dids)
            saved_cursor = await asyncio.to_thread(
                self.store.get_meta, "bluesky_jetstream_v1_cursor_us"
            )
            if saved_cursor and saved_cursor.isdigit():
                params.append(("cursor", saved_cursor))
            url = JETSTREAM_URL + "?" + urlencode(params)
            source_by_did = {source["did"]: source for source in sources}
            try:
                self.store.record_provider_state(
                    "bluesky_jetstream",
                    "connecting",
                    attempt=True,
                    details={"configured_sources": len(dids)},
                )
                async with websockets.connect(
                    url,
                    open_timeout=8,
                    close_timeout=3,
                    max_size=2_000_000,
                    ping_interval=20,
                    ping_timeout=20,
                ) as socket:
                    retry_s = 2.0
                    self.store.record_provider_state(
                        "bluesky_jetstream",
                        "connected",
                        success=True,
                        details={"configured_sources": len(dids)},
                    )
                    while not self._stop.is_set():
                        receive = asyncio.create_task(socket.recv())
                        changed = asyncio.create_task(self._sources_changed.wait())
                        done, pending = await asyncio.wait(
                            {receive, changed}, return_when=asyncio.FIRST_COMPLETED
                        )
                        for task in pending:
                            task.cancel()
                        await asyncio.gather(*pending, return_exceptions=True)
                        if changed in done and self._sources_changed.is_set():
                            self._sources_changed.clear()
                            break
                        raw = receive.result()
                        event = parse_jetstream_message(raw)
                        if event is None:
                            continue
                        source = source_by_did.get(event.author_did or "")
                        if source is None:
                            continue
                        event = NarrativeEvent(
                            **(event.__dict__ | {"author_handle": source["handle"]})
                        )
                        event_id, inserted = await asyncio.to_thread(
                            self.store.record_event, event, source_configured=True
                        )
                        if inserted and event_id is not None and not self._is_stale(event):
                            await self._match_event(event_id, event)
                        # Save after durable event insert/dedup. A crash in between
                        # replays safely because external_id is unique.
                        cursor_us = (
                            int(event.provider_event_at.timestamp() * 1_000_000)
                            if event.provider_event_at
                            else 0
                        )
                        if cursor_us:
                            await asyncio.to_thread(self.store.save_bluesky_cursor, cursor_us)
                        self._maybe_refresh_provider_status(event)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error_type = type(exc).__name__
                self.store.record_provider_state(
                    "bluesky_jetstream", "unhealthy", error_type=type(exc).__name__
                )
                logger.warning("Bluesky Jetstream connection failed (%s)", type(exc).__name__)
                try:
                    await asyncio.wait_for(self._sources_changed.wait(), timeout=retry_s)
                except TimeoutError:
                    pass
                self._sources_changed.clear()
                retry_s = min(300.0, retry_s * 2)

    def _maybe_refresh_provider_status(self, event: NarrativeEvent) -> None:
        now = time.monotonic()
        if now - self._last_store_status >= 30:
            self.store.record_provider_state(
                "bluesky_jetstream",
                "receiving",
                success=True,
                event_at=event.published_at,
                details={"configured_sources_only": True},
            )
            self._last_store_status = now

    def _is_stale(self, event: NarrativeEvent) -> bool:
        if event.published_at is None:
            return True
        age_seconds = (event.detected_at - event.published_at).total_seconds()
        return age_seconds < -30 or age_seconds > 300

    async def _match_event(self, event_id: int, event: NarrativeEvent) -> None:
        if (
            self._is_stale(event)
            or event.event_kind == "retweet"
            or (utc_now() - event.detected_at).total_seconds() > 300
            or not market_relevance_evidence(event.text)["market_relevant"]
        ):
            return
        catalog = self.catalog
        if self.exact_catalog_provider:
            indexed = {str(item.get("mint")) for item in catalog}
            missing = [mint for mint in exact_mint_mentions(event.text) if mint not in indexed][:6]
            if missing:
                catalog = [*catalog, *await self.exact_catalog_provider(missing)]
        result = await asyncio.to_thread(match_token_mentions, event.text, catalog)
        if not result["matches"]:
            return
        by_mint = {str(token.get("mint")): token for token in catalog}
        matches = result["matches"]
        market_data = await self.token_market_provider([str(match["mint"]) for match in matches])
        for match in matches:
            token = by_mint.get(match["mint"])
            if token is None:
                continue
            market = market_data.get(str(match["mint"]), {})
            matched_token = dict(token)
            matched_token.update(
                {
                    "price_sol": market.get("price_sol"),
                    "price_observed_at": market.get("observed_at"),
                    "price_source": market.get("source"),
                    "liquidity_sol": market.get("liquidity_sol"),
                    "liquidity_observed_at": market.get("observed_at"),
                }
            )
            match_id = await asyncio.to_thread(
                self.store.record_match, event_id, matched_token, match["evidence"]
            )
            if (
                match_id
                and not self._is_stale(event)
                and self.notify
                and not (event.provider == "j7tracker" and self.paper_signal)
                and "exact_mint_mention" in match["evidence"]
            ):
                # send once per event with a persistent key; notification says the association is unverified.
                await self.notify(
                    self._alert_message(event, event_id),
                    "research-watchlist:narrative:"
                    + hashlib.sha256(event.external_id.encode()).hexdigest(),
                )

    def _alert_message(self, event: NarrativeEvent, event_id: int) -> str:
        matches = self.store.matches_for_event(event_id)
        token_text = ", ".join(match["mint"][:10] + "…" for match in matches[:3]) or "unmatched"
        return (
            "[RESEARCH ALERT — NOT A TRADING RECOMMENDATION]\n"
            f"Public post from @{event.author_handle or 'configured source'} referenced {token_text}.\n"
            f"Detected {event.detected_at.isoformat()}; publication {event.published_at.isoformat() if event.published_at else 'unknown'}.\n"
            "Association and announcement authenticity are unverified; no order or portfolio position was created."
        )

    async def _catalog_loop(self, interval_s: float = 30.0) -> None:
        while not self._stop.is_set():
            try:
                self.catalog = (await self.token_catalog_provider())[:CATALOG_LIMIT]
                self.last_catalog_refresh_at = utc_now()
                recent = await asyncio.to_thread(self.store.recent_events, 100)
                for event_row in recent:
                    if event_row.get("matched_tokens") or event_row.get("is_stale"):
                        continue
                    reconstructed = NarrativeEvent(
                        platform=event_row["platform"],
                        provider=event_row["provider"],
                        external_id=event_row["external_id"],
                        author_did=event_row.get("author_did"),
                        author_handle=event_row.get("author_handle"),
                        published_at=parse_timestamp(event_row.get("published_at")),
                        detected_at=parse_timestamp(event_row.get("detected_at")) or utc_now(),
                        text=event_row.get("content", ""),
                        event_kind=event_row.get("event_kind", "post"),
                    )
                    await self._match_event(int(event_row["event_id"]), reconstructed)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error_type = type(exc).__name__
                self.store.record_provider_state(
                    "narrative_catalog", "unhealthy", error_type=type(exc).__name__
                )
                logger.warning("Narrative token catalog refresh failed (%s)", type(exc).__name__)
            await asyncio.sleep(interval_s)

    async def _outcome_loop(self, interval_s: float = 5.0) -> None:
        while not self._stop.is_set():
            try:
                matches = await asyncio.to_thread(self.store.pending_matches)
                if matches:
                    mints = sorted({str(row["mint"]) for row in matches})
                    markets = await self.token_market_provider(mints)
                    for mint, market in markets.items():
                        stamp = parse_timestamp(market.get("observed_at"))
                        price = market.get("price_sol")
                        if stamp is None:
                            continue
                        for match in matches:
                            if match["mint"] != mint:
                                continue
                            await asyncio.to_thread(
                                self.store.record_market_mark,
                                int(match["match_id"]),
                                stamp,
                                float(price)
                                if isinstance(price, int | float) and price > 0
                                else None,
                                float(market["liquidity_sol"])
                                if isinstance(market.get("liquidity_sol"), int | float)
                                else None,
                                str(market.get("source") or "unavailable"),
                            )
                await asyncio.to_thread(self.store.expire_outcomes)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error_type = type(exc).__name__
                logger.warning("Narrative outcome collection failed (%s)", type(exc).__name__)
            await asyncio.sleep(interval_s)

    async def resolve_and_add_source(self, handle: str) -> dict[str, Any]:
        normalized = handle.strip().lower().lstrip("@")
        if len(normalized) > MAX_SOURCE_HANDLE_LENGTH or not re.fullmatch(
            r"[a-z0-9][a-z0-9.-]{0,251}[a-z0-9]", normalized
        ):
            raise ValueError("Enter a Bluesky handle such as name.bsky.social.")
        async with httpx.AsyncClient(timeout=httpx.Timeout(8.0, connect=4.0)) as client:
            response = await client.get(BLUESKY_RESOLVE_URL, params={"handle": normalized})
            if response.status_code == 404:
                raise ValueError("Bluesky could not resolve this public handle.")
            response.raise_for_status()
            payload = response.json()
        did = payload.get("did") if isinstance(payload, dict) else None
        if not isinstance(did, str):
            raise ValueError("Bluesky did not return a valid public identity.")
        source = await asyncio.to_thread(self.store.add_source, normalized, did)
        self.source_list_changed()
        return source

    async def status(self) -> dict[str, Any]:
        result = await asyncio.to_thread(self.store.status)
        result["running"] = self.running
        result["last_error_type"] = self.last_error_type
        result["token_catalog_size"] = len(self.catalog)
        result["token_catalog_refreshed_at"] = (
            self.last_catalog_refresh_at.isoformat() if self.last_catalog_refresh_at else None
        )
        result["configured_sources"] = await asyncio.to_thread(self.store.list_sources)
        result["resource_guard"] = (
            "healthy" if result["free_disk_bytes"] >= MIN_FREE_BYTES else "low_disk"
        )
        return result

    async def command_report(self, command: str) -> str:
        if command == "/socialstatus":
            state = await self.status()
            providers = state.get("providers", [])
            provider_text = (
                "; ".join(
                    f"{row['provider']}={row['state']} events={row['events_received']}"
                    for row in providers
                )
                or "No provider checks recorded yet."
            )
            return f"Narrative research source status: {provider_text}. J7Tracker supplies configured X sources. Bluesky configured sources={state['source_count']}; fresh stored events={state['fresh_events']}; total events={state['events_total']}. Narrative execution is simulated only."
        if command == "/trending":
            rows = await asyncio.to_thread(self.store.trending)
            return "Recent crypto-relevant source-tag counts (not an impact score):\n" + (
                "\n".join(f"{row['topic']}: {row['event_count']} events" for row in rows[:10])
                or "No fresh tagged events yet."
            )
        if command == "/narrativeedge":
            edge = await asyncio.to_thread(self.store.edge_summary)
            at_60 = next(row for row in edge["outcomes_by_horizon"] if row["horizon_seconds"] == 60)
            attention = edge.get("attention_dynamics", {})
            themes = attention.get("themes", [])[:3]
            theme_text = (
                "; ".join(
                    f"{item['narrative_key']}: {item['current_1h_mentions']} mentions, "
                    f"change={item['attention_change_pct']}%"
                    if item.get("attention_change_pct") is not None
                    else f"{item['narrative_key']}: {item['current_1h_mentions']} mentions, baseline insufficient"
                    for item in themes
                )
                or "no recent configured-source attention groups"
            )
            return (
                f"Narrative research only: all source events={edge['event_count']}, "
                f"crypto-relevant={edge['market_relevant_events']} "
                f"(fresh={edge['fresh_market_relevant_events']}), "
                f"legacy relevance unclassified={edge['events_with_unclassified_legacy_relevance']}, "
                f"token matches={edge['token_matches']}, unique mints={edge['unique_mints']}; "
                f"60s marks={at_60['observed_marks']}/{at_60['matched_events']}, "
                f"unavailable={at_60['unavailable']}, net executable returns=unknown, "
                f"sellability verified={at_60['sellability_verified']}. "
                f"Configured-source attention (not network-wide): {theme_text}. "
                "Mint associations are unverified; profitability is not established."
            )
        events = await asyncio.to_thread(
            self.store.recent_events,
            8,
            include_stale=False,
            market_relevant_only=True,
        )
        lines = []
        for event in events:
            snippet = str(event.get("content", ""))[:180]
            matches = event.get("matched_tokens", [])
            token_text = (
                ", ".join(str(row["mint"])[:8] + "…" for row in matches[:2]) or "no token match"
            )
            lines.append(
                f"{event['platform']} {event.get('author_handle') or event['provider']} · {token_text}\n{snippet}"
            )
        return "Recent fresh crypto-relevant public catalysts; research alerts only:\n" + (
            "\n\n".join(lines)
            or "No fresh crypto-relevant catalysts have been stored; unrelated configured-source posts remain only in source provenance and latency history."
        )
