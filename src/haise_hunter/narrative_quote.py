"""Associate live social posts with subsequently observed launches for quote-only research."""

from __future__ import annotations

import asyncio
import re
import time
from collections import Counter, OrderedDict
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import httpx

from haise_hunter.narrative import (
    NarrativeEvent,
    exact_mint_mentions,
    market_relevance_evidence,
    parse_timestamp,
)
from haise_hunter.narrative_paper import (
    QUOTE_LAUNCH_WINDOW,
    NarrativePaperService,
    QuoteAssociation,
)

_PUBLIC_POST = re.compile(
    r"(?<![\w=/])https://(?:www\.)?(?:x|twitter)\.com/([a-z0-9_]{1,15})/status/(\d+)(?![\w%])", re.I
)
_GENERIC = frozenset(
    {
        "bitcoin",
        "binance",
        "build",
        "coin",
        "crypto",
        "drop",
        "fomo",
        "pump",
        "reserve",
        "retail",
        "solana",
        "strategy",
        "token",
        "trump",
    }
)


def launch_phrase_matches(event: NarrativeEvent, token: dict) -> bool:
    text = re.sub(r"https?://\S+|@[\w]+", " ", event.text)
    for field in ("name", "symbol"):
        value = token.get(field)
        if not isinstance(value, str):
            continue
        label = value.strip().lstrip("$").strip()
        if (
            4 <= len(label) <= 64
            and any(char.isalpha() for char in label)
            and label.casefold() not in _GENERIC
            and re.search(rf"(?<!\w){re.escape(label)}(?!\w)", text, re.IGNORECASE)
        ):
            return True
    return False


def metadata_cites_post(event: NarrativeEvent, asset: dict) -> bool:
    """Compare exact public post IDs in indexed metadata without visiting supplied URLs."""
    status_id = event.external_id.removeprefix("x:")
    if not status_id.isdecimal() or not event.author_handle:
        return False
    content = asset.get("content")
    if not isinstance(content, dict):
        return False
    links = content.get("links")
    metadata = content.get("metadata")
    values = (
        [links.get(key) for key in ("twitter", "website", "external_url")]
        if isinstance(links, dict)
        else []
    )
    if isinstance(metadata, dict):
        values.extend(metadata.get(key) for key in ("description", "twitter", "website"))
    for value in values:
        chain = _PUBLIC_POST.finditer(value[:2048]) if isinstance(value, str) else ()
        if any(
            match.group(1).casefold() == event.author_handle.casefold()
            and match.group(2) == status_id
            for match in chain
        ):
            return True
    return False


class NarrativeQuoteResearch:
    def __init__(
        self,
        service: NarrativePaperService,
        fetch_asset: Callable[[str], Awaitable[dict]],
    ) -> None:
        self.service = service
        self.fetch_asset = fetch_asset
        self.recent: OrderedDict[int, NarrativeEvent] = OrderedDict()
        self.launches: asyncio.Queue[tuple[dict, tuple[tuple[int, NarrativeEvent], ...]]] = (
            asyncio.Queue(24)
        )
        self.counts: Counter[str] = Counter()

    async def note_social(self, key: int, event: NarrativeEvent) -> None:
        if (
            not self.service.running
            or event.provider != "j7tracker"
            or event.platform != "x"
            or event.event_kind != "tweet"
            or not event.published_at
            or not -5 <= (event.detected_at - event.published_at).total_seconds() <= 60
        ):
            return
        self.recent[key] = event
        if len(self.recent) > 128:
            self.recent.popitem(last=False)
        self.counts["watchlisted_originals"] += 1
        mints = exact_mint_mentions(event.text)
        if len(mints) == 1 and market_relevance_evidence(event.text)["market_relevant"]:
            self.service.submit_observation(
                key, event, QuoteAssociation(mints[0], "original_post_exact_contract", time.time())
            )

    def note_launch(self, raw: dict) -> None:
        if raw.get("txType") != "create" or not self.recent:
            return
        mint = raw.get("mint")
        if not isinstance(mint, str) or exact_mint_mentions(mint) != (mint,):
            return
        received = parse_timestamp(raw.get("_haise_received_at")) or datetime.now(UTC)
        now = datetime.now(UTC)
        for key, event in list(self.recent.items()):
            if (now - event.detected_at).total_seconds() > QUOTE_LAUNCH_WINDOW:
                self.recent.pop(key, None)
        matches = tuple(
            (key, event)
            for key, event in self.recent.items()
            if 0 <= (received - event.detected_at).total_seconds() <= QUOTE_LAUNCH_WINDOW
            and event.published_at is not None
            and received >= event.published_at
            and launch_phrase_matches(event, raw)
        )
        if matches:
            self.counts["post_launch_name_candidates"] += 1
            if self.launches.full():
                self.counts["launch_queue_full"] += 1
                return
            self.launches.put_nowait(({"mint": mint}, matches))

    async def evaluate_launch(
        self, mint: str, matches: tuple[tuple[int, NarrativeEvent], ...]
    ) -> None:
        try:
            asset = await asyncio.wait_for(self.fetch_asset(mint), 5)
        except (TimeoutError, ValueError, RuntimeError, httpx.HTTPError):
            self.counts["metadata_unavailable"] += 1
            return
        linked = [(key, event) for key, event in matches if metadata_cites_post(event, asset)]
        if asset.get("id") != mint or len(linked) != 1:
            self.counts["missing_or_ambiguous_metadata_citation"] += 1
            return
        key, event = linked[0]
        self.counts["post_launch_corroborated"] += 1
        self.service.submit_observation(
            key,
            event,
            QuoteAssociation(mint, "creator_metadata_cites_exact_original_post", time.time()),
        )

    async def run(self) -> None:
        async with asyncio.TaskGroup() as group:
            group.create_task(self.service.run())
            while True:
                token, matches = await self.launches.get()
                await self.evaluate_launch(token["mint"], matches)

    def diagnostics(self) -> dict:
        return {**self.counts, "candidate_queue_depth": self.launches.qsize()}
