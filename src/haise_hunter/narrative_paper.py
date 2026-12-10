"""An isolated, quote-based paper ledger. This module has no transaction executor."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import shutil
import sqlite3
import time
from collections.abc import Awaitable, Callable
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from haise_hunter.config import Settings
from haise_hunter.narrative import NarrativeEvent, exact_mint_mentions, market_relevance_evidence

LAMPORTS = 1_000_000_000
POLICIES = ("target_2x", "early_25pct", "partial_25pct", "defensive_trail")
HOLD_SECONDS = 900
ENTRY_WINDOW = 90
MIN_FREE_BYTES = 50 * 1024**3
MAX_LEDGER_BYTES = 64 * 1024**2
QUOTE_LAUNCH_WINDOW = 300
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Route:
    amount_in: int
    amount_out: int
    net_out: int
    observed_at: float
    impact_bps: float | None = None
    slippage_bps: int | None = None


@dataclass(frozen=True)
class QuoteAssociation:
    mint: str
    evidence: str
    observed_at: float


def quoted_route(
    payload: dict[str, Any],
    input_mint: str,
    output_mint: str,
    amount: int,
    *,
    slippage_bps: int,
    max_slippage_bps: int,
    observed_at: float,
) -> Route:
    """Require exact quantity, route, and impact. Haircut the quote once for adverse movement."""
    try:
        if (
            payload.get("inputMint") != input_mint
            or payload.get("outputMint") != output_mint
            or payload.get("errorCode")
            or payload.get("errorMessage")
            or not payload.get("routePlan")
        ):
            raise ValueError
        amount_in = int(str(payload["inAmount"]))
        amount_out = int(str(payload["outAmount"]))
        quoted_floor = int(str(payload["otherAmountThreshold"]))
        quoted_slippage = int(str(payload["slippageBps"]))
        impact = abs(float(payload["priceImpactPct"])) * 10_000
        if (
            amount_in != amount
            or not 0 < quoted_floor <= amount_out <= 2**63 - 1
            or not math.isfinite(impact)
            or not math.isfinite(observed_at)
            or not 0 <= max(quoted_slippage, slippage_bps) <= max_slippage_bps
            or not 0 <= quoted_slippage
            or impact > max_slippage_bps
        ):
            raise ValueError
        adverse = min(quoted_floor, amount_out * (10_000 - slippage_bps) // 10_000)
        if adverse <= 0 or (amount_out - adverse) * 10_000 > amount_out * max_slippage_bps + 10_000:
            raise ValueError
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("quote_unavailable_or_outside_execution_limits") from None
    return Route(amount_in, amount_out, adverse, observed_at, impact, slippage_bps)


class NarrativePaperLedger:
    def __init__(self, path: Path, settings: Settings, *, quote_only: bool = False) -> None:
        self.path = path
        self.settings = settings
        self.quote_only = quote_only
        self.fee = math.ceil(
            (settings.estimated_network_fee_sol + settings.trade_priority_fee_sol) * LAMPORTS
        )
        self.budget = int(
            min(0.05, settings.max_position_sol, settings.risk_probe_amount_sol) * LAMPORTS
        )

    @contextmanager
    def db(self, *, write: bool = False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db:
            db.row_factory = sqlite3.Row
            with db:
                if write:
                    db.execute("BEGIN IMMEDIATE")
                yield db

    def initialize(self) -> None:
        with self.db() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS candidate (
                    id INTEGER PRIMARY KEY, received REAL NOT NULL, published REAL,
                    author TEXT NOT NULL, mint TEXT, state TEXT NOT NULL, reason TEXT,
                    decision_ms INTEGER, content_hash TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_narr_paper_content ON candidate(content_hash,received);
                CREATE TABLE IF NOT EXISTS position (
                    candidate INTEGER NOT NULL, policy TEXT NOT NULL, mint TEXT NOT NULL,
                    entered REAL NOT NULL, bought INTEGER NOT NULL, remaining INTEGER NOT NULL,
                    total_cost INTEGER NOT NULL, basis INTEGER NOT NULL, proceeds INTEGER NOT NULL DEFAULT 0,
                    peak_bps INTEGER NOT NULL DEFAULT 0, marked_net INTEGER,
                    last_mark REAL, exit_state TEXT NOT NULL DEFAULT 'open', closed REAL,
                    pending_exit TEXT,
                    PRIMARY KEY(candidate, policy)
                );
                CREATE INDEX IF NOT EXISTS ix_narr_paper_positions ON position(policy, closed);
                CREATE TABLE IF NOT EXISTS fill (
                    id INTEGER PRIMARY KEY, candidate INTEGER NOT NULL, policy TEXT NOT NULL,
                    recorded REAL NOT NULL, kind TEXT NOT NULL, raw_tokens INTEGER NOT NULL,
                    cash_delta INTEGER NOT NULL, net_pnl INTEGER, fee INTEGER NOT NULL,
                    quote_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_narr_paper_fills ON fill(policy, recorded);
                CREATE TABLE IF NOT EXISTS notice (
                    key TEXT PRIMARY KEY, message TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending'
                );
                CREATE TABLE IF NOT EXISTS capital_peak (policy TEXT PRIMARY KEY, equity INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS quote_association (
                    candidate INTEGER PRIMARY KEY, mint TEXT NOT NULL,
                    evidence TEXT NOT NULL, observed_at REAL NOT NULL
                );
                UPDATE candidate SET state='rejected', reason='interrupted_before_approval'
                    WHERE state='evaluating';
            """)

    @staticmethod
    def _notice(db, key: str, message: str) -> None:
        db.execute("INSERT OR IGNORE INTO notice(key,message) VALUES (?,?)", (key, message))

    def claim(self, key: int, event: NarrativeEvent, link: QuoteAssociation | None = None) -> bool:
        if self.quote_only != (link is not None):
            return False
        with self.db(write=True) as db:
            text_key = hashlib.sha256(" ".join(event.text.casefold().split()).encode()).hexdigest()
            repeated = db.execute(
                "SELECT 1 FROM candidate WHERE content_hash=? AND received>=? LIMIT 1",
                (text_key, event.detected_at.timestamp() - 3600),
            ).fetchone()
            inserted = db.execute(
                "INSERT OR IGNORE INTO candidate VALUES (?,?,?,?,NULL,?,?,NULL,?)",
                (
                    key,
                    event.detected_at.timestamp(),
                    event.published_at.timestamp() if event.published_at else None,
                    event.author_handle or "",
                    "rejected" if repeated else "evaluating",
                    "repeated_content" if repeated else None,
                    text_key,
                ),
            ).rowcount
            if inserted and link:
                db.execute(
                    "INSERT INTO quote_association VALUES (?,?,?,?)",
                    (key, link.mint, link.evidence, link.observed_at),
                )
            if inserted and not repeated:
                latency = (
                    (event.detected_at - event.published_at).total_seconds()
                    if event.published_at
                    else -1
                )
                timing = f" Feed latency {latency:.3f} s." if latency >= 0 else ""
                self._notice(
                    db,
                    f"catalyst:{key}",
                    f"Narrative catalyst from @{event.author_handle} via {event.provider}."
                    f"{timing} Research only.",
                )
            return bool(inserted and not repeated)

    def finish(self, key: int, mint: str | None, reason: str) -> None:
        with self.db(write=True) as db:
            changed = db.execute(
                "UPDATE candidate SET mint=?,state='rejected',reason=?,decision_ms=MAX(0,CAST((?-received)*1000 AS INTEGER)) WHERE id=? AND state='evaluating'",
                (mint, reason, time.time(), key),
            ).rowcount
            if changed:
                self._notice(
                    db,
                    f"rejected:{key}",
                    f"Narrative paper rejected {mint or 'unmatched catalyst'}: {reason}.",
                )

    def matched(self, key: int, mint: str, evidence: str = "exact contract reference") -> None:
        with self.db(write=True) as db:
            db.execute("UPDATE candidate SET mint=? WHERE id=?", (mint, key))
            self._notice(
                db,
                f"match:{key}",
                f"Narrative {'quote observation' if self.quote_only else 'paper'} candidate {mint}: "
                f"{evidence}. Mandatory execution verification is separate.",
            )

    def _budget_ok(self, db, policy: str, mint: str, cost: int, now: float) -> bool:
        s = self.settings
        open_rows = db.execute(
            "SELECT mint,basis,marked_net,last_mark FROM position WHERE policy=? AND closed IS NULL",
            (policy,),
        ).fetchall()
        cash = (
            LAMPORTS
            + db.execute(
                "SELECT COALESCE(SUM(cash_delta),0) FROM fill WHERE policy=?",
                (policy,),
            ).fetchone()[0]
        )
        day_pnl = db.execute(
            "SELECT COALESCE(SUM(net_pnl),0) FROM fill WHERE policy=? AND recorded>=?",
            (policy, now - now % 86400),
        ).fetchone()[0]
        losses = db.execute(
            "SELECT proceeds-total_cost FROM position WHERE policy=? AND closed IS NOT NULL ORDER BY closed DESC LIMIT ?",
            (policy, s.max_consecutive_losses),
        ).fetchall()
        marked = sum(
            row["marked_net"]
            if row["marked_net"] is not None and 0 <= now - row["last_mark"] <= 30
            else 0
            for row in open_rows
        )
        exposure = sum(row["basis"] for row in open_rows)
        peak = db.execute("SELECT equity FROM capital_peak WHERE policy=?", (policy,)).fetchone()
        # An unavailable quote contributes no liquidation value to this risk calculation.
        return (
            len(open_rows) < min(s.max_open_positions, 2)
            and all(row["mint"] != mint for row in open_rows)
            and cash >= cost
            and exposure + cost <= s.max_open_exposure_sol * LAMPORTS
            and cash + marked
            > max(LAMPORTS, peak[0] if peak else 0) * (1 - s.max_drawdown_fraction)
            and day_pnl + min(0, marked - exposure) > -s.max_daily_loss_sol * LAMPORTS
            and not (len(losses) == s.max_consecutive_losses and all(row[0] < 0 for row in losses))
        )

    def open_matched(self, key: int, mint: str, buy: Route, sell: Route, now: float) -> bool:
        cost = buy.amount_in + self.fee
        with self.db(write=True) as db:
            state = db.execute(
                "SELECT c.state,c.received,COALESCE(q.observed_at,c.received) AS ready "
                "FROM candidate c LEFT JOIN quote_association q ON q.candidate=c.id WHERE c.id=?",
                (key,),
            ).fetchone()
            if (
                not state
                or state["state"] != "evaluating"
                or not 0 <= now - state["ready"] <= ENTRY_WINDOW
                or not 0 <= now - buy.observed_at <= 15
                or not buy.observed_at <= sell.observed_at <= now
                or sell.amount_in != buy.net_out
                or sell.net_out <= self.fee
                or cost > self.budget
            ):
                return False
            eligible = [mode for mode in POLICIES if self._budget_ok(db, mode, mint, cost, now)]
            if not eligible:
                return False
            for mode in eligible:
                db.execute(
                    "INSERT INTO position(candidate,policy,mint,entered,bought,remaining,total_cost,basis,marked_net,last_mark) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        key,
                        mode,
                        mint,
                        now,
                        buy.net_out,
                        buy.net_out,
                        cost,
                        cost,
                        sell.net_out - self.fee,
                        sell.observed_at,
                    ),
                )
                db.execute(
                    "INSERT INTO fill(candidate,policy,recorded,kind,raw_tokens,cash_delta,fee,quote_json) VALUES(?,?,?,'entry',?,?,?,?)",
                    (
                        key,
                        mode,
                        now,
                        buy.net_out,
                        -cost,
                        self.fee,
                        json.dumps({"buy": buy.__dict__, "sell": sell.__dict__}),
                    ),
                )
            db.execute(
                "UPDATE candidate SET state='entered',decision_ms=? WHERE id=?",
                (round((now - state["received"]) * 1000), key),
            )
            self._notice(
                db,
                f"entry:{key}",
                (
                    "QUOTE MODEL ONLY · Sellability unverified. "
                    if self.quote_only
                    else "PAPER ONLY · "
                )
                + f"Narrative entry {mint}, {cost / LAMPORTS:.6f} SOL per book "
                f"including modeled network fees. Entered books: {', '.join(eligible)}.",
            )
            return True

    def open_positions(self) -> list[dict]:
        with self.db() as db:
            return [
                dict(row)
                for row in db.execute(
                    "SELECT * FROM position WHERE closed IS NULL ORDER BY entered,policy"
                )
            ]

    def lock_exit(self, pos: dict, reason: str | None = None) -> None:
        with self.db(write=True) as db:
            db.execute(
                "UPDATE position SET exit_state='exit_unavailable',marked_net=NULL,last_mark=NULL,pending_exit=COALESCE(pending_exit,?) WHERE candidate=? AND policy=? AND closed IS NULL",
                (reason, pos["candidate"], pos["policy"]),
            )
            if self.quote_only and reason:
                self._notice(
                    db,
                    f"unavailable:{pos['candidate']}:{pos['policy']}:{reason}",
                    f"QUOTE MODEL ONLY · {pos['policy']} exit unavailable for {pos['mint']} "
                    f"({reason}). Capital remains locked.",
                )

    def observe(self, pos: dict, quote: Route) -> int:
        total = pos["proceeds"] + quote.net_out - self.fee
        bps = (total - pos["total_cost"]) * 10_000 // pos["total_cost"]
        with self.db(write=True) as db:
            db.execute(
                "UPDATE position SET marked_net=?,last_mark=?,peak_bps=MAX(peak_bps,?),exit_state='open' WHERE candidate=? AND policy=? AND closed IS NULL",
                (
                    max(0, quote.net_out - self.fee),
                    quote.observed_at,
                    bps,
                    pos["candidate"],
                    pos["policy"],
                ),
            )
            self._save_peak(db, pos["policy"], quote.observed_at)
        return bps

    @staticmethod
    def _save_peak(db, policy: str, now: float) -> None:
        cash = db.execute(
            "SELECT COALESCE(SUM(cash_delta),0) FROM fill WHERE policy=?", (policy,)
        ).fetchone()[0]
        marked = db.execute(
            "SELECT COALESCE(SUM(marked_net),0) FROM position WHERE policy=? AND closed IS NULL AND last_mark BETWEEN ? AND ?",
            (policy, now - 30, now),
        ).fetchone()[0]
        db.execute(
            "INSERT INTO capital_peak VALUES (?,?) ON CONFLICT(policy) DO UPDATE SET equity=MAX(capital_peak.equity,excluded.equity)",
            (policy, max(LAMPORTS, LAMPORTS + cash + marked)),
        )

    def request_exit(self, pos: dict, reason: str) -> None:
        with self.db(write=True) as db:
            db.execute(
                "UPDATE position SET pending_exit=? WHERE candidate=? AND policy=? AND closed IS NULL",
                (reason, pos["candidate"], pos["policy"]),
            )

    def fill_exit(self, pos: dict, quote: Route, reason: str, trigger_at: float) -> bool:
        now = time.time()
        with self.db(write=True) as db:
            current = db.execute(
                "SELECT * FROM position WHERE candidate=? AND policy=? AND closed IS NULL",
                (pos["candidate"], pos["policy"]),
            ).fetchone()
            if (
                current is None
                or current["remaining"] != pos["remaining"]
                or current["pending_exit"] != reason
                or not trigger_at < quote.observed_at <= now
                or now - quote.observed_at > 15
                or quote.net_out <= self.fee
                or not 0 < quote.amount_in <= current["remaining"]
            ):
                return False
            remains = current["remaining"] - quote.amount_in
            basis = current["basis"] * quote.amount_in // current["remaining"]
            cash = quote.net_out - self.fee
            db.execute(
                "INSERT INTO fill(candidate,policy,recorded,kind,raw_tokens,cash_delta,net_pnl,fee,quote_json) VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    pos["candidate"],
                    pos["policy"],
                    now,
                    reason,
                    quote.amount_in,
                    cash,
                    cash - basis,
                    self.fee,
                    json.dumps({"trigger_at": trigger_at, "quote": quote.__dict__}),
                ),
            )
            db.execute(
                "UPDATE position SET remaining=?,basis=basis-?,proceeds=proceeds+?,closed=?,exit_state=?,pending_exit=NULL,marked_net=NULL,last_mark=NULL WHERE candidate=? AND policy=?",
                (
                    remains,
                    basis,
                    cash,
                    now if not remains else None,
                    "closed" if not remains else "open",
                    pos["candidate"],
                    pos["policy"],
                ),
            )
            total_pnl = (
                current["proceeds"] + cash - current["total_cost"] if not remains else cash - basis
            )
            self._notice(
                db,
                f"exit:{pos['candidate']}:{pos['policy']}:{quote.amount_in}:{reason}",
                ("QUOTE MODEL ONLY · " if self.quote_only else "PAPER ONLY · ")
                + f"{pos['policy']} {reason} for {pos['mint']}. Net modeled P/L {total_pnl / LAMPORTS:+.6f} SOL.",
            )
            self._save_peak(db, pos["policy"], now)
            return True

    def summary(self) -> dict:
        with self.db() as db:
            policies = []
            for policy in POLICIES:
                cash, pnl = db.execute(
                    "SELECT COALESCE(SUM(cash_delta),0),COALESCE(SUM(net_pnl),0) FROM fill WHERE policy=?",
                    (policy,),
                ).fetchone()
                opened, closed, locked = db.execute(
                    "SELECT COUNT(*),COUNT(closed),COUNT(*) FILTER(WHERE exit_state='exit_unavailable') FROM position WHERE policy=?",
                    (policy,),
                ).fetchone()
                policies.append(
                    dict(
                        policy=policy,
                        starting_sol=1,
                        cash_sol=(LAMPORTS + cash) / LAMPORTS,
                        realized_sol=pnl / LAMPORTS,
                        entries=opened,
                        closed=closed,
                        locked=locked,
                    )
                )
                if self.quote_only:
                    completed = [
                        row[0] / LAMPORTS
                        for row in db.execute(
                            "SELECT proceeds-total_cost FROM position WHERE policy=? "
                            "AND closed IS NOT NULL ORDER BY closed,candidate",
                            (policy,),
                        )
                    ]
                    wins = [x for x in completed if x > 0]
                    losses = [-x for x in completed if x < 0]
                    equity = peak = 1.0
                    drawdown = 0.0
                    for pnl_sol in completed:
                        equity += pnl_sol
                        peak = max(peak, equity)
                        drawdown = max(drawdown, (peak - equity) / peak)
                    policies[-1].update(
                        win_rate=len(wins) / closed if closed else None,
                        net_expectancy_sol=sum(completed) / closed if closed else None,
                        profit_factor=sum(wins) / sum(losses) if losses else None,
                        payoff_ratio=(sum(wins) / len(wins)) / (sum(losses) / len(losses))
                        if wins and losses
                        else None,
                        completed_only_drawdown_fraction=drawdown if closed else None,
                        open=opened - closed,
                    )
            return {
                "mode": "narrative_quote_only" if self.quote_only else "narrative_paper_only",
                "registered_candidates": db.execute("SELECT COUNT(*) FROM candidate").fetchone()[0],
                "decisions": [
                    dict(r)
                    for r in db.execute(
                        "SELECT state,reason,COUNT(*) AS count FROM candidate GROUP BY state,reason ORDER BY count DESC LIMIT 20"
                    )
                ],
                "latest": [
                    dict(r)
                    for r in db.execute(
                        "SELECT c.author,c.mint,c.state,c.reason,c.decision_ms,q.evidence AS association_evidence "
                        "FROM candidate c LEFT JOIN quote_association q ON c.id=q.candidate ORDER BY c.id DESC LIMIT 20"
                    )
                ],
                "policies": policies,
                "notices": dict(db.execute("SELECT status,COUNT(*) FROM notice GROUP BY status")),
            }


def format_narrative_paper_performance(summary: dict) -> str:
    lines = [
        "QUOTE MODEL ONLY · Narrative comparison books; sellability unverified"
        if summary["mode"] == "narrative_quote_only"
        else "PAPER ONLY · Narrative books"
    ]
    for book in summary["policies"]:
        lines.append(
            f"{book['policy']}: cash {book['cash_sol']:.6f} SOL, "
            f"net modeled realized P/L {book['realized_sol']:+.6f} SOL, "
            f"{book['entries']} entries, {book['closed']} closed, {book['locked']} exit unavailable."
        )
    return "\n".join(lines)


class NarrativePaperService:
    def __init__(
        self,
        ledger: NarrativePaperLedger,
        guards: Callable[[str, int], Awaitable[str | None]],
        buy: Callable[[str, int], Awaitable[Route]],
        sell: Callable[[str, int], Awaitable[Route]],
        notify: Callable[[str, str], Awaitable[bool]],
        emergency: Callable[[], Awaitable[bool]],
        entry_blocked: Callable[[], Awaitable[bool]],
    ) -> None:
        self.ledger, self.guards, self.buy, self.sell = ledger, guards, buy, sell
        self.notify, self.emergency = notify, emergency
        self.entry_blocked = entry_blocked
        self.queue: asyncio.Queue[
            tuple[int, NarrativeEvent] | tuple[int, NarrativeEvent, QuoteAssociation]
        ] = asyncio.Queue(32)
        self.running = False

    async def submit(self, key: int, event: NarrativeEvent) -> None:
        if (
            not self.running
            or event.provider != "j7tracker"
            or event.platform != "x"
            or event.event_kind != "tweet"
            or not event.published_at
            or not -5 <= (event.detected_at - event.published_at).total_seconds() <= 60
            or not market_relevance_evidence(event.text)["market_relevant"]
        ):
            return
        try:
            self.queue.put_nowait((key, event))
        except asyncio.QueueFull:
            if await asyncio.to_thread(self.ledger.claim, key, event):
                await asyncio.to_thread(self.ledger.finish, key, None, "candidate_queue_full")

    def submit_observation(self, key: int, event: NarrativeEvent, link: QuoteAssociation) -> None:
        if self.ledger.quote_only and self.running and not self.queue.full():
            self.queue.put_nowait((key, event, link))

    async def evaluate(
        self, key: int, event: NarrativeEvent, link: QuoteAssociation | None = None
    ) -> None:
        if not await asyncio.to_thread(self.ledger.claim, key, event, link):
            return
        mints = exact_mint_mentions(event.text)
        mint = link.mint if link else mints[0] if len(mints) == 1 else None
        reason = "no_unique_exact_contract"
        try:
            if mint:
                await asyncio.to_thread(
                    self.ledger.matched,
                    key,
                    mint,
                    link.evidence if link else "exact contract reference",
                )
                amount = self.ledger.budget - self.ledger.fee
                received = event.detected_at.timestamp()
                ready = link.observed_at if link else received
                if (
                    not 0 <= ready - received <= (QUOTE_LAUNCH_WINDOW if link else 0)
                    or not 0 <= time.time() - ready <= ENTRY_WINDOW
                    or amount <= 0
                ):
                    reason = "entry_window_or_budget_invalid"
                else:
                    reason = await self.guards(mint, self.ledger.budget)
                    if reason is None:
                        if link:
                            await asyncio.sleep(max(0.0, 2.0 - (time.time() - ready)))
                        buy = await self.buy(mint, amount)
                        sell = await self.sell(mint, buy.net_out)
                        if buy.amount_in != amount or (
                            (amount + self.ledger.fee * 2 - sell.net_out) * 10_000
                            > (amount + self.ledger.fee) * self.ledger.settings.max_slippage_bps
                        ):
                            reason = "round_trip_cost_limit"
                        elif await self.entry_blocked():
                            reason = "global_pause_or_emergency"
                        elif await asyncio.to_thread(
                            self.ledger.open_matched, key, mint, buy, sell, time.time()
                        ):
                            return
                        else:
                            reason = "portfolio_limit_or_stale_quote"
        except (TimeoutError, ValueError, RuntimeError, OSError):
            reason = "risk_or_quote_unavailable"
        await asyncio.to_thread(
            self.ledger.finish, key, mint, reason or "mandatory_gate_unavailable"
        )

    def _exit_reason(self, pos: dict, net_bps: int, urgent: bool, now: float) -> str | None:
        if urgent:
            return "emergency_exit"
        if now - pos["entered"] >= min(HOLD_SECONDS, self.ledger.settings.max_holding_seconds):
            return "max_hold"
        if net_bps <= -min(2000, int(self.ledger.settings.stop_loss_fraction * 10_000)):
            return "stop_loss"
        if pos["policy"] == "early_25pct" and net_bps >= 2500:
            return "early_take_profit"
        if net_bps >= 10_000:
            return "target_2x"
        if (
            pos["policy"] == "partial_25pct"
            and pos["remaining"] == pos["bought"]
            and net_bps >= 2500
        ):
            return "partial_take_profit"
        if (
            pos["policy"] == "defensive_trail"
            and pos["peak_bps"] >= 2500
            and (10_000 + net_bps) * 10_000 <= (10_000 + pos["peak_bps"]) * 8500
        ):
            return "trailing_stop"
        return pos["pending_exit"]

    async def mark_positions(self) -> None:
        positions = await asyncio.to_thread(self.ledger.open_positions)
        if not positions:
            return
        urgent = await self.emergency()
        marks: dict[tuple[str, int], Route | None] = {}
        for pos in positions:
            mint, amount = pos["mint"], pos["remaining"]
            key = (mint, amount)
            if key not in marks:
                try:
                    marks[key] = await self.sell(mint, amount)
                except (TimeoutError, ValueError, RuntimeError, OSError):
                    marks[key] = None
            quote = marks[key]
            if (
                quote is None
                or quote.amount_in != amount
                or not 0 <= time.time() - quote.observed_at <= 15
            ):
                pending = "emergency_exit" if urgent else pos["pending_exit"]
                if not pending and time.time() - pos["entered"] >= min(
                    HOLD_SECONDS, self.ledger.settings.max_holding_seconds
                ):
                    pending = "max_hold"
                await asyncio.to_thread(self.ledger.lock_exit, pos, pending)
                continue
            bps = await asyncio.to_thread(self.ledger.observe, pos, quote)
            reason = self._exit_reason(pos, bps, urgent, time.time())
            if not reason:
                continue
            await asyncio.to_thread(self.ledger.request_exit, pos, reason)
            trigger_at = time.time()
            if reason == "partial_take_profit":
                amount = max(1, amount // 2)
            try:
                # The Jupiter client caches for one second. Wait beyond that
                # window before taking a later quote for a simulated exit.
                await asyncio.sleep(1.05)
                exit_quote = await self.sell(mint, amount)
                if exit_quote.amount_in != amount or not await asyncio.to_thread(
                    self.ledger.fill_exit, pos, exit_quote, reason, trigger_at
                ):
                    await asyncio.to_thread(self.ledger.lock_exit, pos, reason)
            except (TimeoutError, ValueError, RuntimeError, OSError):
                await asyncio.to_thread(self.ledger.lock_exit, pos, reason)

    async def _outbox(self) -> None:
        def next_notice():
            with self.ledger.db() as db:
                return db.execute(
                    "SELECT key,message FROM notice WHERE status='pending' ORDER BY rowid LIMIT 1"
                ).fetchone()

        def finish_notice(key: str, sent: bool):
            with self.ledger.db(write=True) as db:
                db.execute(
                    "UPDATE notice SET status=? WHERE key=?",
                    ("sent" if sent else "not_delivered", key),
                )

        while True:
            try:
                row = await asyncio.to_thread(next_notice)
                if row:
                    try:
                        prefix = "narrative-paper"
                        if self.ledger.quote_only and not row["key"].startswith("catalyst:"):
                            prefix = "narrative-quote"
                        sent = await self.notify(
                            row["message"], f"research-watchlist:{prefix}:{row['key']}"
                        )
                    except (TimeoutError, RuntimeError, OSError):
                        sent = False
                    await asyncio.to_thread(finish_notice, row["key"], sent)
            except sqlite3.Error as exc:
                logger.warning("Narrative paper outbox paused this cycle (%s)", type(exc).__name__)
            await asyncio.sleep(6)

    async def _entries(self) -> None:
        while True:
            item = await self.queue.get()
            key = item[0]
            try:
                if (
                    shutil.disk_usage(self.ledger.path.parent).free >= MIN_FREE_BYTES
                    and self.ledger.path.stat().st_size < MAX_LEDGER_BYTES
                ):
                    await asyncio.wait_for(self.evaluate(*item), ENTRY_WINDOW)
            except (TimeoutError, sqlite3.Error):
                await asyncio.to_thread(
                    self.ledger.finish, key, None, "candidate_processing_timeout_or_database_error"
                )
            finally:
                self.queue.task_done()

    async def _exits(self) -> None:
        while True:
            try:
                await self.mark_positions()
            except sqlite3.Error as exc:
                logger.warning("Narrative paper exit check deferred (%s)", type(exc).__name__)
            await asyncio.sleep(15)

    async def run(self) -> None:
        await asyncio.to_thread(self.ledger.initialize)
        self.running = True
        try:
            async with asyncio.TaskGroup() as group:
                for task in (self._entries, self._exits, self._outbox):
                    group.create_task(task())
        finally:
            self.running = False
