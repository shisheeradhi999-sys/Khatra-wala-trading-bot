"""Bounded prospective post-migration measurement. This module has no order interface."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import shutil
import sqlite3
import struct
import time
import zlib
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from solders.pubkey import Pubkey

from haise_hunter.pump_curve import TOKEN_PROGRAM_IDS
from haise_hunter.pump_swap_research import pool_snapshot, sample_swaps

ROOT = Path(__file__).resolve().parents[2]
DIRECTORY = ROOT / "outputs/mature_research"
MAX_ACTIVE = 8
FOLLOW_DAYS = 14
PAGE_CAP = 5
STATUS = {"state": "not_started"}
_LOCK = asyncio.Lock()


def readonly(path):
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    db.row_factory = sqlite3.Row
    db.execute("pragma query_only=on")
    return db


def connect(path):
    db = sqlite3.connect(path, timeout=1)
    db.row_factory = sqlite3.Row
    return db


def epoch(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).timestamp()


def initialize(path, now):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(connect(path)) as db, db:
        db.executescript("""
          create table if not exists state(key text primary key,value text);
          create table if not exists universe(mint text primary key,event_id integer,migrated real,received real,cohort text,selected integer,reason text);
          create table if not exists observations(mint text,kind text,bucket integer,at real,status text,payload blob,
            primary key(mint,kind,bucket));
          create table if not exists request_budget(day integer primary key,used integer);
        """)
        db.execute("insert or ignore into state values('registered',?)", (str(now),))
        db.execute("insert or ignore into state values('cursor','0')")


def ingest(source, path, now):
    """Keep every source migration in the denominator. Initial seed selection ignores all returns."""
    with closing(connect(path)) as dst, dst:
        reg = float(dst.execute("select value from state where key='registered'").fetchone()[0])
        cursor = int(dst.execute("select value from state where key='cursor'").fetchone()[0])
        with closing(readonly(source)) as src:
            events = src.execute(
                """select id,mint,observed_at,payload from chain_events
                where event_type in ('migrate','migration') and id>? order by id limit 4000""",
                (cursor,),
            ).fetchall()
        for row in events:
            migrated = epoch(row["observed_at"])
            if not row["mint"] or migrated > now:
                continue
            raw = json.loads(row["payload"])
            received = epoch(raw.get("_haise_received_at", row["observed_at"]))
            cohort = "left_truncated_seed" if received < reg else "prospective_migration"
            dst.execute(
                "insert or ignore into universe values(?,?,?,?,?,0,'unselected_resource_cap')",
                (row["mint"], row["id"], migrated, received, cohort),
            )
        if events:
            dst.execute("update state set value=? where key='cursor'", (str(events[-1]["id"]),))
        if (
            len(events) < 4000
            and not dst.execute("select 1 from state where key='seeded'").fetchone()
        ):
            # One old and one younger seed from the full observed population, including inactive names.
            for lo, hi in ((0, 3 * 86400), (3 * 86400, 7 * 86400)):
                candidates = dst.execute(
                    "select mint from universe where migrated between ? and ? and selected=0",
                    (reg - hi, reg - lo),
                ).fetchall()
                if candidates:
                    chosen = min(
                        candidates,
                        key=lambda r: hashlib.sha256(("mature-v1:" + r["mint"]).encode()).digest(),
                    )
                    dst.execute(
                        "update universe set selected=1,reason='fixed_hash_seed' where mint=?",
                        (chosen["mint"],),
                    )
            dst.execute("insert into state values('seeded','yes')")
        active = dst.execute(
            "select count(*) from universe where selected=1 and migrated>?",
            (now - FOLLOW_DAYS * 86400,),
        ).fetchone()[0]
        candidates = dst.execute(
            "select * from universe where selected=0 and cohort='prospective_migration' and migrated>? and received<? order by received,event_id",
            (now - 3600, reg + 7 * 86400),
        ).fetchall()
        for row in candidates:
            if active >= MAX_ACTIVE:
                break
            day = int(row["received"] // 86400)
            prior = dst.execute(
                "select 1 from universe where selected=1 and cohort='prospective_migration' and received>=? and received<?",
                (day * 86400, (day + 1) * 86400),
            ).fetchone()
            if not prior:
                dst.execute(
                    "update universe set selected=1,reason='first_received_migration_of_day' where mint=?",
                    (row["mint"],),
                )
                active += 1
        rows = dst.execute(
            "select * from universe where selected=1 and migrated>? order by received",
            (now - FOLLOW_DAYS * 86400,),
        ).fetchall()
    return [dict(r) for r in rows]


def due(path, mint, kind, bucket):
    with closing(connect(path)) as db:
        return not db.execute(
            "select 1 from observations where mint=? and kind=? and bucket=?", (mint, kind, bucket)
        ).fetchone()


def save(path, mint, kind, bucket, now, status, payload):
    with closing(connect(path)) as db, db:
        db.execute(
            "insert or ignore into observations values(?,?,?,?,?,?)",
            (
                mint,
                kind,
                bucket,
                now,
                status,
                zlib.compress(json.dumps(payload, allow_nan=False).encode()),
            ),
        )


def latest(path, mint, kind):
    with closing(connect(path)) as db:
        row = db.execute(
            "select payload from observations where mint=? and kind=? order by at desc limit 1",
            (mint, kind),
        ).fetchone()
    return json.loads(zlib.decompress(row[0])) if row else None


def reserve_calls(path, now, amount):
    """Reserve before external reads, including failures. At most 240 DAS pages/day."""
    day = int(now // 86400)
    with closing(connect(path)) as db, db:
        db.execute("insert or ignore into request_budget values(?,0)", (day,))
        return (
            db.execute(
                "update request_budget set used=used+? where day=? and used+?<=240",
                (amount, day, amount),
            ).rowcount
            == 1
        )


async def holder_inventory(das, mint):
    owners = defaultdict(int)
    accounts = set()
    slots = []
    cursor = None
    seen_cursors = set()
    started = time.time()
    for _ in range(PAGE_CAP):
        page = await das.token_accounts_page(mint, cursor)
        slots.append(page["slot"])
        for row in page["rows"]:
            if row["address"] in accounts:
                return {"status": "inconsistent_pages", "owners": {}, "slots": slots}
            accounts.add(row["address"])
            if row["amount"] > 0:
                owners[row["owner"]] += row["amount"]
        next_cursor = page["cursor"]
        if not page["rows"] or not next_cursor:
            return {
                "status": "enumerated",
                "owners": dict(owners),
                "accounts": len(accounts),
                "slots": slots,
                "started_at": started,
                "ended_at": time.time(),
                "atomic": len(set(slots)) == 1,
                "lifetime_history_complete": False,
            }
        if next_cursor in seen_cursors:
            return {"status": "repeated_cursor", "owners": {}, "slots": slots}
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    return {
        "status": "page_cap_partial",
        "owners": dict(owners),
        "accounts": len(accounts),
        "slots": slots,
        "started_at": started,
        "ended_at": time.time(),
        "atomic": False,
        "lifetime_history_complete": False,
    }


async def atomic_holder_inventory(rpc, mint):
    info = await rpc.call_readonly(
        "getAccountInfo", [mint, {"encoding": "jsonParsed", "commitment": "confirmed"}]
    )
    value = (info or {}).get("value") or {}
    if (
        value.get("owner") not in TOKEN_PROGRAM_IDS
        or (value.get("data") or {}).get("parsed", {}).get("type") != "mint"
    ):
        raise ValueError("Unsupported mint program")
    result = await rpc.call_readonly(
        "getProgramAccounts",
        [
            value["owner"],
            {
                "encoding": "base64",
                "commitment": "confirmed",
                "withContext": True,
                "minContextSlot": info["context"]["slot"],
                "filters": [{"memcmp": {"offset": 0, "bytes": mint}}],
                "dataSlice": {"offset": 32, "length": 40},
            },
        ],
    )
    if (
        not isinstance(result, dict)
        or not isinstance(result.get("value"), list)
        or len(result["value"]) > 20000
        or result["context"]["slot"] < info["context"]["slot"]
    ):
        raise ValueError("Complete holder inventory unavailable within resource limits")
    owners = defaultdict(int)
    seen = set()
    for row in result["value"]:
        if row["pubkey"] in seen or row["account"]["owner"] != value["owner"]:
            raise ValueError("Duplicate or mismatched account")
        seen.add(row["pubkey"])
        raw = base64.b64decode(row["account"]["data"][0], validate=True)
        if len(raw) != 40:
            raise ValueError("Incomplete token-account base layout")
        amount = struct.unpack_from("<Q", raw, 32)[0]
        if amount:
            owners[str(Pubkey.from_bytes(raw[:32]))] += amount
    return {
        "status": "enumerated",
        "atomic": True,
        "source": "Solana getProgramAccounts mint-filtered base layout",
        "owners": dict(owners),
        "accounts": len(seen),
        "slots": [result["context"]["slot"]],
        "mint_decimals": value["data"]["parsed"]["info"]["decimals"],
        "mint_supply_raw": value["data"]["parsed"]["info"]["supply"],
        "ended_at": time.time(),
        "lifetime_history_complete": False,
    }


def holder_change(previous, current):
    if any(x.get("status") != "enumerated" or not x.get("atomic") for x in (previous, current)):
        return {
            "status": "insufficient_comparable_inventory",
            "new_observed_owners": None,
            "verified_new_buyers": None,
        }
    old = previous["owners"]
    new = current["owners"]
    entrants = sorted(set(new) - set(old))
    exits = set(old) - set(new)
    return {
        "status": "snapshot_change_only",
        "new_observed_owners": len(entrants),
        "exited_observed_owners": len(exits),
        "new_observed_owners_raw_balance": str(sum(new[w] for w in entrants)),
        "sample_new_owners": entrants[:100],
        "verified_new_buyers": None,
        "interpretation": "Positive holders absent at the prior complete snapshot. Transfers, Sybil control, reentry and lifetime history unresolved.",
    }


def narrative_evidence(path, mint, now):
    if not path.exists():
        return {"state": "unavailable", "verified_resurgence": False}
    with closing(readonly(path)) as db:
        rows = db.execute(
            """select m.match_evidence_json,m.association_status,m.match_detected_at,e.provider,e.author_did,
            e.source_uri,e.published_at,e.detected_at,e.is_stale,e.repeated_content
            from narrative_matches m join narrative_events e using(event_id) where m.mint=? order by m.match_id desc limit 100""",
            (mint,),
        ).fetchall()
    observations = []
    for r in rows:
        if (
            not r["is_stale"]
            and now - 7 * 86400 <= epoch(r["detected_at"]) <= now
            and epoch(r["match_detected_at"]) <= now
            and epoch(r["published_at"]) <= epoch(r["detected_at"])
        ):
            observations.append(dict(r))
    return {
        "state": "observed" if observations else "no_fresh_associations",
        "associations": observations,
        "verified_resurgence": False,
        "reason": "Independent external identity, official token association and earlier attention baseline require evidence review.",
    }


def supported_new_holders(previous, current, receipts, excluded):
    """A conservative lower bound from sampled buys; never a lifetime or human identity count."""
    change = holder_change(previous, current)
    if change["status"] != "snapshot_change_only":
        return {"count": None, "status": "inventory_incomplete"}
    start, end = previous.get("ended_at"), current.get("ended_at")
    if start is None or end is None or end <= start:
        return {"count": None, "status": "inventory_time_unavailable"}
    if not previous.get("slots") or not current.get("slots"):
        return {"count": None, "status": "inventory_slot_unavailable"}
    entrants = set(current["owners"]) - set(previous["owners"]) - set(excluded)
    supported = {
        r["owner"]
        for r in receipts
        if r.get("owner") in entrants
        and r.get("side") == "buy"
        and start < r.get("block_time", 0) <= end
        and previous["slots"][0] < r.get("slot", 0) <= current["slots"][0]
    }
    return {
        "count": len(supported),
        "status": "sampled_purchase_supported_lower_bound",
        "independent_people": None,
        "first_ever_holders": None,
        "interpretation": "Present now, absent at previous atomic snapshot, and a successful buy sampled in that interval. Multiple wallets may share control; transfers and reentry remain possible.",
    }


def readiness(path, mint, now):
    with closing(connect(path)) as db:
        history = db.execute(
            "select kind,bucket,at,status,payload from observations where mint=? and at<=? order by at",
            (mint, now),
        ).fetchall()
        universe = db.execute("select * from universe where mint=?", (mint,)).fetchone()
    markets = [r for r in history if r["kind"] == "market"]
    holders = [json.loads(zlib.decompress(r["payload"])) for r in history if r["kind"] == "holders"]
    pools = [r for r in history if r["kind"] == "pool"]
    span = (markets[-1]["at"] - markets[0]["at"]) / 86400 if markets else 0
    valid_markets = [r for r in markets if r["status"] == "observed"]
    valid_pools = [r for r in pools if r["status"] == "observed"]
    native_buckets = {r["bucket"] for r in valid_pools if now - r["at"] <= 7 * 86400}
    market_buckets = {r["bucket"] for r in valid_markets if now - r["at"] <= 7 * 86400}
    seven_day = span >= 7 and len(native_buckets | market_buckets) >= 160
    change = (
        holder_change(*holders[-2:])
        if len(holders) >= 2
        else {"status": "awaiting_second_inventory", "verified_new_buyers": None}
    )
    retention = None
    pressure = None
    pool_consistent = False
    if len(markets) >= 2:
        a, b = (json.loads(zlib.decompress(r["payload"])) for r in (markets[0], markets[-1]))
        pool_consistent = bool(a.get("pair_address")) and a.get("pair_address") == b.get(
            "pair_address"
        )
        la, lb = a.get("liquidity_usd"), b.get("liquidity_usd")
        if pool_consistent and la and lb is not None:
            retention = lb / la
        t = (b.get("transactions") or {}).get("h1", {})
        if t.get("buys") is not None and t.get("sells") is not None:
            pressure = {
                "buys": t["buys"],
                "sells": t["sells"],
                "basis": "provider aggregate counts; distinct buyers and organic volume unverified",
            }
    native_retention = None
    if len(valid_pools) >= 2:
        p, q = (
            json.loads(zlib.decompress(r["payload"])) for r in (valid_pools[0], valid_pools[-1])
        )
        if p["pool"] == q["pool"]:
            native_retention = {
                "same_pool": p["pool"],
                "quote_reserve_ratio": int(q["quote_reserve_lamports"])
                / int(p["quote_reserve_lamports"])
                if int(p["quote_reserve_lamports"])
                else None,
                "lp_supply_ratio": int(q["lp_supply"]) / int(p["lp_supply"])
                if int(p["lp_supply"])
                else None,
                "interpretation": "Changes in native reserves and LP supply; direction of trading must be considered before labeling withdrawal.",
            }
    purchase_support = {"count": None, "status": "awaiting_comparable_inventories"}
    if len(holders) >= 2:
        receipts = [
            s
            for r in history
            if r["kind"] == "swaps"
            for s in json.loads(zlib.decompress(r["payload"])).get("sample", [])
        ]
        pool = json.loads(zlib.decompress(valid_pools[-1]["payload"])) if valid_pools else {}
        purchase_support = supported_new_holders(
            *holders[-2:], receipts, [pool.get("pool"), pool.get("coin_creator")]
        )
    quotes = [json.loads(zlib.decompress(r["payload"])) for r in history if r["kind"] == "quote"]
    quoted_cost = None
    if quotes and quotes[-1].get("status") == "two_routes_quoted":
        q = quotes[-1]
        buy = int(q["buy"]["inAmount"])
        sell = int(q["sell"]["outAmount"])
        if buy > 0 and sell > 0:
            quoted_cost = {
                "quote_at": q["quote_observed_at"],
                "notional_sol": q["notional_sol"],
                "instant_quote_roundtrip_fraction": sell / buy - 1,
                "quoted_break_even_movement_fraction_before_extra_costs": buy / sell - 1,
                "sellability_verified": False,
                "interpretation": "Two independent indicative quotes, before network/priority costs and delay, not sequential simulated fills or a forecast.",
            }
    return {
        "mint": mint,
        "cohort": universe["cohort"],
        "observed_history_days": span,
        "seven_day_coverage": seven_day,
        "hourly_records": len(markets),
        "native_pool_hourly_records": len(pools),
        "native_pool_valid_last_week": len(native_buckets),
        "native_retention": native_retention,
        "migration_age_basis": "first recorded migration observation; not independently reconstructed block time",
        "sampled_purchase_support": purchase_support,
        "quote_cost_diagnostic": quoted_cost,
        "holder_change": change,
        "same_pool": pool_consistent,
        "usd_liquidity_ratio": retention,
        "renewed_pressure_inputs": pressure,
        "candidate_status": "awaiting_verified_evidence",
        "blockers": [
            "verified_purchase_by_new_owner",
            "independent_owner_control",
            "verified_narrative_resurgence",
            "size_specific_execution",
        ]
        + ([] if seven_day else ["seven_day_observation_coverage"]),
    }


async def collect(source, market, das, quote=None, rpc=None, now=None, directory=DIRECTORY):
    if _LOCK.locked():
        return
    async with _LOCK:
        now = time.time() if now is None else now
        path = directory / "cohort.sqlite3"
        if shutil.disk_usage(source.parent).free < 50 * 1024**3:
            STATUS.update(state="deferred_storage_floor")
            return
        size = (
            sum(p.stat().st_size for p in directory.glob("*") if p.is_file())
            if directory.exists()
            else 0
        )
        if size >= 512 * 1024**2:
            STATUS.update(state="paused_research_storage_cap")
            return
        await asyncio.to_thread(initialize, path, now)
        with closing(connect(path)) as db:
            registered = float(
                db.execute("select value from state where key='registered'").fetchone()[0]
            )
        if now > registered + 21 * 86400:
            STATUS.update(state="feasibility_budget_complete")
            return
        targets = await asyncio.to_thread(ingest, source, path, now)
        STATUS.update(
            state="collecting",
            last_cycle_at=datetime.fromtimestamp(now, UTC).isoformat(),
            selected_active=len(targets),
        )
        wanted = [
            r
            for r in targets
            if await asyncio.to_thread(due, path, r["mint"], "market", int(now // 3600))
        ]
        if wanted:
            try:
                snapshots = await market.token_markets([r["mint"] for r in wanted])
            except Exception as exc:
                snapshots = {
                    r["mint"]: {"status": "provider_unavailable", "error_type": type(exc).__name__}
                    for r in wanted
                }
            for r in wanted:
                mint = r["mint"]
                row = snapshots.get(mint, {"status": "provider_missing_result"})
                await asyncio.to_thread(
                    save,
                    path,
                    mint,
                    "market",
                    int(now // 3600),
                    time.time(),
                    row.get("status", "observed"),
                    row,
                )
                evidence = await asyncio.to_thread(
                    narrative_evidence, ROOT / "data/narrative_intelligence.sqlite3", mint, now
                )
                await asyncio.to_thread(
                    save,
                    path,
                    mint,
                    "narrative",
                    int(now // 3600),
                    time.time(),
                    evidence["state"],
                    evidence,
                )
        if rpc is not None:
            # At most one native pool per cycle, hourly per token. No broad chain crawl.
            for r in targets:
                mint = r["mint"]
                if not await asyncio.to_thread(due, path, mint, "pool", int(now // 3600)):
                    continue
                prior = await asyncio.to_thread(latest, path, mint, "pool")
                try:
                    pool = await asyncio.wait_for(
                        pool_snapshot(
                            rpc,
                            mint,
                            prior if prior and prior.get("status") == "observed" else None,
                        ),
                        timeout=12,
                    )
                except Exception as exc:
                    pool = {"status": "provider_unavailable", "error_type": type(exc).__name__}
                await asyncio.to_thread(
                    save, path, mint, "pool", int(now // 3600), time.time(), pool["status"], pool
                )
                break
            # Separate due-state: a holder read can precede pool discovery in another cycle.
            for r in targets:
                mint = r["mint"]
                bucket = int(now // 21600)
                if not await asyncio.to_thread(due, path, mint, "swaps", bucket):
                    continue
                pool = await asyncio.to_thread(latest, path, mint, "pool")
                if (
                    not pool
                    or pool.get("status") != "observed"
                    or time.time() - pool["observed_at"] >= 3600
                ):
                    continue
                try:
                    swaps = await asyncio.wait_for(
                        sample_swaps(rpc, mint, pool["pool"]), timeout=12
                    )
                except Exception as exc:
                    swaps = {"status": "provider_unavailable", "error_type": type(exc).__name__}
                await asyncio.to_thread(
                    save, path, mint, "swaps", bucket, time.time(), swaps["status"], swaps
                )
                break
        # A single holder inventory per five-minute cycle bounds shutdown latency and quota.
        for r in targets:
            mint = r["mint"]
            bucket = int(now // 21600)
            if not await asyncio.to_thread(due, path, mint, "holders", bucket):
                continue
            if not await asyncio.to_thread(reserve_calls, path, now, PAGE_CAP):
                break
            try:
                try:
                    if rpc is None:
                        raise ValueError("Atomic RPC unavailable")
                    inventory = await asyncio.wait_for(
                        atomic_holder_inventory(rpc, mint), timeout=10
                    )
                except Exception:
                    inventory = await asyncio.wait_for(holder_inventory(das, mint), timeout=20)
            except Exception as exc:
                inventory = {"status": "provider_unavailable", "error_type": type(exc).__name__}
            await asyncio.to_thread(
                save, path, mint, "holders", bucket, time.time(), inventory["status"], inventory
            )
            if quote is not None and await asyncio.to_thread(due, path, mint, "quote", bucket):
                try:
                    sized = await asyncio.wait_for(
                        quote.round_trip_for_size(mint, 0.05), timeout=12
                    )
                except Exception as exc:
                    sized = {"status": "quote_unavailable", "error_type": type(exc).__name__}
                await asyncio.to_thread(
                    save, path, mint, "quote", bucket, time.time(), sized["status"], sized
                )
            break
        states = [await asyncio.to_thread(readiness, path, r["mint"], time.time()) for r in targets]
        STATUS.update(
            state="collecting",
            candidates=states,
            history_complete=sum(r["seven_day_coverage"] for r in states),
            live_trading_enabled=False,
            orders_created=0,
        )
        tmp = directory / "status.tmp"
        tmp.write_text(json.dumps(STATUS, indent=2), encoding="utf8")
        tmp.replace(directory / "status.json")
