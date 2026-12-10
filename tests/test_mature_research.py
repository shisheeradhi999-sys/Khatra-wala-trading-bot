import base64
import copy
import hashlib
import json
import sqlite3
import struct
import time
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import httpx
import pytest
from solders.pubkey import Pubkey

from haise_hunter import mature_research as research
from haise_hunter.config import Settings
from haise_hunter.providers import HeliusDasClient
from haise_hunter.pump_curve import TOKEN_PROGRAM_IDS
from haise_hunter.pump_swap_research import (
    PROGRAM,
    WSOL,
    confirmed_swap,
    decode_pool,
    vault_balance,
)


def key(n):
    return str(Pubkey.from_bytes(bytes([n]) * 32))


def source_db(path, times):
    with sqlite3.connect(path) as db:
        db.execute(
            "create table chain_events(id integer primary key,mint,event_type,observed_at,payload)"
        )
        for i, stamp in enumerate(times, 1):
            iso = datetime.fromtimestamp(stamp, UTC).isoformat()
            db.execute(
                "insert into chain_events values(?,?,?,?,?)",
                (i, key(i), "migrate", iso, json.dumps({"_haise_received_at": iso})),
            )


def test_cohort_readonly_deduplicated_and_does_not_drop_inactive_tokens(tmp_path):
    source, dst = tmp_path / "main.db", tmp_path / "cohort.db"
    now = 1800000000
    source_db(source, [now - 5 * 86400, now - 86400, now + 2, now + 3])
    before = source.read_bytes()
    research.initialize(dst, now)
    targets = research.ingest(source, dst, now + 10)
    assert len(targets) == 3  # two unfiltered seeds and first future migration that date
    assert {r["cohort"] for r in targets} == {"left_truncated_seed", "prospective_migration"}
    research.save(dst, key(1), "market", now // 3600, now, "no_indexed_pool", {})
    assert len(research.ingest(source, dst, now + 300)) == 3
    assert source.read_bytes() == before
    with research.readonly(source) as db, pytest.raises(sqlite3.OperationalError):
        db.execute("delete from chain_events")
    assert len(research.ingest(source, dst, now + 15 * 86400)) == 0
    with sqlite3.connect(dst) as db:
        assert db.execute("select count(*) from universe").fetchone()[0] == 4


def test_daily_reservations_include_failures_and_persist(tmp_path):
    dst = tmp_path / "cohort.db"
    research.initialize(dst, 1)
    assert all(research.reserve_calls(dst, 1, 5) for _ in range(48))
    assert not research.reserve_calls(dst, 1, 1)
    research.initialize(dst, 2)
    assert not research.reserve_calls(dst, 2, 1)
    assert research.reserve_calls(dst, 86401, 5)


def test_new_holders_are_not_new_buyers_or_independent_people():
    a = {
        "status": "enumerated",
        "atomic": True,
        "owners": {"old": 10},
        "ended_at": 10,
        "slots": [10],
    }
    b = {
        "status": "enumerated",
        "atomic": True,
        "owners": {"buyer": 20, "transfer": 10, "creator": 100},
        "ended_at": 20,
        "slots": [20],
    }
    assert research.holder_change(a, b)["new_observed_owners"] == 3
    assert research.holder_change(a, b)["verified_new_buyers"] is None
    receipts = [
        {"owner": w, "side": "buy", "block_time": t, "slot": t}
        for w, t in (("buyer", 15), ("creator", 15), ("transfer", 21))
    ]
    support = research.supported_new_holders(a, b, receipts, ["creator"])
    assert support["count"] == 1 and support["independent_people"] is None
    receipts[0]["slot"] = 21
    assert research.supported_new_holders(a, b, receipts, ["creator"])["count"] == 0
    b["atomic"] = False
    assert research.supported_new_holders(a, b, receipts, [])["count"] is None


async def test_paginated_holder_changes_remain_unverified():
    das = AsyncMock()
    das.token_accounts_page.side_effect = [
        {"slot": 1, "rows": [{"owner": "a", "address": "x", "amount": 5}], "cursor": "next"},
        {"slot": 2, "rows": [], "cursor": None},
    ]
    result = await research.holder_inventory(das, key(1))
    assert result["status"] == "enumerated" and result["atomic"] is False
    assert result["owners"] == {"a": 5}
    das.token_accounts_page.side_effect = [
        {"slot": 1, "rows": [{"owner": "a", "address": "x", "amount": 5}], "cursor": "next"},
        {"slot": 1, "rows": [{"owner": "a", "address": "x", "amount": 5}], "cursor": None},
    ]
    assert (await research.holder_inventory(das, key(1)))["status"] == "inconsistent_pages"


async def test_das_documented_mint_query_and_secret_redaction():
    def handle(req):
        body = json.loads(req.content)
        assert body["method"] == "getTokenAccounts"
        assert body["params"] == {
            "mint": key(1),
            "limit": 1000,
            "options": {"showZeroBalance": False},
        }
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {
                    "last_indexed_slot": 42,
                    "cursor": None,
                    "token_accounts": [
                        {"mint": key(1), "owner": key(2), "address": key(3), "amount": 9}
                    ],
                },
            },
        )

    settings = Settings(_env_file=None, helius_api_key="test-do-not-disclose")
    das = HeliusDasClient(settings, transport=httpx.MockTransport(handle), min_interval_s=0)
    assert (await das.token_accounts_page(key(1)))["slot"] == 42
    das.transport = httpx.MockTransport(lambda req: httpx.Response(401))
    with pytest.raises(ValueError, match="HTTP 401") as exc:
        await das.token_accounts_page(key(1))
    assert "test-do-not-disclose" not in str(exc.value)


async def test_atomic_inventory_consolidates_accounts_and_rejects_slot_regression():
    program = sorted(TOKEN_PROGRAM_IDS)[0]
    rows = [
        {
            "pubkey": key(i),
            "account": {
                "owner": program,
                "data": [
                    base64.b64encode(
                        bytes(Pubkey.from_string(key(9))) + struct.pack("<Q", i)
                    ).decode(),
                    "base64",
                ],
            },
        }
        for i in (1, 2)
    ]
    info = {
        "context": {"slot": 10},
        "value": {
            "owner": program,
            "data": {"parsed": {"type": "mint", "info": {"decimals": 6, "supply": "100"}}},
        },
    }
    rpc = AsyncMock()
    rpc.call_readonly.side_effect = [info, {"context": {"slot": 11}, "value": rows}]
    result = await research.atomic_holder_inventory(rpc, key(5))
    assert result["owners"] == {key(9): 3} and result["atomic"]
    rpc.call_readonly.side_effect = [info, {"context": {"slot": 9}, "value": rows}]
    with pytest.raises(ValueError):
        await research.atomic_holder_inventory(rpc, key(5))


def swap_fixture():
    mint, pool, user = key(1), key(2), key(3)
    raw = bytearray(248)
    raw[:8] = hashlib.sha256(b"event:BuyEvent").digest()[:8]
    struct.pack_into("<Q", raw, 16, 100)
    raw[120:152] = bytes(Pubkey.from_string(pool))
    raw[152:184] = bytes(Pubkey.from_string(user))
    tx = {
        "slot": 42,
        "blockTime": 100,
        "transaction": {
            "signatures": ["sig"],
            "message": {"accountKeys": [{"pubkey": user, "signer": True}]},
        },
        "meta": {
            "err": None,
            "fee": 5000,
            "logMessages": [
                f"Program {PROGRAM} invoke [1]",
                "Program data: " + base64.b64encode(raw).decode(),
                f"Program {PROGRAM} success",
            ],
            "preTokenBalances": [],
            "postTokenBalances": [
                {"owner": user, "mint": mint, "uiTokenAmount": {"amount": "100"}}
            ],
        },
    }
    return tx, mint, pool


def test_confirmed_purchase_requires_program_signer_and_balance_reconciliation():
    tx, mint, pool = swap_fixture()
    assert confirmed_swap(tx, "sig", mint, pool)["side"] == "buy"
    forged = copy.deepcopy(tx)
    forged["meta"]["logMessages"][0] = f"Program {key(5)} invoke [1]"
    forged["meta"]["logMessages"][-1] = f"Program {key(5)} success"
    assert confirmed_swap(forged, "sig", mint, pool) == {}
    tx["meta"]["postTokenBalances"][0]["uiTokenAmount"]["amount"] = "200"
    assert confirmed_swap(tx, "sig", mint, pool) == {}


def test_native_pool_reserves_do_not_mix_virtual_liquidity_or_change_mint():
    creator, mint, lp, base, quote = [key(i) for i in range(1, 6)]
    address, bump = Pubkey.find_program_address(
        [
            b"pool",
            bytes(2),
            bytes(Pubkey.from_string(creator)),
            bytes(Pubkey.from_string(mint)),
            bytes(Pubkey.from_string(WSOL)),
        ],
        Pubkey.from_string(PROGRAM),
    )
    raw = bytearray(261)
    raw[:8] = hashlib.sha256(b"account:Pool").digest()[:8]
    raw[8] = bump
    for offset, value in zip(
        range(11, 203, 32), (creator, mint, WSOL, lp, base, quote), strict=True
    ):
        raw[offset : offset + 32] = bytes(Pubkey.from_string(value))
    struct.pack_into("<Q", raw, 203, 100)
    raw[211:243] = bytes(Pubkey.from_string(creator))
    raw[245:261] = (10000000000).to_bytes(16, "little", signed=True)
    account = {"owner": PROGRAM, "data": [base64.b64encode(raw).decode(), "base64"]}
    decoded = decode_pool(account, str(address), mint)
    assert decoded["virtual_quote_reserves"] == "10000000000"
    vault = bytearray(165)
    vault[:32] = bytes(Pubkey.from_string(WSOL))
    vault[32:64] = bytes(address)
    struct.pack_into("<Q", vault, 64, 2)
    vault[108] = 1
    acct = {
        "owner": sorted(TOKEN_PROGRAM_IDS)[0],
        "data": [base64.b64encode(vault).decode(), "base64"],
    }
    assert vault_balance(acct, WSOL, str(address)) == 2
    with pytest.raises(ValueError):
        vault_balance(acct, mint, str(address))


def test_missing_observations_never_satisfy_week_coverage(tmp_path):
    now = 1800000000
    source = tmp_path / "source.db"
    dst = tmp_path / "cohort.db"
    source_db(source, [now])
    research.initialize(dst, now)
    research.ingest(source, dst, now)
    for i in range(8 * 24):
        stamp = now + i * 3600
        research.save(dst, key(1), "market", int(stamp // 3600), stamp, "provider_unavailable", {})
    state = research.readiness(dst, key(1), now + 8 * 86400)
    assert (
        not state["seven_day_coverage"]
        and state["candidate_status"] == "awaiting_verified_evidence"
    )
    assert state["quote_cost_diagnostic"] is None


async def test_collection_recovers_pool_after_holder_read_without_duplicate_calls(
    tmp_path, monkeypatch
):
    now = time.time()
    source = tmp_path / "main.db"
    dst = tmp_path / "measurements"
    source_db(source, [now - 86400, now - 4 * 86400])
    monkeypatch.setattr(research, "ROOT", tmp_path)
    market = AsyncMock()
    market.token_markets.return_value = {
        key(1): {"status": "no_indexed_pool"},
        key(2): {"status": "no_indexed_pool"},
    }
    pool = AsyncMock(return_value={"status": "observed", "pool": key(10), "observed_at": now})
    holders = AsyncMock(
        return_value={
            "status": "enumerated",
            "owners": {},
            "slots": [1],
            "atomic": True,
            "ended_at": now,
        }
    )
    swaps = AsyncMock(return_value={"status": "sampled", "sample": []})
    monkeypatch.setattr(research, "pool_snapshot", pool)
    monkeypatch.setattr(research, "atomic_holder_inventory", holders)
    monkeypatch.setattr(research, "sample_swaps", swaps)
    for _ in range(4):
        await research.collect(source, market, AsyncMock(), rpc=AsyncMock(), now=now, directory=dst)
    assert pool.await_count == holders.await_count == swaps.await_count == 2
    assert market.token_markets.await_count == 1
    with sqlite3.connect(dst / "cohort.sqlite3") as db:
        assert db.execute("select count(*) from observations where kind='swaps'").fetchone()[0] == 2
    assert research.STATUS["history_complete"] == 0
