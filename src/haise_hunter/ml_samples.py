"""Collect a bounded batch of confirmed public curve accounts when research marks are due."""

import asyncio
import sqlite3
import time
from contextlib import closing
from datetime import datetime

from pydantic import SecretStr

from haise_hunter.config import PUBLIC_SOLANA_RPC_URL, get_settings
from haise_hunter.pump_curve import PumpBondingCurveReader
from haise_hunter.rpc import SolanaRpcPool


def public_reader():
    cfg = get_settings().model_copy(
        update={
            "helius_api_key": None,
            "ankr_api_key": None,
            "solana_rpc_url": SecretStr(PUBLIC_SOLANA_RPC_URL),
            "solana_rpc_fallback_urls": None,
            "rpc_request_timeout_s": 3,
            "rpc_retry_max_attempts": 0,
        }
    )
    return PumpBondingCurveReader(SolanaRpcPool(cfg))


def due(path, now):
    with closing(sqlite3.connect(path)) as db:
        return db.execute(
            """select l.mint,l.t,s.k from launch l cross join
          (select 1 k union all select 2 union all select 4 union all select 7) s
          where l.t between ?-420 and ? and ?-l.t between
            case when s.k=1 then 56 else 60*s.k-25 end and
            case when s.k=1 then 59 else 60*s.k-4 end
          and (s.k=1 or exists(select 1 from prediction p where p.mint=l.mint))
          and not exists(select 1 from mark m where m.mint=l.mint and m.k=s.k and m.ts>=l.t+60*s.k-25)
          order by l.t+60*s.k,l.mint limit 16""",
            (now, now, now),
        ).fetchall()


def persist(path, requested, observed):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""create table if not exists rpc_samples(mint text,k integer,ts real,slot integer,p real,v real,r real,
                      primary key(mint,k,slot))""")
        for m, t, k in requested:
            row = observed.get(m, {})
            if (
                row.get("status") != "observed"
                or row.get("complete")
                or row.get("token_decimals") != 6
            ):
                continue
            ts = datetime.fromisoformat(row["observed_at"]).timestamp()
            if not t + (k - 1) * 60 <= ts < t + k * 60:
                continue
            vals = (
                row["price_sol_estimate"],
                row["virtual_sol_reserves_raw"] / 1e9,
                row["real_sol_reserve_sol"],
            )
            db.execute(
                "insert or ignore into rpc_samples values(?,?,?,?,?,?,?)",
                (m, k, ts, row["slot"], *vals),
            )
            db.execute(
                """insert into mark values(?,?,?,?,?,?) on conflict(mint,k) do update set
                        ts=excluded.ts,p=excluded.p,v=excluded.v,r=excluded.r where excluded.ts>=mark.ts""",
                (m, k, ts, *vals),
            )


async def sample(reader, path):
    requested = await asyncio.to_thread(due, path, time.time())
    if requested:
        rows = await reader.observe_many([r[0] for r in requested])
        await asyncio.to_thread(persist, path, requested, rows)
