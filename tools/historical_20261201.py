"""Bounded, offline experiments registered in historical_20261201/protocol.json.

No production database access, model promotion, trading API, or configuration writes.
Binance derivatives stay in this noncommercial historical research directory.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import shutil
import time
import zipfile
from pathlib import Path

import duckdb
import httpx

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs/research_reports/historical_20261201"
LAB = ROOT / "outputs/ml_lab"


def write(name, value):
    p = OUT / name
    temporary = p.with_suffix(p.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False), encoding="utf8")
    temporary.replace(p)


def guard():
    if shutil.disk_usage(ROOT).free < 50 * 1024**3:
        raise RuntimeError("50 GiB free-space guard")
    if sum(p.stat().st_size for p in OUT.rglob("*") if p.is_file()) > 2 * 1024**3:
        raise RuntimeError("Research directory budget exhausted")
    protocol = json.loads((OUT / "protocol.json").read_text())
    if (
        hashlib.sha256(
            (ROOT / "outputs/research_reports/forward_abstention_v1.protocol.json").read_bytes()
        ).hexdigest()
        != protocol["frozen_sha256"]
    ):
        raise RuntimeError("Frozen protocol mismatch")


def connection():
    q = duckdb.connect()
    q.execute("set threads=1")
    q.execute("set memory_limit='512MB'")
    q.execute("set preserve_insertion_order=false")
    q.execute("set max_temp_directory_size='1GB'")
    q.execute("set temp_directory=?", [str(OUT / "scratch")])
    return q


def extract():
    guard()
    start = time.time()
    dest = OUT / "launch_tape.parquet"
    if dest.exists():
        print("Using existing immutable launch extract", flush=True)
        return
    q = connection()
    q.execute(
        "create temp table cohort as select mint,t0,creator from read_parquet(?) where hash(mint)%32=0",
        [str(LAB / "pumpfun_v2_features_marks_v2.parquet")],
    )
    q.execute(
        "copy cohort to ? (format parquet,compression zstd)", [str(OUT / "launch_cohort.parquet")]
    )
    sql = """with raw as (
      select c.mint,c.t0,c.creator,epoch(t.block_time) ts,epoch(t.ingested_at) available,
       t.slot,t.tx_index,t.signature,t.payload_hash,t.trade_user,t.ix_name,t.is_buy,
       t.sol_amount/1e9 sol,t.token_amount::double quantity,t.virtual_sol_reserves/1e9 x,
       t.virtual_token_reserves::double y,t.real_sol_reserves/1e9 reserve,
       t.fee_basis_points,t.creator_fee_basis_points
      from read_parquet(?) t join cohort c using(mint)
      where epoch(t.block_time) between c.t0 and c.t0+600
       and t.source_topic='prod.rpc.solana.pumpfun.trade'
       and t.signature is not null and t.payload_hash is not null
    ), dedup as (select distinct * from raw), labelled as (
      select *,count(*) over(partition by mint,signature) events_per_signature,
       case when ix_name='sell' and is_buy is not true then -1
         when ix_name in ('buy','buy_exact_sol_in','buy_exact_quote_in') and is_buy is not false then 1 else 0 end side
      from dedup
    ) select * from labelled order by mint,available,slot,tx_index"""
    q.execute(
        "copy (" + sql + ") to ? (format parquet,compression zstd)",
        [str(dest), str(LAB / "raw/pumpfun_v2/trade/*.parquet")],
    )
    info = dict(
        zip(
            ("rows", "mints", "unknown_availability", "multi_event_rows"),
            q.execute(
                "select count(*),count(distinct mint),count(*) filter(where available is null),count(*) filter(where events_per_signature<>1) from read_parquet(?)",
                [str(dest)],
            ).fetchone(),
            strict=True,
        )
    )
    info.update(
        seconds=time.time() - start,
        bytes=dest.stat().st_size,
        source="Existing Slinky21 Pumpfun V2 pinned local shards; same source restrictions as archived manifest",
        historical_period_reused=True,
    )
    write("extraction.json", info)
    print(json.dumps(info), flush=True)
    q.close()


def acquire():
    guard()
    start = time.time()
    manifest = []
    rows = []
    raw = OUT / "raw"
    raw.mkdir(exist_ok=True)
    with httpx.Client(
        timeout=25, follow_redirects=True, headers={"User-Agent": "HAISE-personal-research/1.0"}
    ) as client:
        for symbol in ("WIFUSDT", "BONKUSDT", "DOGEUSDT", "SHIBUSDT", "SOLUSDT"):
            for month in ("2026-07", "2026-08", "2026-09", "2026-10"):
                guard()
                name = f"{symbol}-1h-{month}.zip"
                p = raw / name
                url = f"https://data.binance.vision/data/spot/monthly/klines/{symbol}/1h/{name}"
                try:
                    if not p.exists():
                        response = client.get(url)
                        response.raise_for_status()
                        if len(response.content) > 20_000_000:
                            raise ValueError("Archive size cap")
                        check = client.get(url + ".CHECKSUM")
                        check.raise_for_status()
                        expected = check.text.split()[0]
                        if hashlib.sha256(response.content).hexdigest() != expected:
                            raise ValueError("Checksum mismatch")
                        p.write_bytes(response.content)
                        p.with_suffix(".checksum").write_text(expected)
                    digest = hashlib.sha256(p.read_bytes()).hexdigest()
                    if digest != p.with_suffix(".checksum").read_text():
                        raise ValueError("Cached checksum mismatch")
                    with zipfile.ZipFile(p) as z:
                        if z.namelist() != [name[:-4] + ".csv"] or z.testzip():
                            raise ValueError("Unexpected ZIP contents")
                        count = 0
                        for r in csv.reader(io.StringIO(z.read(z.namelist()[0]).decode())):
                            if not r[0].isdigit():
                                continue
                            if len(r) != 12:
                                raise ValueError("Kline schema")
                            t = int(r[0])
                            t = t / 1e6 if t > 1e14 else t / 1000
                            close_t = int(r[6])
                            close_t = close_t / 1e6 if close_t > 1e14 else close_t / 1000
                            o, h, low, c, v = map(float, r[1:6])
                            qv = float(r[7])
                            bq = float(r[10])
                            if (
                                not all(math.isfinite(x) for x in (o, h, low, c, v, qv, bq))
                                or not 0 < low <= min(o, c) <= max(o, c) <= h
                                or not 0 <= bq <= qv
                                or not 3599 <= close_t - t < 3600
                            ):
                                raise ValueError("Invalid candle")
                            rows.append((symbol, t, close_t, o, h, low, c, qv, bq, int(r[8]), name))
                            count += 1
                    manifest.append(
                        {
                            "symbol": symbol,
                            "month": month,
                            "url": url,
                            "sha256": digest,
                            "bytes": p.stat().st_size,
                            "rows": count,
                            "status": "verified",
                        }
                    )
                except Exception as exc:
                    manifest.append(
                        {
                            "symbol": symbol,
                            "month": month,
                            "status": "unavailable",
                            "error_type": type(exc).__name__,
                        }
                    )
                time.sleep(0.1)
    q = connection()
    q.execute(
        "create table bars(symbol varchar,t double,close_t double,o double,h double,l double,c double,volume double,buy_volume double,trades bigint,archive varchar)"
    )
    q.executemany("insert into bars values(?,?,?,?,?,?,?,?,?,?,?)", rows)
    if q.execute("select count(*)-count(distinct(symbol,t)) from bars").fetchone()[0]:
        raise ValueError("Duplicate candle")
    for split, predicate in {
        "development": "t<epoch(TIMESTAMP '2026-09-01')",
        "validation": "t>=epoch(TIMESTAMP '2026-09-01') and t<epoch(TIMESTAMP '2026-10-01')",
        "test_sealed": "t>=epoch(TIMESTAMP '2026-10-01')",
    }.items():
        dest = OUT / f"{split}.parquet"
        q.execute(
            "copy (select * from bars where "
            + predicate
            + " order by symbol,t) to ? (format parquet,compression zstd)",
            [str(dest)],
        )
    write(
        "source_manifest.json",
        {
            "license": "CC-BY-NC-SA-4.0; isolated noncommercial personal research only; no operational signal integration",
            "terms": "https://github.com/binance/binance-public-data/blob/master/TERMS_AND_CONDITIONS.md",
            "archives": manifest,
            "rows": len(rows),
            "seconds": time.time() - start,
            "sealed_test_sha256": hashlib.sha256(
                (OUT / "test_sealed.parquet").read_bytes()
            ).hexdigest(),
        },
    )
    print(
        json.dumps(
            {
                "archives": len(manifest),
                "verified": sum(r["status"] == "verified" for r in manifest),
                "rows": len(rows),
                "seconds": time.time() - start,
            }
        ),
        flush=True,
    )
    q.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("task", choices=("extract", "acquire"))
    args = parser.parse_args()
    {"extract": extract, "acquire": acquire}[args.task]()
