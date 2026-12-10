"""Create point-in-time Pumpfun V2 features and curve-mark outcomes.

This process only reads the pinned raw Parquet files and writes ML-lab outputs;
it never reads from or writes to the production SQLite database.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

os.environ["POLARS_MAX_THREADS"] = "1"

import duckdb
import pyarrow.parquet as pq

try:
    from .ml_support import ROOT, can_start_research, free_bytes, project_bytes, resource_status
except ImportError:  # Executed as a script from tools/ on Windows.
    from ml_support import ROOT, can_start_research, free_bytes, project_bytes, resource_status

LAB = ROOT / "outputs/ml_lab"
RAW = LAB / "raw/pumpfun_v2"
MANIFEST = LAB / "pumpfun_v2_sources.json"
FEATURES = LAB / "pumpfun_v2_features.parquet"
REPORT = LAB / "pumpfun_v2_coverage.json"
REVISION = "c4ee64e1e85ef2db1d2272f6fbaab76136175d94"
REPO = "Slinky21/Pumpfun_v2_dataset"
DUCKDB_MEMORY_BYTES = 1024**3
MIN_REMAINING_RAM_BYTES = 2 * 1024**3


def _verified_inputs() -> list[dict]:
    if not MANIFEST.is_file():
        raise RuntimeError("Pinned Pumpfun V2 source manifest is missing")
    records = json.loads(MANIFEST.read_text(encoding="utf-8"))
    if len(records) != 30 or any(
        item.get("repo") != REPO or item.get("revision") != REVISION for item in records
    ):
        raise RuntimeError("Pumpfun V2 input manifest does not match the pinned 30-shard slice")
    kinds = {Path(item["file"]).parts[-2] for item in records}
    if kinds != {"create", "trade"}:
        raise RuntimeError("The pinned input slice must contain both create and trade shards")
    for item in records:
        path = (ROOT / item["local_file"]).resolve()
        if RAW.resolve() not in path.parents or not path.is_file():
            raise RuntimeError(
                f"A pinned input shard is missing or outside the ML lab: {path.name}"
            )
        if path.stat().st_size != item["bytes"]:
            raise RuntimeError(f"A pinned input shard has an unexpected byte length: {path.name}")
    return records


def _sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def build() -> dict:
    started = time.monotonic()
    limits = resource_status(LAB)
    if not can_start_research(
        LAB,
        available=limits["disk_free_bytes"],
        available_ram=limits["available_ram_bytes"],
        footprint=limits["project_bytes"],
    ):
        raise RuntimeError(
            "Preprocessing paused by storage and memory policy: "
            + ", ".join(limits["blocked_reasons"])
        )
    if limits["available_ram_bytes"] < MIN_REMAINING_RAM_BYTES + DUCKDB_MEMORY_BYTES:
        raise RuntimeError(
            "Preprocessing paused: at least 2 GiB of RAM must remain free after reserving "
            "the bounded 1 GiB DuckDB workspace"
        )
    inputs = _verified_inputs()
    create_glob = _sql_path(RAW / "create" / "*.parquet")
    trade_glob = _sql_path(RAW / "trade" / "*.parquet")
    LAB.mkdir(parents=True, exist_ok=True)
    temp_output = FEATURES.with_suffix(".building.parquet")
    if temp_output.exists():
        raise RuntimeError("A previous feature build file exists; inspect it before retrying")
    with tempfile.TemporaryDirectory(prefix="haise-pumpfun-v2-") as scratch:
        connection = duckdb.connect(
            config={"threads": 1, "memory_limit": "1GB", "temp_directory": scratch}
        )
        try:
            connection.execute("set preserve_insertion_order=false")
            connection.execute("set timezone='UTC'")
            connection.execute(
                f"""create temp table launches as
                with raw as (
                  select mint,epoch(block_time) t0,slot,tx_index,creator,token_program,
                    is_mayhem_mode,token_total_supply,real_token_reserves,
                    virtual_sol_reserves,virtual_token_reserves,
                    row_number() over(partition by mint order by block_time,slot,tx_index) rn
                  from read_parquet('{create_glob}',union_by_name=true)
                  where source_topic='prod.rpc.solana.pumpfun.create'
                    and mint is not null and creator is not null
                ), unique_launches as (
                  select mint,t0,creator,token_program,is_mayhem_mode,token_total_supply,
                    real_token_reserves,virtual_sol_reserves,virtual_token_reserves
                  from raw where rn=1
                )
                select *,row_number() over(partition by creator order by t0,mint)-1
                  as creator_prior_launches_in_capture
                from unique_launches"""
            )
            launch_count = int(connection.execute("select count(*) from launches").fetchone()[0])
            if launch_count < 1_000:
                raise RuntimeError("The pinned create shards contain too few launches to process")
            connection.execute(
                f"""create temp table trade_state as
                with raw as (
                  select t.mint,l.creator,l.t0,epoch(t.block_time)-l.t0 age,
                    t.slot,t.tx_index,t.signature,t.trade_user,t.is_buy,
                    t.sol_amount/1e9 amount_sol,t.token_amount/1e6 amount_tokens,
                    t.virtual_sol_reserves/1e9 x_sol,
                    t.virtual_token_reserves/1e6 y_tokens,
                    t.real_sol_reserves/1e9 real_sol,
                    t.fee_basis_points fee_bps,t.creator_fee_basis_points creator_fee_bps,
                    row_number() over(partition by t.signature,t.mint,t.slot,t.tx_index
                      order by t.block_time,t.ingested_at) duplicate_rank
                  from read_parquet('{trade_glob}',union_by_name=true) t
                  join launches l using(mint)
                  where t.source_topic='prod.rpc.solana.pumpfun.trade'
                    and t.is_buy is not null and t.trade_user is not null
                    and t.sol_amount>0 and t.token_amount>0
                    and t.virtual_sol_reserves>0 and t.virtual_token_reserves>0
                    and epoch(t.block_time)>=l.t0 and epoch(t.block_time)<=l.t0+3662
                )
                select *,x_sol/y_tokens price_sol from raw
                where duplicate_rank=1 and age between 0 and 3662
                  and x_sol>0 and y_tokens>0"""
            )
            trade_count = int(connection.execute("select count(*) from trade_state").fetchone()[0])
            if trade_count < 10_000:
                raise RuntimeError(
                    "The pinned trade shards contain too few valid post-launch events"
                )
            connection.execute(
                """create temp table wallet_flow as
                  select mint,trade_user,sum(amount_sol) buy_volume_sol
                  from trade_state where age<=60 and is_buy is true
                  group by mint,trade_user"""
            )
            connection.execute(
                """create temp table wallet_concentration as
                  with shares as (
                    select mint,buy_volume_sol/nullif(sum(buy_volume_sol) over(partition by mint),0) buyer_share
                    from wallet_flow
                  )
                  select mint,max(buyer_share) top_buyer_volume_share,
                    sum(buyer_share*buyer_share) buyer_hhi
                  from shares group by mint"""
            )
            connection.execute(
                """create temp table flow_early as
                  select mint,
                    count(*) filter(where age<=60) trade_count_60,
                    count(*) filter(where age<=30) trade_count_30,
                    count(distinct trade_user) filter(where age<=60 and is_buy) unique_buyers_60,
                    count(distinct trade_user) filter(where age<=60 and not is_buy) unique_sellers_60,
                    count(distinct trade_user) filter(where age<=30 and is_buy) unique_buyers_30,
                    count(distinct trade_user) filter(where age>30 and age<=60 and is_buy) unique_buyers_30_to_60,
                    sum(amount_sol) filter(where age<=60 and is_buy) buy_volume_sol_60,
                    sum(amount_sol) filter(where age<=60 and not is_buy) sell_volume_sol_60,
                    sum(amount_sol) filter(where age<=30 and is_buy) buy_volume_sol_30,
                    sum(amount_sol) filter(where age>30 and age<=60 and is_buy) buy_volume_sol_30_to_60,
                    sum(amount_sol) filter(where age<=60 and trade_user=creator and not is_buy) creator_sell_sol_60,
                    max(amount_sol) filter(where age<=60) largest_trade_sol_60,
                    avg(fee_bps+creator_fee_bps) filter(where age<=60 and is_buy
                      and fee_bps>=0 and creator_fee_bps>=0) buy_fee_bps_60,
                    arg_min(price_sol,(age,slot,tx_index)) filter(where age<=60) first_price_sol_60,
                    arg_max(price_sol,(age,slot,tx_index)) filter(where age<=30) last_price_sol_30,
                    arg_max(price_sol,(age,slot,tx_index)) filter(where age<=60) last_price_sol_60,
                    min(price_sol) filter(where age<=60) min_price_sol_60,
                    max(price_sol) filter(where age<=60) max_price_sol_60,
                    arg_max(x_sol,(age,slot,tx_index)) filter(where age<=62) entry_x_sol,
                    arg_max(y_tokens,(age,slot,tx_index)) filter(where age<=62) entry_y_tokens,
                    arg_max(real_sol,(age,slot,tx_index)) filter(where age<=62) entry_real_sol,
                    arg_max(age,(age,slot,tx_index)) filter(where age<=62) entry_age_s,
                    arg_max(fee_bps+creator_fee_bps,(age,slot,tx_index))
                      filter(where age<=60 and is_buy and fee_bps>=0 and creator_fee_bps>=0) entry_fee_bps
                  from trade_state group by mint"""
            )
            for horizon, cutoff in (("5m", 362), ("15m", 962), ("30m", 1862), ("60m", 3662)):
                connection.execute(
                    f"""create temp table marks_{horizon} as
                    select mint,
                      arg_max(x_sol,(age,slot,tx_index)) filter(where age<={cutoff}) x_{horizon},
                      arg_max(y_tokens,(age,slot,tx_index)) filter(where age<={cutoff}) y_{horizon},
                      arg_max(real_sol,(age,slot,tx_index)) filter(where age<={cutoff}) real_{horizon},
                      arg_max(age,(age,slot,tx_index)) filter(where age<={cutoff}) age_{horizon},
                      arg_max(fee_bps+creator_fee_bps,(age,slot,tx_index))
                        filter(where age>62 and age<={cutoff} and not is_buy
                          and fee_bps>=0 and creator_fee_bps>=0) sell_fee_bps_{horizon}
                    from trade_state group by mint"""
                )
            connection.execute(
                """copy (
                  select l.mint,l.t0,l.creator,l.token_program,l.is_mayhem_mode,
                    l.token_total_supply/1e6 supply_tokens,
                    l.creator_prior_launches_in_capture,
                    (l.virtual_sol_reserves/1e9)/nullif(l.virtual_token_reserves/1e6,0) p0,
                    f.trade_count_60,f.trade_count_30,f.unique_buyers_60,f.unique_sellers_60,
                    f.unique_buyers_30,f.unique_buyers_30_to_60,
                    f.buy_volume_sol_60,f.sell_volume_sol_60,
                    f.buy_volume_sol_30,f.buy_volume_sol_30_to_60,
                    f.creator_sell_sol_60,f.largest_trade_sol_60,
                    f.buy_fee_bps_60,f.first_price_sol_60,f.last_price_sol_30,
                    f.last_price_sol_60,f.min_price_sol_60,f.max_price_sol_60,
                    c.top_buyer_volume_share,c.buyer_hhi,
                    f.entry_x_sol,f.entry_y_tokens,f.entry_real_sol,f.entry_age_s,f.entry_fee_bps,
                    m5.x_5m,m5.y_5m,m5.real_5m,m5.age_5m,m5.sell_fee_bps_5m,
                    m15.x_15m,m15.y_15m,m15.real_15m,m15.age_15m,m15.sell_fee_bps_15m,
                    m30.x_30m,m30.y_30m,m30.real_30m,m30.age_30m,m30.sell_fee_bps_30m,
                    m60.x_60m,m60.y_60m,m60.real_60m,m60.age_60m,m60.sell_fee_bps_60m
                  from launches l left join flow_early f using(mint)
                  left join wallet_concentration c using(mint)
                  left join marks_5m m5 using(mint)
                  left join marks_15m m15 using(mint)
                  left join marks_30m m30 using(mint)
                  left join marks_60m m60 using(mint)
                  order by l.t0,l.mint
                ) to '{_sql_path(temp_output)}' (format parquet,compression zstd)"""
            )
            outcome_counts = {}
            for horizon, cutoff in (("5m", 362), ("15m", 962), ("30m", 1862), ("60m", 3662)):
                outcome_counts[horizon] = connection.execute(
                    f"""select count(*) filter(where entry_age_s between 60 and 62
                          and entry_x_sol>0 and entry_y_tokens>0 and age_{horizon} between {cutoff - 30} and {cutoff}
                          and x_{horizon}>0 and y_{horizon}>0 and sell_fee_bps_{horizon}>=0)
                        from read_parquet('{_sql_path(temp_output)}')"""
                ).fetchone()[0]
            quality = connection.execute(
                f"""select count(*),
                    count(*) filter(where trade_count_60>0),
                    count(*) filter(where entry_age_s between 60 and 62 and entry_x_sol>0 and entry_y_tokens>0),
                    count(*) filter(where token_program is null),
                    count(*) filter(where is_mayhem_mode is null),
                    min(t0),max(t0)
                    from read_parquet('{_sql_path(temp_output)}')"""
            ).fetchone()
            side_quality = connection.execute(
                f"""select count(*) filter(where is_buy is null),count(*)
                    from read_parquet('{trade_glob}',union_by_name=true)
                    where source_topic='prod.rpc.solana.pumpfun.trade'"""
            ).fetchone()
            connection.execute("checkpoint")
        finally:
            connection.close()
    temp_output.replace(FEATURES)

    source_rows = []
    for item in inputs:
        path = ROOT / item["local_file"]
        source_rows.append(pq.ParquetFile(path).metadata.num_rows)
        item["rows"] = source_rows[-1]
    manifest_temp = MANIFEST.with_suffix(".tmp")
    manifest_temp.write_text(json.dumps(inputs, indent=2), encoding="utf-8")
    manifest_temp.replace(MANIFEST)

    counts = {
        "launches": int(quality[0] or 0),
        "launches_with_trades_in_first_minute": int(quality[1] or 0),
        "entry_state_within_five_seconds_of_decision": int(quality[2] or 0),
        "missing_token_program": int(quality[3] or 0),
        "missing_mayhem_flag": int(quality[4] or 0),
        "timestamp_min_epoch": quality[5],
        "timestamp_max_epoch": quality[6],
        "trade_rows_with_unknown_side_dropped": int(side_quality[0] or 0),
        "trade_rows_total": int(side_quality[1] or 0),
        "feature_rows": int(quality[0] or 0),
        "outcomes_with_recent_curve_mark_and_sell_fee": {
            key: int(value or 0) for key, value in outcome_counts.items()
        },
    }
    summary = {
        "created_at": datetime.now(UTC).isoformat(),
        "source": REPO,
        "revision": REVISION,
        "license": "CC-BY-4.0",
        "attribution": "Data provided by Slink21. Pumpfun Solana Dataset (2026).",
        "license_url": "https://creativecommons.org/licenses/by/4.0/",
        "input_files": len(inputs),
        "input_bytes": sum(item["bytes"] for item in inputs),
        "input_rows": sum(source_rows),
        "trade_rows_after_join_and_dedup": trade_count,
        "outputs": {"features": str(FEATURES.relative_to(ROOT))},
        "feature_cutoff": "No trade later than launch create time + 60 seconds enters features.",
        "entry_state": "Last observed curve state from create time +60 through +62 seconds; features are cut off at +60 seconds, so the simulated entry does not precede its feature cutoff.",
        "exit_marks": "Last observed curve state at or before +62 seconds plus each 5/15/30/60 minute horizon; marks older than 30 seconds are unavailable.",
        "token_unit_assumption": "Pumpfun token amounts use 6 decimals; SOL amounts/reserves use lamports (1e9).",
        "execution_limit": "Constant-product bonding-curve estimate only; it is not an executable quote, sellability proof, or transaction simulation.",
        "fee_basis": "Protocol and creator fee basis points are combined from the observed buy/sell transactions; missing fee components leave outcomes unavailable.",
        "missingness": "Unknown trade side, missing entry/exit state, stale marks, or missing sell fee remain missing and are not relabeled safe or profitable.",
        "network_cost_limit": "Historical V2 trade rows do not contain landed network fees or priority fees; model evaluation adds only the pinned PumpDataFun median network-fee assumption and records it separately.",
        "coverage": counts,
        "source_row_counts": source_rows,
        "bytes_after": project_bytes(ROOT),
        "free_disk_after": free_bytes(LAB),
        "elapsed_seconds": round(time.monotonic() - started, 1),
    }
    report_temp = REPORT.with_suffix(".tmp")
    report_temp.write_text(json.dumps(summary, indent=2, allow_nan=False), encoding="utf-8")
    report_temp.replace(REPORT)
    return summary


if __name__ == "__main__":
    try:
        report = build()
    except Exception as exc:
        print(f"Pumpfun V2 preprocessing failed: {type(exc).__name__}: {exc}", flush=True)
        raise
    print(json.dumps(report, indent=2, allow_nan=False), flush=True)
