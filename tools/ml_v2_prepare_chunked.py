"""Shard-bounded point-in-time feature preparation for Pumpfun V2."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path

os.environ["POLARS_MAX_THREADS"] = "1"

import duckdb
import pyarrow.parquet as pq

try:
    from .ml_support import ROOT, can_start_research, free_bytes, project_bytes, resource_status
except ImportError:
    from ml_support import ROOT, can_start_research, free_bytes, project_bytes, resource_status

LAB = ROOT / "outputs/ml_lab"
RAW = LAB / "raw/pumpfun_v2"
MANIFEST = LAB / "pumpfun_v2_sources.json"
FEATURES = LAB / "pumpfun_v2_features_marks_v2.parquet"
REPORT = LAB / "pumpfun_v2_coverage_marks_v2.json"
PARTS_DIR = LAB / "pumpfun_v2_marks_v2_parts"
REVISION = "c4ee64e1e85ef2db1d2272f6fbaab76136175d94"
REPO = "Slinky21/Pumpfun_v2_dataset"
DUCKDB_MEMORY_BYTES = 512 * 1024**2
MIN_REMAINING_RAM_BYTES = 1536 * 1024**2
KEY_PATTERN = re.compile(r"(?:create|trade)_(\d{8}T\d{6})\.parquet$")
PART_RE = re.compile(r"features_(\d{2})\.parquet$")
REQUIRED_PART_COLUMNS = {
    "mint",
    "t0",
    "creator",
    "token_program",
    "is_mayhem_mode",
    "p0",
    "trade_count_60",
    "entry_age_s",
    "entry_x_sol",
    "entry_y_tokens",
    "entry_real_sol",
    "entry_fee_bps",
    "x_5m",
    "y_5m",
    "real_5m",
    "age_5m",
    "sell_fee_bps_5m",
    "fee_proxy_bps_5m",
    "x_15m",
    "y_15m",
    "real_15m",
    "age_15m",
    "sell_fee_bps_15m",
    "fee_proxy_bps_15m",
    "x_30m",
    "y_30m",
    "real_30m",
    "age_30m",
    "sell_fee_bps_30m",
    "fee_proxy_bps_30m",
    "x_60m",
    "y_60m",
    "real_60m",
    "age_60m",
    "sell_fee_bps_60m",
    "fee_proxy_bps_60m",
}


def _inputs() -> tuple[list[dict], list[dict], list[dict]]:
    if not MANIFEST.is_file():
        raise RuntimeError("Pinned Pumpfun V2 source manifest is missing")
    records = json.loads(MANIFEST.read_text(encoding="utf-8"))
    if len(records) != 30 or any(
        item.get("repo") != REPO or item.get("revision") != REVISION for item in records
    ):
        raise RuntimeError("Pumpfun V2 inputs do not match the pinned 30-shard slice")
    creates = sorted(
        (item for item in records if Path(item["file"]).parts[-2] == "create"),
        key=lambda x: x["file"],
    )
    trades = sorted(
        (item for item in records if Path(item["file"]).parts[-2] == "trade"),
        key=lambda x: x["file"],
    )
    if len(creates) != 15 or len(trades) != 15:
        raise RuntimeError("The pinned source slice must have 15 create and 15 trade shards")
    for item in records:
        path = (ROOT / item["local_file"]).resolve()
        if RAW.resolve() not in path.parents or not path.is_file():
            raise RuntimeError(f"A pinned input is missing or outside the ML lab: {path.name}")
        if path.stat().st_size != item["bytes"]:
            raise RuntimeError(f"A pinned input has an unexpected size: {path.name}")
    return records, creates, trades


def _path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def _key(item: dict) -> str:
    name = Path(item["local_file"]).name
    match = KEY_PATTERN.search(name)
    if not match:
        raise RuntimeError(f"Unexpected shard filename: {name}")
    return match.group(1)


def _digest(path: Path) -> str:
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def _persist_parts(path: Path, state: dict) -> None:
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    temp.replace(path)


def _part_directory(creates: list[dict]) -> tuple[Path, dict]:
    directory = PARTS_DIR
    if directory.exists() and not directory.is_dir():
        raise RuntimeError("The V2 feature-part path exists but is not a directory")
    directory.mkdir(parents=True, exist_ok=True)
    manifest = directory / "parts_manifest.json"
    if manifest.exists():
        state = json.loads(manifest.read_text(encoding="utf-8"))
        if (
            state.get("revision") != REVISION
            or state.get("repo") != REPO
            or state.get("pipeline") != "marks-v2"
        ):
            raise RuntimeError("Interrupted feature parts belong to a different source revision")
        parts = state.get("parts", {})
        recorded_files = {item.get("file") for item in parts.values()}
        existing_files = {path.name for path in directory.glob("features_*.parquet")}
        if existing_files != recorded_files:
            raise RuntimeError(
                "Feature-part files differ from their integrity manifest; inspect before resume"
            )
        if list(directory.glob("features_*.building.parquet")):
            raise RuntimeError("An incomplete cohort file requires inspection before resume")
        for item in parts.values():
            path = (directory / item["file"]).resolve()
            if directory.resolve() not in path.parents or not path.is_file():
                raise RuntimeError(
                    "A recorded feature part is missing or outside its work directory"
                )
            if path.stat().st_size != item["bytes"] or _digest(path) != item["sha256"]:
                raise RuntimeError(
                    f"Interrupted feature part failed integrity verification: {path.name}"
                )
            parquet = pq.ParquetFile(path)
            if parquet.metadata.num_rows != item["rows"]:
                raise RuntimeError(f"Interrupted feature part row count changed: {path.name}")
            if not REQUIRED_PART_COLUMNS.issubset(parquet.schema_arrow.names):
                raise RuntimeError(f"Interrupted feature part schema is incomplete: {path.name}")
        return directory, state

    existing = sorted(directory.glob("features_*.parquet"))
    state = {"repo": REPO, "revision": REVISION, "pipeline": "marks-v2", "parts": {}}
    for expected_index, path in enumerate(existing):
        match = PART_RE.fullmatch(path.name)
        if not match or int(match.group(1)) != expected_index or expected_index >= len(creates):
            raise RuntimeError(
                "Interrupted feature parts are not a verified contiguous cohort prefix"
            )
        metadata = pq.ParquetFile(path).metadata
        if metadata.num_rows < 1:
            raise RuntimeError(f"Interrupted feature part is empty: {path.name}")
        if not REQUIRED_PART_COLUMNS.issubset(pq.ParquetFile(path).schema_arrow.names):
            raise RuntimeError(f"Interrupted feature part schema is incomplete: {path.name}")
        state["parts"][_key(creates[expected_index])] = {
            "index": expected_index,
            "file": path.name,
            "bytes": path.stat().st_size,
            "sha256": _digest(path),
            "rows": metadata.num_rows,
            "trade_rows": None,
            "valid_trade_rows": None,
            "unknown_side_rows": None,
            "recovered_without_count_metadata": True,
        }
    _persist_parts(manifest, state)
    return directory, state


def _create_launch_table(connection, creates: list[dict]) -> int:
    pieces = []
    for item in creates:
        key = _key(item)
        path = _path(ROOT / item["local_file"])
        pieces.append(
            f"""select '{key}' source_key,mint,epoch(block_time) t0,slot,tx_index,
              creator,token_program,is_mayhem_mode,token_total_supply,
              real_token_reserves,virtual_sol_reserves,virtual_token_reserves
              from read_parquet('{path}')
              where source_topic='prod.rpc.solana.pumpfun.create'
                and mint is not null and creator is not null"""
        )
    connection.execute(
        """create temp table launches as
        with all_create as ("""
        + " union all ".join(pieces)
        + """), ranked as (
          select *,row_number() over(partition by mint order by t0,slot,tx_index) rn
          from all_create
        ), unique_launches as (
          select source_key,mint,t0,creator,token_program,is_mayhem_mode,token_total_supply,
            real_token_reserves,virtual_sol_reserves,virtual_token_reserves
          from ranked where rn=1
        )
        select *,row_number() over(partition by creator order by t0,mint)-1
          creator_prior_launches_in_capture
        from unique_launches"""
    )
    return int(connection.execute("select count(*) from launches").fetchone()[0])


def _process_cohort(
    connection, create_item: dict, trade_items: list[dict], part_path: Path
) -> tuple[int, int, int]:
    source_key = _key(create_item)
    trade_paths = (
        "[" + ",".join(f"'{_path(ROOT / item['local_file'])}'" for item in trade_items) + "]"
    )
    for table in (
        "cohort_launches",
        "trade_raw",
        "trade_state",
        "wallet_flow",
        "wallet_concentration",
        "flow_early",
        "marks_5m",
        "marks_15m",
        "marks_30m",
        "marks_60m",
    ):
        connection.execute(f"drop table if exists {table}")
    connection.execute(
        "create temp table cohort_launches as select * from launches where source_key=?",
        [source_key],
    )
    connection.execute(
        f"""create temp table trade_raw as
        with raw as (
          select t.mint,l.creator,l.t0,epoch(t.block_time)-l.t0 age,t.slot,t.tx_index,
            t.signature,t.trade_user,t.is_buy,t.sol_amount,t.token_amount,
            t.virtual_sol_reserves,t.virtual_token_reserves,t.real_sol_reserves,
            t.fee_basis_points fee_bps,t.creator_fee_basis_points creator_fee_bps,
            row_number() over(partition by t.signature,t.mint,t.slot,t.tx_index
              order by t.block_time,t.ingested_at) duplicate_rank
          from read_parquet({trade_paths},union_by_name=true) t
          join cohort_launches l using(mint)
          where t.source_topic='prod.rpc.solana.pumpfun.trade'
            and t.trade_user is not null and t.sol_amount>0 and t.token_amount>0
            and t.virtual_sol_reserves>0 and t.virtual_token_reserves>0
            and epoch(t.block_time)>=l.t0 and epoch(t.block_time)<=l.t0+3662
        ) select * from raw"""
    )
    total_rows, unknown_side = connection.execute(
        """select count(*) filter(where duplicate_rank=1),
          count(*) filter(where duplicate_rank=1 and is_buy is null) from trade_raw"""
    ).fetchone()
    connection.execute(
        """create temp table trade_state as
        select mint,creator,t0,age,slot,tx_index,signature,trade_user,is_buy,
          sol_amount/1e9 amount_sol,token_amount/1e6 amount_tokens,
          virtual_sol_reserves/1e9 x_sol,virtual_token_reserves/1e6 y_tokens,
          real_sol_reserves/1e9 real_sol,fee_bps,creator_fee_bps,
          (virtual_sol_reserves/1e9)/(virtual_token_reserves/1e6) price_sol
        from trade_raw where duplicate_rank=1
          and sol_amount>0 and token_amount>0 and virtual_sol_reserves>0
          and virtual_token_reserves>0 and age between 0 and 3662"""
    )
    trade_count = int(connection.execute("select count(*) from trade_state").fetchone()[0])
    connection.execute(
        """create temp table wallet_flow as
        select mint,trade_user,sum(amount_sol) buy_volume_sol
        from trade_state where age<=60 and is_buy is true group by mint,trade_user"""
    )
    connection.execute(
        """create temp table wallet_concentration as
        with shares as (
          select mint,buy_volume_sol/nullif(sum(buy_volume_sol) over(partition by mint),0) buyer_share
          from wallet_flow
        ) select mint,max(buyer_share) top_buyer_volume_share,
          sum(buyer_share*buyer_share) buyer_hhi from shares group by mint"""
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
                  and fee_bps>=0 and creator_fee_bps>=0) sell_fee_bps_{horizon},
              arg_max(fee_bps+creator_fee_bps,(age,slot,tx_index))
                filter(where age>62 and age<={cutoff}
                  and fee_bps>=0 and creator_fee_bps>=0) fee_proxy_bps_{horizon}
            from trade_state group by mint"""
        )
    output = _path(part_path)
    connection.execute(
        f"""copy (
        select l.mint,l.t0,l.creator,l.token_program,l.is_mayhem_mode,
          l.token_total_supply/1e6 supply_tokens,l.creator_prior_launches_in_capture,
          (l.virtual_sol_reserves/1e9)/nullif(l.virtual_token_reserves/1e6,0) p0,
          f.trade_count_60,f.trade_count_30,f.unique_buyers_60,f.unique_sellers_60,
          f.unique_buyers_30,f.unique_buyers_30_to_60,f.buy_volume_sol_60,f.sell_volume_sol_60,
          f.buy_volume_sol_30,f.buy_volume_sol_30_to_60,f.creator_sell_sol_60,
          f.largest_trade_sol_60,f.buy_fee_bps_60,f.first_price_sol_60,f.last_price_sol_30,
          f.last_price_sol_60,f.min_price_sol_60,f.max_price_sol_60,
          c.top_buyer_volume_share,c.buyer_hhi,f.entry_x_sol,f.entry_y_tokens,
          f.entry_real_sol,f.entry_age_s,f.entry_fee_bps,
          m5.x_5m,m5.y_5m,m5.real_5m,m5.age_5m,m5.sell_fee_bps_5m,m5.fee_proxy_bps_5m,
          m15.x_15m,m15.y_15m,m15.real_15m,m15.age_15m,m15.sell_fee_bps_15m,m15.fee_proxy_bps_15m,
          m30.x_30m,m30.y_30m,m30.real_30m,m30.age_30m,m30.sell_fee_bps_30m,m30.fee_proxy_bps_30m,
          m60.x_60m,m60.y_60m,m60.real_60m,m60.age_60m,m60.sell_fee_bps_60m,m60.fee_proxy_bps_60m
        from cohort_launches l left join flow_early f using(mint)
        left join wallet_concentration c using(mint)
        left join marks_5m m5 using(mint) left join marks_15m m15 using(mint)
        left join marks_30m m30 using(mint) left join marks_60m m60 using(mint)
        order by l.t0,l.mint
        ) to '{output}' (format parquet,compression zstd)"""
    )
    return int(total_rows or 0), int(unknown_side or 0), trade_count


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
            "Preprocessing paused by storage and RAM policy: "
            + ", ".join(limits["blocked_reasons"])
        )
    inputs, creates, trades = _inputs()
    trade_by_key = {_key(item): item for item in trades}
    if any(_key(item) not in trade_by_key for item in creates):
        raise RuntimeError("A create shard has no matching trade shard")
    LAB.mkdir(parents=True, exist_ok=True)
    if FEATURES.exists():
        if (
            REPORT.exists()
            and json.loads(REPORT.read_text(encoding="utf-8")).get("revision") == REVISION
        ):
            return json.loads(REPORT.read_text(encoding="utf-8"))
        raise RuntimeError(
            "Feature output exists without a matching verified report; inspect before overwrite"
        )
    temp_output = FEATURES.with_suffix(".building.parquet")
    if temp_output.exists():
        raise RuntimeError("A previous feature build file exists; inspect it before retrying")
    part_dir, part_state = _part_directory(creates)
    known_keys = {_key(item) for item in creates}
    if not set(part_state["parts"]).issubset(known_keys):
        raise RuntimeError("Interrupted feature parts do not match the pinned create shard keys")
    part_paths = [
        part_dir / part_state["parts"][_key(item)]["file"]
        for item in creates
        if _key(item) in part_state["parts"]
    ]
    with tempfile.TemporaryDirectory(prefix="haise-v2-duckdb-") as scratch:
        connection = duckdb.connect(
            config={"threads": 1, "memory_limit": "512MB", "temp_directory": scratch}
        )
        try:
            connection.execute("set preserve_insertion_order=false")
            connection.execute("set timezone='UTC'")
            launch_count = _create_launch_table(connection, creates)
            if launch_count < 1_000:
                raise RuntimeError("The pinned create shards contain too few launches")
            trade_keys = sorted(trade_by_key)
            for index, create_item in enumerate(creates):
                key = _key(create_item)
                if key in part_state["parts"]:
                    continue
                limits = resource_status(LAB)
                if (
                    not can_start_research(
                        LAB,
                        available=limits["disk_free_bytes"],
                        available_ram=limits["available_ram_bytes"],
                        footprint=limits["project_bytes"],
                    )
                    or limits["available_ram_bytes"] < MIN_REMAINING_RAM_BYTES + DUCKDB_MEMORY_BYTES
                ):
                    part_state["status"] = "paused_resource_policy"
                    part_state["completed_cohorts"] = len(part_state["parts"])
                    part_state["total_cohorts"] = len(creates)
                    part_state["remaining_cohort_keys"] = [
                        _key(item) for item in creates if _key(item) not in part_state["parts"]
                    ]
                    part_state["updated_at"] = datetime.now(UTC).isoformat()
                    _persist_parts(part_dir / "parts_manifest.json", part_state)
                    summary = {
                        "status": "paused_resource_policy",
                        "source": REPO,
                        "revision": REVISION,
                        "completed_cohorts": len(part_state["parts"]),
                        "total_cohorts": len(creates),
                        "remaining_cohort_keys": part_state["remaining_cohort_keys"],
                        "available_ram_bytes": limits["available_ram_bytes"],
                        "required_available_ram_bytes": MIN_REMAINING_RAM_BYTES
                        + DUCKDB_MEMORY_BYTES,
                        "partial_parts_directory": str(part_dir.relative_to(ROOT)),
                        "production_database_touched": False,
                        "bytes_after": project_bytes(ROOT),
                        "free_disk_after": free_bytes(LAB),
                    }
                    report_temp = REPORT.with_suffix(".tmp")
                    report_temp.write_text(json.dumps(summary, indent=2), encoding="utf-8")
                    report_temp.replace(REPORT)
                    return summary
                trade_items = [trade_by_key[key]]
                next_index = trade_keys.index(key) + 1
                if next_index < len(trade_keys):
                    trade_items.append(trade_by_key[trade_keys[next_index]])
                part = part_dir / f"features_{index:02d}.parquet"
                part_building = part_dir / f"features_{index:02d}.building.parquet"
                if part_building.exists():
                    raise RuntimeError(
                        f"Incomplete cohort output requires inspection: {part_building.name}"
                    )
                rows, unknown, valid_rows = _process_cohort(
                    connection, create_item, trade_items, part_building
                )
                part_building.replace(part)
                part_row_count = pq.ParquetFile(part).metadata.num_rows
                if part_row_count < 1:
                    raise RuntimeError(f"Cohort produced no launch rows: {part.name}")
                part_state["parts"][key] = {
                    "index": index,
                    "file": part.name,
                    "bytes": part.stat().st_size,
                    "sha256": _digest(part),
                    "rows": part_row_count,
                    "trade_rows": rows,
                    "valid_trade_rows": valid_rows,
                    "unknown_side_rows": unknown,
                }
                part_state["status"] = "processing"
                part_state["completed_cohorts"] = len(part_state["parts"])
                part_state["total_cohorts"] = len(creates)
                part_state["updated_at"] = datetime.now(UTC).isoformat()
                _persist_parts(part_dir / "parts_manifest.json", part_state)
                part_paths.append(part)
                for table in (
                    "cohort_launches",
                    "trade_raw",
                    "trade_state",
                    "wallet_flow",
                    "wallet_concentration",
                    "flow_early",
                    "marks_5m",
                    "marks_15m",
                    "marks_30m",
                    "marks_60m",
                ):
                    connection.execute(f"drop table if exists {table}")
            if len(part_paths) != len(creates):
                raise RuntimeError(
                    "Some pinned create cohorts are not represented by verified feature parts"
                )
            part_sql_list = "[" + ",".join(f"'{_path(path)}'" for path in part_paths) + "]"
            connection.execute(
                f"""copy (select * from read_parquet({part_sql_list},union_by_name=true)
                order by t0,mint) to '{_path(temp_output)}'
                (format parquet,compression zstd)"""
            )
            outcome_counts = {}
            for horizon, cutoff in (("5m", 362), ("15m", 962), ("30m", 1862), ("60m", 3662)):
                output_row = connection.execute(
                    f"""select count(*) filter(where entry_age_s between 60 and 62
                      and entry_x_sol>0 and entry_y_tokens>0
                      and age_{horizon} between {cutoff - 30} and {cutoff}
                      and x_{horizon}>0 and y_{horizon}>0 and real_{horizon}>0),
                      count(*) filter(where entry_age_s between 60 and 62
                      and entry_x_sol>0 and entry_y_tokens>0
                      and age_{horizon} between {cutoff - 30} and {cutoff}
                      and x_{horizon}>0 and y_{horizon}>0 and real_{horizon}>0
                      and sell_fee_bps_{horizon}>=0),
                      count(*) filter(where entry_age_s between 60 and 62
                      and entry_x_sol>0 and entry_y_tokens>0 and entry_fee_bps>=0
                      and age_{horizon} between {cutoff - 30} and {cutoff}
                      and x_{horizon}>0 and y_{horizon}>0 and real_{horizon}>0
                      and fee_proxy_bps_{horizon}>=0)
                    from read_parquet('{_path(temp_output)}')"""
                ).fetchone()
                outcome_counts[horizon] = {
                    "fresh_reserve_marks": int(output_row[0] or 0),
                    "observed_sell_fee_rows": int(output_row[1] or 0),
                    "transaction_fee_proxy_rows": int(output_row[2] or 0),
                }
            quality = connection.execute(
                f"""select count(*),count(*) filter(where trade_count_60>0),
                  count(*) filter(where entry_age_s between 60 and 62 and entry_x_sol>0 and entry_y_tokens>0),
                  count(*) filter(where token_program is null),count(*) filter(where is_mayhem_mode is null),
                  min(t0),max(t0) from read_parquet('{_path(temp_output)}')"""
            ).fetchone()
        finally:
            connection.close()
    temp_output.replace(FEATURES)

    source_rows = []
    for item in inputs:
        rows = pq.ParquetFile(ROOT / item["local_file"]).metadata.num_rows
        item["rows"] = rows
        source_rows.append(rows)
    manifest_temp = MANIFEST.with_suffix(".tmp")
    manifest_temp.write_text(json.dumps(inputs, indent=2), encoding="utf-8")
    manifest_temp.replace(MANIFEST)
    recorded_parts = [part_state["parts"][_key(item)] for item in creates]
    exact_trade_rows = all(isinstance(item.get("trade_rows"), int) for item in recorded_parts)
    exact_valid_rows = all(isinstance(item.get("valid_trade_rows"), int) for item in recorded_parts)
    exact_unknown_rows = all(
        isinstance(item.get("unknown_side_rows"), int) for item in recorded_parts
    )
    counts = {
        "launches": int(quality[0] or 0),
        "launches_with_trades_in_first_minute": int(quality[1] or 0),
        "entry_state_within_two_seconds_after_decision": int(quality[2] or 0),
        "missing_token_program": int(quality[3] or 0),
        "missing_mayhem_flag": int(quality[4] or 0),
        "timestamp_min_epoch": quality[5],
        "timestamp_max_epoch": quality[6],
        "joined_trade_rows_after_dedup": sum(item["trade_rows"] for item in recorded_parts)
        if exact_trade_rows
        else None,
        "valid_trade_rows_after_dedup": sum(item["valid_trade_rows"] for item in recorded_parts)
        if exact_valid_rows
        else None,
        "unknown_side_rows_observed": sum(item["unknown_side_rows"] for item in recorded_parts)
        if exact_unknown_rows
        else None,
        "trade_row_count_metadata_complete": exact_trade_rows
        and exact_valid_rows
        and exact_unknown_rows,
        "feature_rows": int(quality[0] or 0),
        "outcomes_by_horizon": outcome_counts,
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
        "trade_rows_after_join_and_dedup": counts["joined_trade_rows_after_dedup"],
        "status": "complete_features_ready_for_research_only",
        "partial_work_directory": str(part_dir.relative_to(ROOT)),
        "outputs": {"features": str(FEATURES.relative_to(ROOT))},
        "feature_cutoff": "No trade later than launch create time +60 seconds enters features.",
        "entry_state": "Last observed curve state from create time +60 through +62 seconds; feature cut-off is +60 seconds.",
        "exit_marks": "Last observed curve state at or before +62 seconds plus each 5/15/30/60 minute horizon; marks older than 30 seconds are unavailable.",
        "token_unit_assumption": "Pumpfun token amounts use 6 decimals; SOL amounts/reserves use lamports (1e9).",
        "fee_basis": "Protocol and creator fee basis points are combined from observed transactions. The source has no explicit sell-side rows in the processed sample; transaction fee rates are retained separately as a sell-fee proxy, not as sell-fee evidence.",
        "execution_limit": "Constant-product curve estimate only; it is not an executable quote, sellability proof, or transaction simulation.",
        "missingness": "Unknown side is retained for reserve-state marks but excluded from buy/sell direction features. Missing state, stale marks, or missing fees remain unavailable; they are not labeled safe or profitable.",
        "network_cost_limit": "V2 rows do not contain landed network or priority fees; the separate model report documents its cross-source baseline estimate.",
        "coverage": counts,
        "source_row_counts": source_rows,
        "bytes_after": project_bytes(ROOT),
        "free_disk_after": free_bytes(LAB),
        "elapsed_seconds": round(time.monotonic() - started, 1),
        "memory_policy": {
            "duckdb_limit_bytes": DUCKDB_MEMORY_BYTES,
            "minimum_available_ram_after_reserve_bytes": MIN_REMAINING_RAM_BYTES,
        },
    }
    report_temp = REPORT.with_suffix(".tmp")
    report_temp.write_text(json.dumps(summary, indent=2, allow_nan=False), encoding="utf-8")
    report_temp.replace(REPORT)
    part_state["status"] = "complete"
    part_state["completed_cohorts"] = len(creates)
    part_state["updated_at"] = datetime.now(UTC).isoformat()
    _persist_parts(part_dir / "parts_manifest.json", part_state)
    return summary


if __name__ == "__main__":
    try:
        result = build()
    except Exception as exc:
        print(f"Pumpfun V2 preprocessing failed: {type(exc).__name__}: {exc}", flush=True)
        raise
    print(json.dumps(result, indent=2, allow_nan=False), flush=True)
