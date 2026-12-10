"""Build one UTC, end-of-minute decision per launch, retaining missing outcomes."""

import json
import os
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

os.environ["POLARS_MAX_THREADS"] = "1"
import duckdb
import polars as pl

try:
    from .ml_support import can_start_research, research_database_path, resource_status
except ImportError:  # Run directly from tools/ on Windows.
    from ml_support import can_start_research, research_database_path, resource_status

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "outputs/ml_lab"
RAW = LAB / "raw"
WSOL = "So11111111111111111111111111111111111111112"
STEPS = (1, 2, 4, 7)


def build_external():
    import pyarrow.parquet as pq

    manifest = json.loads((LAB / "sources.json").read_bytes())
    for item in manifest:
        base = (
            RAW / "loopholetape_launches"
            if item.get("repo", "").startswith("loopholetape/")
            else RAW
        )
        item["rows"] = pq.ParquetFile(base / Path(item["file"]).name).metadata.num_rows
    (LAB / "sources.json").write_text(json.dumps(manifest, indent=2))
    c = duckdb.connect(config={"threads": 1, "memory_limit": "256MB"})
    c.execute("set preserve_insertion_order=false")
    c.execute("set timezone='UTC'")
    c.execute(f"set temp_directory='{LAB.as_posix()}/spill'")
    # Sample mints independently of price, activity, graduation and exit availability.
    tokens = (RAW / "tokens.parquet").as_posix()
    snaps = (RAW / "snapshots.parquet").as_posix()
    c.execute(f"""create temp table universe as select mint, epoch(detected_at) t,
        initial_price_sol p0, creator,
        count(*) over(partition by creator order by detected_at
          range between unbounded preceding and interval 1 microsecond preceding) prior_launches
        from '{tokens}' where not is_mayhem_mode qualify hash(mint)%4=0
        and count(*) over(partition by mint)=1""")
    c.execute(f"""create temp view obs as select b.mint,
      cast(round((epoch(bucket_start)-t)/60) as integer)+1 k,
      v_sol_eob/1e9 v, v_sol_eob/1e9-30 r, price_sol_eob p,
      trade_count n, buy_count buys, unique_wallets wallets
      from '{snaps}' b join universe u using(mint) where bucket_seconds=60 and phase=1
      and epoch(bucket_start)-t between -0.00001 and 360.00001
      and abs(epoch(bucket_start)-t-60*round((epoch(bucket_start)-t)/60))<0.001
      and isfinite(price_sol_eob) and price_sol_eob>0 and v_tokens_eob>0
      and abs(price_sol_eob/(v_sol_eob/v_tokens_eob/1000)-1)<0.01
      and trade_count>0 and v_sol_eob>=30e9
      qualify count(*) over(partition by b.mint,k)=1""")
    write_wide(c, "june")
    c.execute("drop view obs")
    c.execute("drop table universe")
    launches = next(RAW.glob("*launches.parquet")).as_posix()
    trade_shards = sorted(RAW.glob("pumpdata-2026-10-15-*-of-00004.parquet"))
    if len(trade_shards) != 4:
        raise RuntimeError(
            f"Expected all four verified PumpDataFun shards; found {len(trade_shards)}"
        )
    trades = "read_parquet([" + ",".join(f"'{p.as_posix()}'" for p in trade_shards) + "])"
    lo, hi = c.execute(f"select min(ts),max(ts) from {trades}").fetchone()
    c.execute(f"""create temp table universe as select mint, ts::double t,
      null::double p0,creator,count(*) over(partition by creator order by ts
         range between unbounded preceding and 1 preceding) prior_launches
      from '{launches}' where decimals=6 and quote_mint='{WSOL}'
      qualify ts>{lo} and ts+420<{hi} and count(*) over(partition by mint)=1""")
    c.execute(f"""create temp table legs as select a.mint,a.ts-u.t age,
       a.ts,a.slot,a.idx,a.seq,a.wallet,a.side,a.failed,a.r1,a.r2,a.r3,a.fee_lamports,
       a.sol_lamports/1e9 amount,a.token_amount/1e6 qty,a.tip_lamports/1e9 tip
       from {trades} a join universe u using(mint) where venue='curve'
       and a.ts-u.t>=0 and a.ts-u.t<420 and (failed or quote_mint='{WSOL}')
       qualify count(*) over(partition by slot,idx,seq,failed)=1""")
    c.execute("""update universe set p0=opening.p from (
      select mint,arg_min(r1/r2/1000,(slot,idx,seq)) p from legs
      where not failed and age<60 and r1>0 and r2>0 group by mint) opening
      where opening.mint=universe.mint""")
    c.execute("""create temp view obs as select mint, floor(age/60)::integer+1 k,
      arg_max(r1/1e9,(slot,idx,seq)) v, arg_max(r3/1e9,(slot,idx,seq)) r,
      arg_max(r1/r2/1000,(slot,idx,seq)) p, count(*) n,
      sum((side='buy')::int) buys,count(distinct wallet) wallets
      from legs where not failed and r1>0 and r2>0 and r3>=0 group by mint,k""")
    write_wide(c, "october")
    # Wallet research is limited to newly launched mints in this shard. Reconstruct
    # completed long inventory cycles, excluding missing fees and unmatched sales.
    # A wallet/second can only consult cycles closed strictly before that second.
    c.execute("""create temp table cycles as with fills as (
      select *,sum(case when side='buy' then qty else -qty end) over w inventory,
        sum(case when fee_lamports is null or tip is null then 1 else 0 end) over w unknown_fees,
        sum(case when side='buy' then -amount*1.0175 else amount*.9825 end
            -coalesce(fee_lamports/1e9,0)-coalesce(tip,0)) over w cash
      from legs where not failed and wallet is not null and amount>0 and qty>0
      window w as(partition by wallet,mint order by slot,idx,seq rows unbounded preceding)
      ), audited as(select *,min(inventory) over(partition by wallet,mint order by slot,idx,seq) low from fills),
      closed as(select wallet,mint,ts,slot,idx,seq,cash,unknown_fees from audited
      where abs(inventory)<0.0000004 and low>=-0.0000004 and unknown_fees=0),
      delta as(select wallet,ts,cash-coalesce(lag(cash) over(partition by wallet,mint order by slot,idx,seq),0) profit from closed),
      seconds as(select wallet,ts,sum(profit) gain,count(*) cycles from delta group by all)
      select wallet,ts,sum(gain) over w pnl,sum(cycles) over w history from seconds
      window w as(partition by wallet order by ts rows unbounded preceding)""")
    c.execute(f"""copy (with obs as (
        select l.*,c.pnl,c.history,u.creator from legs l join universe u using(mint)
        asof left join cycles c on l.wallet=c.wallet and l.ts>c.ts
        where not failed and age<60 and qty>0 and amount>0),
      summary as(select mint,count(distinct wallet) filter(where side='buy') buyers,
        count(distinct wallet) filter(where side='buy' and age>=30)-
        count(distinct wallet) filter(where side='buy' and age<30) buyer_change,
        sum(case when age>=30 then amount else -amount end) volume_change_sol,
        sum(case when wallet=creator and side='sell' then amount else 0 end) creator_sales_sol,
        count(distinct wallet) filter(where side='buy' and history>=3 and pnl>0) prior_positive_buyers,
        count(distinct wallet) filter(where side='buy' and history>0) buyers_with_history,
        max(amount)/nullif(sum(amount),0) largest_trade_share,
        max(r1/r2)/nullif(min(r1/r2),0)-1 price_range, max(n) max_same_slot_buys
        from (select *,count(*) filter(where side='buy') over(partition by mint,slot) n from obs) s group by mint)
        select * from summary order by mint) to '{(LAB / "october_microstructure.parquet").as_posix()}' (format parquet)""")
    fees = c.execute("""select failed,count(*),median(fee)/1e9 from (
      select failed,slot,idx,max(fee_lamports) fee from legs group by all)
      group by failed""").fetchall()
    (LAB / "execution_audit.json").write_text(json.dumps(fees))
    c.close()
    build_loopholetape_risk()


def build_loopholetape_risk():
    """Export a point-in-time, curve-only rug-label cohort from the CC-BY source."""
    files = (RAW / "loopholetape_launches" / "*.parquet").as_posix()
    dest = (LAB / "loopholetape_risk.parquet").as_posix()
    c = duckdb.connect(config={"threads": 1, "memory_limit": "256MB"})
    c.execute("set preserve_insertion_order=false")
    c.execute(f"set temp_directory='{LAB.as_posix()}/spill'")
    c.execute(f"""copy (
      select mint,t0, f60_rs, f60_age,
        case when rugged=1 and rug_dt_s>f60_age and rug_dt_s<=f60_age+300 then 1 else 0 end rug_5m
      from read_parquet('{files}', union_by_name=true)
      where quote_asset='sol' and mayhem=0 and decoder_complete=1
        and features_basis='tape_replay'
        and f60_rs>0 and f60_age between 10 and 60
        and rugged in (0,1)
        and (rugged=0 or (rug_dt_s is not null and rug_dt_s>f60_age))
        and (migrate_dt_s is null or migrate_dt_s>f60_age)
      order by t0,mint
    ) to '{dest}' (format parquet, compression zstd)""")
    stats = c.execute(f"""select count(*),count(distinct mint),sum(rug_5m),
      min(t0),max(t0),min(f60_age),max(f60_age),min(f60_rs),max(f60_rs)
      from read_parquet('{dest}')""").fetchone()
    c.close()
    (LAB / "risk_cohort.json").write_text(
        json.dumps(
            {
                "source": "loopholetape/pumpfun-launches",
                "license": "CC-BY-4.0",
                "revision": "daed547e9a015cc6c0367946180558762b2e9690",
                "rows": stats[0],
                "unique_mints": stats[1],
                "rug_within_300s_after_snapshot": stats[2],
                "t0_min": stats[3],
                "t0_max": stats[4],
                "snapshot_age_min_s": stats[5],
                "snapshot_age_max_s": stats[6],
                "reserve_min_sol": stats[7],
                "reserve_max_sol": stats[8],
                "filters": [
                    "SOL-quoted",
                    "classic mode",
                    "decoder complete",
                    "tape replay",
                    "f60 snapshot 10–60s",
                    "outcome resolved",
                    "not migrated or rugged at snapshot",
                ],
                "target": "dataset-defined rugged event within 300 seconds after f60 snapshot; not a verified fraud label",
                "known_selection_limit": "f60 observations are sampled under the source's >=5-buy capture rule; results are conditional on that observed cohort",
                "live_integration": "offline research only; HAISE does not verify equivalent mayhem/quote/f60 cohort conditions",
            },
            indent=2,
        )
    )


def write_wide(c, name):
    cols = [
        f"max({field}) filter(where k={k}) as {field}{k}"
        for k in STEPS
        for field in (("v", "r", "p", "n", "buys", "wallets") if k == 1 else ("v", "r", "p"))
    ]
    c.execute(f"""copy (select u.mint,u.t,u.p0,u.prior_launches,{",".join(cols)}
      from universe u left join obs using(mint) group by u.mint,u.t,u.p0,u.prior_launches
      order by u.t,u.mint) to '{(LAB / (name + ".parquet")).as_posix()}' (format parquet)""")


def export_local(db, dest):
    """Only normalized create anchors and time-stamped on-chain curve observations."""
    db = Path(db).resolve()
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1) as conn:
        conn.execute("pragma query_only=on")
        launches = {}
        # Use stable high water mark to avoid inconsistent readings across pages.
        high = conn.execute("select max(id) from token_observations").fetchone()[0] or 0
        # Bound the resident launch dictionary as the production database grows.
        cutoff = conn.execute(
            "select id from token_observations where event_type='create' and id<=? order by id desc limit 1 offset 29999",
            (high,),
        ).fetchone()
        last = cutoff[0] - 1 if cutoff else 0
        while last < high:
            batch = conn.execute(
                """select id,mint,event_type,observed_at,
                case when event_type='create' then json_extract(derived_metrics,'$.pump_curve')
                else json_extract(observed_values,'$.pump_curve') end
                from token_observations where id>? and id<=? order by id limit 350""",
                (last, high),
            ).fetchall()
            last = batch[-1][0]
            for _idx, mint, kind, stamp, raw in batch:
                curve = json.loads(raw) if raw else {}
                ts = datetime.fromisoformat(stamp).replace(tzinfo=UTC).timestamp()
                if kind == "create" and mint not in launches:
                    launches[mint] = {
                        "mint": mint,
                        "t": ts,
                        "p0": curve.get("price_sol_estimate"),
                        "prior_launches": None,
                    }
                row = launches.get(mint)
                if (
                    not row
                    or kind != "market_snapshot"
                    or curve.get("status") != "observed"
                    or curve.get("complete")
                    or curve.get("token_decimals") != 6
                ):
                    continue
                age = ts - row["t"]
                k = int(age // 60) + 1
                if age < 0 or k not in STEPS:
                    continue
                if (
                    not curve.get("observed_at")
                    or not 0 <= ts - datetime.fromisoformat(curve["observed_at"]).timestamp() <= 10
                ):
                    continue
                if curve.get("price_sol_estimate") and curve.get("virtual_sol_reserves_raw"):
                    row.update(
                        {
                            f"p{k}": curve["price_sol_estimate"],
                            f"v{k}": curve["virtual_sol_reserves_raw"] / 1e9,
                            f"r{k}": curve.get("real_sol_reserve_sol"),
                            f"ts{k}": ts,
                        }
                    )
    forward = LAB / "forward.sqlite3"
    if forward.is_file():
        with sqlite3.connect(forward.as_uri() + "?mode=ro", uri=True) as marks:
            for mint, k, ts, p, v, r in marks.execute(
                "select mint,k,ts,p,v,r from mark order by ts"
            ):
                row = launches.get(mint)
                if (
                    row
                    and k in STEPS
                    and ts >= row.get(f"ts{k}", 0)
                    and int((ts - row["t"]) // 60) + 1 == k
                ):
                    row.update({f"p{k}": p, f"v{k}": v, f"r{k}": r, f"ts{k}": ts})
    schema = pl.read_parquet_schema(LAB / "june.parquet")
    pl.DataFrame(list(launches.values()), schema=schema, strict=False).sort(
        "t", "mint"
    ).write_parquet(dest)
    return high


if __name__ == "__main__":
    if not can_start_research(LAB):
        status = resource_status(LAB)
        raise RuntimeError(
            "Preprocessing paused by resource policy: "
            + ", ".join(status["blocked_reasons"])
            + "; requires 50 GiB free, 8 GiB scratch, 2 GiB available RAM, and project size <= 100 GiB"
        )
    build_external()
    export_local(research_database_path(), LAB / "local.parquet")
