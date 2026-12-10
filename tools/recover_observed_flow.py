"""Recover named sell instructions and test observed first-minute flow on a stable mint sample."""

from pathlib import Path

import duckdb
from profitability_evidence import LAB


def recover(output: Path):
    if output.exists():
        raise ValueError("Choose an unused evidence path")
    q = duckdb.connect()
    q.execute("set memory_limit='384MB'")
    q.execute("set threads=1")
    q.execute("set preserve_insertion_order=false")
    # Names have economic semantics in the deposited Pump IDL. Conflicting flags stay unknown.
    sql = """with cohort as (
       select mint,t0,creator from read_parquet(?) where hash(mint)%32=0
    ), raw as (
       select c.mint,c.t0,c.creator,t.signature,t.payload_hash,t.trade_user,t.ix_name,t.is_buy,
         t.sol_amount,t.token_amount,t.virtual_sol_reserves,t.real_sol_reserves,epoch(t.block_time) ts
       from read_parquet(?) t join cohort c using(mint)
       where epoch(t.block_time) between c.t0 and c.t0+60 and t.source_topic='prod.rpc.solana.pumpfun.trade'
         and t.signature is not null and t.payload_hash is not null and t.trade_user is not null
         and t.sol_amount>0 and t.token_amount>0
    ), dedup as (
      select distinct * from raw
    ), one as (
      select * from dedup qualify count(*) over(partition by signature,mint)=1
    ), labelled as (
      select *,case when ix_name='sell' and is_buy is not true then 'sell'
                   when ix_name in ('buy','buy_exact_sol_in','buy_exact_quote_in') and is_buy is not false then 'buy' end side
      from one
      where abs((virtual_sol_reserves::double-real_sol_reserves::double)/1e9-30)<0.002
    ), flow as (
       select mint,count(*) observed_rows,count(*) filter(where side is null) ambiguous_rows,
        count(*) filter(where side='sell' and is_buy is null) recovered_sell_rows,
        sum(sol_amount/1e9) filter(where side='sell') sell_sol,
        sum(sol_amount/1e9) filter(where side='buy') buy_sol,
        count(distinct trade_user) filter(where side='buy' and trade_user<>creator) noncreator_buyers,
        count(distinct trade_user) filter(where side='sell') sellers,
        count(*) filter(where side='sell' and trade_user=creator) creator_sales
       from labelled group by mint
    ) select c.mint,f.* exclude(mint) from cohort c left join flow f using(mint) order by c.mint"""
    q.execute(
        "copy (" + sql + ") to ? (format parquet, compression zstd)",
        [
            str(output),
            str(LAB / "pumpfun_v2_features_marks_v2.parquet"),
            str(LAB / "raw/pumpfun_v2/trade/*.parquet"),
        ],
    )
    q.close()


if __name__ == "__main__":
    import sys

    recover(Path(sys.argv[1]))
