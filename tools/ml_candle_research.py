"""Bounded historical one-minute Pump.fun trade-price chart research.

The output is historical observed-trade-price mark research only. It is not a
backtest of executable liquidity, portfolio returns, or sellability.
"""

# ruff: noqa: E402 -- thread limits must precede DuckDB and app imports.

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import re
import statistics
import sys
import tempfile
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "POLARS_MAX_THREADS"):
    os.environ[name] = "1"

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from haise_hunter.candle_research import (  # noqa: E402
    RESEARCH_RULE_VERSION,
    RESEARCH_RULES,
    fee_adjusted_mark_return,
    research_signals,
)
from haise_hunter.candles import Candle  # noqa: E402

try:
    from .ml_support import can_start_research, resource_status
except ImportError:  # Run directly from tools/ on Windows.
    from ml_support import can_start_research, resource_status

LAB = ROOT / "outputs" / "ml_lab"
SOURCE_MANIFEST = LAB / "pumpfun_v2_sources.json"
EXPECTED_REPO = "Slinky21/Pumpfun_v2_dataset"
EXPECTED_REVISION = "c4ee64e1e85ef2db1d2272f6fbaab76136175d94"
EXPECTED_LICENSE = "CC-BY-4.0"
OUTPUT_DIR = LAB / "technical_research"
CANDLE_FILE = OUTPUT_DIR / "pumpfun_v2_1m_trade_price_candles_v2.parquet"
REPORT_FILE = OUTPUT_DIR / "pumpfun_v2_1m_candle_rules_v2.json"
TRADE_LOOKBACK_SECONDS = 3_662
HOLD_MINUTES = 5
WARMUP_BARS = 20
SLIPPAGE_STRESS_BPS = (250.0, 500.0)
MAX_DUCKDB_TEMP_BYTES = 4 * 1024**3
DUCKDB_MEMORY_BYTES = 1024 * 1024**2
MAX_CANDLE_OUTPUT_BYTES = 2 * 1024**3
CANDLE_HASH_PARTITIONS = 16
SHARD_RE = re.compile(r"(?:create|trade)_(\d{8}T\d{6})\.parquet$")


def _sql_path(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"


def _read_inputs() -> tuple[list[dict], list[dict], list[dict]]:
    if not SOURCE_MANIFEST.is_file():
        raise RuntimeError("Pinned Pumpfun source manifest is missing")
    records = json.loads(SOURCE_MANIFEST.read_text(encoding="utf-8"))
    if not isinstance(records, list) or len(records) != 30:
        raise RuntimeError("Expected the existing, pinned 30-shard Pumpfun V2 manifest")
    creates: list[dict] = []
    trades: list[dict] = []
    for item in records:
        if (
            item.get("repo") != EXPECTED_REPO
            or item.get("revision") != EXPECTED_REVISION
            or item.get("license") != EXPECTED_LICENSE
        ):
            raise RuntimeError("Source provenance or license differs from the reviewed manifest")
        path = (ROOT / item["local_file"]).resolve()
        raw_root = (LAB / "raw" / "pumpfun_v2").resolve()
        if raw_root not in path.parents or not path.is_file():
            raise RuntimeError("A pinned source shard is missing or outside the raw corpus")
        if path.stat().st_size != int(item["bytes"]):
            raise RuntimeError(f"Pinned shard size mismatch: {path.name}")
        match = SHARD_RE.fullmatch(path.name)
        if not match:
            raise RuntimeError(f"Unexpected pinned shard name: {path.name}")
        (creates if path.parent.name == "create" else trades).append(
            {"path": path, "key": match.group(1), "rows": int(item["rows"]), "item": item}
        )
    creates.sort(key=lambda item: item["key"])
    trades.sort(key=lambda item: item["key"])
    if len(creates) != 15 or len(trades) != 15:
        raise RuntimeError("The reviewed corpus must contain 15 paired create/trade shards")
    if {item["key"] for item in creates} != {item["key"] for item in trades}:
        raise RuntimeError("Create and trade shards do not have matching time partitions")
    return records, creates, trades


def _prepare_candles(
    connection: duckdb.DuckDBPyConnection, creates: list[dict], trades: list[dict]
) -> None:
    create_paths = "[" + ",".join(_sql_path(item["path"]) for item in creates) + "]"
    connection.execute(
        f"""CREATE TABLE launches AS
        SELECT mint, min(floor(epoch(block_time))::BIGINT) AS launch_s
        FROM read_parquet({create_paths}, union_by_name=true)
        WHERE source_topic='prod.rpc.solana.pumpfun.create'
          AND mint IS NOT NULL AND block_time IS NOT NULL
        GROUP BY mint"""
    )
    connection.execute(
        """CREATE TABLE shard_candles (
            mint VARCHAR, launch_s BIGINT, minute_s BIGINT,
            open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
            open_s BIGINT, open_slot BIGINT, open_tx INTEGER, open_signature VARCHAR,
            close_s BIGINT, close_slot BIGINT, close_tx INTEGER, close_signature VARCHAR,
            volume_sol DOUBLE, fee_proxy_bps DOUBLE, fee_count BIGINT,
            trade_count BIGINT, unknown_side_count BIGINT
        )"""
    )
    for index, item in enumerate(trades, start=1):
        path = _sql_path(item["path"])
        connection.execute(
            f"""INSERT INTO shard_candles
            WITH raw AS (
              SELECT t.mint, l.launch_s,
                floor(epoch(t.block_time))::BIGINT AS event_s,
                t.slot, t.tx_index, t.signature, t.ingested_at,
                t.sol_amount, t.token_amount, t.is_buy,
                t.virtual_sol_reserves, t.virtual_token_reserves,
                t.fee_basis_points, t.creator_fee_basis_points,
                row_number() OVER (
                  PARTITION BY t.signature,t.mint,t.slot,t.tx_index
                  ORDER BY t.block_time,t.ingested_at
                ) AS duplicate_rank
              FROM read_parquet({path}) AS t
              JOIN launches AS l USING(mint)
              WHERE t.source_topic='prod.rpc.solana.pumpfun.trade'
                AND t.trade_user IS NOT NULL
                AND t.sol_amount>0 AND t.token_amount>0
                AND t.virtual_sol_reserves>0 AND t.virtual_token_reserves>0
                AND floor(epoch(t.block_time))::BIGINT BETWEEN l.launch_s AND l.launch_s+{TRADE_LOOKBACK_SECONDS}
            ), priced AS (
              SELECT *,
                (sol_amount::DOUBLE/1000000000.0)/(token_amount::DOUBLE/1000000.0) AS price_sol,
                CASE WHEN fee_basis_points>=0 AND creator_fee_basis_points>=0
                  THEN fee_basis_points+creator_fee_basis_points ELSE NULL END AS fee_proxy
              FROM raw WHERE duplicate_rank=1
            )
            SELECT mint, launch_s, (event_s//60)*60 AS minute_s,
              first(price_sol ORDER BY event_s,slot,tx_index,signature) AS open,
              max(price_sol) AS high, min(price_sol) AS low,
              last(price_sol ORDER BY event_s,slot,tx_index,signature) AS close,
              first(event_s ORDER BY event_s,slot,tx_index,signature) AS open_s,
              first(slot ORDER BY event_s,slot,tx_index,signature) AS open_slot,
              first(tx_index ORDER BY event_s,slot,tx_index,signature) AS open_tx,
              first(signature ORDER BY event_s,slot,tx_index,signature) AS open_signature,
              last(event_s ORDER BY event_s,slot,tx_index,signature) AS close_s,
              last(slot ORDER BY event_s,slot,tx_index,signature) AS close_slot,
              last(tx_index ORDER BY event_s,slot,tx_index,signature) AS close_tx,
              last(signature ORDER BY event_s,slot,tx_index,signature) AS close_signature,
              sum(sol_amount)::DOUBLE/1000000000.0 AS volume_sol,
              avg(fee_proxy) FILTER(WHERE fee_proxy IS NOT NULL) AS fee_proxy_bps,
              count(*) FILTER(WHERE fee_proxy IS NOT NULL) AS fee_count,
              count(*) AS trade_count,
              count(*) FILTER(WHERE is_buy IS NULL) AS unknown_side_count
            FROM priced
            WHERE price_sol>0 AND isfinite(price_sol)
            GROUP BY mint,launch_s,minute_s"""
        )
        print(f"Processed source trade shard {index}/15", flush=True)

    connection.execute(
        """CREATE TABLE candles (
            mint VARCHAR, launch_s BIGINT, minute_s BIGINT,
            open DOUBLE, open_s BIGINT, high DOUBLE, low DOUBLE,
            close DOUBLE, close_s BIGINT, volume_sol DOUBLE,
            fee_proxy_bps DOUBLE, fee_count BIGINT, trade_count BIGINT,
            unknown_side_count BIGINT
        )"""
    )
    for partition in range(CANDLE_HASH_PARTITIONS):
        connection.execute(
            f"""INSERT INTO candles
            SELECT mint, launch_s, minute_s,
              first(open ORDER BY open_s,open_slot,open_tx,open_signature) AS open,
              first(open_s ORDER BY open_s,open_slot,open_tx,open_signature) AS open_s,
              max(high) AS high, min(low) AS low,
              last(close ORDER BY close_s,close_slot,close_tx,close_signature) AS close,
              last(close_s ORDER BY close_s,close_slot,close_tx,close_signature) AS close_s,
              sum(volume_sol) AS volume_sol,
              CASE WHEN sum(fee_count)>0
                THEN sum(fee_proxy_bps*fee_count)/sum(fee_count) ELSE NULL END AS fee_proxy_bps,
              sum(fee_count) AS fee_count, sum(trade_count) AS trade_count,
              sum(unknown_side_count) AS unknown_side_count
            FROM shard_candles
            WHERE hash(mint) % {CANDLE_HASH_PARTITIONS} = {partition}
            GROUP BY mint,launch_s,minute_s"""
        )
        if partition % 4 == 3 or partition == CANDLE_HASH_PARTITIONS - 1:
            print(
                f"Aggregated candle partitions {partition + 1}/{CANDLE_HASH_PARTITIONS}",
                flush=True,
            )


def _new_segment(rows: list[dict]) -> list[dict]:
    if not rows:
        return []
    segments: list[list[dict]] = []
    current = [rows[0]]
    for row in rows[1:]:
        if row["minute_s"] - current[-1]["minute_s"] == 60:
            current.append(row)
        else:
            segments.append(current)
            current = [row]
    segments.append(current)
    return [row for segment in segments for row in segment]


def _trade_candle(row: dict) -> Candle:
    return Candle(
        timestamp=int(row["minute_s"]),
        open=float(row["open"]),
        high=float(row["high"]),
        low=float(row["low"]),
        close=float(row["close"]),
        volume=float(row["volume_sol"]),
    )


def _period(launch_s: int, lower: int, upper: int) -> str:
    return "training" if launch_s < lower else "validation" if launch_s < upper else "test"


def _decision_record(rows: list[dict], index: int, rule: str, mint: str) -> dict:
    entry = rows[index + 1] if index + 1 < len(rows) else None
    exit_row = rows[index + HOLD_MINUTES + 1] if index + HOLD_MINUTES + 1 < len(rows) else None
    record: dict = {
        "rule": rule,
        "mint": mint,
        "launch_s": int(rows[index]["launch_s"]),
        "decision_s": int(rows[index]["minute_s"] + 60),
        "decision_minute_s": int(rows[index]["minute_s"]),
        "state": "observed_signal",
        "gross_mark_return": None,
        "fee_adjusted_mark_return": None,
        "stress_mark_returns": {},
        "entry_latency_seconds": None,
        "holding_seconds": None,
        "entry_mark_time_s": None,
        "exit_mark_time_s": None,
        "entry_mark_price_sol_per_token": None,
        "exit_mark_price_sol_per_token": None,
    }
    if entry is None or entry["minute_s"] != rows[index]["minute_s"] + 60:
        record["state"] = "unavailable_no_next_minute_trade_bar"
        return record
    if (
        exit_row is None
        or exit_row["minute_s"] != rows[index]["minute_s"] + (HOLD_MINUTES + 1) * 60
    ):
        record["state"] = "unavailable_no_contiguous_five_minute_exit_mark"
        return record
    record["entry_latency_seconds"] = max(0, int(entry["open_s"] - (rows[index]["minute_s"] + 60)))
    record["holding_seconds"] = max(0, int(exit_row["close_s"] - entry["open_s"]))
    entry_price = float(entry["open"])
    exit_price = float(exit_row["close"])
    record["entry_mark_time_s"] = int(entry["open_s"])
    record["exit_mark_time_s"] = int(exit_row["close_s"])
    record["entry_mark_price_sol_per_token"] = entry_price
    record["exit_mark_price_sol_per_token"] = exit_price
    record["gross_mark_return"] = exit_price / entry_price - 1
    entry_fee = entry["fee_proxy_bps"]
    exit_fee = exit_row["fee_proxy_bps"]
    record["fee_adjusted_mark_return"] = fee_adjusted_mark_return(
        entry_price, exit_price, entry_fee, exit_fee
    )
    for stress_bps in SLIPPAGE_STRESS_BPS:
        value = fee_adjusted_mark_return(
            entry_price,
            exit_price,
            entry_fee,
            exit_fee,
            slippage_bps_per_side=stress_bps,
        )
        record["stress_mark_returns"][str(int(stress_bps))] = value
    if record["fee_adjusted_mark_return"] is None:
        record["state"] = "unavailable_fee_proxy"
    else:
        record["state"] = "historical_mark_with_fee_proxy"
    return record


def _matched_random_record(
    rows: list[dict], eligible_indices: list[int], signal: dict, rule: str, mint: str
) -> dict | None:
    day = signal["decision_s"] // 86_400
    candidates = [
        index
        for index in eligible_indices
        if rows[index]["minute_s"] // 86_400 == day
        and abs(rows[index]["minute_s"] - signal["decision_minute_s"]) >= 360
    ]
    if not candidates:
        return None
    seed = hashlib.sha256(f"{RESEARCH_RULE_VERSION}:{rule}:{mint}".encode()).hexdigest()
    index = random.Random(seed).choice(candidates)
    record = _decision_record(rows, index, f"matched_random:{rule}", mint)
    record["period"] = _period(signal["launch_s"], _SPLITS[0], _SPLITS[1])
    return record


_SPLITS = (0, 0)


def _evaluate_token(
    rows: list[dict], signal_records: dict[str, list[dict]], random_records: dict[str, list[dict]]
) -> None:
    if not rows:
        return
    # Split gaps before indicator evaluation; no rolling indicator bridges a
    # minute with no trade observation.
    segments: list[list[dict]] = []
    current = [rows[0]]
    for row in rows[1:]:
        if row["minute_s"] - current[-1]["minute_s"] == 60:
            current.append(row)
        else:
            segments.append(current)
            current = [row]
    segments.append(current)
    mint = str(rows[0]["mint"])
    selected: set[str] = set()
    for segment in segments:
        if len(segment) < WARMUP_BARS + 1:
            continue
        candles: list[Candle] = []
        signal_indices: dict[str, int] = {}
        for index, row in enumerate(segment):
            candles.append(_trade_candle(row))
            if index < WARMUP_BARS:
                continue
            if len(signal_indices) == len(RESEARCH_RULES):
                break
            result = research_signals(candles)
            for rule in RESEARCH_RULES:
                if rule not in selected and rule not in signal_indices and result[rule] is True:
                    signal_indices[rule] = index
        eligible_indices = [
            index
            for index in range(WARMUP_BARS, len(segment) - HOLD_MINUTES - 1)
            if segment[index + 1]["minute_s"] == segment[index]["minute_s"] + 60
            and segment[index + HOLD_MINUTES + 1]["minute_s"]
            == segment[index]["minute_s"] + (HOLD_MINUTES + 1) * 60
        ]
        for rule, index in signal_indices.items():
            if rule in selected:
                continue
            selected.add(rule)
            record = _decision_record(segment, index, rule, mint)
            record["period"] = _period(int(record["launch_s"]), _SPLITS[0], _SPLITS[1])
            signal_records[rule].append(record)
            if record["state"] == "historical_mark_with_fee_proxy":
                matched = _matched_random_record(segment, eligible_indices, record, rule, mint)
                if matched is not None:
                    random_records[rule].append(matched)


def _metrics(records: list[dict]) -> dict:
    signals = len(records)
    gross = [r["gross_mark_return"] for r in records if r.get("gross_mark_return") is not None]
    fee = [
        r["fee_adjusted_mark_return"]
        for r in records
        if r.get("fee_adjusted_mark_return") is not None
    ]
    output = {
        "independent_token_signals": signals,
        "observed_gross_mark_outcomes": len(gross),
        "fee_proxy_mark_outcomes": len(fee),
        "outcomes_unknown_or_cost_incomplete": signals - len(fee),
        "gross_mark_mean_return": statistics.fmean(gross) if gross else None,
        "gross_mark_median_return": statistics.median(gross) if gross else None,
        "fee_adjusted_mark_mean_return": statistics.fmean(fee) if fee else None,
        "fee_adjusted_mark_median_return": statistics.median(fee) if fee else None,
        "fee_adjusted_mark_p05_return": _percentile(fee, 0.05),
        "fee_adjusted_mark_p95_return": _percentile(fee, 0.95),
        "fee_adjusted_mark_min_return": min(fee) if fee else None,
        "fee_adjusted_mark_max_return": max(fee) if fee else None,
        "fee_adjusted_mark_win_rate": sum(value > 0 for value in fee) / len(fee) if fee else None,
        "fee_adjusted_mark_profit_factor": _profit_factor(fee),
        "median_entry_latency_seconds": statistics.median(
            [
                r["entry_latency_seconds"]
                for r in records
                if r.get("entry_latency_seconds") is not None
            ]
        )
        if any(r.get("entry_latency_seconds") is not None for r in records)
        else None,
        "median_holding_seconds": statistics.median(
            [r["holding_seconds"] for r in records if r.get("holding_seconds") is not None]
        )
        if any(r.get("holding_seconds") is not None for r in records)
        else None,
        "slippage_sensitivity_per_side": {},
        "label": "historical observed trade-price marks; not executable P/L",
    }
    for stress_bps in SLIPPAGE_STRESS_BPS:
        values = [
            r["stress_mark_returns"].get(str(int(stress_bps)))
            for r in records
            if r.get("stress_mark_returns", {}).get(str(int(stress_bps))) is not None
        ]
        output["slippage_sensitivity_per_side"][str(int(stress_bps))] = {
            "fee_adjusted_mark_outcomes": len(values),
            "mean_return": statistics.fmean(values) if values else None,
            "median_return": statistics.median(values) if values else None,
            "win_rate": sum(value > 0 for value in values) / len(values) if values else None,
        }
    return output


def _profit_factor(values: list[float]) -> float | None:
    wins = sum(value for value in values if value > 0)
    losses = -sum(value for value in values if value < 0)
    return wins / losses if losses > 0 else None


def _percentile(values: list[float], probability: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * probability
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def _bootstrap_mean_interval(values: list[float], seed: int, repetitions: int = 5_000) -> dict:
    if len(values) < 2:
        return {"samples": len(values), "lower_95": None, "upper_95": None}
    generator = random.Random(seed)
    count = len(values)
    means = [
        statistics.fmean(values[generator.randrange(count)] for _ in range(count))
        for _ in range(repetitions)
    ]
    return {
        "samples": count,
        "lower_95": _percentile(means, 0.025),
        "upper_95": _percentile(means, 0.975),
    }


def enrich_existing_report() -> dict:
    """Add token-bootstrap intervals from the existing verified candle artifact."""
    if not CANDLE_FILE.is_file() or not REPORT_FILE.is_file():
        raise RuntimeError("Both the verified candle artifact and report are required")
    report = json.loads(REPORT_FILE.read_text(encoding="utf-8"))
    if report.get("status") != "completed_exploratory_mark_research":
        raise RuntimeError("Existing report status is not a completed exploratory replay")
    expected_hash = report.get("artifacts", {}).get("candles_sha256")
    actual_hash = hashlib.sha256(CANDLE_FILE.read_bytes()).hexdigest()
    if not expected_hash or expected_hash != actual_hash:
        raise RuntimeError("Candle artifact hash does not match the existing report")

    from pyarrow.parquet import ParquetFile

    split_train = datetime.fromisoformat(report["coverage"]["training_cutoff_utc"])
    split_validation = datetime.fromisoformat(report["coverage"]["validation_cutoff_utc"])
    global _SPLITS
    _SPLITS = (int(split_train.timestamp()), int(split_validation.timestamp()))
    signal_records: dict[str, list[dict]] = defaultdict(list)
    random_records: dict[str, list[dict]] = defaultdict(list)
    current_mint: str | None = None
    rows: list[dict] = []
    previous_order: tuple[str, int] | None = None
    for batch in ParquetFile(CANDLE_FILE).iter_batches(batch_size=50_000):
        for row in batch.to_pylist():
            mint = str(row["mint"])
            order = (mint, int(row["minute_s"]))
            if previous_order is not None and order <= previous_order:
                raise RuntimeError("Candle artifact is not strictly sorted by mint and minute")
            previous_order = order
            if current_mint is not None and mint != current_mint:
                _evaluate_token(rows, signal_records, random_records)
                rows = []
            current_mint = mint
            rows.append(row)
    _evaluate_token(rows, signal_records, random_records)

    periods: dict[str, dict] = {}
    for rule in RESEARCH_RULES:
        periods[rule] = {}
        for period in ("training", "validation", "test"):
            strategy_rows = [
                record for record in signal_records[rule] if record["period"] == period
            ]
            random_rows = [record for record in random_records[rule] if record["period"] == period]
            random_by_mint = {record["mint"]: record for record in random_rows}
            paired = [
                record["fee_adjusted_mark_return"]
                - random_by_mint[record["mint"]]["fee_adjusted_mark_return"]
                for record in strategy_rows
                if record.get("fee_adjusted_mark_return") is not None
                and record["mint"] in random_by_mint
                and random_by_mint[record["mint"]].get("fee_adjusted_mark_return") is not None
            ]
            periods[rule][period] = {
                "strategy": _metrics(strategy_rows),
                "matched_random": _metrics(random_rows),
                "no_trade_baseline": {
                    "matched_tokens": sum(
                        record.get("fee_adjusted_mark_return") is not None
                        for record in strategy_rows
                    ),
                    "return": 0.0,
                    "comparison_basis": "zero return before costs; no positions opened",
                },
                "paired_strategy_minus_random_mean_mark_return": (
                    statistics.fmean(paired) if paired else None
                ),
                "paired_token_count": len(paired),
            }

    uncertainty: dict[str, dict] = {}
    for rule in RESEARCH_RULES:
        strategy = [
            record
            for record in signal_records[rule]
            if record["period"] == "test" and record.get("fee_adjusted_mark_return") is not None
        ]
        random_by_mint = {
            record["mint"]: record
            for record in random_records[rule]
            if record["period"] == "test" and record.get("fee_adjusted_mark_return") is not None
        }
        pairs = [
            record["fee_adjusted_mark_return"]
            - random_by_mint[record["mint"]]["fee_adjusted_mark_return"]
            for record in strategy
            if record["mint"] in random_by_mint
        ]
        seed = int(
            hashlib.sha256(f"{RESEARCH_RULE_VERSION}:{rule}:bootstrap".encode()).hexdigest()[:8],
            16,
        )
        uncertainty[rule] = {
            "test_strategy_mean_return_95pct_token_bootstrap": _bootstrap_mean_interval(
                [record["fee_adjusted_mark_return"] for record in strategy], seed
            ),
            "test_paired_strategy_minus_random_mean_95pct_token_bootstrap": _bootstrap_mean_interval(
                pairs, seed ^ 0x9E3779B9
            ),
        }
    report["statistical_uncertainty"] = {
        "method": "Deterministic percentile bootstrap resampling independent token-level outcomes with replacement.",
        "replications": 5_000,
        "interval": "95% percentile interval; three prespecified rules; intervals are not adjusted for multiple comparisons.",
        "limits": "Bars from the same token are not treated as independent samples. Intervals quantify sampling uncertainty only and do not address execution, sellability, regime coverage, data-source bias, or repeated experimentation outside this fixed replay.",
        "held_out_test_by_rule": uncertainty,
    }
    report["results_by_rule_and_period"] = periods
    test_outcomes = [
        record
        for records in signal_records.values()
        for record in records
        if record["period"] == "test" and record.get("fee_adjusted_mark_return") is not None
    ]
    report["extreme_mark_audit"] = {
        "basis": "Uncapped fee-adjusted observed-price mark outcomes in the held-out chronological test split.",
        "verification_status": "Derived from persisted one-minute trade-price candles; these examples are not executable trades and have not independently established sale capacity.",
        "largest_positive_marks": sorted(
            test_outcomes, key=lambda record: record["fee_adjusted_mark_return"], reverse=True
        )[:5],
        "largest_negative_marks": sorted(
            test_outcomes, key=lambda record: record["fee_adjusted_mark_return"]
        )[:5],
    }
    temp_report = REPORT_FILE.with_suffix(".json.tmp")
    temp_report.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    os.replace(temp_report, REPORT_FILE)
    return report


def audit_extreme_source_rows() -> dict:
    """Reconcile the most extreme held-out marks to their public raw rows."""
    if not CANDLE_FILE.is_file() or not REPORT_FILE.is_file():
        raise RuntimeError("Both the verified candle artifact and report are required")
    report = json.loads(REPORT_FILE.read_text(encoding="utf-8"))
    expected_hash = report.get("artifacts", {}).get("candles_sha256")
    if not expected_hash or hashlib.sha256(CANDLE_FILE.read_bytes()).hexdigest() != expected_hash:
        raise RuntimeError("Candle artifact hash does not match the existing report")
    _, _, trades = _read_inputs()
    resources = resource_status(LAB)
    if not can_start_research(
        LAB,
        available=int(resources["disk_free_bytes"]),
        available_ram=int(resources["available_ram_bytes"]),
        footprint=int(resources["project_bytes"]),
    ):
        raise RuntimeError("Raw-row audit suspended by the configured resource policy")

    audit = report.get("extreme_mark_audit", {})
    selected: list[dict] = []
    seen: set[tuple[str, int, int]] = set()
    for group in ("largest_positive_marks", "largest_negative_marks"):
        for item in audit.get(group, []):
            mint = str(item.get("mint", ""))
            if not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}", mint):
                continue
            entry_minute = int(item["entry_mark_time_s"]) // 60 * 60
            exit_minute = int(item["exit_mark_time_s"]) // 60 * 60
            identity = (mint, entry_minute, exit_minute)
            if identity not in seen:
                seen.add(identity)
                selected.append(item)
    if not selected:
        raise RuntimeError("No held-out extreme marks were available for source reconciliation")

    paths = "[" + ",".join(_sql_path(item["path"]) for item in trades) + "]"
    ranges = []
    for item in selected:
        mint = item["mint"]
        entry_minute = int(item["entry_mark_time_s"]) // 60 * 60
        exit_minute = int(item["exit_mark_time_s"]) // 60 * 60
        ranges.append(
            f"(mint='{mint}' AND ((floor(epoch(block_time))::BIGINT BETWEEN {entry_minute} AND {entry_minute + 59}) "
            f"OR (floor(epoch(block_time))::BIGINT BETWEEN {exit_minute} AND {exit_minute + 59})))"
        )
    temp_root = ROOT / ".runtime"
    temp_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="haise-mark-audit-", dir=temp_root) as temp_dir:
        spill_dir = Path(temp_dir) / "duckdb-spill"
        spill_dir.mkdir()
        connection = duckdb.connect(database=":memory:")
        try:
            connection.execute("SET memory_limit='512MB'")
            connection.execute("SET threads=1")
            connection.execute("SET preserve_insertion_order=false")
            connection.execute("SET max_temp_directory_size='1073741824B'")
            connection.execute(f"SET temp_directory={_sql_path(spill_dir)}")
            rows = connection.execute(
                f"""SELECT mint,floor(epoch(block_time))::BIGINT AS event_s,
                    slot,tx_index,signature,sol_amount,token_amount,is_buy,
                    fee_basis_points,creator_fee_basis_points,
                    (sol_amount::DOUBLE/1000000000.0)/(token_amount::DOUBLE/1000000.0) AS price_sol
                FROM read_parquet({paths},union_by_name=true)
                WHERE source_topic='prod.rpc.solana.pumpfun.trade'
                  AND trade_user IS NOT NULL AND sol_amount>0 AND token_amount>0
                  AND ({" OR ".join(ranges)})
                QUALIFY row_number() OVER (
                    PARTITION BY signature,mint,slot,tx_index
                    ORDER BY block_time,ingested_at
                )=1
                ORDER BY mint,event_s,slot,tx_index,signature"""
            ).fetchall()
        finally:
            connection.close()

    reconciled = []
    for item in selected:
        mint = item["mint"]
        entry_minute = int(item["entry_mark_time_s"]) // 60 * 60
        exit_minute = int(item["exit_mark_time_s"]) // 60 * 60
        token_rows = [row for row in rows if row[0] == mint]
        entry_rows = [row for row in token_rows if entry_minute <= row[1] < entry_minute + 60]
        exit_rows = [row for row in token_rows if exit_minute <= row[1] < exit_minute + 60]
        entry = entry_rows[0] if entry_rows else None
        exit_row = exit_rows[-1] if exit_rows else None
        entry_matches = bool(
            entry
            and entry[1] == int(item["entry_mark_time_s"])
            and math.isclose(
                float(entry[10]), float(item["entry_mark_price_sol_per_token"]), rel_tol=1e-12
            )
        )
        exit_matches = bool(
            exit_row
            and exit_row[1] == int(item["exit_mark_time_s"])
            and math.isclose(
                float(exit_row[10]), float(item["exit_mark_price_sol_per_token"]), rel_tol=1e-12
            )
        )

        def row_evidence(row: tuple | None) -> dict | None:
            if row is None:
                return None
            return {
                "event_time_s": row[1],
                "sol_amount_lamports": int(row[5]),
                "token_amount_raw_units": int(row[6]),
                "is_buy": row[7],
                "fee_basis_points": row[8],
                "creator_fee_basis_points": row[9],
                "recomputed_price_sol_per_token": row[10],
            }

        reconciled.append(
            {
                "rule": item["rule"],
                "mint": mint,
                "mark_return": item["fee_adjusted_mark_return"],
                "entry_source_rows_in_minute": len(entry_rows),
                "exit_source_rows_in_minute": len(exit_rows),
                "entry_mark_reconciled_to_raw_row": entry_matches,
                "exit_mark_reconciled_to_raw_row": exit_matches,
                "entry_row": row_evidence(entry),
                "exit_row": row_evidence(exit_row),
                "position_size_sellability_verified": False,
            }
        )
    report["extreme_mark_audit"]["raw_source_reconciliation"] = {
        "source": report["dataset"]["repository"],
        "method": "Re-read the pinned public raw trade rows for each reported entry and exit candle minute, deduplicated by signature/mint/slot/transaction index, and recomputed SOL per token from lamports and six-decimal token units.",
        "rows_reconciled": sum(
            item["entry_mark_reconciled_to_raw_row"] and item["exit_mark_reconciled_to_raw_row"]
            for item in reconciled
        ),
        "examples_checked": len(reconciled),
        "examples": reconciled,
        "interpretation": "A matching price mark confirms the arithmetic on observed rows only. It does not confirm that a sell of any position size was possible; unknown-side or buy-side exit marks remain non-executable marks.",
    }
    temp_report = REPORT_FILE.with_suffix(".json.tmp")
    temp_report.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    os.replace(temp_report, REPORT_FILE)
    return report


def _safe_path(path: Path) -> None:
    resolved = path.resolve()
    if OUTPUT_DIR.resolve() not in resolved.parents:
        raise RuntimeError("Output path escaped the technical research directory")


def run() -> dict:
    started = time.monotonic()
    resources = resource_status(LAB)
    if not can_start_research(
        LAB,
        available=int(resources["disk_free_bytes"]),
        available_ram=int(resources["available_ram_bytes"]),
        footprint=int(resources["project_bytes"]),
    ):
        raise RuntimeError(
            "Research suspended by existing resource policy: "
            + ", ".join(resources["blocked_reasons"])
        )
    if CANDLE_FILE.exists() or REPORT_FILE.exists():
        raise RuntimeError("Refusing to overwrite an existing candle artifact or research report")

    records, creates, trades = _read_inputs()
    input_rows = sum(int(item["rows"]) for item in records)
    manifest_hash = hashlib.sha256(SOURCE_MANIFEST.read_bytes()).hexdigest()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    _safe_path(CANDLE_FILE)
    _safe_path(REPORT_FILE)
    raw_counts = {
        "source_shards": len(records),
        "source_rows_from_pinned_manifest": input_rows,
        "source_compressed_bytes": sum(int(item["bytes"]) for item in records),
        "license": EXPECTED_LICENSE,
        "attribution": records[0].get("attribution"),
        "manifest_sha256": manifest_hash,
        "repository": EXPECTED_REPO,
        "revision": EXPECTED_REVISION,
    }

    runtime_root = ROOT / ".runtime"
    runtime_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="haise-candle-research-", dir=runtime_root) as temp_dir:
        temp_path = Path(temp_dir)
        spill_dir = temp_path / "duckdb-spill"
        spill_dir.mkdir()
        # Keep intermediate tables in a disposable, disk-backed database so
        # the final 1.3M-row aggregation can spill within the resource limits.
        connection = duckdb.connect(database=str(temp_path / "research.duckdb"))
        try:
            connection.execute("SET memory_limit='1GB'")
            connection.execute("SET threads=1")
            connection.execute("SET preserve_insertion_order=false")
            connection.execute(f"SET max_temp_directory_size='{MAX_DUCKDB_TEMP_BYTES}B'")
            connection.execute(f"SET temp_directory={_sql_path(spill_dir)}")
            _prepare_candles(connection, creates, trades)
            start_epoch, split_train, split_validation, end_epoch, launch_count = (
                connection.execute(
                    """SELECT min(launch_s),quantile_cont(launch_s,0.60),
                   quantile_cont(launch_s,0.80),max(launch_s),count(*) FROM launches"""
                ).fetchone()
            )
            global _SPLITS
            _SPLITS = (int(split_train), int(split_validation))
            candle_count, token_count, fee_missing = connection.execute(
                """SELECT count(*),count(DISTINCT mint),count(*) FILTER(WHERE fee_count=0)
                   FROM candles"""
            ).fetchone()
            candle_build_file = Path(temp_dir) / "pumpfun_v2_1m_trade_price_candles.parquet"
            connection.execute(
                f"""COPY (
                  SELECT mint,launch_s,minute_s,open,high,low,close,volume_sol,
                    open_s,close_s,fee_proxy_bps,fee_count,trade_count,unknown_side_count
                  FROM candles ORDER BY mint,minute_s
                ) TO {_sql_path(candle_build_file)} (FORMAT PARQUET,COMPRESSION ZSTD)"""
            )
            if candle_build_file.stat().st_size > MAX_CANDLE_OUTPUT_BYTES:
                raise RuntimeError("Derived candle artifact exceeded the 2 GiB output cap")
            if CANDLE_FILE.exists():
                raise RuntimeError(
                    "Candle output appeared during the run; no existing file was overwritten"
                )
            candle_build_file.replace(CANDLE_FILE)

            signal_records: dict[str, list[dict]] = defaultdict(list)
            random_records: dict[str, list[dict]] = defaultdict(list)
            reader = connection.execute(
                f"SELECT * FROM read_parquet({_sql_path(CANDLE_FILE)}) ORDER BY mint,minute_s"
            ).to_arrow_reader(50_000)
            current_mint: str | None = None
            rows: list[dict] = []
            for batch in reader:
                for row in batch.to_pylist():
                    mint = str(row["mint"])
                    if current_mint is not None and mint != current_mint:
                        _evaluate_token(rows, signal_records, random_records)
                        rows = []
                    current_mint = mint
                    rows.append(row)
            _evaluate_token(rows, signal_records, random_records)

        finally:
            connection.close()

    periods = {}
    for rule in RESEARCH_RULES:
        periods[rule] = {}
        for period in ("training", "validation", "test"):
            strategy_rows = [r for r in signal_records[rule] if r["period"] == period]
            random_rows = [r for r in random_records[rule] if r["period"] == period]
            paired = []
            random_by_mint = {r["mint"]: r for r in random_rows}
            for row in strategy_rows:
                benchmark = random_by_mint.get(row["mint"])
                if (
                    benchmark
                    and row.get("fee_adjusted_mark_return") is not None
                    and benchmark.get("fee_adjusted_mark_return") is not None
                ):
                    paired.append(
                        row["fee_adjusted_mark_return"] - benchmark["fee_adjusted_mark_return"]
                    )
            periods[rule][period] = {
                "strategy": _metrics(strategy_rows),
                "matched_random": _metrics(random_rows),
                "no_trade_baseline": {
                    "matched_tokens": len(
                        [r for r in strategy_rows if r.get("fee_adjusted_mark_return") is not None]
                    ),
                    "return": 0.0,
                    "comparison_basis": "zero return before costs; no positions opened",
                },
                "paired_strategy_minus_random_mean_mark_return": (
                    statistics.fmean(paired) if paired else None
                ),
                "paired_token_count": len(paired),
            }

    def iso(epoch: float | int | None) -> str | None:
        return datetime.fromtimestamp(epoch, UTC).isoformat() if epoch is not None else None

    artifact_bytes = CANDLE_FILE.stat().st_size
    artifact_hash = hashlib.sha256(CANDLE_FILE.read_bytes()).hexdigest()
    elapsed = round(time.monotonic() - started, 3)
    report = {
        "status": "completed_exploratory_mark_research",
        "created_at": datetime.now(UTC).isoformat(),
        "research_rule_version": RESEARCH_RULE_VERSION,
        "dataset": raw_counts,
        "coverage": {
            "launches": int(launch_count),
            "distinct_tokens_with_candles": int(token_count),
            "one_minute_trade_price_candles": int(candle_count),
            "candle_rows_without_fee_proxy": int(fee_missing),
            "first_launch_utc": iso(start_epoch),
            "last_launch_utc": iso(end_epoch),
            "training_cutoff_utc": iso(split_train),
            "validation_cutoff_utc": iso(split_validation),
            "chronological_split": "training: first 60% of launch timestamps; validation: next 20%; test: final 20%",
            "missing_minute_bars": "Not interpolated; rolling windows are reset at any minute with no recorded trade.",
            "outcomes_without_contiguous_5m_exit": "Recorded as unavailable, never as a successful exit.",
            "unknown_buy_sell_side": "Included only for observed trade price/volume candles; not used to infer buy pressure.",
        },
        "candle_definition": {
            "source": "Pinned Pumpfun V2 public trade rows",
            "timeframe": "1m",
            "price": "Observed swap execution price = (sol_amount/1e9)/(token_amount/1e6), source token unit assumption 6 decimals.",
            "volume": "Sum of observed sol_amount in SOL over the minute.",
            "open_close_order": "block_time, slot, transaction index, signature",
            "first_last_trade_times": "Stored for observed entry latency and holding-duration marks.",
            "coverage_window": "Create time through create time + 3,662 seconds; no synthetic empty bars.",
            "not_a_dex_liquidity_or_sellability_measure": True,
        },
        "experiment": {
            "rules": RESEARCH_RULES,
            "decision": "At the close of a completed 1m bar; entry mark is the first observed trade price in the next consecutive minute.",
            "exit": "Close mark in the minute five minutes after the entry minute; gaps make the outcome unavailable.",
            "per_token_limit": "First signal per rule per mint; repeated bars are not counted as independent trades.",
            "random_baseline": "Deterministic seeded eligible minute for the same mint and UTC day; same 20-bar warmup and five-minute outcome; excludes overlapping windows.",
            "costs": "Entry and exit use the corpus's combined protocol/creator fee-basis-point average as a proxy; exact sell-side fees are not independently verified.",
            "slippage_sensitivity_bps_per_side": list(SLIPPAGE_STRESS_BPS),
            "slippage_note": "Stress scenarios only; not measured price impact or a claim about executable size.",
            "position_capacity_or_sellability_verified": False,
            "future_leakage_controls": [
                "Only the source minute candle is used at each decision.",
                "Entry uses the next minute's first observed trade; it is not assumed to fill at the signal close.",
                "Feature windows reset at missing minute intervals.",
                "Launch-time chronological splits are set without outcome labels.",
                "At most one signal per token and rule is counted.",
            ],
        },
        "results_by_rule_and_period": periods,
        "qualification": {
            "qualified": False,
            "reason": "Historical trade-price marks and fee proxies do not prove position-size execution or token-specific sellability; this short single-regime slice is exploratory and does not establish independent forward profitability.",
            "live_trading_enabled": False,
            "paper_portfolios_modified": False,
        },
        "artifacts": {
            "candles_path": str(CANDLE_FILE.relative_to(ROOT)),
            "candles_sha256": artifact_hash,
            "candles_bytes": artifact_bytes,
            "report_path": str(REPORT_FILE.relative_to(ROOT)),
        },
        "resource_policy": {
            "duckdb_memory_limit_bytes": DUCKDB_MEMORY_BYTES,
            "duckdb_threads": 1,
            "maximum_duckdb_temp_bytes": MAX_DUCKDB_TEMP_BYTES,
            "maximum_candle_output_bytes": MAX_CANDLE_OUTPUT_BYTES,
            "free_disk_before_bytes": int(resources["disk_free_bytes"]),
            "project_bytes_before": int(resources["project_bytes"]),
            "available_ram_before_bytes": int(resources["available_ram_bytes"]),
            "elapsed_seconds": elapsed,
        },
    }
    REPORT_FILE.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    return report


if __name__ == "__main__":
    if sys.argv[1:] == ["--enrich-existing"]:
        result = enrich_existing_report()
    elif sys.argv[1:] == ["--audit-extremes"]:
        result = audit_extreme_source_rows()
    else:
        result = run()
    print(json.dumps(result, indent=2, allow_nan=False), flush=True)
