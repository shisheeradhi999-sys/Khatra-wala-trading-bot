"""Run the five frozen quantitative hypotheses against existing/free data.

Research-only: reads external Parquet files and public Hyperliquid funding data,
then writes an append-preserving study record under outputs/research_reports.
It never connects to the operational SQLite database, a wallet, or an order path.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import os
import random
import statistics
import sys
import time
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from haise_hunter.quant_research_protocols import (  # noqa: E402
    PROTOCOL_VERSION,
    order_flow_data_status,
    position_return_after_round_trip_cost,
    protocol_payload,
    protocol_sha256,
)

LAB = ROOT / "outputs" / "ml_lab"
REPORTS = ROOT / "outputs" / "research_reports"
PROTOCOL_FILE = REPORTS / "quant_research_protocol_2026-11-28.json"
RESULT_FILE = REPORTS / "quant_research_results_2026-11-28.json"
RUN_MARKER = REPORTS / "quant_research_run_state_2026-11-28.json"
FUNDING_DIR = LAB / "raw" / "hyperliquid_funding"
FUNDING_URL = "https://api.hyperliquid.xyz/info"
HYPERLIQUID_DOC = (
    "https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals"
)
FUNDING_DAYS = 90
FUNDING_CHUNK_DAYS = 8
FUNDING_MIN_REQUEST_INTERVAL_SECONDS = 2.1
HTTP_TIMEOUT_SECONDS = 12.0
NETWORK_FEE_PER_TX_SOL = 0.000028528
H3_STAKE_SOL = 0.015


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_json_atomic(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)


def register_protocol(data_inventory: dict[str, Any]) -> dict[str, Any]:
    """Write the immutable protocol before any outcome queries are executed."""
    expected = {
        **protocol_payload(),
        "registered_at_utc": datetime.now(UTC).isoformat(),
        "protocol_sha256": protocol_sha256(),
        "data_inventory_at_registration": data_inventory,
        "status": "preregistered_before_evaluation",
        "live_trading_enabled": False,
        "portfolio_database_accessed": False,
    }
    if PROTOCOL_FILE.exists():
        current = json.loads(PROTOCOL_FILE.read_text(encoding="utf-8"))
        if current.get("protocol_sha256") != protocol_sha256():
            raise RuntimeError(
                "A prior protocol exists with a different hash; refusing to overwrite it"
            )
        return current
    _write_json_atomic(PROTOCOL_FILE, expected)
    return expected


def _inventory() -> dict[str, Any]:
    sources_path = LAB / "sources.json"
    binance_manifest_path = LAB / "binance_vision_daily_manifest.json"
    pump_manifest_path = LAB / "pumpfun_v2_coverage_marks_v2.json"
    h1_file = LAB / "binance_vision_daily_features.parquet"
    h3_file = LAB / "pumpfun_v2_features_marks_v2.parquet"
    loop_files = sorted((LAB / "raw" / "loopholetape_launches").glob("*.parquet"))
    inv: dict[str, Any] = {
        "h1_binance_manifest": None,
        "h1_feature_file": None,
        "h3_pumpfun_v2_coverage": None,
        "h3_feature_file": None,
        "h4_loopholetape_files": [],
        "h4_source_manifest_sha256": None,
        "h5_pool_liquidity_source": "not found in current research dataset inventory",
    }
    if binance_manifest_path.is_file():
        manifest = json.loads(binance_manifest_path.read_text(encoding="utf-8"))
        inv["h1_binance_manifest"] = {
            "sha256": _sha256_file(binance_manifest_path),
            "source": manifest.get("source"),
            "license": manifest.get("license"),
            "coverage_requested": manifest.get("coverage_requested"),
            "archives": len(manifest.get("archives", [])),
            "failures": len(manifest.get("failures", [])),
        }
    if h1_file.is_file():
        inv["h1_feature_file"] = {
            "path": str(h1_file.relative_to(ROOT)),
            "bytes": h1_file.stat().st_size,
            "sha256": _sha256_file(h1_file),
        }
    if pump_manifest_path.is_file():
        manifest = json.loads(pump_manifest_path.read_text(encoding="utf-8"))
        inv["h3_pumpfun_v2_coverage"] = {
            "sha256": _sha256_file(pump_manifest_path),
            "source": manifest.get("source"),
            "revision": manifest.get("revision"),
            "license": manifest.get("license"),
            "feature_cutoff": manifest.get("feature_cutoff"),
            "input_rows": manifest.get("input_rows"),
            "joined_trade_rows_after_dedup": manifest.get("joined_trade_rows_after_dedup"),
            "coverage": manifest.get("coverage"),
        }
    if h3_file.is_file():
        inv["h3_feature_file"] = {
            "path": str(h3_file.relative_to(ROOT)),
            "bytes": h3_file.stat().st_size,
            "sha256": _sha256_file(h3_file),
        }
    if sources_path.is_file():
        sources = json.loads(sources_path.read_text(encoding="utf-8"))
        entries = [item for item in sources if item.get("repo") == "loopholetape/pumpfun-launches"]
        inv["h4_source_manifest_sha256"] = _sha256_file(sources_path)
        expected_by_file = {Path(item["file"]).name: item for item in entries}
        for path in loop_files:
            source = expected_by_file.get(path.name)
            inv["h4_loopholetape_files"].append(
                {
                    "file": str(path.relative_to(ROOT)),
                    "bytes": path.stat().st_size,
                    "rows_expected": source.get("rows") if source else None,
                    "sha256_expected": source.get("sha256") if source else None,
                    "license": source.get("license") if source else None,
                    "revision": source.get("revision") if source else None,
                }
            )
    # Do not serialize unrelated source entries or environment state.
    return inv


def _db():
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover - environment-specific
        raise RuntimeError("DuckDB is required for this bounded offline research run") from exc
    db = duckdb.connect(":memory:")
    db.execute("PRAGMA memory_limit='768MB'")
    db.execute("PRAGMA threads=2")
    return db


def _finite(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    index = (len(ordered) - 1) * q
    lower = math.floor(index)
    upper = math.ceil(index)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (index - lower)


def _moving_block_mean_ci(
    daily_returns: list[float],
    *,
    block_days: int = 14,
    replicates: int = 2000,
    seed: int = 28112026,
) -> dict[str, Any]:
    if len(daily_returns) < 30:
        return {
            "status": "insufficient_date_clusters",
            "date_count": len(daily_returns),
            "minimum_date_count": 30,
            "lower_95": None,
            "upper_95": None,
        }
    rng = random.Random(seed)
    n = len(daily_returns)
    means: list[float] = []
    for _ in range(replicates):
        sample: list[float] = []
        while len(sample) < n:
            start = rng.randrange(n)
            sample.extend(daily_returns[(start + step) % n] for step in range(block_days))
        means.append(statistics.fmean(sample[:n]))
    return {
        "status": "exploratory_moving_block_bootstrap",
        "date_count": n,
        "block_days": block_days,
        "replicates": replicates,
        "lower_95": _pct(means, 0.025),
        "upper_95": _pct(means, 0.975),
    }


def _summary_trades(
    trade_returns: list[float], daily_returns: list[float], *, cost_bps_per_side: float | None
) -> dict[str, Any]:
    gains = sum(value for value in trade_returns if value > 0)
    losses = -sum(value for value in trade_returns if value < 0)
    equity = 1.0
    peak = 1.0
    drawdown = 0.0
    for daily in daily_returns:
        equity *= max(0.0, 1.0 + daily)
        peak = max(peak, equity)
        if peak:
            drawdown = max(drawdown, (peak - equity) / peak)
    daily_vol = statistics.stdev(daily_returns) if len(daily_returns) > 1 else 0.0
    avg_daily = statistics.fmean(daily_returns) if daily_returns else 0.0
    return {
        "trade_count": len(trade_returns),
        "net_total_return_fraction": equity - 1.0,
        "mean_net_trade_return_fraction": statistics.fmean(trade_returns)
        if trade_returns
        else None,
        "median_net_trade_return_fraction": statistics.median(trade_returns)
        if trade_returns
        else None,
        "win_rate": sum(value > 0 for value in trade_returns) / len(trade_returns)
        if trade_returns
        else None,
        "trade_profit_factor": gains / losses if losses > 0 else None,
        "maximum_daily_equity_drawdown_fraction": drawdown,
        "daily_sharpe_annualized_sqrt_365": avg_daily / daily_vol * math.sqrt(365)
        if daily_vol > 0
        else None,
        "daily_mean_95_ci": _moving_block_mean_ci(daily_returns),
        "all_in_cost_bps_per_side": cost_bps_per_side,
        "returns_are_executable": False,
    }


def evaluate_h1(db) -> dict[str, Any]:
    data_path = (LAB / "binance_vision_daily_features.parquet").as_posix()
    rows = db.execute(
        """
        WITH daily AS (
            SELECT symbol, CAST(date AS DATE) AS day, open, close,
                close / LAG(close) OVER w - 1.0 AS daily_return
            FROM read_parquet(?)
            WHERE symbol IN ('BTCUSDT', 'ETHUSDT', 'SOLUSDT')
            WINDOW w AS (PARTITION BY symbol ORDER BY date)
        ), featured AS (
            SELECT symbol, day, close,
                close / LAG(close, 30) OVER w - 1.0 AS momentum_30d,
                STDDEV_SAMP(daily_return) OVER (
                    PARTITION BY symbol ORDER BY day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
                ) AS volatility_30d_daily,
                LEAD(open) OVER w AS next_open,
                LEAD(close) OVER w AS next_close,
                LEAD(day) OVER w AS next_day
            FROM daily
            WINDOW w AS (PARTITION BY symbol ORDER BY day)
        )
        SELECT symbol, day, momentum_30d, volatility_30d_daily,
               next_open, next_close, next_day
        FROM featured
        WHERE momentum_30d IS NOT NULL AND volatility_30d_daily > 0
          AND next_open > 0 AND next_close > 0 AND next_day = day + 1
        ORDER BY day, symbol
        """,
        [data_path],
    ).fetchall()
    if not rows:
        return {"status": "blocked", "reason": "No valid point-in-time daily rows"}
    unique_days = sorted({record[1] for record in rows})
    split_day = unique_days[int(len(unique_days) * 0.70)]
    test_start = split_day + timedelta(days=30)
    test = [record for record in rows if record[1] >= test_start]
    if not test:
        return {"status": "blocked", "reason": "No post-purge untouched dates"}

    normalized: list[dict[str, Any]] = []
    for symbol, day, momentum, vol_daily, next_open, next_close, next_day in test:
        if not (0 < next_open and 0 < next_close and vol_daily > 0):
            continue
        normalized.append(
            {
                "symbol": symbol,
                "day": day,
                "next_day": next_day,
                "momentum": float(momentum),
                "vol_daily": float(vol_daily),
                "gross_ratio": float(next_close) / float(next_open),
                "weight": min(1.0, 0.20 / (float(vol_daily) * math.sqrt(365.0))),
            }
        )
    signal_keys = {(row["symbol"], row["day"]) for row in normalized if row["momentum"] > 0}
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in normalized:
        groups[(row["symbol"], row["day"].strftime("%Y-%m"))].append(row)
    random_keys: set[tuple[str, date]] = set()
    for key, group in groups.items():
        target_count = sum((row["symbol"], row["day"]) in signal_keys for row in group)
        for row in sorted(
            group,
            key=lambda item: hashlib.sha256(
                f"{PROTOCOL_VERSION}|H1|{key[0]}|{item['day'].isoformat()}".encode()
            ).hexdigest(),
        )[:target_count]:
            random_keys.add((row["symbol"], row["day"]))

    test_days = sorted({row["next_day"] for row in normalized})
    results: dict[str, Any] = {}
    for cost in (10.0, 15.0, 25.0):
        selected = [row for row in normalized if (row["symbol"], row["day"]) in signal_keys]
        random_selected = [row for row in normalized if (row["symbol"], row["day"]) in random_keys]

        def account(
            trades: list[dict[str, Any]], per_side_cost_bps: float
        ) -> tuple[list[float], list[float]]:
            by_day = {day: 0.0 for day in test_days}
            trade_returns: list[float] = []
            for row in trades:
                trade_ret = position_return_after_round_trip_cost(
                    row["gross_ratio"], per_side_cost_bps
                )
                trade_returns.append(trade_ret)
                by_day[row["next_day"]] += row["weight"] * trade_ret / 3.0
            return trade_returns, [by_day[day] for day in test_days]

        strategy_trades, strategy_daily = account(selected, cost)
        random_trades, random_daily = account(random_selected, cost)
        results[f"cost_{int(cost)}bps_per_side"] = {
            "strategy": _summary_trades(strategy_trades, strategy_daily, cost_bps_per_side=cost),
            "matched_random": _summary_trades(random_trades, random_daily, cost_bps_per_side=cost),
            "no_trade": {"trade_count": 0, "net_total_return_fraction": 0.0},
        }
    by_symbol: dict[str, int] = defaultdict(int)
    for row in normalized:
        if (row["symbol"], row["day"]) in signal_keys:
            by_symbol[row["symbol"]] += 1
    base_cost = 15 / 10_000
    benchmark_factors: list[float] = []
    buy_hold = db.execute(
        """
        WITH series AS (
            SELECT symbol, CAST(date AS DATE) AS day, open, close,
                   LEAD(open) OVER w AS next_open, LEAD(close) OVER w AS next_close,
                   LEAD(CAST(date AS DATE)) OVER w AS next_day
            FROM read_parquet(?)
            WHERE symbol IN ('BTCUSDT', 'ETHUSDT', 'SOLUSDT')
            WINDOW w AS (PARTITION BY symbol ORDER BY date)
        )
        SELECT symbol, FIRST(next_open ORDER BY next_day), LAST(next_close ORDER BY next_day)
        FROM series
        WHERE next_day >= ? AND next_open > 0 AND next_close > 0 AND next_day = day + 1
        GROUP BY symbol
        """,
        [data_path, test_start],
    ).fetchall()
    for _symbol, start_price, end_price in buy_hold:
        if start_price and end_price and start_price > 0:
            benchmark_factors.append((float(end_price) / float(start_price)) * (1 - base_cost) ** 2)
    benchmark_return = (
        statistics.fmean(value - 1.0 for value in benchmark_factors) if benchmark_factors else None
    )
    return {
        "status": "evaluated_research_only",
        "source": "Binance Vision public Spot daily klines; local manifest license CC-BY-NC-SA-4.0",
        "source_manifest_sha256": _sha256_file(LAB / "binance_vision_daily_manifest.json"),
        "rows_after_feature_warmup": len(rows),
        "unique_signal_dates": len(unique_days),
        "development_split_date": split_day.isoformat(),
        "untouched_test_start_after_30d_purge": test_start.isoformat(),
        "out_of_sample_date_count": len(test_days),
        "out_of_sample_trade_count_by_symbol": dict(by_symbol),
        "matched_random_match_rate": len(random_keys) / len(signal_keys) if signal_keys else None,
        "cost_sensitivity": results,
        "equal_weight_buy_and_hold_net_return_reference_at_15bps_per_side": benchmark_return,
        "limitations": [
            "Returns are next-day open-to-close candle marks, not verified fills or order-book executions.",
            "The 15 bps base and 10/25 bps sensitivity are explicit all-in per-side assumptions; actual user fee tier and slippage are unknown.",
            "The 30-day purge leaves a shorter final window; three assets and daily bars do not provide independent intraday execution evidence.",
            "The source's CC-BY-NC-SA-4.0 restriction excludes its rows and derived signals/models from HAISE operational or paper-order decision paths.",
            "Bootstrap intervals are exploratory and do not correct the full project for all historical multiple testing.",
        ],
    }


async def fetch_hyperliquid_funding(*, days: int = FUNDING_DAYS) -> dict[str, Any]:
    """Collect bounded, documented public funding-history rows; read-only endpoint."""
    if not 1 <= days <= 90:
        raise ValueError("funding history window is bounded to 1..90 days")
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - days * 86_400_000
    windows = funding_query_windows(start_ms, now_ms, chunk_days=FUNDING_CHUNK_DAYS)
    request_records: list[dict[str, Any]] = []
    request_chunks: dict[str, list[dict[str, Any]]] = defaultdict(list)
    headers = {"Content-Type": "application/json"}
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT_SECONDS) as client:
        request_count = 0
        for coin in ("BTC", "ETH", "SOL"):
            for window_index, (window_start_ms, window_end_ms) in enumerate(windows):
                body = {
                    "type": "fundingHistory",
                    "coin": coin,
                    "startTime": window_start_ms,
                    "endTime": window_end_ms,
                }
                last_error: str | None = None
                attempt_count = 0
                for attempt in range(3):
                    attempt_count = attempt + 1
                    if request_count:
                        await asyncio.sleep(FUNDING_MIN_REQUEST_INTERVAL_SECONDS)
                    request_count += 1
                    try:
                        response = await client.post(FUNDING_URL, json=body, headers=headers)
                        response.raise_for_status()
                        payload = response.json()
                        if not isinstance(payload, list):
                            raise ValueError("documented endpoint response was not a JSON list")
                        window_rows: list[dict[str, Any]] = []
                        for item in payload:
                            if not isinstance(item, dict):
                                raise ValueError("funding response row was not an object")
                            stamp = item.get("time")
                            if (
                                item.get("coin") != coin
                                or not isinstance(stamp, int)
                                or not window_start_ms <= stamp <= window_end_ms
                            ):
                                raise ValueError("funding row failed coin/window validation")
                            try:
                                rate = float(item["fundingRate"])
                                premium = float(item["premium"])
                            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                                raise ValueError("funding row has invalid rate fields") from exc
                            if not math.isfinite(rate) or not math.isfinite(premium):
                                raise ValueError("funding row has non-finite rate fields")
                            window_rows.append(
                                {
                                    "coin": coin,
                                    "time_ms": stamp,
                                    "funding_rate": item["fundingRate"],
                                    "premium": item["premium"],
                                }
                            )
                        request_records.extend(window_rows)
                        request_chunks[coin].append(
                            {
                                "window_index": window_index,
                                "start_ms": window_start_ms,
                                "end_ms": window_end_ms,
                                "rows_received": len(window_rows),
                                "first_observation_ms": min(
                                    (row["time_ms"] for row in window_rows), default=None
                                ),
                                "last_observation_ms": max(
                                    (row["time_ms"] for row in window_rows), default=None
                                ),
                                "attempts": attempt_count,
                            }
                        )
                        last_error = None
                        break
                    except (httpx.HTTPError, ValueError) as exc:
                        last_error = (
                            f"HTTP {response.status_code}"
                            if isinstance(exc, httpx.HTTPStatusError)
                            else type(exc).__name__
                        )
                        retryable = isinstance(exc, httpx.HTTPError) and not isinstance(
                            exc, httpx.InvalidURL
                        )
                        if attempt < 2 and retryable:
                            # Deliberately stay below the documented per-IP weight limit,
                            # including retries after transient 429/5xx responses.
                            await asyncio.sleep(2.1 * (attempt + 1))
                            continue
                        break
                if last_error:
                    raise RuntimeError(
                        f"Hyperliquid funding query failed for {coin} window {window_index}: {last_error}"
                    )
    unique = {(row["coin"], row["time_ms"]): row for row in request_records}
    records = [unique[key] for key in sorted(unique)]
    FUNDING_DIR.mkdir(parents=True, exist_ok=True)
    day_tag = datetime.now(UTC).strftime("%Y%m%d")
    output = FUNDING_DIR / f"funding_history_{days}d_{day_tag}.jsonl"
    if output.exists():
        # Make reruns idempotent and append-only: same-day rerun adds only unseen keys.
        for line in output.read_text(encoding="utf-8").splitlines():
            try:
                saved = json.loads(line)
                unique.setdefault((saved["coin"], saved["time_ms"]), saved)
            except (ValueError, KeyError, TypeError):
                raise RuntimeError(
                    "existing Hyperliquid history file is malformed; refusing overwrite"
                ) from None
        records = [unique[key] for key in sorted(unique)]
    temporary = output.with_suffix(output.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        for row in records:
            stream.write(json.dumps(row, sort_keys=True, allow_nan=False) + "\n")
    temporary.replace(output)
    by_coin: dict[str, list[float]] = defaultdict(list)
    for row in request_records:
        by_coin[row["coin"]].append(float(row["funding_rate"]))
    summary: dict[str, Any] = {}
    for coin in ("BTC", "ETH", "SOL"):
        rates = by_coin.get(coin, [])
        summary[coin] = {
            "fetched_rows": len(rates),
            "queried_window_count": len(request_chunks.get(coin, [])),
            "requested_start_ms": start_ms,
            "requested_end_ms": now_ms,
            "unique_timestamps": len(
                {row["time_ms"] for row in request_records if row["coin"] == coin}
            ),
            "mean_funding_rate_per_observation": statistics.fmean(rates) if rates else None,
            "median_funding_rate_per_observation": statistics.median(rates) if rates else None,
            "positive_rate_fraction": sum(rate > 0 for rate in rates) / len(rates)
            if rates
            else None,
            "first_time_ms": min(
                (row["time_ms"] for row in request_records if row["coin"] == coin), default=None
            ),
            "last_time_ms": max(
                (row["time_ms"] for row in request_records if row["coin"] == coin), default=None
            ),
            "observed_span_days": (
                (
                    max(row["time_ms"] for row in request_records if row["coin"] == coin)
                    - min(row["time_ms"] for row in request_records if row["coin"] == coin)
                )
                / 86_400_000
                if rates
                else None
            ),
            "largest_observation_gap_hours": _largest_gap_hours(
                row["time_ms"] for row in request_records if row["coin"] == coin
            ),
        }
    retrieved_at = datetime.now(UTC).isoformat()
    coverage = {
        "retrieved_at_utc": retrieved_at,
        "provider": "Hyperliquid public Info API",
        "documentation": HYPERLIQUID_DOC,
        "endpoint": FUNDING_URL,
        "request_type": "fundingHistory",
        "requested_days": days,
        "requested_interval_start_ms": start_ms,
        "requested_interval_end_ms": now_ms,
        "chunk_days": FUNDING_CHUNK_DAYS,
        "chunk_count_per_coin": len(windows),
        "request_count": request_count,
        "minimum_interval_seconds": FUNDING_MIN_REQUEST_INTERVAL_SECONDS,
        "chunks_by_coin": dict(request_chunks),
        "per_coin": summary,
        "coverage_caveat": "All requested bounded windows returned valid responses. This records observed timestamps and gaps; it does not assume a fixed funding cadence or infer missing observations as zero.",
        "record_file": str(output.relative_to(ROOT)),
        "record_file_bytes": output.stat().st_size,
        "record_file_sha256": _sha256_file(output),
        "cumulative_unique_row_count": len(records),
    }
    _write_json_atomic(FUNDING_DIR / f"funding_history_{days}d_{day_tag}_coverage.json", coverage)
    return {
        "status": "public_data_received",
        "provider": "Hyperliquid public Info API",
        "documentation": HYPERLIQUID_DOC,
        "endpoint": FUNDING_URL,
        "request_type": "fundingHistory",
        "requested_days": days,
        "retrieved_at_utc": retrieved_at,
        "record_file": str(output.relative_to(ROOT)),
        "record_file_bytes": output.stat().st_size,
        "record_file_sha256": _sha256_file(output),
        "cumulative_unique_row_count": len(records),
        "requested_interval_start_ms": start_ms,
        "requested_interval_end_ms": now_ms,
        "per_coin": summary,
        "query_window_count_per_coin": len(windows),
        "request_count": request_count,
        "coverage_report_file": str(
            (FUNDING_DIR / f"funding_history_{days}d_{day_tag}_coverage.json").relative_to(ROOT)
        ),
        "strategy_status": "not_evaluated_hedged_return_inputs_missing",
        "missing_for_net_carry": [
            "Historically aligned spot and perpetual execution prices/basis for both hedge legs",
            "Historical account fee schedule and depth/impact for both legs",
            "Funding history is observed cash-flow data, not an executable trading return",
        ],
    }


def funding_query_windows(
    start_ms: int, end_ms: int, *, chunk_days: int = FUNDING_CHUNK_DAYS
) -> list[tuple[int, int]]:
    """Partition inclusive millisecond bounds into contiguous, non-overlapping windows."""
    if start_ms < 0 or end_ms < start_ms or chunk_days < 1:
        raise ValueError("invalid inclusive funding-history bounds")
    chunk_ms = chunk_days * 86_400_000
    windows: list[tuple[int, int]] = []
    cursor = start_ms
    while cursor <= end_ms:
        window_end = min(cursor + chunk_ms - 1, end_ms)
        windows.append((cursor, window_end))
        cursor = window_end + 1
    return windows


def _largest_gap_hours(timestamps: Any) -> float | None:
    ordered = sorted(set(timestamps))
    if len(ordered) < 2:
        return None
    return max(right - left for left, right in zip(ordered, ordered[1:], strict=False)) / 3_600_000


def evaluate_h3(db) -> dict[str, Any]:
    path = (LAB / "pumpfun_v2_features_marks_v2.parquet").as_posix()
    entry_age_predicate = "entry_age_s BETWEEN 60 AND 62"
    entry_state_count, buy_flow_count, sell_flow_count, both_flow_count = db.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE {entry_age_predicate}),
            COUNT(*) FILTER (WHERE {entry_age_predicate} AND buy_volume_sol_60 IS NOT NULL),
            COUNT(*) FILTER (WHERE {entry_age_predicate} AND sell_volume_sol_60 IS NOT NULL),
            COUNT(*) FILTER (WHERE {entry_age_predicate}
                             AND buy_volume_sol_60 IS NOT NULL
                             AND sell_volume_sol_60 IS NOT NULL)
        FROM read_parquet(?)
        """,
        [path],
    ).fetchone()
    flow_coverage = order_flow_data_status(
        entry_state_count=int(entry_state_count),
        buy_flow_count=int(buy_flow_count),
        sell_flow_count=int(sell_flow_count),
        both_flow_count=int(both_flow_count),
    )
    if flow_coverage["status"] != "available":
        return {
            "status": "blocked_missing_required_data",
            "reason": (
                "The preregistered buy/sell imbalance requires observed buy and sell flow. "
                "Null sell volume is unavailable evidence, not zero sells."
            ),
            "data_coverage": flow_coverage,
            "strategy_metrics": None,
            "matched_random_metrics": None,
            "holdout_evaluated": False,
        }
    stake = H3_STAKE_SOL
    fee_stress = 200.0
    network_fee = NETWORK_FEE_PER_TX_SOL
    sql = f"""
    WITH raw AS (
        SELECT mint, t0, entry_age_s, entry_x_sol, entry_y_tokens, entry_real_sol,
               entry_fee_bps, buy_volume_sol_60, sell_volume_sol_60, unique_buyers_60,
               age_5m, x_5m, y_5m, real_5m, sell_fee_bps_5m, fee_proxy_bps_5m,
               CASE WHEN buy_volume_sol_60 + sell_volume_sol_60 > 0
                    THEN (buy_volume_sol_60 - sell_volume_sol_60) /
                         (buy_volume_sol_60 + sell_volume_sol_60) END AS imbalance,
               CAST(FLOOR(t0 / 86400.0) AS BIGINT) AS utc_day,
               CASE WHEN entry_real_sol > 0 THEN CAST(FLOOR(LN(entry_real_sol) / LN(2.0)) AS INTEGER) END AS reserve_band
        FROM read_parquet(?)
    ), priced AS (
        SELECT *,
            {stake} / (1.0 + entry_fee_bps / 10000.0) AS curve_input_sol,
            CASE WHEN entry_x_sol > 0 AND entry_y_tokens > 0 AND entry_fee_bps IS NOT NULL
                THEN (entry_y_tokens / entry_x_sol) *
                     ({stake} / (1.0 + entry_fee_bps / 10000.0)) /
                     (1.0 + ({stake} / (1.0 + entry_fee_bps / 10000.0)) / entry_x_sol)
            END AS token_quantity,
            COALESCE(sell_fee_bps_5m, fee_proxy_bps_5m) + {fee_stress} AS stressed_sell_fee_bps
        FROM raw
    ), proceeds AS (
        SELECT *,
            CASE WHEN x_5m > 0 AND y_5m > 0 AND token_quantity > 0
                      AND stressed_sell_fee_bps BETWEEN 0 AND 10000
                THEN (x_5m * token_quantity / (y_5m + token_quantity)) *
                     (1.0 - stressed_sell_fee_bps / 10000.0)
            END AS modeled_net_swap_proceeds
        FROM priced
    ), classified AS (
        SELECT *,
            CASE
                WHEN entry_age_s IS NULL OR entry_age_s < 60 OR entry_age_s > 62 THEN 'entry_state_unavailable_or_stale'
                WHEN buy_volume_sol_60 IS NULL OR sell_volume_sol_60 IS NULL OR imbalance IS NULL THEN 'flow_features_unavailable'
                WHEN entry_real_sol IS NULL OR entry_real_sol < {10 * stake} THEN 'entry_real_reserve_below_10pct_participation_gate'
                WHEN age_5m IS NULL OR age_5m < 332 OR age_5m > 362 OR x_5m IS NULL OR y_5m IS NULL THEN 'five_minute_curve_mark_unavailable_or_stale'
                WHEN entry_fee_bps IS NULL OR stressed_sell_fee_bps IS NULL THEN 'fee_evidence_unavailable'
                WHEN real_5m IS NULL THEN 'exit_real_reserve_unavailable'
                WHEN modeled_net_swap_proceeds IS NULL THEN 'exit_mark_or_fee_invalid'
                WHEN modeled_net_swap_proceeds > real_5m THEN 'exit_curve_reserve_below_modeled_output'
                ELSE 'reserve_sufficient_mark_only'
            END AS outcome_status
        FROM proceeds
    )
    SELECT mint, t0, utc_day, reserve_band, imbalance, unique_buyers_60,
           entry_real_sol, real_5m, modeled_net_swap_proceeds,
           CASE WHEN outcome_status='reserve_sufficient_mark_only'
                THEN (modeled_net_swap_proceeds - 2.0 * {network_fee} - {stake}) / {stake}
           END AS net_mark_return,
           outcome_status
    FROM classified
    """
    items = db.execute(sql, [path]).fetchall()
    if not items:
        return {"status": "blocked", "reason": "No V2 feature rows"}
    status_counts: dict[str, int] = defaultdict(int)
    for item in items:
        status_counts[item[10]] += 1
    eligible = [
        {
            "mint": row[0],
            "t0": float(row[1]),
            "day": int(row[2]),
            "reserve_band": row[3],
            "imbalance": _finite(row[4]),
            "entry_real_sol": _finite(row[6]),
            "reserve_sufficient": row[10] == "reserve_sufficient_mark_only",
            "net_return": _finite(row[9]),
        }
        for row in items
    ]
    timepoints = sorted({row["t0"] for row in eligible})
    if len(timepoints) < 2:
        return {"status": "blocked", "reason": "Insufficient timestamp variation"}
    split_index = min(len(timepoints) - 1, int(len(timepoints) * 0.70))
    split_at = timepoints[split_index]
    oos_start = split_at + 362
    oos_all = [row for row in eligible if row["t0"] >= oos_start]
    signals = [row for row in oos_all if row["imbalance"] is not None and row["imbalance"] >= 0.20]
    completed_signals = [row for row in signals if row["net_return"] is not None]
    known = [row for row in oos_all if row["net_return"] is not None]
    strategy_keys = {row["mint"] for row in completed_signals}
    stratified: dict[tuple[int, int | None], list[dict[str, Any]]] = defaultdict(list)
    for row in known:
        stratified[(row["day"], row["reserve_band"])].append(row)
    random_keys: set[str] = set()
    matched_request_count = 0
    for stratum, group in stratified.items():
        wanted = sum(row["mint"] in strategy_keys for row in group)
        if not wanted:
            continue
        candidates = [row for row in group if row["mint"] not in strategy_keys]
        chosen_count = min(wanted, len(candidates))
        matched_request_count += wanted
        selected = sorted(
            candidates,
            key=lambda row: hashlib.sha256(
                f"{PROTOCOL_VERSION}|H3|{stratum[0]}|{stratum[1]}|{row['mint']}".encode()
            ).hexdigest(),
        )[:chosen_count]
        random_keys.update(row["mint"] for row in selected)
    random_rows = [row for row in known if row["mint"] in random_keys]
    signal_returns = [float(row["net_return"]) for row in completed_signals]
    random_returns = [float(row["net_return"]) for row in random_rows]

    def simple_mark_summary(values: list[float]) -> dict[str, Any]:
        gains = sum(value for value in values if value > 0)
        losses = -sum(value for value in values if value < 0)
        return {
            "marked_outcome_count": len(values),
            "mean_net_mark_return": statistics.fmean(values) if values else None,
            "median_net_mark_return": statistics.median(values) if values else None,
            "positive_mark_rate": sum(value > 0 for value in values) / len(values)
            if values
            else None,
            "profit_factor_proxy": gains / losses if losses > 0 else None,
            "returns_are_executable": False,
        }

    all_oos_signals = sum(
        row["imbalance"] is not None and row["imbalance"] >= 0.20 for row in oos_all
    )
    return {
        "status": "evaluated_research_only",
        "source": "Pinned Slinky21 Pumpfun_v2_dataset-derived HAISE feature marks, CC-BY-4.0",
        "source_revision": "c4ee64e1e85ef2db1d2272f6fbaab76136175d94",
        "source_manifest_sha256": _sha256_file(LAB / "pumpfun_v2_coverage_marks_v2.json"),
        "all_source_rows": len(items),
        "outcome_status_counts_all_sample": dict(status_counts),
        "timestamp_split_70pct_epoch_seconds": split_at,
        "oos_entry_start_epoch_seconds_after_362s_purge": oos_start,
        "oos_source_rows": len(oos_all),
        "oos_signal_count_before_mark_availability": all_oos_signals,
        "oos_completed_signal_mark_count": len(completed_signals),
        "oos_mark_coverage_for_signals": len(completed_signals) / all_oos_signals
        if all_oos_signals
        else None,
        "stake_sol": stake,
        "entry_real_reserve_gate_sol": 10 * stake,
        "sell_fee_stress_bps_added_to_source_proxy": fee_stress,
        "network_fee_sol_per_transaction": network_fee,
        "buy_side_fee_source": "source entry_fee_bps",
        "sell_side_fee_source": "fee_proxy_bps_5m because no observed sell_fee_bps_5m rows exist",
        "strategy": simple_mark_summary(signal_returns),
        "matched_random": simple_mark_summary(random_returns),
        "matched_random_requested": matched_request_count,
        "matched_random_actual": len(random_rows),
        "matched_random_match_rate": len(random_rows) / matched_request_count
        if matched_request_count
        else None,
        "no_trade_baseline": {"trade_count": 0, "net_return": 0.0},
        "limitations": [
            "A reserve-sufficient constant-product curve estimate is still only a mark; there is no token-specific sell transaction simulation or verified fill.",
            "The source contains no observed sell-side fee rows; a transaction-fee proxy plus the preregistered 200 bps stress is used and reported as such.",
            "No standalone slippage or transaction-latency observations are available for this historical sample.",
            "One historical date range and same-day random strata provide exploratory rather than independent multi-regime evidence.",
            "Signals and marks do not change strict or experimental portfolio state.",
        ],
    }


def evaluate_h4(db) -> dict[str, Any]:
    path = (LAB / "raw" / "loopholetape_launches" / "*.parquet").as_posix()
    all_days = [
        row[0]
        for row in db.execute(
            "SELECT DISTINCT CAST(FLOOR(t0 / 86400.0) AS BIGINT) AS d "
            "FROM read_parquet(?) WHERE t0 IS NOT NULL ORDER BY d",
            [path],
        ).fetchall()
    ]
    if len(all_days) < 10:
        return {"status": "blocked", "reason": "Fewer than 10 observed UTC launch days"}
    split_day = all_days[int(len(all_days) * 0.70)]
    oos_start = split_day + 3
    base = """
        SELECT mint, CAST(FLOOR(t0 / 86400.0) AS BIGINT) AS day,
               f10_age, f10_insider_share, rugged, rug_dt_s, migrate_dt_s
        FROM read_parquet(?)
        WHERE quote_asset='sol' AND mayhem=0 AND decoder_complete=1
          AND f10_age BETWEEN 0 AND 10
          AND f10_insider_share IS NOT NULL
          AND rugged IS NOT NULL
          AND (rugged=0 OR rug_dt_s IS NOT NULL)
          AND (rugged=0 OR rug_dt_s > f10_age)
          AND (migrate_dt_s IS NULL OR migrate_dt_s > f10_age)
    """
    train_threshold = db.execute(
        f"SELECT quantile_cont(f10_insider_share, 0.75) FROM ({base}) AS eligible WHERE day < ?",
        [path, split_day],
    ).fetchone()[0]
    if train_threshold is None:
        return {
            "status": "blocked",
            "reason": "No eligible training features to freeze p75 threshold",
        }
    result = db.execute(
        f"""
        WITH eligible AS ({base}), oos AS (
            SELECT *, CASE WHEN rugged=1 AND rug_dt_s > f10_age
                               AND rug_dt_s <= f10_age + 300 THEN 1 ELSE 0 END AS target,
                   f10_insider_share >= ? AS high_risk
            FROM eligible
            WHERE day >= ?
        )
        SELECT COUNT(*) AS n,
               COUNT(DISTINCT day) AS day_count,
               COUNT(*) FILTER (WHERE target=1) AS target_n,
               COUNT(*) FILTER (WHERE high_risk) AS high_n,
               COUNT(*) FILTER (WHERE high_risk AND target=1) AS high_target_n,
               COUNT(*) FILTER (WHERE NOT high_risk) AS low_n,
               COUNT(*) FILTER (WHERE NOT high_risk AND target=1) AS low_target_n,
               COUNT(DISTINCT mint) AS unique_mints,
               COUNT(*) FILTER (WHERE f10_insider_share IS NOT NULL) AS feature_count
        FROM oos
        """,
        [path, float(train_threshold), oos_start],
    ).fetchone()
    (
        n,
        day_count,
        target_n,
        high_n,
        high_target_n,
        low_n,
        low_target_n,
        mint_count,
        feature_count,
    ) = result
    if not n:
        return {"status": "blocked", "reason": "No eligible post-embargo out-of-sample launches"}
    base_rate = target_n / n if n else None
    high_rate = high_target_n / high_n if high_n else None
    low_rate = low_target_n / low_n if low_n else None
    risk_ratio = (
        high_rate / low_rate if high_rate is not None and low_rate and low_rate > 0 else None
    )
    population = db.execute(
        """
        SELECT COUNT(*) AS total,
               COUNT(*) FILTER (WHERE quote_asset='sol' AND mayhem=0 AND decoder_complete=1) AS eligible_universe,
               COUNT(*) FILTER (WHERE quote_asset='sol' AND mayhem=0 AND decoder_complete=1
                                  AND f10_age BETWEEN 0 AND 10
                                  AND f10_insider_share IS NOT NULL) AS sampled_features
        FROM read_parquet(?)
        """,
        [path],
    ).fetchone()
    return {
        "status": "evaluated_research_only",
        "source": "loopholetape/pumpfun-launches daily launch tables, CC-BY-4.0",
        "source_revision": "daed547e9a015cc6c0367946180558762b2e9690",
        "dataset_file_count": len(_inventory()["h4_loopholetape_files"]),
        "dataset_row_count": population[0],
        "eligible_solana_classic_decoder_complete_launches": population[1],
        "f10_featured_launches": population[2],
        "feature_sampling_coverage_of_eligible_universe": population[2] / population[1]
        if population[1]
        else None,
        "observed_launch_days": len(all_days),
        "training_last_day_id": split_day - 1,
        "oos_first_day_id_after_3_day_embargo": oos_start,
        "training_only_p75_insider_share_threshold": float(train_threshold),
        "oos_settled_sample_count": n,
        "oos_unique_mints": mint_count,
        "oos_utc_day_clusters": day_count,
        "target": "rug event strictly after f10 snapshot and within next 300 seconds; only resolved labels",
        "base_event_rate": base_rate,
        "high_concentration_count": high_n,
        "high_concentration_event_rate": high_rate,
        "low_concentration_count": low_n,
        "low_concentration_event_rate": low_rate,
        "risk_ratio_high_vs_low": risk_ratio,
        "high_group_precision": high_rate,
        "high_group_recall": high_target_n / target_n if target_n else None,
        "interpretation": "single-feature risk association; not a trained ML model, not a probability of profit, and not a wallet-intent finding",
        "limitations": [
            "The source reports early feature snapshots on a non-random sample; missing f10 features are not zero.",
            "The capture spans only a recent 51-day period and has documented stream gaps and unresolved rows.",
            "The dataset's rug label is a provider-defined curve-drain/developer-dump rule, not a universal maliciousness label.",
            "There are too few launch-day clusters for a stable regime-level confidence interval; this result is descriptive and requires independent forward replication.",
            "This tests short-term survival association only. It does not test token-specific sellability or executable net returns.",
        ],
    }


def _protocol_statuses(inventory: dict[str, Any]) -> dict[str, Any]:
    h1_manifest = inventory.get("h1_binance_manifest") or {}
    h1_status = (
        "available"
        if inventory.get("h1_feature_file") and h1_manifest.get("license") == "CC-BY-NC-SA-4.0"
        else "blocked_missing_or_unverified"
    )
    h3_status = (
        "available"
        if inventory.get("h3_feature_file") and inventory.get("h3_pumpfun_v2_coverage")
        else "blocked_missing_or_unverified"
    )
    h4_status = (
        "available" if inventory.get("h4_loopholetape_files") else "blocked_missing_or_unverified"
    )
    return {
        "H1_VOL_SCALED_LIQUID_MOMENTUM": {
            "data_status": h1_status,
            "license_boundary": "research-only; operational use prohibited by recorded manifest",
        },
        "H2_HEDGED_FUNDING_CARRY": {
            "data_status": "public_history_probe_required",
            "source": "Hyperliquid public Info API",
        },
        "H3_SHORT_HORIZON_ORDER_FLOW_IMBALANCE": {"data_status": h3_status},
        "H4_LAUNCH_SURVIVAL_CONCENTRATION_RISK": {"data_status": h4_status},
        "H5_ESTABLISHED_SOLANA_LIQUIDITY_SHOCK_REVERSION": {
            "data_status": "blocked_missing_pool_level_historical_liquidity",
            "available_proxy_rejected": "Pumpfun bonding-curve reserves, sparse current candles, and a single-day trade sample are not a multi-regime established-token pool-liquidity history.",
        },
    }


async def run() -> dict[str, Any]:
    if os.environ.get("LIVE_TRADING_ENABLED", "false").strip().lower() == "true":
        raise RuntimeError("Research runner refuses to start while LIVE_TRADING_ENABLED=true")
    if RESULT_FILE.exists():
        existing = json.loads(RESULT_FILE.read_text(encoding="utf-8"))
        raise RuntimeError(
            f"This registered holdout was already evaluated at {existing.get('completed_at_utc')}; refusing duplicate evaluation"
        )
    if RUN_MARKER.exists():
        raise RuntimeError(
            "A prior research attempt marker exists; inspect it before any rerun to avoid repeating an incomplete holdout"
        )
    inventory = _inventory()
    protocol_record = register_protocol(inventory)
    _write_json_atomic(
        RUN_MARKER,
        {
            "started_at_utc": datetime.now(UTC).isoformat(),
            "protocol_sha256": protocol_record["protocol_sha256"],
            "status": "in_progress",
            "note": "A second execution is blocked to prevent duplicate holdout evaluation.",
        },
    )
    db = _db()
    try:
        outcomes: dict[str, Any] = {}
        try:
            outcomes["H1_VOL_SCALED_LIQUID_MOMENTUM"] = evaluate_h1(db)
        except Exception as exc:  # report each independent hypothesis without hiding failures
            outcomes["H1_VOL_SCALED_LIQUID_MOMENTUM"] = {
                "status": "failed",
                "error_type": type(exc).__name__,
                "error": str(exc)[:300],
            }
        try:
            outcomes["H2_HEDGED_FUNDING_CARRY"] = await fetch_hyperliquid_funding()
        except Exception as exc:
            outcomes["H2_HEDGED_FUNDING_CARRY"] = {
                "status": "blocked_provider_error",
                "error_type": type(exc).__name__,
                "error": str(exc)[:300],
            }
        try:
            outcomes["H3_SHORT_HORIZON_ORDER_FLOW_IMBALANCE"] = evaluate_h3(db)
        except Exception as exc:
            outcomes["H3_SHORT_HORIZON_ORDER_FLOW_IMBALANCE"] = {
                "status": "failed",
                "error_type": type(exc).__name__,
                "error": str(exc)[:300],
            }
        try:
            outcomes["H4_LAUNCH_SURVIVAL_CONCENTRATION_RISK"] = evaluate_h4(db)
        except Exception as exc:
            outcomes["H4_LAUNCH_SURVIVAL_CONCENTRATION_RISK"] = {
                "status": "failed",
                "error_type": type(exc).__name__,
                "error": str(exc)[:300],
            }
        outcomes["H5_ESTABLISHED_SOLANA_LIQUIDITY_SHOCK_REVERSION"] = {
            "status": "blocked_missing_point_in_time_pool_liquidity_history",
            "inventory_finding": inventory.get("h5_pool_liquidity_source"),
            "reason": "No suitable established-Solana-token pool depth/liquidity path with multi-regime historical coverage exists in the inspected free local datasets; proxying from candle marks would violate the protocol.",
        }
    finally:
        db.close()
    result = {
        "report_version": "haise_quant_upgrade_results_v1",
        "completed_at_utc": datetime.now(UTC).isoformat(),
        "protocol_sha256": protocol_record["protocol_sha256"],
        "live_trading_enabled": False,
        "execution_mode": "offline research and public read-only data only",
        "database_accessed": False,
        "wallet_keys_used": False,
        "portfolio_ledgers_modified": False,
        "resource_limits": {
            "duckdb_memory_limit": "768MB",
            "duckdb_threads": 2,
            "model_training": "not performed",
        },
        "preregistered_protocol": str(PROTOCOL_FILE.relative_to(ROOT)),
        "protocol_statuses": _protocol_statuses(inventory),
        "data_inventory": inventory,
        "hypotheses": outcomes,
        "cross_study_conclusion": "No hypothesis is qualified for deployment or strict paper-order eligibility by this exploratory evaluation. H1 is license-restricted; H2 lacks two-leg cost/basis evidence; H3 is mark-only with short-regime coverage; H4 is a conditional short-horizon risk association; H5 lacks the required liquidity data.",
    }
    _write_json_atomic(RESULT_FILE, result)
    _write_json_atomic(
        RUN_MARKER,
        {
            "started_at_utc": json.loads(RUN_MARKER.read_text(encoding="utf-8")).get(
                "started_at_utc"
            ),
            "completed_at_utc": result["completed_at_utc"],
            "protocol_sha256": result["protocol_sha256"],
            "status": "complete",
        },
    )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--funding-only",
        action="store_true",
        help="fetch the documented public funding history without rerunning any holdout study",
    )
    args = parser.parse_args(argv)
    try:
        if args.funding_only:
            if os.environ.get("LIVE_TRADING_ENABLED", "false").strip().lower() == "true":
                raise RuntimeError(
                    "Research runner refuses to start while LIVE_TRADING_ENABLED=true"
                )
            result = asyncio.run(fetch_hyperliquid_funding())
        else:
            result = asyncio.run(run())
    except Exception as exc:
        print(f"research_run_failed={type(exc).__name__}: {str(exc)[:300]}")
        return 1
    if args.funding_only:
        print(
            json.dumps(
                {
                    "status": result["status"],
                    "coverage_report_file": result["coverage_report_file"],
                    "query_window_count_per_coin": result["query_window_count_per_coin"],
                    "request_count": result["request_count"],
                    "per_coin": result["per_coin"],
                    "live_trading_enabled": False,
                },
                indent=2,
            )
        )
        return 0
    print(
        json.dumps(
            {
                "completed_at_utc": result["completed_at_utc"],
                "protocol_sha256": result["protocol_sha256"],
                "result_file": str(RESULT_FILE.relative_to(ROOT)),
                "hypothesis_statuses": {
                    key: value.get("status") for key, value in result["hypotheses"].items()
                },
                "live_trading_enabled": result["live_trading_enabled"],
                "database_accessed": result["database_accessed"],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
