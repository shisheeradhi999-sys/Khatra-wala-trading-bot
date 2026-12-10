import io
import zipfile
from datetime import date, timedelta

import polars as pl
import pytest

from tools.acquire_binance_vision_daily import (
    _archive_row_count,
    _month_pairs,
    _parse_checksum,
    _tasks,
    _timestamp_ms,
)
from tools.ml_binance_market_research import _features_and_labels


def test_checksum_parser_requires_matching_name_and_sha256():
    digest = "a" * 64
    assert _parse_checksum(f"{digest} sample.zip\n".encode(), "sample.zip") == digest
    with pytest.raises(ValueError):
        _parse_checksum(f"{digest} other.zip\n".encode(), "sample.zip")
    with pytest.raises(ValueError):
        _parse_checksum(b"not-a-sha256 sample.zip", "sample.zip")


def test_spot_archive_timestamp_handles_millisecond_and_microsecond_epochs():
    assert _timestamp_ms(1_600_000_000_000) == 1_600_000_000_000
    assert _timestamp_ms(1_735_689_600_000_000) == 1_735_689_600_000


def test_month_range_and_sol_coverage_start_at_first_verified_archive():
    assert _month_pairs(date(2020, 3, 1)) == [(2020, 1), (2020, 2), (2020, 3)]
    tasks = _tasks(date(2020, 10, 1))
    assert ("BTCUSDT", 2020, 1) in tasks
    assert ("ETHUSDT", 2020, 1) in tasks
    assert ("SOLUSDT", 2020, 8) in tasks
    assert ("SOLUSDT", 2020, 7) not in tasks


def test_archive_validation_counts_headerless_rows_and_converts_microseconds():
    rows = [
        [
            "1735689600000000",
            "1",
            "2",
            "0.5",
            "1.5",
            "10",
            "1735775999999999",
            "15",
            "3",
            "5",
            "7",
            "0",
        ],
        [
            "1735776000000000",
            "1.5",
            "2.2",
            "1",
            "2",
            "11",
            "1735862399999999",
            "20",
            "4",
            "5",
            "8",
            "0",
        ],
    ]
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("BTCUSDT-1d-2025-01.csv", "\n".join(",".join(row) for row in rows) + "\n")
    count, first_ms, last_ms = _archive_row_count(output.getvalue(), "BTCUSDT-1d-2025-01.csv")
    assert count == 2
    assert first_ms == 1_735_689_600_000
    assert last_ms == 1_735_862_399_999


def test_archive_validation_rejects_malformed_row_width():
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("BTCUSDT-1d-2025-01.csv", "1,2,3\n")
    with pytest.raises(ValueError, match="schema"):
        _archive_row_count(output.getvalue(), "BTCUSDT-1d-2025-01.csv")


def test_daily_market_features_are_point_in_time_and_future_changes_only_label():
    records = []
    start = date(2020, 1, 1)
    for symbol, scale in (("BTCUSDT", 1.0), ("ETHUSDT", 0.05), ("SOLUSDT", 0.002)):
        for day in range(60):
            close = scale * (100 + day)
            records.append(
                {
                    "symbol": symbol,
                    "date": start + timedelta(days=day),
                    "open": close * 0.99,
                    "high": close * 1.01,
                    "low": close * 0.98,
                    "close": close,
                    "volume": 1000.0,
                    "quote_volume": 10000.0,
                    "trade_count": 100,
                    "taker_buy_base_volume": 500.0,
                    "taker_buy_quote_volume": 5000.0,
                    "source_archive": "fixture-only",
                }
            )
    baseline = _features_and_labels(records)
    decision_day = start + timedelta(days=40)
    original = baseline.filter(
        (pl.col("symbol") == "BTCUSDT") & (pl.col("date") == decision_day)
    ).row(0, named=True)
    altered = [dict(row) for row in records]
    target = next(
        row
        for row in altered
        if row["symbol"] == "BTCUSDT" and row["date"] == decision_day + timedelta(days=1)
    )
    target["close"] *= 0.7
    changed = _features_and_labels(altered)
    revised = changed.filter(
        (pl.col("symbol") == "BTCUSDT") & (pl.col("date") == decision_day)
    ).row(0, named=True)
    assert original["ret_1d"] == revised["ret_1d"]
    assert original["btc_ret_1d"] == revised["btc_ret_1d"]
    assert original["next_day_net_return_20bps"] != revised["next_day_net_return_20bps"]
