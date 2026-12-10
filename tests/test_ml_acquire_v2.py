import pytest

from tools.ml_acquire_v2 import acquire, select_shards


def _file(path, size=1024, digest="a" * 64):
    return {"path": path, "size": size, "lfs": {"oid": digest}}


def test_v2_selection_is_date_bounded_and_only_uses_verified_topics():
    listing = [
        _file("folder/create_20261001T032622.parquet"),
        _file("folder/trade_20261008T033005.parquet"),
        _file("folder/swap_20261002T000000.parquet"),
        _file("folder/trade_20261009T000000.parquet"),
        {"path": "folder/create_20261002T000000.parquet", "size": 8},
        _file("folder/create_20260930T230000.parquet"),
    ]

    selected = select_shards(listing, "20261001", "20261008")

    assert [item["kind"] for item in selected] == ["create", "trade"]
    assert all(item["sha256"] == "a" * 64 for item in selected)


def test_v2_selection_rejects_invalid_date_range():
    with pytest.raises(ValueError):
        acquire("20261002", "20261001", dry_run=True)
