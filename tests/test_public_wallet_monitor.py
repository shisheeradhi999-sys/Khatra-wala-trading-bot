from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.models import Base, ChainEvent, TrackedWallet


@pytest.mark.asyncio
async def test_public_wallet_monitor_persists_balance_deltas_and_deduplicates(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'wallet-monitor.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    address = "11111111111111111111111111111111"
    token_mint = "21111111111111111111111111111111"
    async with factory() as session:
        session.add(TrackedWallet(address=address))
        await session.commit()

    class Rpc:
        configured = True

        def __init__(self):
            self.transaction_calls = 0

        async def call_readonly(self, method, params):
            if method == "getSignaturesForAddress":
                return [
                    {
                        "signature": "sample-public-signature",
                        "slot": 123,
                        "blockTime": int(datetime.now(UTC).timestamp()),
                        "err": None,
                    }
                ]
            self.transaction_calls += 1
            return {
                "transaction": {"message": {"accountKeys": [{"pubkey": address}]}},
                "meta": {
                    "fee": 5000,
                    "preBalances": [1000000],
                    "postBalances": [900000],
                    "preTokenBalances": [
                        {
                            "owner": address,
                            "mint": token_mint,
                            "uiTokenAmount": {"amount": "10", "decimals": 2},
                        }
                    ],
                    "postTokenBalances": [
                        {
                            "owner": address,
                            "mint": token_mint,
                            "uiTokenAmount": {"amount": "35", "decimals": 2},
                        }
                    ],
                    "err": None,
                },
            }

    rpc = Rpc()
    monkeypatch.setattr(api.engine.risk, "rpc", rpc)
    monkeypatch.setattr(api, "settings", type("WalletSettings", (), {"wallet_addresses": []})())
    api._wallet_monitor_cursor = 0

    first = await api.poll_public_wallets_once()
    second = await api.poll_public_wallets_once()

    async with factory() as session:
        event = await session.scalar(
            select(ChainEvent).where(ChainEvent.event_type == "wallet_activity")
        )
        wallet_summary = await api.wallets(session)
    assert first["persisted"] == 1
    assert second["persisted"] == 0
    assert rpc.transaction_calls == 1
    assert event.payload["trade_direction"] == "unknown"
    assert event.payload["sol_delta_lamports"] == -100000
    assert event.payload["fee_lamports"] == 5000
    assert event.payload["token_balance_deltas"] == [
        {"mint": token_mint, "raw_delta": "25", "decimals": 2, "direction": "increased"}
    ]
    assert "realized_pnl" not in event.payload
    assert wallet_summary[0]["public_rpc_activity_classification"] == {
        "sampled_events": 1,
        "verified_swap_events": 0,
        "unclassified_balance_change_events": 1,
        "realized_pnl": "unavailable_from_balance_delta_monitor",
    }
    await database.dispose()


@pytest.mark.asyncio
async def test_public_wallet_watchlist_add_is_persistent_and_read_only(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'wallet-watchlist.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    address = "11111111111111111111111111111111"
    added = []

    async def add_wallet(_self, value):
        added.append(value)

    monkeypatch.setattr(api, "crawler", type("Crawler", (), {"add_wallet": add_wallet})())
    async with factory() as session:
        result = await api.watch_public_wallet(api.WatchWalletInput(address=address), session)
        stored = await session.get(TrackedWallet, address)
    assert result["added"] is True
    assert result["monitoring"] == "bounded_read_only_solana_rpc"
    assert stored is not None
    assert added == [address]
    await database.dispose()


@pytest.mark.asyncio
async def test_creator_discovery_is_bounded_attributed_and_never_reenables_removed_wallets(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api
    from haise_hunter.models import Token

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'creator-candidates.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    now = datetime.now(UTC)
    blocked_creator = "11111111111111111111111111111111"
    creators = [
        blocked_creator,
        "21111111111111111111111111111111",
        "31111111111111111111111111111111",
        "41111111111111111111111111111111",
    ]
    async with factory() as session:
        session.add(
            TrackedWallet(
                address=blocked_creator,
                watch_enabled=False,
                removed_at=now,
                discovery_source="token_creator_observation",
            )
        )
        for index, creator in enumerate(creators):
            session.add(
                Token(
                    mint=f"{index + 5}" + "1" * 31,
                    creator=creator,
                    created_at=now,
                    source_created_at=now,
                )
            )
        await session.commit()

    discovered = await api.discover_creator_wallet_candidates(max_candidates=3)
    repeated = await api.discover_creator_wallet_candidates(max_candidates=3)
    async with factory() as session:
        rows = list((await session.execute(select(TrackedWallet))).scalars().all())
    automatic = [
        row
        for row in rows
        if row.watch_enabled and row.discovery_source == "token_creator_observation"
    ]
    removed = next(row for row in rows if row.address == blocked_creator)
    assert discovered == 3
    assert repeated == 0
    assert len(automatic) == 3
    assert removed.watch_enabled is False
    assert all(
        row.discovery_evidence["source"] == "persisted PumpPortal token launch records"
        for row in automatic
    )
    assert all(
        "not a smart-money or maliciousness finding" in row.discovery_evidence["interpretation"]
        for row in automatic
    )
    await database.dispose()


@pytest.mark.asyncio
async def test_repeat_buyer_discovery_requires_distinct_mints_and_preserves_removals(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api
    from haise_hunter.models import Token

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'repeat-buyer-candidates.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    now = datetime.now(UTC)
    observed_buyer = "11111111111111111111111111111111"
    removed_buyer = "21111111111111111111111111111111"
    async with factory() as session:
        session.add(
            TrackedWallet(
                address=removed_buyer,
                watch_enabled=False,
                removed_at=now,
                discovery_source="repeat_buyer_observation",
            )
        )
        for index, (mint_num, buyers) in enumerate(
            [
                ("5", [observed_buyer, removed_buyer]),
                ("6", [observed_buyer, removed_buyer]),
                ("7", [observed_buyer, removed_buyer]),
                ("8", [observed_buyer]),
            ]
        ):
            session.add(
                Token(
                    mint=mint_num + "1" * 31,
                    buyer_wallets=buyers,
                    last_event_at=now - timedelta(minutes=index),
                    created_at=now - timedelta(minutes=index),
                )
            )
        await session.commit()

    discovered = await api.discover_repeat_buyer_wallet_candidates(max_candidates=2)
    repeated = await api.discover_repeat_buyer_wallet_candidates(max_candidates=2)
    async with factory() as session:
        rows = list((await session.execute(select(TrackedWallet))).scalars().all())
    automatic = [row for row in rows if row.discovery_source == "repeat_buyer_observation"]
    observed = next(row for row in automatic if row.address == observed_buyer)
    removed = next(row for row in automatic if row.address == removed_buyer)
    assert discovered == 1
    assert repeated == 0
    assert observed.watch_enabled is True
    assert observed.discovery_evidence["distinct_mints_observed_in_window"] == 4
    assert "unverified" in observed.discovery_evidence["interpretation"]
    assert removed.watch_enabled is False
    await database.dispose()


@pytest.mark.asyncio
async def test_wallet_remove_disables_monitoring_but_preserves_history_and_readds() -> None:
    from haise_hunter import api

    database = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    address = "11111111111111111111111111111111"
    changes = []

    class Crawler:
        async def add_wallet(self, value):
            changes.append(("add", value))

        async def remove_wallet(self, value):
            changes.append(("remove", value))

    api_crawler = api.crawler
    api.crawler = Crawler()
    try:
        async with factory() as session:
            wallet = TrackedWallet(
                address=address,
                watch_enabled=True,
                closed_trades=[{"signature": "historical-public-signature"}],
            )
            session.add(wallet)
            session.add(
                ChainEvent(
                    fingerprint="retained-wallet-event",
                    event_type="wallet_activity",
                    signature="historical-public-signature",
                    payload={"wallet_address": address},
                )
            )
            await session.commit()
            removed = await api.unwatch_public_wallet(address, session)
            stored = await session.get(TrackedWallet, address)
            assert removed["history_preserved"] is True
            assert stored is not None and stored.watch_enabled is False
            assert stored.closed_trades == [{"signature": "historical-public-signature"}]
            assert await session.scalar(
                select(ChainEvent.id).where(ChainEvent.fingerprint == "retained-wallet-event")
            )
            readded = await api.watch_public_wallet(api.WatchWalletInput(address=address), session)
            assert readded["added"] is True
            assert stored.watch_enabled is True
            assert stored.removed_at is None
    finally:
        api.crawler = api_crawler
        await database.dispose()
    assert changes == [("remove", address), ("add", address)]
