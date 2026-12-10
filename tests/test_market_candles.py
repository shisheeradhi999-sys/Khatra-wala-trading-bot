from __future__ import annotations

import time
from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.candles import Candle
from haise_hunter.market_candles import GeckoTerminalClient
from haise_hunter.models import Base, Token, TokenObservation

POOL = "J3nxJ7jN7dMBnS2PbHvgYrpdbqn45Pdzz34DYckV3kSm"
MINT = "AyiwmjmSC3LoEgYfvRqFWccPsuRXbgTBgYyuDsAGpump"


@pytest.mark.asyncio
async def test_geckoterminal_adapter_calls_documented_read_only_ohlcv_route() -> None:
    requests: list[httpx.Request] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={"data": {"attributes": {"ohlcv_list": [[1_799_999_820, 1, 2, 0.5, 1.5, 10]]}}},
        )

    client = GeckoTerminalClient(
        transport=httpx.MockTransport(respond),
    )
    client.policy.min_interval_s = 0
    result = await client.pool_ohlcv(POOL, timeframe="1m", token_side="base", limit=100)
    assert len(requests) == 1
    assert requests[0].method == "GET"
    assert requests[0].url.path.endswith(f"/networks/solana/pools/{POOL}/ohlcv/minute")
    assert requests[0].url.params["aggregate"] == "1"
    assert requests[0].url.params["currency"] == "usd"
    assert requests[0].url.params["token"] == "base"
    assert result["source"] == "GeckoTerminal public API v2"
    assert result["timeframe"] == "1m"
    assert result["ohlcv_list"][0][0] == 1_799_999_820


@pytest.mark.asyncio
async def test_geckoterminal_adapter_rejects_unsupported_intervals_without_request() -> None:
    calls = 0

    async def respond(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={})

    client = GeckoTerminalClient(transport=httpx.MockTransport(respond))
    with pytest.raises(ValueError, match="Unsupported"):
        await client.pool_ohlcv(POOL, timeframe="5s")
    assert calls == 0


@pytest.mark.asyncio
async def test_persisted_candles_and_derived_summary_are_idempotent(tmp_path) -> None:
    from haise_hunter import api

    db = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'candles.db').as_posix()}")
    async with db.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(db, expire_on_commit=False)
    now = datetime.now(UTC)
    bars = [Candle(int(now.timestamp()) - 180, 1, 1.2, 0.9, 1.1, 10)]
    summary = {"status": "observed", "bar_count": 1, "indicators": {"rsi_14": None}}
    async with factory() as session:
        first = await api._persist_market_candles(
            session,
            mint=MINT,
            pool_address=POOL,
            timeframe="1m",
            candles=bars,
            analysis=summary,
            observed_at=now,
        )
        second = await api._persist_market_candles(
            session,
            mint=MINT,
            pool_address=POOL,
            timeframe="1m",
            candles=bars,
            analysis=summary,
            observed_at=now,
        )
        rows = (
            (await session.execute(select(TokenObservation).where(TokenObservation.mint == MINT)))
            .scalars()
            .all()
        )
    assert first == 1
    assert second == 0
    assert {row.event_type for row in rows} == {"market_candle", "technical_analysis_snapshot"}
    await db.dispose()


@pytest.mark.asyncio
async def test_technical_analysis_api_uses_real_source_contract_and_persists_snapshot(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    db = create_async_engine(f"sqlite+aiosqlite:///{(tmp_path / 'technical-api.db').as_posix()}")
    async with db.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(db, expire_on_commit=False)
    async with factory() as session:
        session.add(Token(mint=MINT, pool_address=POOL, migrated=True))
        await session.commit()

    class DexStub:
        async def token_market(self, _mint: str) -> dict:
            return {
                "pair_address": POOL,
                "dex_id": "pumpswap",
                "base_token": {"address": MINT},
                "quote_token": {"address": "So11111111111111111111111111111111111111112"},
                "liquidity_usd": 8.58,
                "observed_at": datetime.now(UTC).isoformat(),
            }

    class GeckoStub:
        async def pool_ohlcv(
            self, _pool: str, *, timeframe: str, token_side: str, limit: int
        ) -> dict:
            now = int(time.time())
            minute = now - (now % 60)
            return {
                "source": "GeckoTerminal public API v2",
                "source_url": "https://api.geckoterminal.com/docs/index.html",
                "observed_at": datetime.now(UTC).isoformat(),
                "timeframe": timeframe,
                "currency": "usd",
                "token_side": token_side,
                "ohlcv_list": [
                    [minute - 120, 1, 1.2, 0.9, 1.1, 10],
                    [minute - 60, 1.1, 1.4, 1.0, 1.3, 12],
                ],
            }

    monkeypatch.setattr(api, "dexscreener_client", DexStub())
    monkeypatch.setattr(api, "geckoterminal_client", GeckoStub())
    async with factory() as session:
        result = await api.token_technical_analysis(
            MINT, timeframe="1m", limit=100, session=session
        )
        observations = (
            (await session.execute(select(TokenObservation).where(TokenObservation.mint == MINT)))
            .scalars()
            .all()
        )
    assert result["bar_count"] == 2
    assert result["token_side"] == "base"
    assert result["liquidity_is_not_sellability_proof"] is True
    assert result["analysis"]["indicators"]["rsi_14"] is None
    assert result["new_candles_persisted"] == 2
    assert sum(row.event_type == "market_candle" for row in observations) == 2
    await db.dispose()
