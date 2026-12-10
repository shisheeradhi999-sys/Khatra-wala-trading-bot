from datetime import UTC, datetime

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from haise_hunter.config import Settings
from haise_hunter.http_policy import ReadOnlyJsonGetPolicy
from haise_hunter.models import Base, ShadowResearchEpisode
from haise_hunter.providers import WSOL_MINT, JupiterQuoteClient
from haise_hunter.quote_paper import assess_quote_round_trip


def _quote(*, amount: int, output: int) -> dict:
    return {"inAmount": str(amount), "outAmount": str(output), "router": "metis", "feeBps": 10}


def test_quote_round_trip_accounts_for_network_costs_without_claiming_a_fill() -> None:
    estimate = assess_quote_round_trip(
        {
            "status": "two_routes_quoted",
            "quote_observed_at": "2026-11-28T10:00:00+00:00",
            "mint": "11111111111111111111111111111111",
            "notional_sol": 0.025,
            "buy": _quote(amount=25_000_000, output=1_000_000),
            "sell": _quote(amount=1_000_000, output=24_950_000),
            "sell_route_available": True,
        },
        estimated_network_fee_per_side_sol=0.000005,
        priority_fee_per_side_sol=0.000002,
    )
    assert estimate["status"] == "quote_cost_estimate"
    assert estimate["gross_quote_return_fraction"] == pytest.approx(-0.002)
    assert estimate["network_and_priority_fee_assumption_sol"] == pytest.approx(0.000014)
    assert estimate["estimated_quote_net_return_fraction"] < estimate["gross_quote_return_fraction"]
    assert estimate["sellability_verified"] is False
    assert estimate["position_opened"] is False
    assert estimate["platform_fees_handled_by_quote_output"] is True


def test_quote_assessment_rejects_nonreconciled_or_unavailable_sell_amounts() -> None:
    mismatch = assess_quote_round_trip(
        {
            "notional_sol": 0.025,
            "buy": _quote(amount=25_000_000, output=1_000_000),
            "sell": _quote(amount=999_000, output=24_000_000),
            "sell_route_available": True,
        },
        estimated_network_fee_per_side_sol=0.000005,
    )
    missing = assess_quote_round_trip(
        {"notional_sol": 0.025, "sell_route_available": False},
        estimated_network_fee_per_side_sol=0.000005,
    )
    assert mismatch["reason"] == "quote_amounts_do_not_reconcile"
    assert missing["reason"] == "two_sided_route_not_observed"
    assert mismatch["sellability_verified"] is False


@pytest.mark.asyncio
async def test_jupiter_size_quote_uses_documented_keyless_v2_order_without_taker_or_key() -> None:
    mint = "11111111111111111111111111111111"
    requests = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        params = dict(request.url.params)
        if params["inputMint"] == WSOL_MINT:
            body = _quote(amount=25_000_000, output=1_000_000)
        else:
            body = _quote(amount=1_000_000, output=24_950_000)
        body["transaction"] = None
        return httpx.Response(200, json=body)

    settings = Settings(
        _env_file=None,
        jupiter_api_key="must-not-be-used-in-keyless-mode",
    )
    client = JupiterQuoteClient(settings, transport=httpx.MockTransport(handler))
    client.keyless_policy = ReadOnlyJsonGetPolicy(min_interval_s=0, cache_ttl_s=0, attempts=1)

    result = await client.round_trip_for_size(mint, 0.025, keyless=True)

    assert result["status"] == "two_routes_quoted"
    assert len(requests) == 2
    assert all(request.url.path == "/swap/v2/order" for request in requests)
    assert all("taker" not in request.url.params for request in requests)
    assert all("x-api-key" not in request.headers for request in requests)
    assert result["sellability_verified"] is False


@pytest.mark.asyncio
async def test_fresh_signal_quote_assessment_persists_without_opening_a_position(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    database = create_async_engine(
        f"sqlite+aiosqlite:///{(tmp_path / 'quote-research.db').as_posix()}"
    )
    async with database.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(database, expire_on_commit=False)
    monkeypatch.setattr(api, "SessionFactory", factory)
    monkeypatch.setattr(
        api,
        "settings",
        Settings(
            _env_file=None,
            max_position_sol=0.05,
            max_market_data_age_s=60,
            estimated_network_fee_sol=0.000005,
            trade_priority_fee_sol=0,
        ),
    )
    now = datetime.now(UTC)
    mint = "11111111111111111111111111111111"
    async with factory() as session:
        session.add(
            ShadowResearchEpisode(
                fingerprint="fresh-quote-signal",
                mint=mint,
                strategy_id="test_strategy",
                episode_kind="strategy_signal",
                observation_mode="forward_live",
                discovered_at=now,
                signal_at=now,
                strategy_signal=True,
                strict_entry_eligible=False,
                strict_blockers=["strict risk evidence unavailable"],
                features={"strategy_evaluation": {"strategy_id": "test_strategy"}},
            )
        )
        await session.commit()

    class QuoteClient:
        async def round_trip_for_size(self, token_mint, amount_sol, *, keyless):
            assert token_mint == mint
            assert amount_sol == 0.025
            assert keyless is True
            return {
                "status": "two_routes_quoted",
                "quote_observed_at": datetime.now(UTC).isoformat(),
                "mint": mint,
                "notional_sol": amount_sol,
                "buy": _quote(amount=25_000_000, output=1_000_000),
                "sell": _quote(amount=1_000_000, output=24_950_000),
                "sell_route_available": True,
                "sellability_verified": False,
            }

    result = await api.quote_paper_research_once(quote_client=QuoteClient(), now=now)
    async with factory() as session:
        episode = await session.scalar(
            select(ShadowResearchEpisode).where(
                ShadowResearchEpisode.fingerprint == "fresh-quote-signal"
            )
        )
    assert result["status"] == "quote_cost_estimate"
    assessment = episode.features["jupiter_quote_paper_assessment"]
    assert assessment["mode"] == "read_only_quote_research_not_a_position"
    assert assessment["sellability_verified"] is False
    assert assessment["estimated_quote_net_return_fraction"] < 0

    async with factory() as session:
        session.add(
            ShadowResearchEpisode(
                fingerprint="http-error-quote-signal",
                mint=mint,
                strategy_id="test_strategy",
                episode_kind="strategy_signal",
                observation_mode="forward_live",
                discovered_at=now,
                signal_at=now,
                strategy_signal=True,
                features={"strategy_evaluation": {"strategy_id": "test_strategy"}},
            )
        )
        await session.commit()

    class RejectedQuoteClient:
        async def round_trip_for_size(self, _token_mint, _amount_sol, *, keyless):
            assert keyless is True
            request = httpx.Request("GET", "https://api.jup.ag/swap/v2/order")
            response = httpx.Response(
                400, request=request, json={"private_detail": "must not persist"}
            )
            raise httpx.HTTPStatusError(
                "provider rejected quote", request=request, response=response
            )

    rejected = await api.quote_paper_research_once(quote_client=RejectedQuoteClient(), now=now)
    async with factory() as session:
        rejected_episode = await session.scalar(
            select(ShadowResearchEpisode).where(
                ShadowResearchEpisode.fingerprint == "http-error-quote-signal"
            )
        )
    rejected_assessment = rejected_episode.features["jupiter_quote_paper_assessment"]
    assert rejected["status"] == "unavailable"
    assert rejected_assessment["reason"] == "quote_provider_http_status"
    assert rejected_assessment["provider_http_status"] == 400
    assert "private_detail" not in str(rejected_assessment)
    assert rejected_assessment["sellability_verified"] is False
    await database.dispose()
