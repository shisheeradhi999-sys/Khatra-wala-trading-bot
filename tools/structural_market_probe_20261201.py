"""Bounded read-only structural-market snapshot research; never creates orders."""

from __future__ import annotations

import asyncio
import base64
import json
import struct
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs/research_reports/structural_20261201"
SOL = "So11111111111111111111111111111111111111112"
MINTS = {
    "USDC": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "USDT": "Es9vMFrzaCERmJfrF4H2FYD4kCoNkY11McCe8BenwNYB",
    "JitoSOL": "J1toso1uCk3RLmjorhTtrVwY9HJ7X8V9yYac6Y7kGCPn",
    "BONK": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
}
RAY = "https://transaction-v1.raydium.io/compute/swap-base-in"
JUP = "https://api.jup.ag/swap/v2/order"
BINANCE = "https://data-api.binance.vision/api/v3"
RPC = "https://solana-rpc.publicnode.com"
NETWORK_SOL = 0.000028528
PRIORITY_STRESS_SOL = 0.00005
JITO_POOL = "Jito4APyf642JPZPx3hGc6WWJ8zPKtRbRs4P815Awbb"
JITO_MINT = MINTS["JitoSOL"]
ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def now() -> str:
    return datetime.now(UTC).isoformat()


def b58decode(value: str) -> bytes:
    number = 0
    for char in value:
        number = number * 58 + ALPHABET.index(char)
    payload = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    return b"\0" * (len(value) - len(value.lstrip("1"))) + payload


def b58encode(value: bytes) -> str:
    number = int.from_bytes(value, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = ALPHABET[remainder] + encoded
    return "1" * (len(value) - len(value.lstrip(b"\0"))) + (
        encoded or ("" if value.strip(b"\0") == b"" else "")
    )


async def request_json(
    client: httpx.AsyncClient, method: str, url: str, **kwargs: Any
) -> tuple[Any, int, float, str | None]:
    started = time.perf_counter()
    try:
        response = await client.request(method, url, **kwargs)
        elapsed = (time.perf_counter() - started) * 1000
        if response.status_code >= 400:
            return None, response.status_code, elapsed, f"http_{response.status_code}"
        try:
            return response.json(), response.status_code, elapsed, None
        except ValueError:
            return None, response.status_code, elapsed, "invalid_json"
    except httpx.TimeoutException:
        return None, 0, (time.perf_counter() - started) * 1000, "timeout"
    except httpx.HTTPError as exc:
        return None, 0, (time.perf_counter() - started) * 1000, type(exc).__name__


async def rpc(
    client: httpx.AsyncClient, method: str, params: list[Any]
) -> tuple[Any, dict[str, Any]]:
    body, status, ms, error = await request_json(
        client,
        "POST",
        RPC,
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
    )
    meta = {"http_status": status, "latency_ms": round(ms, 2), "error": error}
    return (body.get("result") if isinstance(body, dict) else None), meta


async def token_decimals(client: httpx.AsyncClient) -> tuple[dict[str, int], list[dict[str, Any]]]:
    decimals = {"SOL": 9}
    checks = []
    for symbol, mint in MINTS.items():
        result, meta = await rpc(client, "getTokenSupply", [mint, {"commitment": "confirmed"}])
        value = (result or {}).get("value") if isinstance(result, dict) else None
        if isinstance(value, dict) and isinstance(value.get("decimals"), int):
            decimals[symbol] = value["decimals"]
            checks.append(
                {
                    "symbol": symbol,
                    "mint": mint,
                    "decimals": value["decimals"],
                    "raw_supply_available": bool(value.get("amount")),
                    **meta,
                }
            )
        else:
            checks.append({"symbol": symbol, "mint": mint, "decimals": None, **meta})
    return decimals, checks


async def quote(
    client: httpx.AsyncClient,
    gate: dict[str, float],
    provider: str,
    mint_in: str,
    mint_out: str,
    amount: int,
) -> dict[str, Any]:
    if provider == "jupiter":
        elapsed_since = time.monotonic() - gate.get("last_jupiter", 0)
        if elapsed_since < 2.1:
            await asyncio.sleep(2.1 - elapsed_since)
        url = JUP
        params = {"inputMint": mint_in, "outputMint": mint_out, "amount": str(amount)}
    else:
        url = RAY
        params = {
            "inputMint": mint_in,
            "outputMint": mint_out,
            "amount": str(amount),
            "slippageBps": 50,
            "txVersion": "V0",
        }
    payload, status, ms, error = await request_json(client, "GET", url, params=params)
    if provider == "jupiter":
        gate["last_jupiter"] = time.monotonic()
    root = payload if isinstance(payload, dict) else {}
    if provider == "jupiter":
        output = root.get("outAmount")
        route = root.get("routePlan") or []
        info = {
            "router": root.get("router"),
            "route_labels": [
                x.get("swapInfo", {}).get("label") for x in route if isinstance(x, dict)
            ],
            "fee_bps": root.get("feeBps"),
            "price_impact": root.get("priceImpact"),
            "context_slot": root.get("contextSlot"),
        }
        success = output is not None and str(output).isdigit() and int(output) > 0
    else:
        data = root.get("data") if isinstance(root.get("data"), dict) else {}
        output = data.get("outputAmount")
        route = data.get("routePlan") or []
        info = {
            "price_impact_pct": data.get("priceImpactPct"),
            "route_fees": [
                {"amount": x.get("feeAmount"), "mint": x.get("feeMint")}
                for x in route
                if isinstance(x, dict)
            ],
            "pool_ids": [x.get("poolId") for x in route if isinstance(x, dict)],
        }
        success = (
            root.get("success") is True
            and output is not None
            and str(output).isdigit()
            and int(output) > 0
        )
    return {
        "provider": provider,
        "observed_at": now(),
        "http_status": status,
        "latency_ms": round(ms, 2),
        "status": "quoted" if success else "unavailable",
        "error": error or (None if success else "no_route_or_invalid_response"),
        "mint_in": mint_in,
        "mint_out": mint_out,
        "amount_in_raw": str(amount),
        "amount_out_raw": str(output) if success else None,
        "quote_id_present": bool(root.get("id")),
        "details": info,
    }


def amount_raw(units: float, decimals: int) -> int:
    return int(round(units * 10**decimals))


def return_record(
    start_raw: int,
    end_raw: int | None,
    unit_decimals: int,
    tx_count: int,
    adverse_bps_per_leg: int = 0,
) -> dict[str, Any]:
    if not end_raw or start_raw <= 0:
        return {"status": "unavailable"}
    start = start_raw / 10**unit_decimals
    end = end_raw / 10**unit_decimals
    gross = end / start - 1
    adverse_fraction = 2 * adverse_bps_per_leg / 10_000
    fee = tx_count * NETWORK_SOL
    priority = tx_count * PRIORITY_STRESS_SOL
    return {
        "status": "quote_estimate",
        "gross_quote_return_fraction": gross,
        "after_network_base_fraction": (end - fee) / start - 1,
        "after_network_and_priority_stress_fraction": (end - fee - priority) / start - 1,
        "after_network_priority_and_adverse_repricing_fraction": (
            end - fee - priority - start * adverse_fraction
        )
        / start
        - 1,
        "adverse_repricing_bps_per_leg": adverse_bps_per_leg,
        "assumed_separate_transactions": tx_count,
        "network_fee_assumption_sol": fee,
        "priority_fee_stress_sol": priority,
        "sellability_or_execution_verified": False,
    }


async def dex_round_trip(
    client: httpx.AsyncClient,
    gate: dict[str, float],
    provider: str,
    start_mint: str,
    mid_mint: str,
    start_raw: int,
) -> dict[str, Any]:
    first = await quote(client, gate, provider, start_mint, mid_mint, start_raw)
    if first["status"] != "quoted":
        return {"buy": first, "sell": None, "result": {"status": "unavailable"}}
    second = await quote(client, gate, provider, mid_mint, start_mint, int(first["amount_out_raw"]))
    return {
        "buy": first,
        "sell": second,
        "result": return_record(
            start_raw, int(second["amount_out_raw"]) if second["status"] == "quoted" else None, 9, 2
        ),
    }


async def cross_venue(
    client: httpx.AsyncClient,
    gate: dict[str, float],
    asset: str,
    size_sol: float,
    decimals: dict[str, int],
) -> dict[str, Any]:
    mint = MINTS[asset]
    start = amount_raw(size_sol, 9)
    buys = {p: await quote(client, gate, p, SOL, mint, start) for p in ("jupiter", "raydium")}
    sells: dict[str, dict[str, Any] | None] = {"jupiter": None, "raydium": None}
    cross: dict[str, dict[str, Any] | None] = {"jupiter": None, "raydium": None}
    for buyer in ("jupiter", "raydium"):
        bought = buys[buyer]
        if bought["status"] != "quoted":
            continue
        token_amount = int(bought["amount_out_raw"])
        own = await quote(client, gate, buyer, mint, SOL, token_amount)
        other = "raydium" if buyer == "jupiter" else "jupiter"
        other_quote = await quote(client, gate, other, mint, SOL, token_amount)
        sells[buyer] = own
        cross[buyer] = other_quote

    def summary(buyer: str, output: dict[str, Any] | None, tx_count: int) -> dict[str, Any]:
        result = return_record(
            start,
            int(output["amount_out_raw"]) if output and output["status"] == "quoted" else None,
            9,
            tx_count,
        )
        if result.get("status") == "quote_estimate":
            result["after_50bp_each_leg_stress_fraction"] = (
                int(output["amount_out_raw"]) / 1e9
                - size_sol
                - tx_count * (NETWORK_SOL + PRIORITY_STRESS_SOL)
            ) / size_sol - 0.01
            result["after_100bp_each_leg_stress_fraction"] = (
                int(output["amount_out_raw"]) / 1e9
                - size_sol
                - tx_count * (NETWORK_SOL + PRIORITY_STRESS_SOL)
            ) / size_sol - 0.02
        return result

    return {
        "asset": asset,
        "size_sol": size_sol,
        "buy_quotes": buys,
        "same_venue_sell_quotes": sells,
        "cross_venue_sell_quotes": cross,
        "same_venue_round_trips": {p: summary(p, sells[p], 2) for p in sells},
        "cross_venue_cycles": {p: summary(p, cross[p], 2) for p in cross},
        "cross_venue_interpretation": "Same-chain quote cycle estimate; the quotes are sequential, may share underlying pools, and were not composed, simulated, or executed. The cross-venue result is only indicative.",
    }


async def stable_pair(
    client: httpx.AsyncClient, gate: dict[str, float], decimals: dict[str, int], amount_usd: float
) -> dict[str, Any]:
    start = amount_raw(amount_usd, decimals.get("USDC", 6))
    by_provider = {}
    for provider in ("jupiter", "raydium"):
        by_provider[provider] = await dex_round_trip(
            client, gate, provider, MINTS["USDC"], MINTS["USDT"], start
        )
        by_provider[provider]["result"] = return_record(
            start,
            int(by_provider[provider]["sell"]["amount_out_raw"])
            if by_provider[provider].get("sell")
            and by_provider[provider]["sell"]["status"] == "quoted"
            else None,
            decimals.get("USDC", 6),
            2,
        )
    return {"amount_usdc": amount_usd, "quotes": by_provider}


async def dex_triangle(
    client: httpx.AsyncClient, gate: dict[str, float], provider: str
) -> dict[str, Any]:
    start = 1_000_000_000
    q1 = await quote(client, gate, provider, SOL, MINTS["USDC"], start)
    q2 = (
        await quote(client, gate, provider, MINTS["USDC"], MINTS["USDT"], int(q1["amount_out_raw"]))
        if q1["status"] == "quoted"
        else None
    )
    q3 = (
        await quote(client, gate, provider, MINTS["USDT"], SOL, int(q2["amount_out_raw"]))
        if q2 and q2["status"] == "quoted"
        else None
    )
    result = return_record(
        start, int(q3["amount_out_raw"]) if q3 and q3["status"] == "quoted" else None, 9, 3
    )
    return {"provider": provider, "legs": [q1, q2, q3], "result": result}


async def binance_book(client: httpx.AsyncClient, symbol: str) -> dict[str, Any]:
    payload, status, ms, error = await request_json(
        client, "GET", f"{BINANCE}/depth", params={"symbol": symbol, "limit": 1000}
    )
    if not isinstance(payload, dict) or not isinstance(payload.get("bids"), list):
        return {
            "symbol": symbol,
            "status": "unavailable",
            "http_status": status,
            "latency_ms": round(ms, 2),
            "error": error or "no_orderbook",
        }
    bids = [[float(x[0]), float(x[1])] for x in payload["bids"] if len(x) == 2]
    asks = [[float(x[0]), float(x[1])] for x in payload["asks"] if len(x) == 2]
    bid_notional = sum(p * q for p, q in bids[:5])
    ask_notional = sum(p * q for p, q in asks[:5])
    top_bid = bids[0][0] if bids else None
    top_ask = asks[0][0] if asks else None
    return {
        "symbol": symbol,
        "status": "observed",
        "observed_at": now(),
        "latency_ms": round(ms, 2),
        "last_update_id": payload.get("lastUpdateId"),
        "best_bid": top_bid,
        "best_ask": top_ask,
        "spread_bps": (top_ask - top_bid) / ((top_ask + top_bid) / 2) * 10_000
        if top_bid and top_ask
        else None,
        "top5_bid_quote_depth": bid_notional,
        "top5_ask_quote_depth": ask_notional,
        "top5_quote_imbalance": (bid_notional - ask_notional) / (bid_notional + ask_notional)
        if bid_notional + ask_notional
        else None,
        "bid_levels": bids,
        "ask_levels": asks,
        "http_status": status,
        "error": error,
    }


def sell_base(book: dict[str, Any], amount: float, fee_bps: float) -> dict[str, Any]:
    remaining, quote_out = amount, 0.0
    for price, quantity in book.get("bid_levels", []):
        fill = min(remaining, quantity)
        quote_out += fill * price
        remaining -= fill
        if remaining <= 1e-12:
            break
    filled = amount - remaining
    return {
        "requested_base": amount,
        "filled_base": filled,
        "unfilled_base": remaining,
        "gross_quote": quote_out,
        "net_quote": quote_out * (1 - fee_bps / 10_000),
        "taker_fee_bps_assumed": fee_bps,
        "complete": remaining <= max(amount * 1e-8, 1e-12),
    }


def buy_base_with_quote(
    book: dict[str, Any], quote_budget: float, fee_bps: float
) -> dict[str, Any]:
    remaining, base_out, spent = quote_budget, 0.0, 0.0
    for price, quantity in book.get("ask_levels", []):
        capacity = price * quantity
        spend = min(remaining, capacity)
        base_out += spend / price
        spent += spend
        remaining -= spend
        if remaining <= 1e-10:
            break
    return {
        "requested_quote": quote_budget,
        "spent_quote": spent,
        "unspent_quote": remaining,
        "gross_base": base_out,
        "net_base": base_out * (1 - fee_bps / 10_000),
        "taker_fee_bps_assumed": fee_bps,
        "complete": remaining <= max(quote_budget * 1e-8, 1e-10),
    }


async def pool_rate(client: httpx.AsyncClient) -> dict[str, Any]:
    result, pool_meta = await rpc(
        client, "getAccountInfo", [JITO_POOL, {"encoding": "base64", "commitment": "confirmed"}]
    )
    epoch, epoch_meta = await rpc(client, "getEpochInfo", [{"commitment": "confirmed"}])
    value = (result or {}).get("value") if isinstance(result, dict) else None
    try:
        raw = base64.b64decode(value["data"][0], validate=True)
        owner = value.get("owner")
        pool_mint = b58encode(raw[162:194])
        total, supply, last_update = struct.unpack_from("<QQQ", raw, 258)
        current_epoch = epoch.get("epoch") if isinstance(epoch, dict) else None
        fresh_epoch = isinstance(current_epoch, int) and last_update == current_epoch
        return {
            "status": "observed"
            if owner == "SPoo1Ku8WFXoNDMHPsrGSTSG1Y47rzgn41SLUNakuHy"
            and pool_mint == JITO_MINT
            and supply > 0
            else "validation_failed",
            "owner_matches_official_spl_stake_pool_program": owner
            == "SPoo1Ku8WFXoNDMHPsrGSTSG1Y47rzgn41SLUNakuHy",
            "pool_mint_matches_official_jitosol": pool_mint == JITO_MINT,
            "total_lamports": total,
            "pool_token_supply_raw": supply,
            "jitosol_decimals": 9,
            "sol_per_jitosol": total / supply if supply else None,
            "last_update_epoch": last_update,
            "current_epoch": current_epoch,
            "pool_state_current_epoch": fresh_epoch,
            "quote_observed_at": now(),
            "rpc_account": pool_meta,
            "rpc_epoch": epoch_meta,
            "basis": "SPL Stake Pool Borsh fields total_lamports / pool_token_supply; layout cross-checked with SPL state docs and Jito SDK example.",
        }
    except (TypeError, ValueError, KeyError, IndexError, struct.error):
        return {
            "status": "unavailable",
            "rpc_account": pool_meta,
            "rpc_epoch": epoch_meta,
            "reason": "account_fetch_or_layout_validation_failed",
        }


def jito_redemption(buy: dict[str, Any], rate: dict[str, Any], size_sol: float) -> dict[str, Any]:
    if (
        buy.get("status") != "quoted"
        or rate.get("status") != "observed"
        or not rate.get("pool_state_current_epoch")
    ):
        return {
            "status": "unavailable",
            "reason": "fresh_validated_pool_exchange_rate_and_buy_quote_required",
        }
    tokens = int(buy["amount_out_raw"]) / 1e9
    gross_sol = tokens * rate["sol_per_jitosol"]
    net_sol = gross_sol * 0.999 - 2 * NETWORK_SOL
    return {
        "status": "static_delayed_redemption_estimate",
        "buy_size_sol": size_sol,
        "jitosol_bought": tokens,
        "current_pool_exchange_rate_sol_per_jitosol": rate["sol_per_jitosol"],
        "gross_redemption_sol_before_withdraw_fee": gross_sol,
        "withdrawal_fee_fraction": 0.001,
        "network_fee_assumption_sol_for_two_step_unstake_withdraw": 2 * NETWORK_SOL,
        "estimated_sol_after_protocol_withdraw_fee_and_network": net_sol,
        "estimated_return_before_wait_risk": net_sol / size_sol - 1,
        "delay": "up to one epoch; current official documentation says roughly two days",
        "future_exchange_rate_or_market_value_known": False,
        "instant_reserve_liquidity_verified": False,
        "execution_verified": False,
    }


async def run() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    protocol = json.loads((OUT / "protocol.json").read_text(encoding="utf8"))
    if (
        protocol.get("live_trading_enabled") is not False
        or protocol.get("portfolio_database_accessed") is not False
    ):
        raise RuntimeError("Research protocol safety boundary is invalid")
    transport = httpx.AsyncClient(
        timeout=httpx.Timeout(10.0),
        headers={"User-Agent": "HAISE-Structural-ReadOnly-Research/1.0"},
    )
    decimals, decimal_checks = await token_decimals(transport)
    rate = await pool_rate(transport)
    exchanges, exchange_status, exchange_latency, exchange_error = await request_json(
        transport, "GET", f"{BINANCE}/exchangeInfo"
    )
    exchange_symbols = (
        {x.get("symbol") for x in exchanges.get("symbols", [])}
        if isinstance(exchanges, dict)
        else set()
    )
    records: list[dict[str, Any]] = []
    cex_books: list[dict[str, Any]] = []
    triangles: list[dict[str, Any]] = []
    jito_marks: list[dict[str, Any]] = []
    gate: dict[str, float] = {}
    start = time.monotonic()
    for round_id in range(1, 4):
        round_started = now()
        for asset in ("JitoSOL", "BONK"):
            for size in (0.1, 1.0):
                item = await cross_venue(transport, gate, asset, size, decimals)
                item["round"] = round_id
                item["round_started_at"] = round_started
                records.append(item)
                if asset == "JitoSOL":
                    jito_marks.append(
                        {
                            "round": round_id,
                            "size_sol": size,
                            "buy": item["buy_quotes"]["jupiter"],
                            "redemption": jito_redemption(
                                item["buy_quotes"]["jupiter"], rate, size
                            ),
                        }
                    )
        stable = []
        for amount in (10.0, 100.0):
            stable.append(await stable_pair(transport, gate, decimals, amount))
        for provider in ("jupiter", "raydium"):
            triangles.append({"round": round_id, **(await dex_triangle(transport, gate, provider))})
        books = {}
        for symbol in ("SOLUSDT", "SOLUSDC", "USDCUSDT", "BONKUSDT"):
            books[symbol] = (
                await binance_book(transport, symbol)
                if symbol in exchange_symbols
                else {"symbol": symbol, "status": "market_not_listed"}
            )
        if all(
            books.get(s, {}).get("status") == "observed" for s in ("SOLUSDT", "SOLUSDC", "USDCUSDT")
        ):
            by_name = {s: books[s] for s in ("SOLUSDT", "SOLUSDC", "USDCUSDT")}
            for size in (0.1, 1.0):
                leg1 = sell_base(by_name["SOLUSDT"], size, 10)
                leg2 = buy_base_with_quote(by_name["USDCUSDT"], leg1["net_quote"], 10)
                leg3 = buy_base_with_quote(by_name["SOLUSDC"], leg2["net_base"], 10)
                leg1_stress = sell_base(by_name["SOLUSDT"], size, 25)
                leg2_stress = buy_base_with_quote(by_name["USDCUSDT"], leg1_stress["net_quote"], 25)
                leg3_stress = buy_base_with_quote(by_name["SOLUSDC"], leg2_stress["net_base"], 25)
                fills_complete = all(x["complete"] for x in (leg1, leg2, leg3))
                stress_complete = all(
                    x["complete"] for x in (leg1_stress, leg2_stress, leg3_stress)
                )
                cex_books.append(
                    {
                        "round": round_id,
                        "cycle": "SOLUSDT sell -> USDCUSDT buy -> SOLUSDC buy",
                        "start_sol": size,
                        "taker_fee_bps_per_leg": 10,
                        "legs": [leg1, leg2, leg3],
                        "end_sol": leg3["net_base"] if fills_complete else None,
                        "net_return": leg3["net_base"] / size - 1 if fills_complete else None,
                        "stress_fee_bps_per_leg": 25,
                        "stress_end_sol": leg3_stress["net_base"] if stress_complete else None,
                        "stress_net_return": leg3_stress["net_base"] / size - 1
                        if stress_complete
                        else None,
                        "all_depth_fills_complete": fills_complete,
                        "note": "depth-taken simulated route using three separate Binance order books and unknown personal fee tier; no orders submitted",
                    }
                )
        # Retain only bounded order-book summaries rather than duplicating every depth level.
        cex_books.extend(
            {
                "round": round_id,
                "orderbook": {
                    k: {kk: vv for kk, vv in v.items() if kk not in {"bid_levels", "ask_levels"}}
                    for k, v in books.items()
                },
            }
            for _ in [0]
        )
        for item in stable:
            item["round"] = round_id
        records.extend({"round": round_id, "stablecoin_round_trip": item} for item in stable)
        if round_id < 3:
            await asyncio.sleep(3.0)
    await transport.aclose()
    result = {
        "captured_at_utc": now(),
        "duration_seconds": round(time.monotonic() - start, 2),
        "protocol": "protocol.json",
        "provider_endpoints": {
            "jupiter": JUP,
            "raydium": "https://transaction-v1.raydium.io/compute/swap-base-in",
            "binance": "https://data-api.binance.vision/api/v3",
            "rpc": RPC,
        },
        "verified_decimals": decimals,
        "token_supply_checks": decimal_checks,
        "jitosol_pool_rate": rate,
        "cross_venue_and_stable_quotes": records,
        "dex_triangles": triangles,
        "binance_depth_triangle_and_books": cex_books,
        "jitosol_delayed_redemption_scenarios": jito_marks,
        "limitations": [
            "A small snapshot run cannot estimate a stable probability of arbitrage or net expectancy.",
            "Quotes are not signed transactions, transaction simulations, or guaranteed fills; Jupiter is an aggregator and may share Raydium liquidity.",
            "Sequential legs face state changes and failed-leg exposure. No block-level atomicity or landing probability is measured.",
            "Binance balances, account fee tier, georestrictions, deposits, withdrawals, minimums and asset custody are not configured or tested.",
            "Public orderbook snapshots are not historical orderbook data and do not validate an order-imbalance signal.",
            "No long historical multi-DEX depth or quote path was found in reviewed local datasets; prior Binance data is noncommercial and excluded from operations.",
            "A JitoSOL stake-pool rate is current-state only. Delayed redemption faces future rate and liquidity uncertainty.",
        ],
        "safety": {
            "live_trading_enabled": False,
            "private_keys_used": False,
            "orders_or_transactions_submitted": False,
            "production_database_accessed": False,
            "portfolios_changed": False,
        },
    }
    path = OUT / "snapshot_results.json"
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf8")
    temp.replace(path)
    print(
        json.dumps(
            {
                "path": str(path),
                "duration_seconds": result["duration_seconds"],
                "quote_groups": len(records),
                "triangle_groups": len(triangles),
                "binance_cycles": len([x for x in cex_books if "cycle" in x]),
                "jito_rate_status": rate.get("status"),
                "jito_rate_fresh": rate.get("pool_state_current_epoch"),
            }
        )
    )


if __name__ == "__main__":
    asyncio.run(run())
