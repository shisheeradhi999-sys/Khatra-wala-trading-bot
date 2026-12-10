"""One-time corrected BONK quote snapshot; quote-only, no transactions."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs/research_reports/structural_20261201"
SOL = "So11111111111111111111111111111111111111112"
BONK = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"
JUP = "https://api.jup.ag/swap/v2/order"
RAY = "https://transaction-v1.raydium.io/compute/swap-base-in"
RPC = "https://api.mainnet-beta.solana.com"
NETWORK_SOL = 0.000028528
PRIORITY_STRESS_SOL = 0.0001


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


async def request(
    client: httpx.AsyncClient, method: str, url: str, **kwargs: Any
) -> tuple[Any, int, float, str | None, str | None]:
    started = time.perf_counter()
    try:
        response = await client.request(method, url, **kwargs)
        elapsed = round((time.perf_counter() - started) * 1000, 2)
        if response.status_code >= 400:
            # Record only bounded provider error text; this script sends no credentials.
            try:
                body = response.json()
                if isinstance(body, dict):
                    message = body.get("error") or body.get("message") or body.get("msg")
                    if isinstance(message, dict):
                        message = message.get("message") or message.get("code")
                    safe = str(message)[:180] if message is not None else None
                else:
                    safe = None
            except ValueError:
                safe = None
            return None, response.status_code, elapsed, f"http_{response.status_code}", safe
        try:
            return response.json(), response.status_code, elapsed, None, None
        except ValueError:
            return None, response.status_code, elapsed, "invalid_json", None
    except httpx.TimeoutException:
        return None, 0, round((time.perf_counter() - started) * 1000, 2), "timeout", None
    except httpx.HTTPError as exc:
        return (
            None,
            0,
            round((time.perf_counter() - started) * 1000, 2),
            type(exc).__name__,
            None,
        )


async def quote(
    client: httpx.AsyncClient,
    provider: str,
    mint_in: str,
    mint_out: str,
    amount_raw: int,
    gate: dict[str, float],
) -> dict[str, Any]:
    if provider == "jupiter":
        elapsed = time.monotonic() - gate.get("jupiter", 0)
        if elapsed < 2.1:
            await asyncio.sleep(2.1 - elapsed)
        url = JUP
        params = {"inputMint": mint_in, "outputMint": mint_out, "amount": str(amount_raw)}
    else:
        url = RAY
        params = {
            "inputMint": mint_in,
            "outputMint": mint_out,
            "amount": str(amount_raw),
            "slippageBps": 50,
            "txVersion": "V0",
        }
    payload, status, latency, error, error_detail = await request(client, "GET", url, params=params)
    if provider == "jupiter":
        gate["jupiter"] = time.monotonic()
        root = payload if isinstance(payload, dict) else {}
        amount_out = root.get("outAmount")
        details = {
            "router": root.get("router"),
            "route_labels": [
                row.get("swapInfo", {}).get("label")
                for row in root.get("routePlan", [])
                if isinstance(row, dict)
            ],
            "price_impact": root.get("priceImpact"),
            "context_slot": root.get("contextSlot"),
        }
    else:
        root = payload if isinstance(payload, dict) else {}
        data = root.get("data") if isinstance(root.get("data"), dict) else {}
        amount_out = data.get("outputAmount")
        details = {
            "price_impact_pct": data.get("priceImpactPct"),
            "route_fees": data.get("routePlan"),
            "pool_ids": [
                row.get("poolId") for row in data.get("routePlan", []) if isinstance(row, dict)
            ],
        }
    valid = isinstance(amount_out, (int, str)) and str(amount_out).isdigit() and int(amount_out) > 0
    return {
        "provider": provider,
        "observed_at_utc": utc_now(),
        "http_status": status,
        "latency_ms": latency,
        "status": "quoted" if valid else "unavailable",
        "error": error,
        "error_detail": error_detail,
        "mint_in": mint_in,
        "mint_out": mint_out,
        "amount_in_raw": str(amount_raw),
        "amount_out_raw": str(amount_out) if valid else None,
        "details": details,
    }


async def main() -> None:
    timeout = httpx.Timeout(10.0, connect=5.0)
    limits = httpx.Limits(max_connections=4, max_keepalive_connections=2)
    async with httpx.AsyncClient(timeout=timeout, limits=limits) as client:
        supply, status, latency, error, detail = await request(
            client,
            "POST",
            RPC,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getTokenSupply",
                "params": [BONK, {"commitment": "confirmed"}],
            },
        )
        result = supply.get("result", {}).get("value", {}) if isinstance(supply, dict) else {}
        verification = {
            "source": RPC,
            "http_status": status,
            "latency_ms": latency,
            "error": error,
            "error_detail": detail,
            "mint": BONK,
            "decimals": result.get("decimals"),
            "supply_available": bool(result.get("amount")),
            "observed_at_utc": utc_now(),
        }
        if result.get("decimals") != 5:
            raise RuntimeError("Corrected BONK mint was not verified as a 5-decimal token")

        sizes = []
        gate: dict[str, float] = {}
        for size_sol in (0.1, 1.0):
            raw_sol = int(size_sol * 1_000_000_000)
            buy_jup = await quote(client, "jupiter", SOL, BONK, raw_sol, gate)
            buy_ray = await quote(client, "raydium", SOL, BONK, raw_sol, gate)
            sales: dict[str, dict[str, Any] | None] = {"jupiter": None, "raydium": None}
            cross: dict[str, dict[str, Any] | None] = {
                "jupiter_to_raydium": None,
                "raydium_to_jupiter": None,
            }
            if buy_jup["status"] == "quoted":
                amount = int(buy_jup["amount_out_raw"])
                sales["jupiter"] = await quote(client, "jupiter", BONK, SOL, amount, gate)
                cross["jupiter_to_raydium"] = await quote(
                    client, "raydium", BONK, SOL, amount, gate
                )
            if buy_ray["status"] == "quoted":
                amount = int(buy_ray["amount_out_raw"])
                sales["raydium"] = await quote(client, "raydium", BONK, SOL, amount, gate)
                cross["raydium_to_jupiter"] = await quote(
                    client, "jupiter", BONK, SOL, amount, gate
                )

            paths: dict[str, Any] = {}
            for label, bought, sold in (
                ("same_jupiter", buy_jup, sales["jupiter"]),
                ("same_raydium", buy_ray, sales["raydium"]),
                ("jupiter_buy_raydium_sell", buy_jup, cross["jupiter_to_raydium"]),
                ("raydium_buy_jupiter_sell", buy_ray, cross["raydium_to_jupiter"]),
            ):
                if bought and sold and bought["status"] == sold["status"] == "quoted":
                    end_sol = int(sold["amount_out_raw"]) / 1_000_000_000
                    gross_return = end_sol / size_sol - 1
                    base_cost = NETWORK_SOL * 2
                    stress_cost = base_cost + PRIORITY_STRESS_SOL * 2
                    paths[label] = {
                        "end_sol_from_quote": end_sol,
                        "gross_quote_return_fraction": gross_return,
                        "after_network_fee_assumption_fraction": (end_sol - base_cost) / size_sol
                        - 1,
                        "after_network_plus_priority_stress_fraction": (end_sol - stress_cost)
                        / size_sol
                        - 1,
                        "after_additional_50bps_each_leg_fraction": (
                            end_sol * (1 - 0.005) ** 2 - stress_cost
                        )
                        / size_sol
                        - 1,
                        "after_additional_100bps_each_leg_fraction": (
                            end_sol * (1 - 0.01) ** 2 - stress_cost
                        )
                        / size_sol
                        - 1,
                        "assumed_network_sol_per_leg": NETWORK_SOL,
                        "assumed_priority_stress_sol_per_leg": PRIORITY_STRESS_SOL,
                        "execution_verified": False,
                    }
                else:
                    paths[label] = {"status": "unavailable_or_no_route"}
            sizes.append(
                {
                    "size_sol": size_sol,
                    "buy_quotes": {"jupiter": buy_jup, "raydium": buy_ray},
                    "same_venue_sells": sales,
                    "cross_venue_sells": cross,
                    "quote_path_estimates": paths,
                }
            )

    output = {
        "protocol": "one-time correction for invalid BONK mint in initial snapshot; no retuning or strategy selection",
        "captured_at_utc": utc_now(),
        "correction_reason": "Initial snapshot used an invalid BONK mint; its quote failures were not valid market evidence.",
        "bonk_mint_verification": verification,
        "quotes": sizes,
        "safety": {
            "read_only_get_quotes_and_getTokenSupply_only": True,
            "orders_built_or_submitted": False,
            "signing_or_broadcasting": False,
            "production_database_touched": False,
            "portfolio_changed": False,
        },
        "limitations": [
            "One corrected snapshot is not a profitability sample or executable round trip.",
            "Quotes are sequential and may share pools or be stale by the next leg.",
            "No swap transaction was built or simulated; account setup, landing, failed-leg exposure, priority fee and actual venue fees remain unverified.",
            "Additional adverse repricing is a sensitivity assumption, not a measured distribution.",
        ],
    }
    target = OUT / "bonk_mint_correction_results.json"
    target.write_text(json.dumps(output, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "output": str(target),
                "verification": verification,
                "summary": [
                    {"size_sol": x["size_sol"], "paths": x["quote_path_estimates"]} for x in sizes
                ],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
