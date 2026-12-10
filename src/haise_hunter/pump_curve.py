"""Unit-checked Pump bonding-curve observations from PumpPortal create events.

PumpPortal does not publish a stable schema for every event field. This module
therefore treats those fields as provider observations and requires the reserve
ratio to agree with the event's market-cap field before exposing a price.
Nothing here is a sellability check or a strict liquidity attestation.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import math
import struct
from datetime import UTC, datetime
from typing import Any

from solders.pubkey import Pubkey

from haise_hunter.rpc import SolanaRpcPool

# Current Pump public program documentation lists 30 SOL of initial virtual
# quote reserves for SOL-paired bonding curves. We only use this to estimate the
# real quote-reserve delta when the PumpPortal event independently implies the
# same offset through vSolInBondingCurve - solAmount.
PUMP_INITIAL_VIRTUAL_SOL_RESERVES = 30.0
PUMP_TOKEN_SUPPLY = 1_000_000_000.0
PUMP_CURVE_MARKET_CAP_TOLERANCE = 0.03
PUMP_INITIAL_RESERVE_TOLERANCE_SOL = 0.02
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMP_GLOBAL_ADDRESS = "4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf"
TOKEN_PROGRAM_IDS = frozenset(
    {
        "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    }
)
PUMP_GLOBAL_DISCRIMINATOR = hashlib.sha256(b"account:Global").digest()[:8]
PUMP_BONDING_CURVE_DISCRIMINATOR = hashlib.sha256(b"account:BondingCurve").digest()[:8]
LAMPORTS_PER_SOL = 1_000_000_000


def pump_create_curve_observation(payload: dict[str, Any]) -> dict[str, Any]:
    """Return validated derived curve values, or an explicit unavailable result.

    PumpPortal's observed create payload uses human SOL and human token units in
    the fields currently seen in production (for example ~30 SOL and ~1.073e9
    tokens). Raw lamports/token-unit shapes are also normalized conservatively.
    ``marketCapSol`` cross-checks the normalized reserve ratio against the
    documented 1 billion human-token supply. Ambiguous or inconsistent fields
    fail closed and are never converted into a price.
    """
    result: dict[str, Any] = {
        "status": "unavailable",
        "source": "PumpPortal create event fields; unit-checked derived observation",
        "price_sol_estimate": None,
        "market_cap_sol_estimate": None,
        "virtual_quote_reserves_sol": None,
        "virtual_token_reserves": None,
        "curve_real_quote_reserve_estimate_sol": None,
        "price_validation": "unavailable",
        "liquidity_attestation": False,
        "sellability_verified": False,
    }
    if not isinstance(payload, dict) or str(payload.get("txType", "")).lower() != "create":
        result["reason"] = "Not a PumpPortal create event."
        return result

    pool = str(payload.get("pool", "")).lower()
    if pool not in {"pump", "pumpfun"}:
        result["reason"] = "Create event does not identify the Pump bonding-curve pool."
        return result

    virtual_sol_raw = _positive(payload.get("vSolInBondingCurve"))
    virtual_tokens_raw = _positive(payload.get("vTokensInBondingCurve"))
    market_cap_sol = _positive(payload.get("marketCapSol"))
    if virtual_sol_raw is None or virtual_tokens_raw is None or market_cap_sol is None:
        result["reason"] = "Required reserve or market-cap fields are unavailable."
        return result

    # Current observed PumpPortal create payloads provide human SOL. A raw
    # lamport quantity is accepted only at a scale where the conversion is
    # unambiguous; mid-range values are rejected instead of guessed.
    if virtual_sol_raw <= 1_000_000:
        virtual_sol = virtual_sol_raw
        sol_unit = "SOL"
    elif virtual_sol_raw >= 10_000_000_000:
        virtual_sol = virtual_sol_raw / 1_000_000_000
        sol_unit = "lamports"
    else:
        result["reason"] = "Virtual quote reserve uses an ambiguous SOL unit scale."
        return result

    # The observed WebSocket schema currently reports human token quantities.
    # A raw SPL-token amount is normalized at the documented six decimals only
    # when the magnitude makes that interpretation clear.
    if virtual_tokens_raw <= 1_000_000_000_000:
        virtual_tokens = virtual_tokens_raw
        token_unit = "tokens"
    else:
        virtual_tokens = virtual_tokens_raw / 1_000_000
        token_unit = "raw_token_units_6_decimals"

    if virtual_sol <= 0 or virtual_tokens <= 0:
        result["reason"] = "Normalized virtual reserves are not positive."
        return result

    price_sol = virtual_sol / virtual_tokens
    implied_market_cap_sol = price_sol * PUMP_TOKEN_SUPPLY
    discrepancy = abs(implied_market_cap_sol - market_cap_sol) / market_cap_sol
    if not math.isfinite(price_sol) or discrepancy > PUMP_CURVE_MARKET_CAP_TOLERANCE:
        result.update(
            {
                "reason": "Reserve ratio does not agree with marketCapSol within 3%.",
                "market_cap_consistency_error_fraction": discrepancy,
            }
        )
        return result

    result.update(
        {
            "status": "observed",
            "price_sol_estimate": price_sol,
            "market_cap_sol_estimate": implied_market_cap_sol,
            "virtual_quote_reserves_sol": virtual_sol,
            "virtual_token_reserves": virtual_tokens,
            "market_cap_sol_source": market_cap_sol,
            "market_cap_consistency_error_fraction": discrepancy,
            "price_validation": "reserve_ratio_matches_market_cap_and_documented_supply",
            "reserve_units": {
                "virtual_quote": sol_unit,
                "virtual_token": token_unit,
                "supply": "human_tokens",
            },
            "liquidity_attestation": False,
            "sellability_verified": False,
        }
    )

    sol_amount = _nonnegative(payload.get("solAmount"))
    if sol_amount is not None:
        # solAmount is the launch buy amount in the observed create schema. Use
        # it as a quote-reserve delta only if it independently implies the
        # documented initial virtual offset; never call this pool liquidity.
        normalized_sol_amount = (
            sol_amount / 1_000_000_000
            if sol_unit == "lamports" and sol_amount >= 10_000_000_000
            else sol_amount
        )
        initial_offset = virtual_sol - normalized_sol_amount
        if abs(initial_offset - PUMP_INITIAL_VIRTUAL_SOL_RESERVES) <= (
            PUMP_INITIAL_RESERVE_TOLERANCE_SOL
        ):
            result["curve_real_quote_reserve_estimate_sol"] = max(
                0.0, virtual_sol - PUMP_INITIAL_VIRTUAL_SOL_RESERVES
            )
            result["curve_reserve_estimate_basis"] = (
                "vSolInBondingCurve minus documented 30 SOL initial virtual reserve; "
                "cross-checked against create-event solAmount; not total pool liquidity"
            )
    result["reason"] = None
    return result


class PumpBondingCurveReader:
    """Read Pump curve reserves and progress through the configured read-only RPC pool.

    Account layout and PDA seeds follow Pump's published program documentation/IDL.
    This records a chain-state observation only; it does not simulate a sell or
    attest that a route is executable.
    """

    def __init__(self, rpc: SolanaRpcPool) -> None:
        self.rpc = rpc

    async def observe_many(self, mints: list[str]) -> dict[str, dict[str, Any]]:
        unique = list(dict.fromkeys(mints))
        if len(unique) > 49:
            raise ValueError("Pump bonding curve RPC batch must not exceed 49 mints")
        valid: list[tuple[str, str, str]] = []
        output: dict[str, dict[str, Any]] = {}
        for mint in unique:
            try:
                mint_key = Pubkey.from_string(mint)
                curve_key, _bump = Pubkey.find_program_address(
                    [b"bonding-curve", bytes(mint_key)], Pubkey.from_string(PUMP_PROGRAM_ID)
                )
            except (ValueError, TypeError):
                output[mint] = _curve_unavailable("invalid_mint_address")
                continue
            valid.append((mint, str(curve_key), str(mint_key)))
        if not valid:
            return output

        addresses = [PUMP_GLOBAL_ADDRESS]
        for _mint, curve, mint_key in valid:
            addresses.extend((curve, mint_key))
        try:
            response, rpc_meta = await self.rpc.call_readonly_with_metadata(
                "getMultipleAccounts",
                [addresses, {"encoding": "base64", "commitment": "confirmed"}],
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            reason = f"rpc_unavailable:{type(exc).__name__}"
            return {**output, **{mint: _curve_unavailable(reason) for mint, *_ in valid}}

        values = response.get("value") if isinstance(response, dict) else None
        context = response.get("context") if isinstance(response, dict) else None
        slot = context.get("slot") if isinstance(context, dict) else None
        global_account = values[0] if isinstance(values, list) and values else None
        global_state = _decode_global_account(global_account)
        if global_state is None or not isinstance(values, list) or len(values) != len(addresses):
            reason = "invalid_global_account_or_rpc_response"
            return {**output, **{mint: _curve_unavailable(reason) for mint, *_ in valid}}

        observed_at = datetime.now(UTC).isoformat()
        provider = rpc_meta.get("provider") if isinstance(rpc_meta, dict) else None
        for index, (mint, curve_address, _mint_address) in enumerate(valid):
            curve_account = values[1 + index * 2]
            mint_account = values[2 + index * 2]
            decoded = _decode_curve_account(curve_account)
            mint_decimals, mint_supply_raw = _decode_mint_supply(mint_account)
            if decoded is None or mint_decimals is None or mint_supply_raw is None:
                output[mint] = _curve_unavailable("curve_or_mint_account_invalid")
                continue
            if mint_supply_raw != decoded["token_total_supply_raw"]:
                output[mint] = _curve_unavailable("curve_and_mint_supply_mismatch")
                continue
            if decoded["token_total_supply_raw"] != global_state["token_total_supply_raw"]:
                output[mint] = _curve_unavailable("curve_and_global_supply_mismatch")
                continue
            if mint_decimals > 9:
                output[mint] = _curve_unavailable("unsupported_mint_decimals")
                continue
            real_token_reserves = decoded["real_token_reserves_raw"]
            initial_real_tokens = global_state["initial_real_token_reserves_raw"]
            if real_token_reserves > initial_real_tokens or initial_real_tokens <= 0:
                output[mint] = _curve_unavailable("curve_reserve_outside_documented_bounds")
                continue

            virtual_sol_reserves = decoded["virtual_sol_reserves_raw"]
            virtual_token_reserves = decoded["virtual_token_reserves_raw"]
            if (
                virtual_sol_reserves <= 0
                or virtual_token_reserves <= 0
                or decoded["token_total_supply_raw"] <= 0
            ):
                output[mint] = _curve_unavailable("curve_reserves_or_supply_not_positive")
                continue
            price = (virtual_sol_reserves / LAMPORTS_PER_SOL) / (
                virtual_token_reserves / (10**mint_decimals)
            )
            supply_human = decoded["token_total_supply_raw"] / (10**mint_decimals)
            progress = 1 - real_token_reserves / initial_real_tokens
            if (
                not all(math.isfinite(value) for value in (price, supply_human, progress))
                or price <= 0
            ):
                output[mint] = _curve_unavailable("non_finite_curve_values")
                continue
            output[mint] = {
                "status": "observed",
                "source": "Solana RPC getMultipleAccounts; official Pump bonding-curve PDA",
                "provider": provider,
                "observed_at": observed_at,
                "slot": slot if isinstance(slot, int) and slot >= 0 else None,
                "mint": mint,
                "curve_address": curve_address,
                "price_sol_estimate": price,
                "market_cap_sol_estimate": price * supply_human,
                "token_decimals": mint_decimals,
                "token_total_supply_raw": decoded["token_total_supply_raw"],
                "virtual_sol_reserves_raw": virtual_sol_reserves,
                "virtual_token_reserves_raw": virtual_token_reserves,
                "real_sol_reserves_raw": decoded["real_sol_reserves_raw"],
                "real_sol_reserve_sol": decoded["real_sol_reserves_raw"] / LAMPORTS_PER_SOL,
                "real_token_reserves_raw": real_token_reserves,
                "initial_real_token_reserves_raw": initial_real_tokens,
                "progress_fraction": progress,
                "complete": decoded["complete"],
                "price_source_validation": "pump_program_curve_and_mint_supply_verified_onchain",
                "account_owner_verified": True,
                "account_discriminator_verified": True,
                "mint_supply_crosscheck": "exact_match",
                "liquidity_attestation": False,
                "sellability_verified": False,
                "interpretation": (
                    "Confirmed Pump curve account reserve and migration state; real SOL reserve is a curve reserve, "
                    "not a DEX pool-depth or executable sellability guarantee."
                ),
            }
        return output


def _decode_global_account(account: Any) -> dict[str, int] | None:
    data = _account_data(account, PUMP_PROGRAM_ID)
    if data is None or len(data) < 113 or data[:8] != PUMP_GLOBAL_DISCRIMINATOR:
        return None
    return {
        "initial_real_token_reserves_raw": _u64(data, 89),
        "token_total_supply_raw": _u64(data, 97),
    }


def _decode_curve_account(account: Any) -> dict[str, int | bool] | None:
    data = _account_data(account, PUMP_PROGRAM_ID)
    if data is None or len(data) < 49 or data[:8] != PUMP_BONDING_CURVE_DISCRIMINATOR:
        return None
    complete = data[48]
    if complete not in (0, 1):
        return None
    return {
        "virtual_token_reserves_raw": _u64(data, 8),
        "virtual_sol_reserves_raw": _u64(data, 16),
        "real_token_reserves_raw": _u64(data, 24),
        "real_sol_reserves_raw": _u64(data, 32),
        "token_total_supply_raw": _u64(data, 40),
        "complete": bool(complete),
    }


def _decode_mint_supply(account: Any) -> tuple[int | None, int | None]:
    owner = account.get("owner") if isinstance(account, dict) else None
    data = _account_data(account, owner) if owner in TOKEN_PROGRAM_IDS else None
    if data is None or len(data) < 82:
        return None, None
    decimals = data[44]
    if data[45] not in (0, 1):
        return None, None
    return decimals, _u64(data, 36)


def _account_data(account: Any, expected_owner: str | None) -> bytes | None:
    if (
        not isinstance(account, dict)
        or account.get("owner") != expected_owner
        or account.get("executable") is not False
    ):
        return None
    encoded = account.get("data")
    if not isinstance(encoded, list) or not encoded or not isinstance(encoded[0], str):
        return None
    try:
        return base64.b64decode(encoded[0], validate=True)
    except (ValueError, TypeError):
        return None


def _u64(data: bytes, offset: int) -> int:
    return struct.unpack_from("<Q", data, offset)[0]


def _curve_unavailable(reason: str) -> dict[str, Any]:
    return {
        "status": "unavailable",
        "source": "Solana RPC Pump bonding-curve account",
        "reason": reason,
        "price_sol_estimate": None,
        "progress_fraction": None,
        "liquidity_attestation": False,
        "sellability_verified": False,
    }


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _positive(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number > 0 else None


def _nonnegative(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number >= 0 else None
