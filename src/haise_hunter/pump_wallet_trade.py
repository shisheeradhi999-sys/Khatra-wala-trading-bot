"""Attribute a narrow set of direct SOL Pump swaps from confirmed public RPC receipts."""

from __future__ import annotations

import base64
import hashlib
import re
import struct
from typing import Any

import base58
from solders.pubkey import Pubkey

from haise_hunter.pump_curve import PUMP_PROGRAM_ID

COMPUTE = "ComputeBudget111111111111111111111111111111"
SYSTEM = "11111111111111111111111111111111"
OPS = {
    hashlib.sha256(f"global:{name}".encode()).digest()[:8]: name
    for name in ("buy", "sell", "buy_exact_sol_in")
}
EVENT = hashlib.sha256(b"event:TradeEvent").digest()[:8]
INVOKE = re.compile(r"Program ([1-9A-HJ-NP-Za-km-z]+) invoke \[(\d+)\]")
DONE = re.compile(r"Program ([1-9A-HJ-NP-Za-km-z]+) success")


def native_reserves(data: bytes) -> dict[str, int]:
    """Decode the IDL TradeEvent quote tail only when independently duplicated SOL fields agree."""
    if len(data) < 262:
        return {}
    name_length = struct.unpack_from("<I", data, 258)[0]
    if name_length > 64:
        return {}
    # Borsh string, mayhem flag, four fee fields, vector of (Pubkey, u16).
    shareholders_offset = 262 + name_length + 1 + 4 * 8
    if len(data) < shareholders_offset + 4:
        return {}
    count = struct.unpack_from("<I", data, shareholders_offset)[0]
    offset = shareholders_offset + 4 + count * 34
    if len(data) < offset + 56 or data[offset : offset + 32] != bytes(32):
        return {}
    amount, virtual, real = struct.unpack_from("<QQQ", data, offset + 32)
    original_amount = struct.unpack_from("<Q", data, 40)[0]
    original_virtual, _, original_real = struct.unpack_from("<QQQ", data, 97)
    if not (
        amount > 0
        and virtual >= real
        and (amount, virtual, real) == (original_amount, original_virtual, original_real)
    ):
        return {}
    return {
        "event_native_swap_lamports": amount,
        "event_virtual_sol_after_lamports": virtual,
        "event_real_sol_after_lamports": real,
    }


def confirmed_trade_actor(tx: dict[str, Any], signature: str) -> dict[str, Any]:
    """Identify the signer from one committed canonical program event. Do not assign ancillary SOL costs."""
    try:
        meta = tx["meta"]
        receipt = tx["transaction"]
        if meta["err"] is not None or receipt["signatures"][0] != signature:
            return {}
        stack, events = [], []
        for line in meta["logMessages"]:
            invocation = INVOKE.fullmatch(line)
            done = DONE.fullmatch(line)
            if invocation:
                if int(invocation[2]) != len(stack) + 1:
                    return {}
                stack.append(invocation[1])
            elif done:
                if not stack or stack.pop() != done[1]:
                    return {}
            elif line.startswith("Program data: ") and stack and stack[-1] == PUMP_PROGRAM_ID:
                data = base64.b64decode(line[14:], validate=True)
                if data.startswith(EVENT):
                    events.append(data)
        if stack or len(events) != 1:
            return {}
        data = events[0]
        if len(data) < 129 or data[56] not in (0, 1):
            return {}
        mint = str(Pubkey.from_bytes(data[8:40]))
        addr = str(Pubkey.from_bytes(data[57:89]))
        quantity = struct.unpack_from("<Q", data, 48)[0]
        signed = quantity if data[56] else -quantity
        if not quantity or not any(
            k["pubkey"] == addr and k["signer"] is True for k in receipt["message"]["accountKeys"]
        ):
            return {}
        sides, decimals = [], set()
        for name in ("preTokenBalances", "postTokenBalances"):
            values = []
            for row in meta[name]:
                if row.get("owner") == addr and row.get("mint") == mint:
                    values.append(int(row["uiTokenAmount"]["amount"]))
                    decimals.add(int(row["uiTokenAmount"]["decimals"]))
            sides.append(sum(values))
        if len(decimals) != 1 or sides[1] - sides[0] != signed:
            return {}
        return {
            "classification": "verified_swap",
            "wallet_address": addr,
            "mint": mint,
            "trade_direction": "buy" if signed > 0 else "sell",
            "token_delta_raw": str(signed),
            "token_decimals": decimals.pop(),
            "swap_program": PUMP_PROGRAM_ID,
            "swap_evidence": "canonical_trade_event_and_signer_token_delta",
            **native_reserves(data),
            "wallet_cashflow_after_fee_lamports": None,
            "interpretation": "Signer and token movement reconciled to the committed Pump trade event; transaction-wide cashflow can include other instructions.",
        }
    except (KeyError, TypeError, ValueError, IndexError, OverflowError, struct.error):
        return {}


def direct_pump_swap(address: str, signature: str, tx: dict[str, Any]) -> dict[str, Any]:
    """Return evidence only for an isolated swap with two independently reconciled legs.

    Unrecognized versions, routers, setup transfers, incomplete or inconsistent RPC
    messages remain unclassified. SOL amounts are actual account changes in lamports.
    """
    try:
        meta = tx["meta"]
        if "err" not in meta or meta["err"] is not None:
            return {}
        transaction = tx["transaction"]
        if transaction["signatures"] != [signature]:
            return {}
        message = transaction["message"]
        keys = message["accountKeys"]
        if keys[0]["pubkey"] != address or keys[0]["signer"] is not True:
            return {}
        instructions = [ix for ix in message["instructions"] if ix["programId"] != COMPUTE]
        if len(instructions) != 1 or instructions[0]["programId"] != PUMP_PROGRAM_ID:
            return {}
        ix = instructions[0]
        if len(ix["data"]) > 50:
            return {}
        data = base58.b58decode(ix["data"])
        op = OPS.get(data[:8])
        if not op or len(data) not in (24, 25, 26):
            return {}
        first, limit = struct.unpack_from("<QQ", data, 8)
        accounts = ix["accounts"]
        mint, curve, vault, user_ata, signer, system = accounts[2:8]
        if signer != address or system != SYSTEM or first <= 0:
            return {}
        expected, _ = Pubkey.find_program_address(
            [b"bonding-curve", bytes(Pubkey.from_string(mint))], Pubkey.from_string(PUMP_PROGRAM_ID)
        )
        if str(expected) != curve:
            return {}
        names = [key["pubkey"] for key in keys]
        curve_index, vault_index, user_index = (names.index(a) for a in (curve, vault, user_ata))
        pre, post = meta["preBalances"], meta["postBalances"]
        if len(pre) != len(names) or len(post) != len(names):
            return {}
        cash = post[0] - pre[0]
        reserve = post[curve_index] - pre[curve_index]
        fee = meta["fee"]
        if type(fee) is not int or fee <= 0:
            return {}
        balances = []
        for side in ("preTokenBalances", "postTokenBalances"):
            leg = {}
            for row in meta[side]:
                i = row["accountIndex"]
                if i not in (vault_index, user_index):
                    continue
                if row["mint"] != mint or row["owner"] != (curve if i == vault_index else address):
                    return {}
                if i in leg:
                    return {}
                amount = row["uiTokenAmount"]
                leg[i] = (int(amount["amount"]), int(amount["decimals"]))
            if set(leg) != {vault_index, user_index}:
                return {}
            balances.append(leg)
        a, b = balances
        decimals = {v[1] for s in balances for v in s.values()}
        if len(decimals) != 1:
            return {}
        tokens = b[user_index][0] - a[user_index][0]
        if tokens == 0 or a[vault_index][0] - b[vault_index][0] != tokens:
            return {}
        if op == "sell":
            if (
                tokens != -first
                or reserve >= 0
                or not (0 < cash + fee <= -reserve)
                or cash + fee < limit
            ):
                return {}
        else:
            if tokens <= 0 or not (0 < reserve <= -cash - fee):
                return {}
            if op == "buy" and (tokens != first or -cash - fee > limit):
                return {}
            if op == "buy_exact_sol_in" and (tokens < limit or -cash - fee > first):
                return {}
        return {
            "classification": "verified_swap",
            "trade_direction": "sell" if op == "sell" else "buy",
            "mint": mint,
            "swap_program": PUMP_PROGRAM_ID,
            "instruction": op,
            "token_delta_raw": str(tokens),
            "token_decimals": decimals.pop(),
            "curve_delta_lamports": reserve,
            "wallet_cashflow_after_fee_lamports": cash,
            "fee_lamports": fee,
            "interpretation": "Direct Pump swap reconciled to both token accounts and SOL cashflows. Wallet history coverage remains unknown.",
        }
    except (KeyError, IndexError, TypeError, ValueError, OverflowError, struct.error):
        return {}
