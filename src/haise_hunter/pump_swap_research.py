"""Read-only PumpSwap measurements using the official, pinned IDL base layouts.

Reference: pump-fun/pump-public-docs @ 8cda1fa30ea658b20909d8aedf002047119388d2.
No pool balances or quotes are asserted to be executable liquidation proceeds.
"""

import base64
import hashlib
import struct
import time

from solders.pubkey import Pubkey

from haise_hunter.pump_curve import PUMP_PROGRAM_ID, TOKEN_PROGRAM_IDS
from haise_hunter.pump_wallet_trade import DONE, INVOKE

PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
WSOL = "So11111111111111111111111111111111111111112"
POOL = hashlib.sha256(b"account:Pool").digest()[:8]
EVENTS = {
    hashlib.sha256(f"event:{name}".encode()).digest()[:8]: side
    for name, side in (("BuyEvent", "buy"), ("SellEvent", "sell"))
}


def decode_pool(account, address, mint):
    if account["owner"] != PROGRAM or account["data"][1] != "base64":
        raise ValueError("Unexpected pool owner or encoding")
    raw = base64.b64decode(account["data"][0], validate=True)
    if len(raw) < 243 or raw[:8] != POOL:
        raise ValueError("Unrecognized Pool layout")
    keys = [str(Pubkey.from_bytes(raw[i : i + 32])) for i in range(11, 203, 32)]
    creator, base, quote, lp, base_vault, quote_vault = keys
    index = struct.unpack_from("<H", raw, 9)[0]
    expected, bump = Pubkey.find_program_address(
        [
            b"pool",
            index.to_bytes(2, "little"),
            bytes(Pubkey.from_string(creator)),
            bytes(Pubkey.from_string(base)),
            bytes(Pubkey.from_string(quote)),
        ],
        Pubkey.from_string(PROGRAM),
    )
    if base != mint or quote != WSOL or str(expected) != address or raw[8] != bump:
        raise ValueError("Pool identity does not reconcile")
    return {
        "pool": address,
        "base_mint": base,
        "quote_mint": quote,
        "index": index,
        "lp_mint": lp,
        "base_vault": base_vault,
        "quote_vault": quote_vault,
        "lp_supply": str(struct.unpack_from("<Q", raw, 203)[0]),
        "coin_creator": str(Pubkey.from_bytes(raw[211:243])),
        "virtual_quote_reserves": str(int.from_bytes(raw[245:261], "little", signed=True))
        if len(raw) >= 261
        else "0",
    }


def vault_balance(account, mint, owner):
    if account["owner"] not in TOKEN_PROGRAM_IDS or account["data"][1] != "base64":
        raise ValueError("Unsupported token vault")
    raw = base64.b64decode(account["data"][0], validate=True)
    if (
        len(raw) < 165
        or raw[:32] != bytes(Pubkey.from_string(mint))
        or raw[32:64] != bytes(Pubkey.from_string(owner))
        or raw[108] != 1
    ):
        raise ValueError("Mint, authority or initialized vault state mismatch")
    return struct.unpack_from("<Q", raw, 64)[0]


async def pool_snapshot(rpc, mint, pool=None):
    if pool is None:
        # Official Pump migrate instruction seeds; no generic program-wide scan.
        authority, _ = Pubkey.find_program_address(
            [b"pool-authority", bytes(Pubkey.from_string(mint))],
            Pubkey.from_string(PUMP_PROGRAM_ID),
        )
        address, _ = Pubkey.find_program_address(
            [
                b"pool",
                bytes(2),
                bytes(authority),
                bytes(Pubkey.from_string(mint)),
                bytes(Pubkey.from_string(WSOL)),
            ],
            Pubkey.from_string(PROGRAM),
        )
        result = await rpc.call_readonly(
            "getAccountInfo", [str(address), {"encoding": "base64", "commitment": "confirmed"}]
        )
        if result["value"] is None:
            return {"status": "canonical_pool_unavailable", "pool": str(address)}
        info = decode_pool(result["value"], str(address), mint)
    else:
        info = pool
    addresses = [info["pool"], info["base_vault"], info["quote_vault"]]
    result = await rpc.call_readonly(
        "getMultipleAccounts", [addresses, {"encoding": "base64", "commitment": "confirmed"}]
    )
    values = result["value"]
    if len(values) != 3 or any(x is None for x in values):
        return {"status": "pool_accounts_unavailable", "pool": info["pool"]}
    checked = decode_pool(values[0], info["pool"], mint)
    if (checked["base_vault"], checked["quote_vault"]) != (info["base_vault"], info["quote_vault"]):
        raise ValueError("Pool vault identity changed")
    return {
        **checked,
        "status": "observed",
        "slot": result["context"]["slot"],
        "observed_at": time.time(),
        "base_reserve_raw": str(vault_balance(values[1], mint, info["pool"])),
        "quote_reserve_lamports": str(vault_balance(values[2], WSOL, info["pool"])),
        "source": "confirmed getMultipleAccounts single bank slot",
        "sellability_verified": False,
        "interpretation": "Native vault and LP supply measurements. Reserve movement alone does not identify withdrawal versus trading; no executable price inferred.",
    }


def confirmed_swap(tx, signature, mint, pool):
    """Narrow attribution: committed AMM event, signer and matching token delta."""
    try:
        meta, receipt = tx["meta"], tx["transaction"]
        if (
            meta["err"] is not None
            or receipt["signatures"][0] != signature
            or type(tx["blockTime"]) is not int
            or type(tx["slot"]) is not int
        ):
            return {}
        stack, events = [], []
        for line in meta["logMessages"]:
            invocation, done = INVOKE.fullmatch(line), DONE.fullmatch(line)
            if invocation:
                if int(invocation[2]) != len(stack) + 1:
                    return {}
                stack.append(invocation[1])
            elif done:
                if not stack or stack.pop() != done[1]:
                    return {}
            elif line.startswith("Program data: ") and stack and stack[-1] == PROGRAM:
                data = base64.b64decode(line[14:], validate=True)
                if data[:8] in EVENTS:
                    events.append(data)
        if stack or len(events) != 1 or len(events[0]) < 248:
            return {}
        data = events[0]
        side = EVENTS[data[:8]]
        event_pool = str(Pubkey.from_bytes(data[120:152]))
        user = str(Pubkey.from_bytes(data[152:184]))
        if event_pool != pool or not any(
            k["pubkey"] == user and k["signer"] is True for k in receipt["message"]["accountKeys"]
        ):
            return {}
        quantity = struct.unpack_from("<Q", data, 16)[0]
        values = [
            sum(
                int(r["uiTokenAmount"]["amount"])
                for r in meta[key]
                if r.get("owner") == user and r.get("mint") == mint
            )
            for key in ("preTokenBalances", "postTokenBalances")
        ]
        if quantity <= 0 or values[1] - values[0] != (quantity if side == "buy" else -quantity):
            return {}
        return {
            "signature": signature,
            "pool": pool,
            "mint": mint,
            "owner": user,
            "side": side,
            "quantity_raw": str(quantity),
            "block_time": tx["blockTime"],
            "slot": tx["slot"],
            "transaction_fee_lamports": meta["fee"],
            "source": "confirmed PumpSwap event and signer token balance reconciliation",
            "independent_control_verified": False,
        }
    except (KeyError, ValueError, TypeError, IndexError, struct.error):
        return {}


async def sample_swaps(rpc, mint, pool):
    rows = await rpc.call_readonly(
        "getSignaturesForAddress", [pool, {"limit": 2, "commitment": "confirmed"}]
    )
    samples = []
    for row in rows[:2]:
        if row.get("err") is not None:
            continue
        tx = await rpc.call_readonly(
            "getTransaction",
            [
                row["signature"],
                {
                    "encoding": "jsonParsed",
                    "commitment": "confirmed",
                    "maxSupportedTransactionVersion": 0,
                },
            ],
        )
        result = confirmed_swap(tx, row["signature"], mint, pool)
        samples.append(result or {"signature": row["signature"], "status": "unclassified_receipt"})
    return {
        "status": "sampled",
        "sample": samples,
        "sample_limit": 2,
        "complete_history": False,
        "interpretation": "Latest two receipts; no total buyer count or inferred profitability.",
    }
