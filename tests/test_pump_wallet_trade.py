import base64
import hashlib
import json
import struct
from pathlib import Path

import base58
import pytest
from solders.pubkey import Pubkey

from haise_hunter.pump_wallet_trade import (
    PUMP_PROGRAM_ID,
    SYSTEM,
    confirmed_trade_actor,
    direct_pump_swap,
)


def receipt():
    return json.loads(
        (Path(__file__).parent / "fixtures/confirmed_pump_launch_receipt.json").read_bytes()
    )


def test_real_public_receipt_distinguishes_actor_and_trade_cost():
    tx = receipt()
    s = tx["transaction"]["signatures"][0]
    actor = confirmed_trade_actor(tx, s)
    assert actor["mint"] == "8Lc8xgijqqHV26wCoGpwtaRpzXbYcochiyXhmJnppump"
    assert actor["token_delta_raw"] == "24170555050808" and actor["trade_direction"] == "buy"
    assert actor["wallet_cashflow_after_fee_lamports"] is None
    assert actor["event_native_swap_lamports"] == 691358023
    assert actor["event_real_sol_after_lamports"] == 691358023
    assert direct_pump_swap(actor["wallet_address"], s, tx) == {}


def test_native_amount_unavailable_with_inconsistent_quote_fields():
    from haise_hunter.pump_wallet_trade import EVENT, native_reserves

    for line in receipt()["meta"]["logMessages"]:
        if line.startswith("Program data: "):
            event = bytearray(base64.b64decode(line[14:]))
            if event.startswith(EVENT):
                event[40] ^= 1
                assert native_reserves(event) == {}
                assert native_reserves(event[:262]) == {}
                return
    pytest.fail("Missing recorded trade event")


@pytest.mark.parametrize("bad", ["error", "signature", "foreign_program", "balance", "truncated"])
def test_rejects_incomplete_or_unattributable_receipt(bad):
    tx = receipt()
    s = tx["transaction"]["signatures"][0]
    if bad == "error":
        tx["meta"]["err"] = {"InstructionError": [0, 1]}
    if bad == "signature":
        s = "different"
    if bad == "foreign_program":
        tx["meta"]["logMessages"] = [
            s.replace(PUMP_PROGRAM_ID, SYSTEM) for s in tx["meta"]["logMessages"]
        ]
    if bad == "balance":
        tx["meta"]["postTokenBalances"] = []
    if bad == "truncated":
        tx["meta"]["logMessages"].pop()
    assert confirmed_trade_actor(tx, s) == {}


@pytest.mark.parametrize("selling", [False, True])
def test_direct_swap_cash_and_fee_are_attributed_once(selling):
    mint, user, user_ata, vault, fee_recipient = [str(Pubkey.new_unique()) for _ in range(5)]
    curve = str(
        Pubkey.find_program_address(
            [b"bonding-curve", bytes(Pubkey.from_string(mint))], Pubkey.from_string(PUMP_PROGRAM_ID)
        )[0]
    )
    keys = [user, curve, vault, user_ata, fee_recipient]
    op = "sell" if selling else "buy"
    data = hashlib.sha256(("global:" + op).encode()).digest()[:8] + struct.pack(
        "<QQ", 50, 800 if selling else 1100
    )
    ix = {
        "programId": PUMP_PROGRAM_ID,
        "accounts": [SYSTEM, fee_recipient, mint, curve, vault, user_ata, user, SYSTEM],
        "data": base58.b58encode(data).decode(),
    }

    def tokens(a, b):
        return [
            {
                "accountIndex": i,
                "mint": mint,
                "owner": owner,
                "uiTokenAmount": {"amount": str(amount), "decimals": 6},
            }
            for i, owner, amount in [(2, curve, a), (3, user, b)]
        ]

    before = tokens(100, 50)
    after = tokens(150, 0) if selling else tokens(50, 100)
    tx = {
        "transaction": {
            "signatures": ["fixture"],
            "message": {
                "accountKeys": [{"pubkey": k, "signer": k == user} for k in keys],
                "instructions": [ix],
            },
        },
        "meta": {
            "err": None,
            "fee": 10,
            "preBalances": [4000, 3000, 0, 0, 0],
            "postBalances": [4980, 2000, 0, 0, 10] if selling else [2980, 4000, 0, 0, 10],
            "preTokenBalances": before,
            "postTokenBalances": after,
        },
    }
    out = direct_pump_swap(user, "fixture", tx)
    assert out["trade_direction"] == op
    assert out["wallet_cashflow_after_fee_lamports"] == (980 if selling else -1020)
    tx["transaction"]["message"]["instructions"].append({"programId": SYSTEM})
    assert not direct_pump_swap(user, "fixture", tx)
