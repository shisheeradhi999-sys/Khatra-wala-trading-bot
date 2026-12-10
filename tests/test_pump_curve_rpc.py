import base64
import struct

import pytest
from solders.pubkey import Pubkey

from haise_hunter.pump_curve import (
    LAMPORTS_PER_SOL,
    PUMP_BONDING_CURVE_DISCRIMINATOR,
    PUMP_GLOBAL_ADDRESS,
    PUMP_GLOBAL_DISCRIMINATOR,
    PUMP_PROGRAM_ID,
    PumpBondingCurveReader,
)


def _account(owner: str, data: bytes) -> dict:
    return {
        "owner": owner,
        "executable": False,
        "lamports": 1,
        "data": [base64.b64encode(data).decode("ascii"), "base64"],
    }


def _global() -> dict:
    data = bytearray(113)
    data[:8] = PUMP_GLOBAL_DISCRIMINATOR
    struct.pack_into("<Q", data, 89, 793_100_000_000_000)
    struct.pack_into("<Q", data, 97, 1_000_000_000_000_000)
    return _account(PUMP_PROGRAM_ID, bytes(data))


def _curve(real_token_reserves: int = 396_550_000_000_000) -> dict:
    data = bytearray(49)
    data[:8] = PUMP_BONDING_CURVE_DISCRIMINATOR
    struct.pack_into("<Q", data, 8, 1_073_000_000_000_000)
    struct.pack_into("<Q", data, 16, 30 * LAMPORTS_PER_SOL)
    struct.pack_into("<Q", data, 24, real_token_reserves)
    struct.pack_into("<Q", data, 32, 8 * LAMPORTS_PER_SOL)
    struct.pack_into("<Q", data, 40, 1_000_000_000_000_000)
    data[48] = 0
    return _account(PUMP_PROGRAM_ID, bytes(data))


def _mint() -> dict:
    data = bytearray(82)
    struct.pack_into("<Q", data, 36, 1_000_000_000_000_000)
    data[44] = 6
    data[45] = 1
    return _account("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA", bytes(data))


@pytest.mark.asyncio
async def test_rpc_reader_derives_official_pda_and_cross_checks_onchain_supply():
    mint = "11111111111111111111111111111111"
    curve_key, _bump = Pubkey.find_program_address(
        [b"bonding-curve", bytes(Pubkey.from_string(mint))], Pubkey.from_string(PUMP_PROGRAM_ID)
    )

    class Rpc:
        async def call_readonly_with_metadata(self, method, params):
            assert method == "getMultipleAccounts"
            assert params[0] == [PUMP_GLOBAL_ADDRESS, str(curve_key), mint]
            assert params[1]["encoding"] == "base64"
            return (
                {"context": {"slot": 123456}, "value": [_global(), _curve(), _mint()]},
                {"provider": "unit-test"},
            )

    result = (await PumpBondingCurveReader(Rpc()).observe_many([mint]))[mint]
    assert result["status"] == "observed"
    assert result["slot"] == 123456
    assert result["provider"] == "unit-test"
    assert result["progress_fraction"] == pytest.approx(0.5)
    assert result["token_decimals"] == 6
    assert result["mint_supply_crosscheck"] == "exact_match"
    assert result["account_owner_verified"] is True
    assert result["sellability_verified"] is False
    assert result["liquidity_attestation"] is False


@pytest.mark.asyncio
async def test_rpc_reader_rejects_bad_supply_and_keeps_provider_failures_unavailable():
    mint = "11111111111111111111111111111111"

    class BadSupplyRpc:
        async def call_readonly_with_metadata(self, _method, _params):
            wrong_supply = bytearray(82)
            struct.pack_into("<Q", wrong_supply, 36, 1)
            wrong_supply[44] = 6
            wrong_supply[45] = 1
            return (
                {
                    "context": {"slot": 1},
                    "value": [
                        _global(),
                        _curve(),
                        _account(
                            "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA", bytes(wrong_supply)
                        ),
                    ],
                },
                {"provider": "unit-test"},
            )

    result = (await PumpBondingCurveReader(BadSupplyRpc()).observe_many([mint]))[mint]
    assert result["status"] == "unavailable"
    assert result["reason"] == "curve_and_mint_supply_mismatch"
    assert result["price_sol_estimate"] is None

    class OfflineRpc:
        async def call_readonly_with_metadata(self, _method, _params):
            raise RuntimeError("private endpoint detail is not surfaced")

    result = (await PumpBondingCurveReader(OfflineRpc()).observe_many([mint]))[mint]
    assert result["status"] == "unavailable"
    assert result["reason"] == "rpc_unavailable:RuntimeError"
