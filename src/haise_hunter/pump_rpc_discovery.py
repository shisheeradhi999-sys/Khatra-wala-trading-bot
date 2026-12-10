"""Bounded public Solana RPC fallback for Pump launches and migrations."""

from __future__ import annotations

import asyncio
import binascii
import hashlib
import json
import struct
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import base58
import httpx
import websockets
from solders.pubkey import Pubkey

from haise_hunter.provider_health import provider_health

PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
SOURCE = "solana_pump_rpc"
RPC = "https://api.mainnet-beta.solana.com"
WS = "wss://api.mainnet-beta.solana.com"
_NAMES = {
    "Create": "create",
    "CreateV2": "create_v2",
    "Migrate": "migrate",
    "MigrateV2": "migrate_v2",
}
_DISCRIMINATORS = {
    hashlib.sha256(f"global:{name}".encode()).digest()[:8]: name for name in _NAMES.values()
}


def _create_fields(data: bytes) -> dict[str, str]:
    offset = 8
    result = {}
    for key, limit in (("name", 32), ("symbol", 13), ("uri", 200)):
        size = struct.unpack_from("<I", data, offset)[0]
        offset += 4
        if size > limit or offset + size > len(data):
            raise ValueError("Invalid Pump creation string")
        result[key] = data[offset : offset + size].decode("utf-8")
        offset += size
    result["creator"] = str(Pubkey.from_bytes(data[offset : offset + 32]))
    return result


def discovery_events(tx: dict[str, Any], signature: str, slot: int) -> list[dict[str, Any]]:
    """Decode successful, confirmed Pump instructions using account indices in the official IDL."""
    meta = tx.get("meta")
    transaction = tx.get("transaction")
    if not isinstance(meta, dict) or meta.get("err", True) is not None:
        return []
    if not isinstance(transaction, dict) or tx.get("slot") != slot:
        return []
    signatures = transaction.get("signatures") or []
    if not signatures or signatures[0] != signature:
        return []
    message = transaction.get("message") or {}
    instructions = list(message.get("instructions") or [])
    for inner in meta.get("innerInstructions") or []:
        instructions.extend(inner.get("instructions") or [])
    events = {}
    for instruction in instructions:
        if instruction.get("programId") != PROGRAM:
            continue
        data = instruction.get("data")
        accounts = instruction.get("accounts")
        if not isinstance(data, str) or len(data) > 2048 or not isinstance(accounts, list):
            continue
        try:
            decoded = base58.b58decode(data)
            kind = _DISCRIMINATORS.get(decoded[:8])
            if kind in {"create", "create_v2"}:
                event = {
                    "txType": "create",
                    "mint": str(Pubkey.from_string(accounts[0])),
                    "bondingCurveKey": str(Pubkey.from_string(accounts[2])),
                    **_create_fields(decoded),
                }
            elif kind in {"migrate", "migrate_v2"}:
                curve_index = 3 if kind == "migrate" else 4
                event = {
                    "txType": "migration",
                    "mint": str(Pubkey.from_string(accounts[2])),
                    "bondingCurveKey": str(Pubkey.from_string(accounts[curve_index])),
                }
            else:
                continue
        except (ValueError, TypeError, IndexError, struct.error, binascii.Error):
            continue
        events[event["txType"], event["mint"]] = {
            **event,
            "slot": slot,
            "signature": signature,
            "blockTime": tx.get("blockTime"),
            "_haise_source": SOURCE,
        }
    return list(events.values())


def _is_discovery_log(logs: list[str]) -> bool:
    # Track calls so another program cannot trigger a fetch by logging identical text.
    stack: list[str] = []
    for log in logs:
        fields = log.split()
        if len(fields) >= 3 and fields[0] == "Program" and fields[2] == "invoke":
            stack.append(fields[1])
        elif len(fields) >= 3 and fields[0] == "Program" and fields[2] in {"success", "failed:"}:
            if stack and stack[-1] == fields[1]:
                stack.pop()
        elif log.startswith("Program log: Instruction: ") and stack and stack[-1] == PROGRAM:
            if log.removeprefix("Program log: Instruction: ") in _NAMES:
                return True
    return False


async def run_pump_rpc_discovery(
    primary_ready: Callable[[], bool], enqueue: Callable[[dict[str, Any]], Awaitable[None]]
) -> None:
    """Use at most one public connection and one transaction lookup per second."""
    delay = 2.0
    exhausted_until = 0.0
    loop = asyncio.get_running_loop()
    async with httpx.AsyncClient(timeout=4, trust_env=False) as client:
        while True:
            if primary_ready():
                await asyncio.sleep(15)
                continue
            try:
                async with websockets.connect(
                    WS, open_timeout=8, close_timeout=2, max_queue=16
                ) as ws:
                    await ws.send(
                        json.dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": 1,
                                "method": "logsSubscribe",
                                "params": [{"mentions": [PROGRAM]}, {"commitment": "confirmed"}],
                            }
                        )
                    )
                    ack = json.loads(await asyncio.wait_for(ws.recv(), 8))
                    if ack.get("id") != 1 or not isinstance(ack.get("result"), int):
                        raise ValueError("Public RPC rejected logsSubscribe")
                    sub = ack["result"]
                    delay = 2.0
                    while not primary_ready():
                        try:
                            frame = json.loads(await asyncio.wait_for(ws.recv(), 10))
                        except TimeoutError:
                            continue
                        if frame.get("method") != "logsNotification":
                            continue
                        params = frame.get("params") or {}
                        if params.get("subscription") != sub:
                            continue
                        result = params.get("result") or {}
                        value = result.get("value") or {}
                        slot = (result.get("context") or {}).get("slot")
                        sig = value.get("signature")
                        if (
                            value.get("err", True) is not None
                            or not isinstance(sig, str)
                            or not isinstance(slot, int)
                            or not _is_discovery_log(value.get("logs") or [])
                            or loop.time() < exhausted_until
                        ):
                            continue
                        received_at = datetime.now(UTC).isoformat()
                        exhausted_until = loop.time() + 1.0
                        try:
                            response = await client.post(
                                RPC,
                                json={
                                    "jsonrpc": "2.0",
                                    "id": 1,
                                    "method": "getTransaction",
                                    "params": [
                                        sig,
                                        {
                                            "commitment": "confirmed",
                                            "encoding": "jsonParsed",
                                            "maxSupportedTransactionVersion": 0,
                                        },
                                    ],
                                },
                            )
                            if response.status_code == 429:
                                exhausted_until = loop.time() + 60
                            response.raise_for_status()
                            tx = response.json().get("result")
                            if isinstance(tx, dict):
                                for event in discovery_events(tx, sig, slot):
                                    await enqueue({**event, "_haise_received_at": received_at})
                        except (httpx.HTTPError, ValueError) as exc:
                            await provider_health.record(
                                SOURCE,
                                configured=True,
                                healthy=False,
                                error_code=type(exc).__name__,
                            )
            except (
                OSError,
                ValueError,
                TimeoutError,
                websockets.exceptions.WebSocketException,
            ) as exc:
                await provider_health.record(
                    SOURCE, configured=True, healthy=False, error_code=type(exc).__name__
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 120)
