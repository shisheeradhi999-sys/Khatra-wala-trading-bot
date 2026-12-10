from datetime import UTC, datetime
from struct import pack

import base58
from solders.pubkey import Pubkey

from haise_hunter.narrative import parse_j7_post
from haise_hunter.pump_rpc_discovery import PROGRAM, _is_discovery_log, discovery_events


def test_rpc_requires_confirmed_matching_transaction_and_pump_instruction():
    mint = str(Pubkey.new_unique())
    creator = Pubkey.new_unique()
    curve = str(Pubkey.new_unique())
    fields = b"".join(pack("<I", len(value)) + value for value in (b"Token", b"TKN", b""))
    payload = bytes([214, 144, 76, 236, 95, 139, 49, 180]) + fields + bytes(creator)
    instruction = {
        "programId": PROGRAM,
        "accounts": [mint, str(Pubkey.new_unique()), curve],
        "data": base58.b58encode(payload).decode(),
    }
    tx = {
        "transaction": {"signatures": ["s"], "message": {"instructions": [instruction]}},
        "meta": {"err": None},
        "slot": 42,
        "blockTime": 1700000000,
    }
    events = discovery_events(tx, "s", 42)
    assert len(events) == 1
    assert events[0]["mint"] == mint
    assert events[0]["creator"] == str(creator)
    assert events[0]["name"] == "Token"
    assert "liquiditySol" not in events[0]
    assert discovery_events(tx, "s", 43) == []
    assert discovery_events(tx, "wrong-signature", 42) == []
    assert discovery_events({**tx, "meta": {"err": {"failed": True}}}, "s", 42) == []
    instruction["programId"] = str(Pubkey.new_unique())
    assert discovery_events(tx, "s", 42) == []


def test_rpc_log_does_not_confuse_nested_program_marker():
    top = f"Program {PROGRAM} invoke [1]"
    nested = f"Program {Pubkey.new_unique()} invoke [2]"
    log = "Program log: Instruction: CreateV2"
    assert _is_discovery_log([top, log])
    assert not _is_discovery_log([top, nested, log])


def test_j7_uses_millisecond_publication_timestamp_and_ignores_media_patch():
    received = datetime(2026, 12, 1, 12, 0, 2, tzinfo=UTC)
    stamp = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    row = {
        "type": "TWEET",
        "id": "10",
        "text": "New Solana listing",
        "createdAt": int(stamp.timestamp() * 1000),
        "author": {"handle": "Source"},
    }
    post = parse_j7_post("tweet", row, received)
    assert post and post.published_at == stamp and post.detected_at == received
    assert post.provider_event_at is None
    assert post.author_handle == "source"
    assert parse_j7_post("tweet_update", row, received) is None
    assert (
        parse_j7_post("external_message", {**row, "type": "TIKTOK_VIDEO_UPDATE"}, received) is None
    )
