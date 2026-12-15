"""Verify the test harness grant table and the ingress realtime operation formats."""

import time
from collections.abc import Callable

import pytest

from vertebra.framework.realtime.auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
from vertebra.framework.realtime.live import LiveState, LiveStateRoom
from vertebra.framework.security import Principal, SecurityContext
from vertebra.server.realtime.sessions import RealtimeConnections, RealtimeRequest, encode_reply
from vertebra.testing._ingress_ops import (
    REPLY_EXPIRY,
    REPLY_PUBLISH,
    REPLY_SEND,
    REPLY_TOPIC,
    IngressGrantTable,
    decode_reply,
    encode_close_op,
    encode_frame_op,
    encode_open_op,
    encode_recheck_op,
)
from vertebra.utils.serializers import encode_msgpack_bytes

ORIGIN = "tauri://localhost"
NOW = 1_000.0
DIGEST = bytes(range(32))


class Document(LiveState):
    """A room with one typed field."""

    title: str = "Draft"


def _clock() -> Callable[[], float]:
    return lambda: NOW


def _put(table: IngressGrantTable, digest: bytes = DIGEST, *, topic: str = "room-1", expires_in: float = 30) -> bool:
    return table.put_grant(
        digest, "/live", "app", ORIGIN, topic, b"session", int((NOW + expires_in) * 1000), int((NOW + 60) * 1000)
    )


def _full_table() -> IngressGrantTable:
    table = IngressGrantTable(1, _clock())
    assert _put(table, bytes(32))
    return table


@pytest.mark.parametrize(
    ("table", "digest", "topic", "expires_in", "expected"),
    [
        pytest.param(IngressGrantTable(4, _clock()), DIGEST[:31], "room-1", 30, ValueError, id="31-byte-digest"),
        pytest.param(IngressGrantTable(4, _clock()), DIGEST, "t" * 129, 30, ValueError, id="129-byte-topic"),
        pytest.param(IngressGrantTable(4, _clock()), DIGEST, "room-1", 0, False, id="expired"),
        pytest.param(_full_table(), DIGEST, "room-1", 30, False, id="full"),
        pytest.param(IngressGrantTable(4, _clock()), DIGEST, "room-1", 30, True, id="stored"),
    ],
)
def test_grant_table_rules(
    table: IngressGrantTable, digest: bytes, topic: str, expires_in: float, expected: bool | type[Exception]
) -> None:
    """Puts follow the ingress validity, expiry, and capacity rules."""
    if isinstance(expected, bool):
        assert _put(table, digest, topic=topic, expires_in=expires_in) is expected
    else:
        with pytest.raises(expected):
            _put(table, digest, topic=topic, expires_in=expires_in)


def test_grant_table_refuses_duplicates_and_reclaims_expired() -> None:
    """A duplicate digest is refused, and an expired grant frees its slot."""
    now = [NOW]
    table = IngressGrantTable(1, lambda: now[0])
    assert _put(table, expires_in=1)
    assert not _put(table, expires_in=1)
    assert not _put(table, bytes(32))
    now[0] += 1
    assert _put(table, bytes(32))


def test_consume_returns_session_once() -> None:
    """A matching consume returns the session once; a mismatch spends the grant."""
    table = IngressGrantTable(4, _clock())
    assert _put(table)
    binding = {"mount": "/live", "audience": "app", "origin": ORIGIN}
    assert table.consume(DIGEST, **binding, topic="room-1") == b"session"
    assert table.consume(DIGEST, **binding, topic="room-1") is None

    assert _put(table)
    assert table.consume(DIGEST, **binding, topic="room-2") is None
    assert table.consume(DIGEST, **binding, topic="room-1") is None

    now = [NOW]
    expiring = IngressGrantTable(4, lambda: now[0])
    assert _put(expiring, expires_in=1)
    now[0] += 1
    assert expiring.consume(DIGEST, **binding, topic="room-1") is None


def test_operation_encoders_match_the_ingress_layout() -> None:
    """Encoders write little-endian operation bodies and clamp the open fields."""
    assert encode_frame_op(258, b"abc") == b"\x02" + (258).to_bytes(8, "little") + b"abc"
    assert encode_recheck_op(3) == b"\x03" + (3).to_bytes(8, "little")
    assert encode_close_op(3, 1008) == b"\x04" + (3).to_bytes(8, "little") + (1008).to_bytes(2, "little")
    assert encode_open_op(1, "10.0.0.7", None, b"") == (
        b"\x01" + (1).to_bytes(8, "little") + b"\x0810.0.0.7" + b"\x00\x00" + b"\x00\x00"
    )
    clamped = encode_open_op(1, "i" * 300, "o" * 70_000, b"s" * 70_000)
    assert clamped[9] == 255
    assert int.from_bytes(clamped[265:267], "little") == 65_535
    assert len(clamped) == 1 + 8 + 1 + 255 + 2 + 65_535 + 2 + 65_535


@pytest.mark.anyio
async def test_open_op_accepted_by_worker_decoder() -> None:
    """The worker accepts an encoded open, and the reply decodes to the room topic and expiry."""
    room = LiveStateRoom("doc", Document())

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
        return room

    async def authenticate(_headers: object) -> RealtimeSession | None:
        return None

    mount = LiveStateTicketMount(
        audience="project", origins=WebViewOriginPolicy(tauri=True), authenticate=authenticate, resolve_room=resolve
    )
    connections = RealtimeConnections([("/live", mount)])
    expires_at = time.time() + 60
    session = encode_msgpack_bytes(RealtimeSession(Principal(subject="editor", tenant_id="team"), expires_at))

    status, body = await connections.handle(
        RealtimeRequest(path="/live/doc", body=encode_open_op(7, "10.0.0.7", ORIGIN, session), headers={})
    )

    assert status == 200
    assert decode_reply(body) == [
        (REPLY_TOPIC, b"\x00rt:/live:doc"),
        (REPLY_EXPIRY, int(expires_at * 1000).to_bytes(8, "little")),
    ]
    assert await connections.handle(RealtimeRequest(path="/live/doc", body=encode_close_op(7, 1000), headers={})) == (
        204,
        b"",
    )


@pytest.mark.parametrize("cut", [1, 4, 6, 7])
def test_reply_decoder_round_trip_and_truncation(cut: int) -> None:
    """Reply records decode in order, and a truncated record raises."""
    body = encode_reply(direct=[b"one"], publications=[b"two"], topic="\x00rt:/live:doc", expires_at_ms=5)
    assert decode_reply(body) == [
        (REPLY_TOPIC, b"\x00rt:/live:doc"),
        (REPLY_EXPIRY, (5).to_bytes(8, "little")),
        (REPLY_SEND, b"one"),
        (REPLY_PUBLISH, b"two"),
    ]
    assert decode_reply(b"") == []
    with pytest.raises(ValueError, match="truncated"):
        decode_reply(body[:-cut])
