"""Ingress grant table and realtime operation formats for the in-process ingress test harness.

The grant table follows the ingress store rules, and the encoders write the same operation
bodies the Vertebra ingress sends to the worker under the realtime handler.
"""

from collections.abc import Callable

import msgspec

__all__ = (
    "REPLY_EXPIRY",
    "REPLY_PUBLISH",
    "REPLY_SEND",
    "REPLY_TOPIC",
    "IngressGrantTable",
    "decode_reply",
    "encode_close_op",
    "encode_frame_op",
    "encode_open_op",
    "encode_recheck_op",
)

REPLY_SEND = 1
"""Reply record: bytes sent to the requesting socket."""
REPLY_PUBLISH = 2
"""Reply record: bytes published on the connection's room topic."""
REPLY_TOPIC = 3
"""Reply record: the private room topic of an accepted open."""
REPLY_EXPIRY = 4
"""Reply record: session expiry of an accepted open, Unix milliseconds as little-endian u64."""

_OP_OPEN = 1
_OP_FRAME = 2
_OP_RECHECK = 3
_OP_CLOSE = 4
_DIGEST_BYTES = 32
_MAX_FIELD_BYTES = 128
_MAX_SESSION_BYTES = 4096
_MAX_IP_BYTES = 255
_MAX_U16 = 65_535
_REPLY_KINDS = frozenset({REPLY_SEND, REPLY_PUBLISH, REPLY_TOPIC, REPLY_EXPIRY})


class _Grant(msgspec.Struct, frozen=True, gc=False):
    mount: str
    audience: str
    origin: str
    topic: str
    session: bytes
    expires_at_ms: int


class IngressGrantTable:
    """One-shot ticket grants bounded by the summed ``max_pending`` of the ingress mounts."""

    __slots__ = ("_capacity", "_clock", "_grants")

    def __init__(self, capacity: int, clock: Callable[[], float]) -> None:
        """Create an empty table.

        Args:
            capacity: Maximum number of live grants.
            clock: Unix time in seconds; the table compares expiries in whole milliseconds.
        """
        self._capacity = capacity
        self._clock = clock
        self._grants: dict[bytes, _Grant] = {}

    def put_grant(
        self,
        digest: bytes,
        mount: str,
        audience: str,
        origin: str,
        topic: str,
        session: bytes,
        expires_at_ms: int,
        session_expires_at_ms: int,
    ) -> bool:
        """Store a grant after dropping expired ones.

        Args:
            digest: SHA-256 of the ticket.
            mount: Mount prefix the grant is bound to.
            audience: Application audience the grant is bound to.
            origin: Browser origin the grant is bound to.
            topic: Room topic the grant is bound to.
            session: MessagePack session handed to the worker on open.
            expires_at_ms: Ticket expiry in Unix milliseconds.
            session_expires_at_ms: Session expiry in Unix milliseconds; the table does not use it.

        Returns:
            ``True`` when stored; ``False`` when already expired, a duplicate, or the table is full.

        Raises:
            ValueError: When the digest is not 32 bytes, a binding exceeds 128 bytes, or the
                session exceeds 4096 bytes.
        """
        if len(digest) != _DIGEST_BYTES:
            msg = f"grant digest length {len(digest)} is not {_DIGEST_BYTES} bytes"
            raise ValueError(msg)
        for name, value in (("mount", mount), ("audience", audience), ("origin", origin), ("topic", topic)):
            if len(value.encode()) > _MAX_FIELD_BYTES:
                msg = f"grant {name} exceeds {_MAX_FIELD_BYTES} bytes"
                raise ValueError(msg)
        if len(session) > _MAX_SESSION_BYTES:
            msg = f"grant session exceeds {_MAX_SESSION_BYTES} bytes"
            raise ValueError(msg)
        now_ms = self._now_ms()
        self._grants = {key: grant for key, grant in self._grants.items() if grant.expires_at_ms > now_ms}
        if expires_at_ms <= now_ms or digest in self._grants or len(self._grants) >= self._capacity:
            return False
        self._grants[bytes(digest)] = _Grant(mount, audience, origin, topic, bytes(session), expires_at_ms)
        return True

    def consume(self, digest: bytes, *, mount: str, audience: str, origin: str, topic: str) -> bytes | None:
        """Remove the grant for ``digest`` and return its session when it is live and every binding matches.

        The grant is removed before the comparison, so a mismatch spends it.
        """
        grant = self._grants.pop(digest, None)
        if grant is None or grant.expires_at_ms <= self._now_ms():
            return None
        if (grant.mount, grant.audience, grant.origin, grant.topic) != (mount, audience, origin, topic):
            return None
        return grant.session

    def _now_ms(self) -> int:
        return int(self._clock() * 1000)


def encode_open_op(conn_id: int, client_ip: str, origin: str | None, session: bytes) -> bytes:
    """Encode an ``open`` operation; the IP is clamped to 255 bytes, the origin and session to 65535."""
    ip = client_ip.encode()[:_MAX_IP_BYTES]
    origin_bytes = (origin or "").encode()[:_MAX_U16]
    session_bytes = bytes(session[:_MAX_U16])
    return b"".join(
        (
            _OP_OPEN.to_bytes(1, "little"),
            conn_id.to_bytes(8, "little"),
            len(ip).to_bytes(1, "little"),
            ip,
            len(origin_bytes).to_bytes(2, "little"),
            origin_bytes,
            len(session_bytes).to_bytes(2, "little"),
            session_bytes,
        )
    )


def encode_frame_op(conn_id: int, payload: bytes) -> bytes:
    """Encode a ``frame`` operation carrying one binary client frame."""
    return _OP_FRAME.to_bytes(1, "little") + conn_id.to_bytes(8, "little") + bytes(payload)


def encode_recheck_op(conn_id: int) -> bytes:
    """Encode a ``recheck`` operation."""
    return _OP_RECHECK.to_bytes(1, "little") + conn_id.to_bytes(8, "little")


def encode_close_op(conn_id: int, code: int) -> bytes:
    """Encode a ``close`` operation with the connection's close code."""
    return _OP_CLOSE.to_bytes(1, "little") + conn_id.to_bytes(8, "little") + code.to_bytes(2, "little")


def decode_reply(body: bytes) -> list[tuple[int, bytes]]:
    """Decode reply records ``[kind u8][len u32][bytes]`` into ``(kind, value)`` pairs.

    Raises:
        ValueError: When a record is truncated or has an unknown kind.
    """
    records: list[tuple[int, bytes]] = []
    offset = 0
    while offset < len(body):
        end = offset + 5 + int.from_bytes(body[offset + 1 : offset + 5], "little")
        if offset + 5 > len(body) or end > len(body):
            msg = "truncated realtime reply record"
            raise ValueError(msg)
        kind = body[offset]
        if kind not in _REPLY_KINDS:
            msg = f"unknown realtime reply record kind {kind}"
            raise ValueError(msg)
        records.append((kind, bytes(body[offset + 5 : end])))
        offset = end
    return records
