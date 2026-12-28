"""In-process ingress transport for LiveState sockets in the test clients.

``IngressRealtimeHarness`` plays the Vertebra ingress for every ingress-eligible
``LiveStateTicketMount`` of an app: it holds the ticket grants, admits upgrades with the ported
admission rules, and drives each socket by sending the ingress realtime operations to a real
``RealtimeConnections``. ``IngressRealtimeApp`` is the ASGI target a test session connects to.

Backpressure follows ``run_realtime_connection`` in ``realtime.rs``: a socket's sends wait once the
test holds ``SOCKET_QUEUE_DEPTH`` frames unread, room publications then buffer behind it up to
``ROOM_BROADCAST_CAPACITY``, and one more publication lags the socket, which closes ``1013`` after
the test reads the queued frames.
"""

import asyncio
import hashlib
import itertools
import re
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import msgspec

from vertebra.framework.app import Vertebra
from vertebra.framework.realtime.auth import LiveStateTicketMount
from vertebra.server.realtime.sessions import (
    _OP_CLOSE,
    _OP_FRAME,
    _OP_OPEN,
    _OP_RECHECK,
    RealtimeConnections,
    RealtimeRequest,
    collect_realtime_mounts,
    ingress_eligible_mounts,
)
from vertebra.server.realtime.sessions import _REPLY_EXPIRY as REPLY_EXPIRY
from vertebra.server.realtime.sessions import _REPLY_PUBLISH as REPLY_PUBLISH
from vertebra.server.realtime.sessions import _REPLY_SEND as REPLY_SEND
from vertebra.server.realtime.sessions import _REPLY_TOPIC as REPLY_TOPIC

__all__ = (
    "REPLY_EXPIRY",
    "REPLY_PUBLISH",
    "REPLY_SEND",
    "REPLY_TOPIC",
    "SOCKET_QUEUE_DEPTH",
    "IngressRealtimeApp",
    "IngressRealtimeHarness",
)

type AsgiReceive = Callable[[], Awaitable[dict[str, Any]]]
type AsgiSend = Callable[[dict[str, Any]], Awaitable[None]]

SOCKET_QUEUE_DEPTH = 64
"""Frames a socket holds unread by the test before its sends wait, as ``SOCKET_QUEUE_DEPTH`` in ``realtime.rs``."""

ROOM_BROADCAST_CAPACITY = 1024
"""Room publications buffered behind a full socket queue before the socket lags and closes ``1013``.

Matches ``DEFAULT_BROADCAST_CAPACITY`` in ``pubsub.rs``.
"""

_PRIVATE_TOPIC_PREFIX = "\x00rt:"
_HTTP_RESPONSE_EXTENSION = "websocket.http.response"
_CLOSE_GOING_AWAY = 1001
_CLOSE_UNSUPPORTED = 1003
_CLOSE_NO_STATUS = 1005
_CLOSE_ABNORMAL = 1006
_CLOSE_INVALID_PAYLOAD = 1007
_CLOSE_POLICY = 1008
_CLOSE_INTERNAL = 1011
_CLOSE_RESTART = 1012
_CLOSE_TRY_AGAIN = 1013


class IngressRealtimeHarness:
    """In-process stand-in for the Vertebra ingress that serves an app's LiveState mounts.

    The harness binds itself as each mount's ingress sink, so ticket grants land in its grant
    table and room publications fan out to its sockets.
    """

    __slots__ = ("_app", "_clock", "_configs", "_conn_ids", "_connections", "_grants", "_live", "_loop", "_mounts")

    def __init__(self, app: Vertebra) -> None:
        """Prepare a harness for the LiveState mounts of ``app``; call ``open`` before use."""
        self._app = app
        self._mounts: list[tuple[str, LiveStateTicketMount]] = []
        self._configs: list[IngressMountConfig] = []
        self._clock: Callable[[], float] = time.time
        self._grants = IngressGrantTable(0, time.time)
        self._connections = RealtimeConnections([])
        self._live: dict[int, _Connection] = {}
        self._conn_ids = itertools.count(1)
        self._loop: asyncio.AbstractEventLoop | None = None

    def open(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        """Attach every ingress-eligible LiveState mount and build the grant table and worker registry.

        Root-prefixed mounts keep their ASGI path, as on the Vertebra server. The harness reads
        time from the first mount's clock. Opening is all or nothing: when attaching any
        mount fails, every mount is detached and gets its server sink back before the error
        propagates.

        Args:
            loop: Event loop that serves the sockets and receives publications from other threads;
                defaults to the running loop, if any.

        Raises:
            ValueError: When a mount cannot attach, such as one mount at two prefixes.
        """
        self._loop = loop if loop is not None else _running_loop()
        mounts = ingress_eligible_mounts(collect_realtime_mounts(self._app.mounts))
        try:
            configs = [msgspec.convert(mount.ingress_config(prefix), IngressMountConfig) for prefix, mount in mounts]
            clock = mounts[0][1]._clock if mounts else time.time
            for _prefix, mount in mounts:
                mount._bind_ingress_sink(self)
            connections = RealtimeConnections(mounts, clock=clock)
        except BaseException:
            _release(mounts)
            raise
        self._configs = configs
        self._clock = clock
        self._grants = IngressGrantTable(sum(config.max_pending for config in configs), clock)
        self._mounts = mounts
        self._connections = connections

    def match(self, path: str) -> "IngressRealtimeApp | None":
        """Return the ASGI target for a WebSocket to ``path``, or ``None`` when no mount serves it."""
        matched = match_ingress_mount(self._configs, path)
        if matched is None:
            return None
        mount, topic = matched
        return IngressRealtimeApp(self, mount, path, topic)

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
        """Store a ticket grant in the harness grant table.

        Raises:
            ValueError: When the digest or a field is out of bounds.
        """
        return self._grants.put_grant(
            digest, mount, audience, origin, topic, session, expires_at_ms, session_expires_at_ms
        )

    def publish(self, topic: str, payload: bytes) -> None:
        """Queue ``payload`` for every open socket of the private room ``topic``.

        A socket already buffering ``ROOM_BROADCAST_CAPACITY`` publications lags instead and closes
        ``1013`` once its queue moves. A call from another thread or event loop hands the delivery
        to the harness loop with ``call_soon_threadsafe``.
        """
        loop = self._loop
        if loop is None or _running_loop() is loop:
            self._deliver(topic, payload)
        elif not loop.is_closed():
            loop.call_soon_threadsafe(self._deliver, topic, payload)

    def _deliver(self, topic: str, payload: bytes) -> None:
        for connection in self._live.values():
            if connection.room_topic != topic:
                continue
            if len(connection.publications) >= ROOM_BROADCAST_CAPACITY:
                connection.lagged = True
            else:
                connection.publications.append(payload)
            connection.wake.set()

    async def recheck(self) -> int:
        """Send one recheck operation per open socket and close the ones it denies.

        A ``204`` keeps the socket, ``410`` closes it ``1012``, and any other status, or a session
        already past its expiry, closes it ``1008``. A socket whose queue is full closes after the
        test reads its queued frames; the recheck does not wait for it.

        Returns:
            The number of sockets closed.
        """
        closed = 0
        for connection in list(self._live.values()):
            if connection.close_code is not None or connection.done.is_set():
                continue
            if self._now_ms() >= connection.expires_at_ms:
                code = _CLOSE_POLICY
            else:
                status, _ = await self._send_op(connection.path, encode_recheck_op(connection.conn_id))
                if status == 204:
                    continue
                code = _CLOSE_RESTART if status == 410 else _CLOSE_POLICY
            await self._close(connection, code)
            closed += 1
        return closed

    async def aclose(self) -> None:
        """Close every open socket with ``1001``, then detach the mounts and restore their server sinks.

        A socket whose queue is full closes after the test reads its queued frames; shutdown does not wait for it.
        """
        for connection in list(self._live.values()):
            await self._close(connection, _CLOSE_GOING_AWAY)
        _release(self._mounts)
        self._mounts = []
        self._configs = []

    def _now_ms(self) -> int:
        return int(self._clock() * 1000)

    async def _send_op(self, path: str, body: bytes, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
        return await self._connections.handle(RealtimeRequest(path=path, body=body, headers=headers or {}))

    async def _close(self, connection: "_Connection", code: int) -> None:
        if connection.close_code is None:
            connection.close_code = code
        connection.wake.set()
        await connection.settled.wait()


class IngressRealtimeApp:
    """ASGI WebSocket target that serves one upgrade the way the Vertebra ingress does."""

    __slots__ = ("_harness", "_mount", "_path", "_topic")

    def __init__(self, harness: IngressRealtimeHarness, mount: "IngressMountConfig", path: str, topic: str) -> None:
        """Bind the target to the matched mount and room topic."""
        self._harness = harness
        self._mount = mount
        self._path = path
        self._topic = topic

    async def __call__(self, scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None:
        """Admit the upgrade, open the connection in the worker registry, and drive the socket.

        Raises:
            ValueError: When the scope lacks the ``websocket.http.response`` extension.
        """
        if (await receive())["type"] != "websocket.connect":
            return
        if _HTTP_RESPONSE_EXTENSION not in (scope.get("extensions") or {}):
            msg = "ingress realtime transport denies with HTTP status; pass extensions=None"
            raise ValueError(msg)
        harness = self._harness
        headers = [(bytes(name).decode("latin-1"), bytes(value).decode("latin-1")) for name, value in scope["headers"]]
        admission = admit_upgrade(
            self._mount,
            self._topic,
            headers,
            secure=scope.get("scheme") == "wss",
            bind_is_loopback=True,
            grants=harness._grants,
        )
        if isinstance(admission, int):
            await _reject(send, admission)
            return
        conn_id = next(harness._conn_ids)
        accepted = await self._open(conn_id, admission, scope)
        if isinstance(accepted, int):
            await _reject(send, accepted)
            return
        await send({"type": "websocket.accept", "subprotocol": admission.selected})
        connection = _Connection(conn_id, self._path, accepted)
        harness._live[conn_id] = connection

        async def write(message: dict[str, Any]) -> None:
            connection.settled.set()
            try:
                await send(message)
            finally:
                connection.settled.clear()

        code = _CLOSE_ABNORMAL
        try:
            code = await self._run(connection, accepted.sends, receive, write)
        finally:
            del harness._live[conn_id]
            await harness._send_op(self._path, encode_close_op(conn_id, code))
            connection.done.set()
            connection.settled.set()

    async def _open(self, conn_id: int, admission: "Admission", scope: dict[str, Any]) -> "_OpenAccept | int":
        harness = self._harness
        client = scope.get("client")
        client_ip = str(client[0]) if client else "127.0.0.1"
        status, body = await harness._send_op(
            self._path,
            encode_open_op(conn_id, client_ip, admission.origin, admission.session or b""),
            dict(admission.open_headers),
        )
        if status in {401, 403}:
            return status
        accepted = _accept_open(status, body)
        if accepted is not None and accepted.expires_at_ms > harness._now_ms():
            return accepted
        await harness._send_op(self._path, encode_close_op(conn_id, _CLOSE_POLICY))
        return 401 if accepted is not None else 502

    async def _run(
        self, connection: "_Connection", sends: tuple[bytes, ...], receive: AsgiReceive, send: AsgiSend
    ) -> int:
        for payload in sends:
            await send({"type": "websocket.send", "bytes": payload})
        pump = asyncio.ensure_future(_pump(receive, connection))
        try:
            while True:
                code = self._server_close_code(connection)
                if code is not None:
                    await send({"type": "websocket.close", "code": code})
                    return code
                if connection.publications:
                    await send({"type": "websocket.send", "bytes": connection.publications.popleft()})
                    continue
                if connection.incoming:
                    code = await self._client_message(connection, connection.incoming.popleft(), send)
                    if code is not None:
                        return code
                    continue
                connection.wake.clear()
                await connection.wake.wait()
        finally:
            pump.cancel()

    def _server_close_code(self, connection: "_Connection") -> int | None:
        if self._harness._now_ms() >= connection.expires_at_ms:
            return _CLOSE_POLICY
        if connection.close_code is not None:
            return connection.close_code
        return _CLOSE_TRY_AGAIN if connection.lagged else None

    async def _client_message(self, connection: "_Connection", message: dict[str, Any], send: AsgiSend) -> int | None:
        if message["type"] == "websocket.disconnect":
            return int(message.get("code", _CLOSE_NO_STATUS))
        payload = message.get("bytes")
        code = _CLOSE_UNSUPPORTED if payload is None else await self._frame(connection, bytes(payload), send)
        if code is not None:
            await send({"type": "websocket.close", "code": code})
        return code

    async def _frame(self, connection: "_Connection", payload: bytes, send: AsgiSend) -> int | None:
        status, body = await self._harness._send_op(connection.path, encode_frame_op(connection.conn_id, payload))
        if status == 400:
            return _CLOSE_INVALID_PAYLOAD
        if status == 410:
            return _CLOSE_RESTART
        if status != 200:
            return _CLOSE_INTERNAL
        try:
            records = decode_reply(body)
        except ValueError:
            return _CLOSE_INTERNAL
        for kind, value in records:
            if kind == REPLY_SEND:
                await send({"type": "websocket.send", "bytes": value})
            elif kind == REPLY_PUBLISH:
                self._harness.publish(connection.room_topic, value)
        return None


class _OpenAccept(msgspec.Struct, frozen=True, gc=False):
    room_topic: str
    expires_at_ms: int
    sends: tuple[bytes, ...]


class _Connection:
    """State the ingress keeps for one accepted socket."""

    __slots__ = (
        "close_code",
        "conn_id",
        "done",
        "expires_at_ms",
        "incoming",
        "lagged",
        "path",
        "publications",
        "room_topic",
        "settled",
        "wake",
    )

    def __init__(self, conn_id: int, path: str, accepted: _OpenAccept) -> None:
        self.conn_id = conn_id
        self.path = path
        self.room_topic = accepted.room_topic
        self.expires_at_ms = accepted.expires_at_ms
        self.publications: deque[bytes] = deque()
        self.incoming: deque[dict[str, Any]] = deque()
        self.lagged = False
        self.close_code: int | None = None
        self.wake = asyncio.Event()
        self.done = asyncio.Event()
        self.settled = asyncio.Event()
        """Set while a send waits on a full socket queue and once the socket has finished."""


def _release(mounts: list[tuple[str, LiveStateTicketMount]]) -> None:
    for _prefix, mount in mounts:
        mount._detach_ingress()
        mount._bind_ingress_sink(None)


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


async def _pump(receive: AsgiReceive, connection: _Connection) -> None:
    while True:
        message = await receive()
        connection.incoming.append(message)
        connection.wake.set()
        if message["type"] == "websocket.disconnect":
            return


def _accept_open(status: int, body: bytes) -> _OpenAccept | None:
    if status != 200:
        return None
    try:
        records = decode_reply(body)
    except ValueError:
        return None
    room_topic: str | None = None
    expires_at_ms: int | None = None
    sends: list[bytes] = []
    for kind, value in records:
        if kind == REPLY_SEND:
            sends.append(value)
        elif kind == REPLY_TOPIC and room_topic is None and value.startswith(_PRIVATE_TOPIC_PREFIX.encode()):
            try:
                room_topic = value.decode()
            except UnicodeDecodeError:
                return None
        elif kind == REPLY_EXPIRY and expires_at_ms is None and len(value) == 8:
            expires_at_ms = int.from_bytes(value, "little")
        else:
            return None
    if room_topic is None or expires_at_ms is None:
        return None
    return _OpenAccept(room_topic, expires_at_ms, tuple(sends))


async def _reject(send: AsgiSend, status: int) -> None:
    await send(
        {"type": "websocket.http.response.start", "status": status, "headers": [(b"cache-control", b"no-store")]}
    )
    await send({"type": "websocket.http.response.body", "body": b""})


_DIGEST_BYTES = 32
_MAX_FIELD_BYTES = 128
_MAX_SESSION_BYTES = 4096
_MAX_IP_BYTES = 255
_MAX_U16 = 65_535
_REPLY_KINDS = frozenset({REPLY_SEND, REPLY_PUBLISH, REPLY_TOPIC, REPLY_EXPIRY})
_TICKET_PREFIX = "vertebra.ticket."
_TICKET = re.compile(r"[A-Za-z0-9_-]{43}")
_TOPIC = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")
_PROTOCOL_HEADER = "sec-websocket-protocol"
_FORBIDDEN = 403
_UNAUTHORIZED = 401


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


class IngressMountConfig(msgspec.Struct, frozen=True):
    """One realtime mount as the ingress sees it, built from ``LiveStateTicketMount.ingress_config``."""

    path_prefix: str
    audience: str
    origins: tuple[str, ...]
    protocols: tuple[str, ...]
    socket_credentials: bool
    cookie_credentials: bool
    recheck_ms: int
    max_pending: int
    allow_insecure_loopback: bool


class Admission(msgspec.Struct, frozen=True):
    """An admitted upgrade and the request headers forwarded to the worker with ``open``."""

    topic: str
    origin: str | None
    selected: str | None
    session: bytes | None
    open_headers: tuple[tuple[str, str], ...]


def match_ingress_mount(mounts: Sequence[IngressMountConfig], path: str) -> tuple[IngressMountConfig, str] | None:
    """Return the mount and topic when ``path`` is ``{path_prefix}/{topic}`` with a valid topic.

    Longer prefixes are tried first; a prefix whose remainder is not a valid topic falls through
    to the next one.
    """
    for mount in sorted(mounts, key=lambda candidate: len(candidate.path_prefix), reverse=True):
        if not path.startswith(mount.path_prefix + "/"):
            continue
        topic = path[len(mount.path_prefix) + 1 :]
        if _TOPIC.fullmatch(topic):
            return mount, topic
    return None


def admit_upgrade(
    mount: IngressMountConfig,
    topic: str,
    headers: Sequence[tuple[str, str]],
    *,
    secure: bool,
    bind_is_loopback: bool,
    grants: IngressGrantTable,
) -> Admission | int:
    """Run the ingress admission checks for an upgrade to ``{path_prefix}/{topic}``.

    Args:
        mount: The matched mount.
        topic: The room topic from the path.
        headers: Request headers as ``(name, value)`` pairs.
        secure: Whether the upgrade arrived over TLS.
        bind_is_loopback: Whether the server binds a loopback address.
        grants: The ingress grant table; the ticket path consumes from it.

    Returns:
        The admission, or the HTTP status that rejects the upgrade.
    """
    if not (secure or (mount.allow_insecure_loopback and bind_is_loopback)):
        return _FORBIDDEN
    origins = _values(headers, "origin")
    origin: str | None = None
    if len(origins) > 1:
        return _FORBIDDEN
    if origins:
        if origins[0] not in mount.origins:
            return _FORBIDDEN
        origin = origins[0]
    ticket, invalid, selected = _parse_offer(_values(headers, _PROTOCOL_HEADER), mount.protocols)
    if invalid:
        return _FORBIDDEN
    session: bytes | None = None
    if ticket is not None:
        if origin is None or selected is None:
            return _FORBIDDEN
        session = grants.consume(
            hashlib.sha256(ticket.encode("ascii")).digest(),
            mount=mount.path_prefix,
            audience=mount.audience,
            origin=origin,
            topic=topic,
        )
        if session is None:
            return _UNAUTHORIZED
    elif not mount.socket_credentials or (origin is None and not _has_bearer(headers)):
        return _UNAUTHORIZED
    keep_cookie = mount.cookie_credentials and origin is not None
    return Admission(
        topic=topic,
        origin=origin,
        selected=selected,
        session=session,
        open_headers=_open_headers(headers, ticket=ticket is not None, keep_cookie=keep_cookie),
    )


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


def _values(headers: Sequence[tuple[str, str]], name: str) -> list[str]:
    return [value for key, value in headers if key.lower() == name]


def _visible_ascii(value: str) -> bool:
    return all(char == "\t" or " " <= char <= "~" for char in value)


def _parse_offer(values: Sequence[str], protocols: Sequence[str]) -> tuple[str | None, bool, str | None]:
    invalid = not all(_visible_ascii(value) for value in values)
    items = [
        item for value in values if _visible_ascii(value) for raw in value.split(",") if (item := raw.strip(" \t"))
    ]
    ticket: str | None = None
    for item in items:
        if not item.startswith(_TICKET_PREFIX):
            continue
        candidate = item.removeprefix(_TICKET_PREFIX)
        if invalid or ticket is not None or not _TICKET.fullmatch(candidate):
            invalid = True
            ticket = None
        else:
            ticket = candidate
    selected = next(
        (protocol for protocol in protocols if not protocol.startswith(_TICKET_PREFIX) and protocol in items),
        None,
    )
    return ticket, invalid, selected


def _has_bearer(headers: Sequence[tuple[str, str]]) -> bool:
    values = _values(headers, "authorization")
    return bool(values) and _visible_ascii(values[0]) and values[0][:7].lower() == "bearer "


def _open_headers(
    headers: Sequence[tuple[str, str]], *, ticket: bool, keep_cookie: bool
) -> tuple[tuple[str, str], ...]:
    dropped = {_PROTOCOL_HEADER}
    if ticket:
        dropped.add("authorization")
    if ticket or not keep_cookie:
        dropped.add("cookie")
    return tuple((name.lower(), value) for name, value in headers if name.lower() not in dropped)
