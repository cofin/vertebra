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
import itertools
import time
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any

import msgspec

from vertebra.framework._app import Vertebra
from vertebra.framework.realtime_auth import LiveStateTicketMount
from vertebra.server._realtime import (
    RealtimeConnections,
    RealtimeRequest,
    collect_realtime_mounts,
    ingress_eligible_mounts,
)
from vertebra.testing._ingress_admission import Admission, IngressMountConfig, admit_upgrade, match_ingress_mount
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

__all__ = ("ROOM_BROADCAST_CAPACITY", "SOCKET_QUEUE_DEPTH", "IngressRealtimeApp", "IngressRealtimeHarness")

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
        mount fails, every mount is detached and gets its native sink back before the error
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
        """Close every open socket with ``1001``, then detach the mounts and restore their native sinks.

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

    async def _close(self, connection: _Connection, code: int) -> None:
        if connection.close_code is None:
            connection.close_code = code
        connection.wake.set()
        await connection.settled.wait()


class IngressRealtimeApp:
    """ASGI WebSocket target that serves one upgrade the way the Vertebra ingress does."""

    __slots__ = ("_harness", "_mount", "_path", "_topic")

    def __init__(self, harness: IngressRealtimeHarness, mount: IngressMountConfig, path: str, topic: str) -> None:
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

    async def _open(self, conn_id: int, admission: Admission, scope: dict[str, Any]) -> _OpenAccept | int:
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
        self, connection: _Connection, sends: tuple[bytes, ...], receive: AsgiReceive, send: AsgiSend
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

    def _server_close_code(self, connection: _Connection) -> int | None:
        if self._harness._now_ms() >= connection.expires_at_ms:
            return _CLOSE_POLICY
        if connection.close_code is not None:
            return connection.close_code
        return _CLOSE_TRY_AGAIN if connection.lagged else None

    async def _client_message(self, connection: _Connection, message: dict[str, Any], send: AsgiSend) -> int | None:
        if message["type"] == "websocket.disconnect":
            return int(message.get("code", _CLOSE_NO_STATUS))
        payload = message.get("bytes")
        code = _CLOSE_UNSUPPORTED if payload is None else await self._frame(connection, bytes(payload), send)
        if code is not None:
            await send({"type": "websocket.close", "code": code})
        return code

    async def _frame(self, connection: _Connection, payload: bytes, send: AsgiSend) -> int | None:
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
