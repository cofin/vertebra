"""Worker side of the authorized LiveState sockets that the Vertebra ingress serves.

The ingress authorizes each upgrade, holds the socket, and fans room publications out without
Python. It sends four operations under ``REALTIME_HANDLER_ID``: ``open`` once per connection,
``frame`` once per client frame, ``recheck`` once per recheck interval, and ``close`` once at
the end. This module answers them through the ``LiveStateTicketMount`` that owns the path.
"""

import asyncio
import heapq
import logging
import os
import threading
import time
import weakref
from collections.abc import Callable, Coroutine, Iterable, Mapping, Sequence
from typing import Any

import msgspec

from vertebra.framework.app import Vertebra
from vertebra.framework.realtime.auth import LiveStateTicketMount, RoomSocket
from vertebra.utils.serializers import decode_json

__all__ = (
    "RealtimeConnections",
    "RealtimeRequest",
    "collect_realtime_mounts",
    "encode_reply",
    "ingress_eligible_mounts",
    "ingress_realtime_prefixes",
    "served_realtime_mounts",
    "shared_connections",
)

logger = logging.getLogger(__name__)

_OP_OPEN = 1
_OP_FRAME = 2
_OP_RECHECK = 3
_OP_CLOSE = 4
_REPLY_SEND = 1
_REPLY_PUBLISH = 2
_REPLY_TOPIC = 3
_REPLY_EXPIRY = 4
_PRUNE_BATCH = 64
_EMPTY = b""

_SHARED_LOCK = threading.Lock()
_SHARED: "weakref.WeakValueDictionary[tuple[tuple[str, int], ...], RealtimeConnections]" = weakref.WeakValueDictionary()


class RealtimeRequest(msgspec.Struct, frozen=True):
    """A realtime operation copied out of its worker request batch."""

    path: str
    """Request path, ``{prefix}/{topic}``."""
    body: bytes
    """Operation body."""
    headers: Any
    """Forwarded request headers; any object with ``items()`` yielding name and value."""


def collect_realtime_mounts(
    mounts: Iterable[tuple[str, Any, str]], *, parent: str = ""
) -> list[tuple[str, LiveStateTicketMount]]:
    """Return every mounted ``LiveStateTicketMount`` with its full prefix, longest prefix first.

    Import-string mounts are skipped; nested ``Vertebra`` mounts are searched with their prefixes
    joined.

    Args:
        mounts: ``(prefix, target, protocol)`` tuples as ``Vertebra.mounts`` holds them.
        parent: Prefix of the application that holds ``mounts``.
    """
    found: list[tuple[str, LiveStateTicketMount]] = []
    for prefix, target, _protocol in mounts:
        if isinstance(target, str):
            continue
        joined = _join_prefix(parent, prefix)
        if isinstance(target, LiveStateTicketMount):
            found.append((joined, target))
        elif isinstance(target, Vertebra):
            found.extend(collect_realtime_mounts(target.mounts, parent=joined))
    return sorted(found, key=lambda pair: len(pair[0]), reverse=True)


def ingress_eligible_mounts(
    found: Sequence[tuple[str, LiveStateTicketMount]],
) -> list[tuple[str, LiveStateTicketMount]]:
    """Drop root-prefixed mounts, which the ingress cannot route, so they keep serving over ASGI.

    Args:
        found: ``(prefix, mount)`` pairs, as ``collect_realtime_mounts`` returns them.
    """
    return [pair for pair in found if pair[0] != "/"]


def served_realtime_mounts(
    mounts: Iterable[tuple[str, Any, str]], served: frozenset[str]
) -> list[tuple[str, LiveStateTicketMount]]:
    """Return the LiveState mounts under ``mounts`` that the ingress serves at one of ``served``.

    Args:
        mounts: ``(prefix, target, protocol)`` tuples as ``Vertebra.mounts`` holds them.
        served: Prefixes from ``ingress_realtime_prefixes``.
    """
    return [pair for pair in ingress_eligible_mounts(collect_realtime_mounts(mounts)) if pair[0] in served]


def ingress_realtime_prefixes() -> frozenset[str]:
    """Return the realtime mount prefixes the ingress serves, from ``VERTEBRA_OFFLOAD_CONFIG``."""
    raw = os.environ.get("VERTEBRA_OFFLOAD_CONFIG")
    if not raw:
        return frozenset()
    try:
        config = decode_json(raw)
    except (msgspec.DecodeError, ValueError):
        return frozenset()
    entries = config.get("realtime_mounts") if isinstance(config, dict) else None
    if not isinstance(entries, list):
        return frozenset()
    return frozenset(
        entry["path_prefix"]
        for entry in entries
        if isinstance(entry, dict) and isinstance(entry.get("path_prefix"), str)
    )


def encode_reply(
    *,
    direct: Sequence[bytes] = (),
    publications: Sequence[bytes] = (),
    topic: str | None = None,
    expires_at_ms: int | None = None,
) -> bytes:
    """Encode reply records ``[kind u8][len u32][bytes]`` for the ingress.

    Args:
        direct: Frames sent to this socket only.
        publications: Frames published on the connection's room topic.
        topic: Private room topic of an accepted ``open``.
        expires_at_ms: Session expiry of an accepted ``open``, in Unix milliseconds.
    """
    out = bytearray()
    if topic is not None:
        encoded = topic.encode()
        out += _REPLY_TOPIC.to_bytes(1, "little") + len(encoded).to_bytes(4, "little") + encoded
    if expires_at_ms is not None:
        out += _REPLY_EXPIRY.to_bytes(1, "little") + (8).to_bytes(4, "little") + expires_at_ms.to_bytes(8, "little")
    for kind, frames in ((_REPLY_SEND, direct), (_REPLY_PUBLISH, publications)):
        for frame in frames:
            out += kind.to_bytes(1, "little") + len(frame).to_bytes(4, "little") + frame
    return bytes(out)


class RealtimeConnections:
    """Connection registry for the realtime operations of one worker process.

    Entries map a connection id to its mount, room socket, and the event loop that opened it.
    Frames and rechecks run on that loop; ``handle`` forwards to it when called on another loop.
    """

    def __init__(
        self, mounts: Sequence[tuple[str, LiveStateTicketMount]], *, clock: Callable[[], float] = time.time
    ) -> None:
        """Attach each mount to the ingress at its prefix.

        Args:
            mounts: ``(prefix, mount)`` pairs, as ``collect_realtime_mounts`` returns them.
            clock: Wall-clock seconds compared with session expiry when pruning; tests inject a fake clock.
        """
        self._mounts = tuple(sorted(mounts, key=lambda pair: len(pair[0]), reverse=True))
        for prefix, mount in self._mounts:
            mount.attach_ingress(prefix)
        self._entries: dict[int, _Entry] = {}
        self._expiry: list[tuple[float, int]] = []
        self._lock = threading.Lock()
        self._clock = clock

    def __len__(self) -> int:
        """Return the number of open connections."""
        with self._lock:
            return len(self._entries)

    async def handle(self, request: RealtimeRequest) -> tuple[int, bytes]:
        """Answer one realtime operation with an HTTP status and reply records.

        Never raises: an unknown operation answers 400 and an unexpected error answers 500.
        """
        try:
            body = request.body
            if len(body) < 9:
                return 400, _EMPTY
            view = memoryview(body)
            op = view[0]
            conn_id = int.from_bytes(view[1:9], "little")
            if op == _OP_OPEN:
                return await self._open(request, conn_id, view)
            if op == _OP_CLOSE:
                with self._lock:
                    closed = self._entries.pop(conn_id, None)
                if closed is not None:
                    closed.mount.close_socket(closed.socket)
                return 204, _EMPTY
            if op not in {_OP_FRAME, _OP_RECHECK}:
                return 400, _EMPTY
            with self._lock:
                entry = self._entries.get(conn_id)
            if entry is None:
                return 410, _EMPTY
            if op == _OP_FRAME:
                return await _on_loop(entry.loop, self._frame(entry, bytes(view[9:])))
            return await _on_loop(entry.loop, self._recheck(entry))
        except Exception:
            logger.exception("Realtime operation failed")
            return 500, _EMPTY

    def _match(self, path: str) -> tuple[LiveStateTicketMount, str] | None:
        for prefix, mount in self._mounts:
            if path.startswith(prefix + "/"):
                return mount, path[len(prefix) + 1 :]
        return None

    def _prune(self, now: float) -> None:
        pruned: list[_Entry] = []
        with self._lock:
            for _ in range(_PRUNE_BATCH):
                if not self._expiry or self._expiry[0][0] > now:
                    break
                expires_at, conn_id = heapq.heappop(self._expiry)
                entry = self._entries.get(conn_id)
                if entry is not None and entry.expires_at == expires_at:
                    del self._entries[conn_id]
                    pruned.append(entry)
            if len(self._expiry) > 2 * len(self._entries) + _PRUNE_BATCH:
                self._expiry = [(entry.expires_at, conn_id) for conn_id, entry in self._entries.items()]
                heapq.heapify(self._expiry)
        for entry in pruned:
            entry.mount.close_socket(entry.socket)

    async def _open(self, request: RealtimeRequest, conn_id: int, view: memoryview) -> tuple[int, bytes]:
        matched = self._match(request.path)
        if matched is None:
            return 404, _EMPTY
        if len(view) < 10:
            return 400, _EMPTY
        mount, topic = matched
        ip_end = 10 + view[9]
        origin_end = ip_end + 2 + int.from_bytes(view[ip_end : ip_end + 2], "little")
        session_end = origin_end + 2 + int.from_bytes(view[origin_end : origin_end + 2], "little")
        if session_end != len(view):
            return 400, _EMPTY
        client_ip = bytes(view[10:ip_end]).decode("utf-8", "replace")
        origin = bytes(view[ip_end + 2 : origin_end]).decode("utf-8", "replace") or None
        session = bytes(view[origin_end + 2 : session_end]) or None
        self._prune(self._clock())
        with self._lock:
            if conn_id in self._entries:
                return 409, _EMPTY
        headers: Mapping[str, str] = {name.lower(): value for name, value in request.headers.items()}
        result = await mount.open_socket(
            topic=topic, origin=origin, client_ip=client_ip, headers=headers, session=session
        )
        if isinstance(result, int):
            return result, _EMPTY
        expires_at = result.session.expires_at
        entry = _Entry(mount=mount, socket=result, loop=asyncio.get_running_loop(), expires_at=expires_at)
        duplicate = False
        with self._lock:
            if conn_id in self._entries:
                duplicate = True
            else:
                self._entries[conn_id] = entry
                heapq.heappush(self._expiry, (expires_at, conn_id))
        if duplicate:
            mount.close_socket(result)
            return 409, _EMPTY
        return 200, encode_reply(topic=mount.room_topic(result), expires_at_ms=int(expires_at * 1000))

    async def _frame(self, entry: "_Entry", payload: bytes) -> tuple[int, bytes]:
        try:
            direct, publications = await entry.mount.socket_frame(entry.socket, payload)
        except ValueError:
            return 400, _EMPTY
        return 200, encode_reply(direct=direct, publications=publications)

    async def _recheck(self, entry: "_Entry") -> tuple[int, bytes]:
        return (204 if await entry.mount.recheck_socket(entry.socket) else 403), _EMPTY


def shared_connections(mounts: Sequence[tuple[str, LiveStateTicketMount]]) -> RealtimeConnections:
    """Return the process-wide registry for ``mounts``.

    Embedded workers run one ``Worker`` per Python thread over the same mount objects, and the
    ingress may send a connection's operations to any of them, so they share one registry.
    """
    key = tuple((prefix, id(mount)) for prefix, mount in mounts)
    with _SHARED_LOCK:
        connections = _SHARED.get(key)
        if connections is None:
            connections = _SHARED[key] = RealtimeConnections(mounts)
        return connections


class _Entry(msgspec.Struct, frozen=True):
    mount: LiveStateTicketMount
    socket: RoomSocket
    loop: asyncio.AbstractEventLoop
    expires_at: float


def _join_prefix(parent: str, prefix: str) -> str:
    return "/" + "/".join(part for part in (parent.strip("/"), prefix.strip("/")) if part)


async def _on_loop[T](loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T]) -> T:
    if loop is asyncio.get_running_loop() or loop.is_closed() or not loop.is_running():
        return await coro
    return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, loop))
