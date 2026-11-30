"""Verify the worker answers the realtime operations the Vertebra ingress sends."""

import asyncio
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from typing import Any

import pytest

from vertebra.framework import realtime_auth
from vertebra.framework._app import Vertebra
from vertebra.framework.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode, live_action
from vertebra.framework.realtime_auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
from vertebra.framework.security import PermissionDeniedError, Principal, SecurityContext
from vertebra.server._realtime import (
    RealtimeConnections,
    RealtimeRequest,
    collect_realtime_mounts,
    encode_reply,
    served_realtime_mounts,
)
from vertebra.utils.serializers import encode_msgpack_bytes

ORIGIN = "tauri://localhost"
ROOM_TOPIC = "\x00rt:/live:doc"

pytestmark = pytest.mark.anyio


class Document(LiveState):
    """A room with one typed field."""

    title: str = "Draft"


class LoopProbe(LiveState):
    """A room whose action records the event loop that ran it."""

    count: int = 0

    @live_action
    def touch(self) -> int:
        """Record the running loop and advance the counter."""
        _loops.append(asyncio.get_running_loop())
        self.count += 1
        return self.count


_loops: list[asyncio.AbstractEventLoop] = []


def _session(seconds: float = 60, subject: str = "editor") -> RealtimeSession:
    return RealtimeSession(Principal(subject=subject, tenant_id="team"), time.time() + seconds)


async def _authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
    return _session() if headers.get("authorization") == "Bearer verified" else None


def _mount(resolve: Any, *, socket_authenticate: Any = None) -> LiveStateTicketMount:
    return LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        authenticate=_authenticate,
        socket_authenticate=socket_authenticate,
        resolve_room=resolve,
    )


def _fixed(room: LiveStateRoom | None) -> Any:
    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
        return room

    return resolve


def _open_body(conn_id: int, *, session: bytes = b"", origin: str = ORIGIN, ip: str = "10.0.0.7") -> bytes:
    return b"".join(
        (
            b"\x01",
            conn_id.to_bytes(8, "little"),
            len(ip).to_bytes(1, "little"),
            ip.encode(),
            len(origin).to_bytes(2, "little"),
            origin.encode(),
            len(session).to_bytes(2, "little"),
            session,
        )
    )


def _op(op: int, conn_id: int, tail: bytes = b"") -> bytes:
    return op.to_bytes(1, "little") + conn_id.to_bytes(8, "little") + tail


def _request(body: bytes, *, path: str = "/live/doc", headers: Mapping[str, str] | None = None) -> RealtimeRequest:
    return RealtimeRequest(path=path, body=body, headers=dict(headers or {}))


def _records(body: bytes) -> list[tuple[int, bytes]]:
    records = []
    offset = 0
    while offset < len(body):
        kind = body[offset]
        length = int.from_bytes(body[offset + 1 : offset + 5], "little")
        records.append((kind, body[offset + 5 : offset + 5 + length]))
        offset += 5 + length
    return records


def _sync_request() -> bytes:
    return StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode()


def _field_set(state: LiveState, title: str) -> bytes:
    return StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=type(state).compute_field_id("title"),
        timestamp_ns=time.time_ns(),
        value=title,
    ).encode()


async def _open(connections: RealtimeConnections, conn_id: int = 1, session: RealtimeSession | None = None) -> None:
    status, _ = await connections.handle(
        _request(_open_body(conn_id, session=encode_msgpack_bytes(session or _session())))
    )
    assert status == 200


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, bytes]]:
    """Record room publications instead of sending them to the ingress broker."""
    calls: list[tuple[str, bytes]] = []
    monkeypatch.setattr(realtime_auth, "pubsub_publish", lambda topic, payload: calls.append((topic, bytes(payload))))
    return calls


async def test_open_with_ticket_session_returns_private_topic_and_expiry() -> None:
    """A ticket session opens the socket and the reply names the private room topic and expiry."""
    session = _session()
    connections = RealtimeConnections([("/live", _mount(_fixed(LiveStateRoom("doc", Document()))))])
    status, body = await connections.handle(_request(_open_body(1, session=encode_msgpack_bytes(session))))
    assert status == 200
    assert _records(body) == [
        (3, ROOM_TOPIC.encode()),
        (4, int(session.expires_at * 1000).to_bytes(8, "little")),
    ]
    assert len(connections) == 1


async def test_open_with_socket_credentials_uses_resolver_and_filters_headers() -> None:
    """Without a ticket the socket resolver authenticates, and the room policy sees no credentials."""
    contexts: list[SecurityContext] = []

    async def resolve(context: SecurityContext, _topic: str) -> LiveStateRoom:
        contexts.append(context)
        return LiveStateRoom("doc", Document())

    connections = RealtimeConnections([("/live", _mount(resolve, socket_authenticate=_authenticate))])
    headers = {"authorization": "Bearer verified", "x-trace": "1", "origin": ORIGIN, "cookie": "sid=1"}
    status, _ = await connections.handle(_request(_open_body(1), headers=headers))
    assert status == 200
    (context,) = contexts
    assert context.client_ip == "10.0.0.7"
    assert context.headers == {"x-trace": "1", "origin": ORIGIN}
    assert context.principal == Principal(subject="editor", tenant_id="team")


async def _deny_permission(_context: SecurityContext, _topic: str) -> LiveStateRoom:
    raise PermissionDeniedError("denied")


@pytest.mark.parametrize(
    ("body_factory", "path", "resolve", "socket_authenticate", "expected"),
    [
        (lambda: _open_body(1, session=b"\xc1"), "/live/doc", _fixed(LiveStateRoom("doc", Document())), None, 401),
        (
            lambda: _open_body(1, session=encode_msgpack_bytes(_session(-1))),
            "/live/doc",
            _fixed(LiveStateRoom("doc", Document())),
            None,
            401,
        ),
        (lambda: _open_body(1), "/live/doc", _fixed(LiveStateRoom("doc", Document())), None, 401),
        (lambda: _open_body(1), "/live/doc", _fixed(LiveStateRoom("doc", Document())), _authenticate, 401),
        (lambda: _open_body(1, session=encode_msgpack_bytes(_session())), "/live/doc", _fixed(None), None, 403),
        (lambda: _open_body(1, session=encode_msgpack_bytes(_session())), "/live/doc", _deny_permission, None, 403),
        (lambda: _open_body(1, session=encode_msgpack_bytes(_session())), "/other/doc", _fixed(None), None, 404),
        (lambda: _open_body(1)[:12], "/live/doc", _fixed(None), None, 400),
        (lambda: _op(9, 1), "/live/doc", _fixed(None), None, 400),
    ],
    ids=[
        "bad-blob",
        "expired",
        "no-socket-auth",
        "no-credential",
        "no-room",
        "permission-denied",
        "no-mount",
        "truncated",
        "unknown-op",
    ],
)
async def test_open_denials_map_to_401_and_403(
    body_factory: Callable[[], bytes], path: str, resolve: Any, socket_authenticate: Any, expected: int
) -> None:
    """Missing sessions answer 401, denied rooms 403, unknown paths 404, and malformed bodies 400."""
    connections = RealtimeConnections([("/live", _mount(resolve, socket_authenticate=socket_authenticate))])
    assert await connections.handle(_request(body_factory(), path=path)) == (expected, b"")
    assert len(connections) == 0


async def test_frame_splits_direct_and_publications_without_publisher() -> None:
    """Without a publisher a sync reply is direct and a field change becomes a publication record."""
    state = Document()
    connections = RealtimeConnections([("/live", _mount(_fixed(LiveStateRoom("doc", state))))])
    await _open(connections)

    status, body = await connections.handle(_request(_op(2, 1, _sync_request())))
    assert status == 200
    ((kind, frame),) = _records(body)
    assert kind == 1
    assert StateDeltaFrame.decode(frame).opcode == StateOpcode.SYNC_RESPONSE

    change = _field_set(state, "Renamed")
    status, body = await connections.handle(_request(_op(2, 1, change)))
    assert (status, _records(body)) == (200, [(2, change)])
    assert state.title == "Renamed"


async def test_frame_with_publisher_emits_no_publication_records(published: list[tuple[str, bytes]]) -> None:
    """A room that publishes through the mount sends its delta once, through the private topic."""
    state = Document()
    room_holder: list[LiveStateRoom] = []

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        return room_holder[0]

    mount = _mount(resolve)
    room_holder.append(LiveStateRoom("doc", state, publish_fn=mount.publish))
    connections = RealtimeConnections([("/live", mount)])
    await _open(connections)
    change = _field_set(state, "Published")
    status, body = await connections.handle(_request(_op(2, 1, change)))
    assert (status, _records(body)) == (200, [])
    assert published == [(ROOM_TOPIC, change)]


async def test_malformed_frame_is_400_and_unknown_connection_is_410() -> None:
    """A frame that is not MessagePack answers 400; operations for an unknown id answer 410."""
    connections = RealtimeConnections([("/live", _mount(_fixed(LiveStateRoom("doc", Document()))))])
    await _open(connections)
    assert await connections.handle(_request(_op(2, 1, b"\xc1\xc1"))) == (400, b"")
    assert await connections.handle(_request(_op(2, 99, _sync_request()))) == (410, b"")
    assert await connections.handle(_request(_op(3, 99))) == (410, b"")


async def test_recheck_keeps_equal_room_and_denies_other_channel() -> None:
    """A fresh room with the same channel keeps the socket; another channel denies it."""
    channel = ["doc"]

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        return LiveStateRoom(channel[0], Document())

    connections = RealtimeConnections([("/live", _mount(resolve))])
    await _open(connections)
    assert await connections.handle(_request(_op(3, 1))) == (204, b"")
    channel[0] = "other"
    assert await connections.handle(_request(_op(3, 1))) == (403, b"")


async def test_close_removes_entry_and_expired_entries_are_pruned_on_open() -> None:
    """Close drops the entry, an open prunes sessions that expired without a close, and ids are unique."""
    now = [time.time()]
    connections = RealtimeConnections(
        [("/live", _mount(_fixed(LiveStateRoom("doc", Document()))))], clock=lambda: now[0]
    )
    await _open(connections, 1, _session(0.05))
    now[0] += 0.1
    await _open(connections, 2)
    assert len(connections) == 1
    duplicate = _open_body(2, session=encode_msgpack_bytes(_session()))
    assert await connections.handle(_request(duplicate)) == (409, b"")
    assert await connections.handle(_request(_op(4, 2, (1000).to_bytes(2, "little")))) == (204, b"")
    assert len(connections) == 0
    assert await connections.handle(_request(_op(4, 7, (1000).to_bytes(2, "little")))) == (204, b"")


@pytest.fixture
def opener_loop() -> Iterator[asyncio.AbstractEventLoop]:
    """Run a second event loop in a thread, standing in for another worker thread's loop."""
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    yield loop
    loop.call_soon_threadsafe(loop.stop)
    thread.join(timeout=5)
    loop.close()


async def test_frames_run_on_the_loop_that_opened_the_connection(opener_loop: asyncio.AbstractEventLoop) -> None:
    """A frame handled on another loop runs on the loop that opened the connection."""
    state = LoopProbe()
    connections = RealtimeConnections([("/live", _mount(_fixed(LiveStateRoom("doc", state))))])
    request = _request(_open_body(1, session=encode_msgpack_bytes(_session())))
    status, _ = await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(connections.handle(request), opener_loop))
    assert status == 200
    _loops.clear()
    action = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=LoopProbe.compute_field_id("touch"),
        call_id=1,
        value={},
    ).encode()
    status, _ = await connections.handle(_request(_op(2, 1, action)))
    assert status == 200
    assert _loops == [opener_loop]
    assert asyncio.get_running_loop() is not opener_loop


def test_collect_realtime_mounts_recurses_into_nested_app() -> None:
    """Nested app prefixes join, import strings are skipped, and longer prefixes come first."""
    top = _mount(_fixed(None))
    nested = _mount(_fixed(None))
    inner = Vertebra()
    inner.mount("/live", nested)
    app = Vertebra()
    app.mount("/rt", top)
    app.mount("/api/", inner)
    app.mount("/lazy", "tests.missing:app")
    assert collect_realtime_mounts(app.mounts) == [("/api/live", nested), ("/rt", top)]


def test_served_realtime_mounts_skip_root_prefix() -> None:
    """A mount at ``/`` is never attached to the ingress, even when ``/`` is listed as served."""
    root = _mount(_fixed(None))
    live = _mount(_fixed(None))
    app = Vertebra()
    app.mount("/", root)
    app.mount("/live", live)
    assert served_realtime_mounts(app.mounts, frozenset({"/", "/live"})) == [("/live", live)]
    assert getattr(root, "_ingress_prefix", None) is None


def test_encode_reply_orders_topic_expiry_sends_and_publications() -> None:
    """Reply records carry the topic and expiry first, then direct sends, then publications."""
    body = encode_reply(direct=[b"a"], publications=[b"bc"], topic=ROOM_TOPIC, expires_at_ms=5)
    assert _records(body) == [(3, ROOM_TOPIC.encode()), (4, (5).to_bytes(8, "little")), (1, b"a"), (2, b"bc")]
    assert encode_reply() == b""
