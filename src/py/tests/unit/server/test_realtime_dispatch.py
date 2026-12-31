"""Verify the worker answers the realtime operations the Vertebra ingress sends."""

import asyncio
import gc
import os
import subprocess
import sys
import threading
import time
import weakref
from collections.abc import Callable, Iterator, Mapping
from typing import Any

import msgspec
import pytest

from vertebra.framework.app import Vertebra
from vertebra.framework.realtime import auth as realtime_auth
from vertebra.framework.realtime.auth import LiveStateTicketMount, RealtimeSession, WebViewOriginPolicy
from vertebra.framework.realtime.channels import ChannelBus, ChannelMessage
from vertebra.framework.realtime.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode, live_action
from vertebra.framework.security import PermissionDeniedError, Principal, SecurityContext
from vertebra.server.realtime import sessions as realtime_sessions
from vertebra.server.realtime.sessions import (
    RealtimeConnections,
    RealtimeRequest,
    collect_realtime_mounts,
    encode_reply,
    served_realtime_mounts,
    shared_connections,
)
from vertebra.utils.serializers import encode_msgpack_bytes

ORIGIN = "tauri://localhost"
ROOM_TOPIC = "\x00rt:/live:doc"


class Document(LiveState):
    """A room with one typed field."""

    title: str = "Draft"


class ProjectedDocument(LiveState):
    """A room with public and secret fields and an action mutating both."""

    title: str = "Draft"
    secret: str = "classified"

    @live_action
    def publish_update(self, title: str, secret: str) -> str:
        """Update both public and secret fields and return an acknowledgment."""
        self.title = title
        self.secret = secret
        return f"updated:{title}"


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


def _session(
    seconds: float = 60,
    subject: str = "editor",
    roles: frozenset[str] = frozenset(),
) -> RealtimeSession:
    return RealtimeSession(Principal(subject=subject, tenant_id="team", roles=roles), time.time() + seconds)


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


def _field_set(state: LiveState, value: Any, field: str = "title") -> bytes:
    return StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=type(state).compute_field_id(field),
        timestamp_ns=time.time_ns(),
        value=value,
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
    expected_change = msgspec.structs.replace(StateDeltaFrame.decode(change), sequence=1).encode()
    status, body = await connections.handle(_request(_op(2, 1, change)))
    assert (status, _records(body)) == (200, [(2, expected_change)])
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
    expected_change = msgspec.structs.replace(StateDeltaFrame.decode(change), sequence=1).encode()
    status, body = await connections.handle(_request(_op(2, 1, change)))
    assert (status, _records(body)) == (200, [])
    assert published == [(ROOM_TOPIC, expected_change)]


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


def _make_projected_room(
    state: ProjectedDocument,
    *,
    publish_fn: Any = None,
) -> LiveStateRoom:
    title_fid = ProjectedDocument.compute_field_id("title")
    secret_fid = ProjectedDocument.compute_field_id("secret")

    def viewer_key(principal: Principal | None) -> str:
        return "admin" if principal is not None and "admin" in principal.roles else "member"

    def project_snapshot(snapshot: dict[str, Any], principal: Principal | None) -> dict[str, Any]:
        if principal is not None and "admin" in principal.roles:
            return dict(snapshot)
        return {key: val for key, val in snapshot.items() if key != "secret"}

    def project_delta(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        if principal is not None and "admin" in principal.roles:
            return frame
        if frame.opcode == StateOpcode.BATCH_PATCH and isinstance(frame.value, dict):
            projected_patch = {
                key: (f"redacted:{val}" if key == "title" else val)
                for key, val in frame.value.items()
                if key != "secret"
            }
            if not projected_patch:
                return None
            return StateDeltaFrame(
                opcode=StateOpcode.BATCH_PATCH,
                state_id=frame.state_id,
                timestamp_ns=frame.timestamp_ns,
                value=projected_patch,
            )
        if frame.field_id == secret_fid:
            return None
        if frame.field_id == title_fid:
            return StateDeltaFrame(
                opcode=frame.opcode,
                state_id=frame.state_id,
                field_id=frame.field_id,
                timestamp_ns=frame.timestamp_ns,
                value=f"redacted:{frame.value}",
            )
        return frame

    return LiveStateRoom(
        "doc",
        state,
        publish_fn=publish_fn,
        project_snapshot=project_snapshot,
        project_delta=project_delta,
        viewer_key=viewer_key,
    )


@pytest.mark.parametrize("explicit_publisher", [False, True], ids=["ingress-default", "explicit-publish-fn"])
async def test_projected_room_routes_viewer_topics_sync_and_deltas(
    published: list[tuple[str, bytes]],
    explicit_publisher: bool,
) -> None:
    """Projected rooms route per-viewer private topics, snapshots, redacted deltas, and suppressions."""
    state = ProjectedDocument()
    room_holder: list[LiveStateRoom] = []

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        return room_holder[0]

    mount = _mount(resolve)
    room = _make_projected_room(state, publish_fn=mount.publish if explicit_publisher else None)
    room_holder.append(room)
    connections = RealtimeConnections([("/live", mount)])

    admin_session = _session(subject="alice", roles=frozenset({"admin"}))
    member_session = _session(subject="bob", roles=frozenset({"member"}))

    status_admin, body_admin = await connections.handle(
        _request(_open_body(1, session=encode_msgpack_bytes(admin_session)))
    )
    status_member, body_member = await connections.handle(
        _request(_open_body(2, session=encode_msgpack_bytes(member_session)))
    )
    assert status_admin == 200
    assert status_member == 200
    assert _records(body_admin)[0] == (3, b"\x00rt:/live:doc#admin")
    assert _records(body_member)[0] == (3, b"\x00rt:/live:doc#member")
    assert set(room.active_viewer_channels) == {"doc#admin", "doc#member"}

    status, body = await connections.handle(_request(_op(2, 1, _sync_request())))
    assert status == 200
    ((kind, admin_sync),) = _records(body)
    assert kind == 1
    assert StateDeltaFrame.decode(admin_sync).value == {"title": "Draft", "secret": "classified"}

    status, body = await connections.handle(_request(_op(2, 2, _sync_request())))
    assert status == 200
    ((kind, member_sync),) = _records(body)
    assert kind == 1
    assert StateDeltaFrame.decode(member_sync).value == {"title": "Draft"}

    base_ts = time.time_ns() + 1_000_000_000
    title_change = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=ProjectedDocument.compute_field_id("title"),
        timestamp_ns=base_ts,
        value="Announcement",
    ).encode()
    status, body = await connections.handle(_request(_op(2, 1, title_change)))
    assert (status, _records(body)) == (200, [])
    by_topic = {topic: StateDeltaFrame.decode(payload).value for topic, payload in published}
    assert by_topic == {
        "\x00rt:/live:doc#admin": "Announcement",
        "\x00rt:/live:doc#member": "redacted:Announcement",
    }

    published.clear()
    secret_change = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=ProjectedDocument.compute_field_id("secret"),
        timestamp_ns=base_ts + 1,
        value="eyes-only",
    ).encode()
    status, body = await connections.handle(_request(_op(2, 1, secret_change)))
    assert (status, _records(body)) == (200, [])
    assert len(published) == 1
    assert published[0][0] == "\x00rt:/live:doc#admin"
    assert StateDeltaFrame.decode(published[0][1]).value == "eyes-only"

    published.clear()
    action = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=ProjectedDocument.compute_field_id("publish_update"),
        call_id=7,
        value={"title": "Release", "secret": "vault"},
    ).encode()
    status, body = await connections.handle(_request(_op(2, 1, action)))
    assert status == 200
    ((kind, action_reply),) = _records(body)
    assert kind == 1
    decoded_reply = StateDeltaFrame.decode(action_reply)
    assert decoded_reply.opcode == StateOpcode.ACTION_RESULT
    assert decoded_reply.value == "updated:Release"

    admin_frames = [
        StateDeltaFrame.decode(payload) for topic, payload in published if topic == "\x00rt:/live:doc#admin"
    ]
    member_frames = [
        StateDeltaFrame.decode(payload) for topic, payload in published if topic == "\x00rt:/live:doc#member"
    ]
    assert len(admin_frames) == 1
    assert admin_frames[0].opcode == StateOpcode.BATCH_PATCH
    assert admin_frames[0].value == {"title": "Release", "secret": "vault"}
    assert len(member_frames) == 1
    assert member_frames[0].opcode == StateOpcode.BATCH_PATCH
    assert member_frames[0].value == {"title": "redacted:Release"}


async def test_projected_room_detaches_on_close_prune_and_duplicate_open() -> None:
    """Close, expiry pruning, and duplicate-open 409 all detach viewer buckets cleanly."""
    now = [time.time()]
    state = ProjectedDocument()
    gate: asyncio.Event | None = None
    in_resolve = asyncio.Event()
    resolve_calls = 0

    room = LiveStateRoom(
        "doc",
        state,
        project_snapshot=lambda snap, _p: snap,
        viewer_key=lambda p: p.subject if p is not None else "anonymous",
    )

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        nonlocal resolve_calls
        resolve_calls += 1
        if gate is not None:
            if resolve_calls >= 2:
                in_resolve.set()
            await gate.wait()
        return room

    connections = RealtimeConnections([("/live", _mount(resolve))], clock=lambda: now[0])
    await _open(connections, 1, _session(0.05, subject="alice"))
    await _open(connections, 2, _session(60, subject="bob"))
    assert set(room.active_viewer_channels) == {"doc#alice", "doc#bob"}

    now[0] += 0.1
    await _open(connections, 3, _session(60, subject="carol"))
    assert set(room.active_viewer_channels) == {"doc#bob", "doc#carol"}

    duplicate_sync = _open_body(2, session=encode_msgpack_bytes(_session(60, subject="bob")))
    assert await connections.handle(_request(duplicate_sync)) == (409, b"")
    assert set(room.active_viewer_channels) == {"doc#bob", "doc#carol"}

    resolve_calls = 0
    gate = asyncio.Event()
    race_req = _request(_open_body(4, session=encode_msgpack_bytes(_session(60, subject="dave"))))
    task_a = asyncio.create_task(connections.handle(race_req))
    task_b = asyncio.create_task(connections.handle(race_req))
    await in_resolve.wait()
    gate.set()
    statuses = sorted([(await task_a)[0], (await task_b)[0]])
    assert statuses == [200, 409]
    gate = None
    assert set(room.active_viewer_channels) == {"doc#bob", "doc#carol", "doc#dave"}

    for conn_id in (2, 3, 4):
        assert await connections.handle(_request(_op(4, conn_id))) == (204, b"")
    assert room.active_viewer_channels == ()
    assert len(connections) == 0


async def test_recheck_revokes_on_channel_or_visibility_group_change_and_preserves_other_bucket() -> None:
    """Recheck revokes on channel or visibility-group change and close detaches only the original bucket."""
    groups = {"alice": "staff", "bob": "public"}
    channel = ["doc"]
    state = ProjectedDocument()
    rooms: dict[str, LiveStateRoom] = {}

    def get_room(name: str) -> LiveStateRoom:
        existing = rooms.get(name)
        if existing is None:
            existing = LiveStateRoom(
                name,
                state,
                project_snapshot=lambda snap, _p: snap,
                viewer_key=lambda p: groups[p.subject] if p is not None else "public",
            )
            rooms[name] = existing
        return existing

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        return get_room(channel[0])

    connections = RealtimeConnections([("/live", _mount(resolve))])
    await _open(connections, 1, _session(subject="alice"))
    await _open(connections, 2, _session(subject="bob"))
    room = get_room("doc")
    assert set(room.active_viewer_channels) == {"doc#staff", "doc#public"}
    assert await connections.handle(_request(_op(3, 1))) == (204, b"")
    assert await connections.handle(_request(_op(3, 2))) == (204, b"")

    groups["alice"] = "public"
    assert await connections.handle(_request(_op(3, 1))) == (403, b"")
    assert await connections.handle(_request(_op(3, 2))) == (204, b"")

    assert await connections.handle(_request(_op(4, 1))) == (204, b"")
    assert list(room.active_viewer_channels) == ["doc#public"]

    channel[0] = "other"
    assert await connections.handle(_request(_op(3, 2))) == (403, b"")
    assert await connections.handle(_request(_op(4, 2))) == (204, b"")
    assert room.active_viewer_channels == ()


async def test_unattached_projected_mount_socket_frame_splits_caller_projected_publications() -> None:
    """An unattached mount without a publisher returns caller-projected publications and suppresses None deltas."""
    state = ProjectedDocument()
    room = _make_projected_room(state)
    mount = _mount(_fixed(room))

    member_session = encode_msgpack_bytes(_session(subject="bob", roles=frozenset({"member"})))
    socket = await mount.open_socket(
        topic="doc",
        origin=ORIGIN,
        client_ip="10.0.0.7",
        headers={"origin": ORIGIN},
        session=member_session,
    )
    assert not isinstance(socket, int)
    assert socket.viewer_channel == "doc#member"
    assert list(room.active_viewer_channels) == ["doc#member"]

    base_ts = time.time_ns() + 1_000_000_000
    title_change = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=ProjectedDocument.compute_field_id("title"),
        timestamp_ns=base_ts,
        value="Note",
    ).encode()
    direct, publications = await mount.socket_frame(socket, title_change)
    assert direct == []
    assert [StateDeltaFrame.decode(item).value for item in publications] == ["redacted:Note"]

    secret_change = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=ProjectedDocument.compute_field_id("secret"),
        timestamp_ns=base_ts + 1,
        value="hidden",
    ).encode()
    assert await mount.socket_frame(socket, secret_change) == ([], [])

    mount.close_socket(socket)
    assert room.active_viewer_channels == ()


class Skirmish(LiveState):
    """A shared board whose cells belong to players, plus one private whisper between two players."""

    board: dict[str, str] | None = None
    whisper: dict[str, str] | None = None


BOARD_FID = Skirmish.compute_field_id("board")
WHISPER_FID = Skirmish.compute_field_id("whisper")


def _subject(principal: Principal | None) -> str | None:
    return None if principal is None else principal.subject


def _mask_board(board: dict[str, str] | None, viewer: str | None) -> dict[str, str] | None:
    if board is None:
        return None
    return {cell: owner if owner == viewer else "fog" for cell, owner in board.items()}


def _whisper_involves(whisper: Any, viewer: str | None) -> bool:
    return isinstance(whisper, dict) and viewer is not None and viewer in (whisper.get("from"), whisper.get("to"))


def _project_skirmish_snapshot(snapshot: dict[str, Any], principal: Principal | None) -> dict[str, Any]:
    viewer = _subject(principal)
    projected = {key: value for key, value in snapshot.items() if key != "whisper"}
    projected["board"] = _mask_board(snapshot.get("board"), viewer)
    if _whisper_involves(snapshot.get("whisper"), viewer):
        projected["whisper"] = snapshot["whisper"]
    return projected


def _with_value(frame: StateDeltaFrame, value: Any) -> StateDeltaFrame:
    return StateDeltaFrame(
        opcode=frame.opcode,
        state_id=frame.state_id,
        field_id=frame.field_id,
        timestamp_ns=frame.timestamp_ns,
        value=value,
    )


def _skirmish_delta_projector() -> Callable[[StateDeltaFrame, Principal | None], StateDeltaFrame | None]:
    last_whisper: Any = None

    def sees_whisper(whisper: Any, viewer: str | None) -> bool:
        nonlocal last_whisper
        if whisper is not None:
            last_whisper = whisper
        return _whisper_involves(last_whisper, viewer)

    def project(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        viewer = _subject(principal)
        if frame.opcode == StateOpcode.BATCH_PATCH:
            patch = dict(frame.value)
            if "board" in patch:
                patch["board"] = _mask_board(patch["board"], viewer)
            if "whisper" in patch and not sees_whisper(patch["whisper"], viewer):
                del patch["whisper"]
            return _with_value(frame, patch) if patch else None
        if frame.field_id == BOARD_FID:
            return _with_value(frame, _mask_board(frame.value, viewer))
        if frame.field_id == WHISPER_FID:
            return frame if sees_whisper(frame.value, viewer) else None
        return frame

    return project


def _skirmish_connections() -> tuple[Skirmish, LiveStateRoom, RealtimeConnections]:
    state = Skirmish()
    room = LiveStateRoom(
        "doc",
        state,
        project_snapshot=_project_skirmish_snapshot,
        project_delta=_skirmish_delta_projector(),
    )
    return state, room, RealtimeConnections([("/live", _mount(_fixed(room)))])


async def _sync_snapshot(connections: RealtimeConnections, conn_id: int) -> Any:
    status, body = await connections.handle(_request(_op(2, conn_id, _sync_request())))
    assert status == 200
    ((kind, frame),) = _records(body)
    assert kind == 1
    decoded = StateDeltaFrame.decode(frame)
    assert decoded.opcode == StateOpcode.SYNC_RESPONSE
    return decoded.value


async def test_fog_of_war_redacts_board_per_connected_player(published: list[tuple[str, bytes]]) -> None:
    """Each connected player receives only the board cells they own; every other cell arrives as fog."""
    state, room, connections = _skirmish_connections()
    await _open(connections, 1, _session(subject="red"))
    await _open(connections, 2, _session(subject="blue"))
    assert set(room.active_viewer_channels) == {"doc#team:red", "doc#team:blue"}

    move = _field_set(state, {"a1": "red", "b2": "blue", "c3": "red"}, field="board")
    status, body = await connections.handle(_request(_op(2, 1, move)))
    assert (status, _records(body)) == (200, [])

    by_topic = {topic: StateDeltaFrame.decode(payload).value for topic, payload in published}
    assert by_topic == {
        "\x00rt:/live:doc#team:red": {"a1": "red", "b2": "fog", "c3": "red"},
        "\x00rt:/live:doc#team:blue": {"a1": "fog", "b2": "blue", "c3": "fog"},
    }
    assert await _sync_snapshot(connections, 2) == {"board": {"a1": "fog", "b2": "blue", "c3": "fog"}}
    assert await _sync_snapshot(connections, 1) == {"board": {"a1": "red", "b2": "fog", "c3": "red"}}


async def test_whisper_reaches_only_sender_and_recipient(published: list[tuple[str, bytes]]) -> None:
    """A whisper between two connected players never reaches a third player's topic or snapshot."""
    state, _room, connections = _skirmish_connections()
    await _open(connections, 1, _session(subject="red"))
    await _open(connections, 2, _session(subject="blue"))
    await _open(connections, 3, _session(subject="green"))

    whisper = {"from": "red", "to": "blue", "text": "flank left"}
    status, body = await connections.handle(_request(_op(2, 1, _field_set(state, whisper, field="whisper"))))
    assert (status, _records(body)) == (200, [])

    assert sorted(topic for topic, _ in published) == ["\x00rt:/live:doc#team:blue", "\x00rt:/live:doc#team:red"]
    assert all(StateDeltaFrame.decode(payload).value == whisper for _, payload in published)
    green_snapshot = await _sync_snapshot(connections, 3)
    assert green_snapshot == {"board": None}
    assert (await _sync_snapshot(connections, 2))["whisper"] == whisper


async def test_whisper_batch_patch_and_delete_reach_only_participants(published: list[tuple[str, bytes]]) -> None:
    """A batch patch hides the whisper key from a third player, and deleting the whisper reaches only its participants."""
    state, _room, connections = _skirmish_connections()
    await _open(connections, 1, _session(subject="red"))
    await _open(connections, 2, _session(subject="blue"))
    await _open(connections, 3, _session(subject="green"))

    whisper = {"from": "red", "to": "blue", "text": "hold"}
    base_ts = time.time_ns() + 1_000_000_000
    patch = StateDeltaFrame(
        opcode=StateOpcode.BATCH_PATCH,
        state_id=state.state_id,
        field_id=0,
        timestamp_ns=base_ts,
        value={"board": {"a1": "red", "b2": "green"}, "whisper": whisper},
    ).encode()
    status, body = await connections.handle(_request(_op(2, 1, patch)))
    assert (status, _records(body)) == (200, [])
    by_topic = {topic: StateDeltaFrame.decode(payload).value for topic, payload in published}
    assert by_topic == {
        "\x00rt:/live:doc#team:red": {"board": {"a1": "red", "b2": "fog"}, "whisper": whisper},
        "\x00rt:/live:doc#team:blue": {"board": {"a1": "fog", "b2": "fog"}, "whisper": whisper},
        "\x00rt:/live:doc#team:green": {"board": {"a1": "fog", "b2": "green"}},
    }

    published.clear()
    delete = StateDeltaFrame(
        opcode=StateOpcode.FIELD_DELETE,
        state_id=state.state_id,
        field_id=WHISPER_FID,
        timestamp_ns=base_ts + 1,
    ).encode()
    status, body = await connections.handle(_request(_op(2, 1, delete)))
    assert (status, _records(body)) == (200, [])
    assert sorted(topic for topic, _ in published) == ["\x00rt:/live:doc#team:blue", "\x00rt:/live:doc#team:red"]
    assert all(StateDeltaFrame.decode(payload).opcode == StateOpcode.FIELD_DELETE for _, payload in published)
    assert "whisper" not in await _sync_snapshot(connections, 2)


async def test_other_group_projector_failure_keeps_caller_socket_open(
    published: list[tuple[str, bytes]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Another viewer group's projector error is logged while the sender's frame answers 200 and keeps its socket."""
    state = ProjectedDocument()
    title_fid = ProjectedDocument.compute_field_id("title")

    def viewer_key(principal: Principal | None) -> str:
        roles = frozenset() if principal is None else principal.roles
        return next((role for role in ("admin", "broken") if role in roles), "member")

    def project_delta(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        group = viewer_key(principal)
        if group == "admin":
            return frame
        if group == "broken":
            msg = "projector down"
            raise RuntimeError(msg)
        if frame.field_id != title_fid:
            return None
        return StateDeltaFrame(
            opcode=frame.opcode,
            state_id=frame.state_id,
            field_id=frame.field_id,
            timestamp_ns=frame.timestamp_ns,
            value=f"redacted:{frame.value}",
        )

    room = LiveStateRoom("doc", state, project_delta=project_delta, viewer_key=viewer_key)
    connections = RealtimeConnections([("/live", _mount(_fixed(room)))])
    await _open(connections, 1, _session(subject="alice", roles=frozenset({"admin"})))
    await _open(connections, 2, _session(subject="bob", roles=frozenset({"member"})))
    await _open(connections, 3, _session(subject="carol", roles=frozenset({"broken"})))

    with caplog.at_level("ERROR", logger="vertebra.framework.realtime.live"):
        status, body = await connections.handle(_request(_op(2, 1, _field_set(state, "Renamed"))))
    assert (status, _records(body)) == (200, [])

    by_topic = {topic: StateDeltaFrame.decode(payload).value for topic, payload in published}
    assert by_topic == {
        "\x00rt:/live:doc#admin": "Renamed",
        "\x00rt:/live:doc#member": "redacted:Renamed",
    }
    assert state.title == "Renamed"
    assert "doc#broken" in caplog.text
    assert "projector down" in caplog.text

    assert (await _sync_snapshot(connections, 1))["title"] == "Renamed"


def test_shared_connections_releases_dropped_mounts_on_gc() -> None:
    """Verify ``shared_connections`` shares live registries and releases them once unreferenced."""
    mount = _mount(_fixed(None))
    mount_ref = weakref.ref(mount)
    key = (("/live", id(mount)),)
    first = shared_connections([("/live", mount)])
    second = shared_connections([("/live", mount)])
    assert first is second
    assert key in realtime_sessions._SHARED

    del first, second, mount
    gc.collect()

    assert key not in realtime_sessions._SHARED
    assert mount_ref() is None


_PUT_GRANT = """
import sys

from vertebra._vertebra import realtime_grant_put

digest_len, mount_len, topic_len, session_len = (int(value) for value in sys.argv[1:5])
try:
    stored = realtime_grant_put(
        bytes(digest_len),
        "m" * mount_len,
        "app",
        "https://app.example",
        "t" * topic_len,
        bytes(session_len),
        2**62,
        2**62,
    )
except Exception as exc:
    print(type(exc).__name__, exc, sep="|")
else:
    print("stored" if stored else "refused")
"""


def _put_grant(
    *,
    digest_len: int = 32,
    mount_len: int = 6,
    topic_len: int = 5,
    session_len: int = 64,
    grants_env: str | None = None,
) -> tuple[str, str]:
    """Call `realtime_grant_put` in a fresh interpreter and return the outcome and its message.

    A fresh interpreter starts without a process-wide transport and without a cached grant region.
    """
    env = {
        name: value
        for name, value in os.environ.items()
        if name not in {"VERTEBRA_TRANSPORT_MODE", "VERTEBRA_REALTIME_GRANTS"}
    }
    if grants_env is not None:
        env["VERTEBRA_REALTIME_GRANTS"] = grants_env
    completed = subprocess.run(
        [sys.executable, "-c", _PUT_GRANT, str(digest_len), str(mount_len), str(topic_len), str(session_len)],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
        env=env,
    )
    outcome, _, message = completed.stdout.strip().partition("|")
    return outcome, message


def test_put_without_store_raises_runtime_error() -> None:
    assert _put_grant() == ("RuntimeError", "no Vertebra ingress grant store is reachable")


@pytest.mark.parametrize(
    ("digest_len", "mount_len", "topic_len", "session_len", "message_part"),
    [
        (31, 6, 5, 64, "digest"),
        (33, 6, 5, 64, "digest"),
        (32, 129, 5, 64, "mount"),
        (32, 6, 129, 64, "topic"),
        (32, 6, 5, 4097, "4097"),
    ],
    ids=["digest-31", "digest-33", "mount-129", "topic-129", "session-4097"],
)
def test_put_validates_digest_and_limits(
    digest_len: int, mount_len: int, topic_len: int, session_len: int, message_part: str
) -> None:
    outcome, message = _put_grant(
        digest_len=digest_len, mount_len=mount_len, topic_len=topic_len, session_len=session_len
    )
    assert outcome == "ValueError"
    assert message_part in message


@pytest.mark.parametrize(
    "grants_env",
    [f"test-rtg-absent-{os.getpid()}:16", "not-a-region-value"],
    ids=["absent-region", "unparsable-value"],
)
def test_put_with_missing_region_raises_runtime_error(grants_env: str) -> None:
    assert _put_grant(grants_env=grants_env) == ("RuntimeError", "no Vertebra ingress grant store is reachable")


async def test_channel_bus_multi_subscriber_broadcast_and_unsubscribe_cleanup() -> None:
    """ChannelBus broadcasts to multiple subscribers, drops closed queues, and cleans up on unsubscribe."""
    bus = ChannelBus()
    await bus.on_startup()
    await bus.subscribe(["events"])

    sub1_q = bus._register_stream_queue()
    sub2_q = bus._register_stream_queue()
    sub1_ref = weakref.ref(sub1_q)
    sub2_ref = weakref.ref(sub2_q)

    await bus.publish(b"hello", ["events"])
    assert await sub1_q.get() == ("events", b"hello")
    assert await sub2_q.get() == ("events", b"hello")

    bus.close_subscriber(sub1_q)
    del sub1_q
    await bus.publish(b"second", ["events"])
    assert await sub2_q.get() == ("events", b"second")

    await bus.unsubscribe(["events"])
    assert "events" not in bus._subscribers

    bus.close_subscriber(sub2_q)
    del sub2_q
    await bus.unsubscribe(["events"])
    assert not bus._queues
    assert not bus._subscribers
    assert sub1_ref() is None
    assert sub2_ref() is None

    received: list[ChannelMessage] = []

    async def _consume_one() -> None:
        async with bus.subscription(["live"]) as stream:
            async for msg in stream:
                received.append(msg)
                break

    task = asyncio.create_task(_consume_one())
    await asyncio.sleep(0.02)
    await bus.publish("payload-1", ["live"])
    await task
    assert received == [ChannelMessage(channel="live", data=b"payload-1")]
    assert not bus._queues
    assert not bus._subscribers
    await bus.aclose()
