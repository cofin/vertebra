"""Verify the in-process ingress realtime harness: admission vectors, connections, fan-out, and ops."""

import asyncio
import hashlib
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import httpx2
import msgspec
import pytest

from vertebra.framework import Vertebra
from vertebra.framework.exceptions import WebSocketDisconnect
from vertebra.framework.realtime import auth as realtime_auth
from vertebra.framework.realtime.auth import (
    LIVE_STATE_PROTOCOL,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.security import Principal, SecurityContext
from vertebra.server.realtime.sessions import RealtimeConnections, RealtimeRequest, encode_reply
from vertebra.testing._ingress import (
    REPLY_EXPIRY,
    REPLY_PUBLISH,
    REPLY_SEND,
    REPLY_TOPIC,
    SOCKET_QUEUE_DEPTH,
    Admission,
    IngressGrantTable,
    IngressMountConfig,
    IngressRealtimeHarness,
    admit_upgrade,
    decode_reply,
    encode_close_op,
    encode_frame_op,
    encode_open_op,
    encode_recheck_op,
    match_ingress_mount,
)
from vertebra.testing._websocket import AsyncWebSocketTestSession, WebSocketDenialError, build_websocket_scope
from vertebra.utils.serializers import decode_json, encode_msgpack_bytes

VECTORS = Path(__file__).parents[3] / "crates/vertebra-http/tests/fixtures/realtime_admission.json"
CASES: list[dict[str, Any]] = decode_json(VECTORS.read_bytes())
TICKET = "wsct.AAECAwQFBgcICQoLDA0ODw.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
ORIGIN = "https://app.test"
TAURI_ORIGIN = "tauri://localhost"
NOW = 1_700_000_000.0
OPS_NOW = 1_000.0
DIGEST = bytes(range(32))


class Document(LiveState):
    """A room with one typed field."""

    title: str = "Draft"


class Clock:
    """A settable Unix clock shared by the mount and the harness."""

    def __init__(self, initial: float = NOW) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now


class Policy:
    """Room policy that tests can toggle to simulate revocation."""

    def __init__(self, room: LiveStateRoom, *, resolved: list[str] | None = None) -> None:
        self.room = room
        self.allowed = True
        self.resolved = resolved

    async def resolve(self, context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if self.resolved is not None:
            self.resolved.append(topic)
        principal = context.principal
        if self.allowed and topic == "document" and principal is not None and principal.tenant_id == "team":
            return self.room
        return None


def _mount(**overrides: Any) -> IngressMountConfig:
    config: dict[str, Any] = {
        "path_prefix": "/live",
        "audience": "app",
        "origins": [ORIGIN],
        "protocols": ["vertebra.livestate.v1"],
        "socket_credentials": False,
        "cookie_credentials": False,
        "recheck_ms": 30000,
        "max_pending": 8,
        "allow_insecure_loopback": False,
    }
    return msgspec.convert({**config, **overrides}, IngressMountConfig)


def _vector_table(case: dict[str, Any]) -> IngressGrantTable:
    now_ms: int = case["now_ms"]
    table = IngressGrantTable(case["mount"]["max_pending"], lambda: now_ms / 1000)
    for grant in case["grants"]:
        table.put_grant(
            hashlib.sha256(grant["ticket"].encode("ascii")).digest(),
            grant["mount"],
            grant["audience"],
            grant["origin"],
            grant["topic"],
            bytes.fromhex(grant["session_hex"]),
            grant["expires_at_ms"],
            grant["session_expires_at_ms"],
        )
    return table


def _harness(
    clock: Clock,
    policy: Policy,
    *,
    session_seconds: float = 60,
    socket_credentials: bool = False,
) -> tuple[IngressRealtimeHarness, LiveStateTicketMount]:
    def session() -> RealtimeSession:
        return RealtimeSession(Principal(subject="editor", tenant_id="team"), clock() + session_seconds)

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        return session() if headers.get("authorization") == "Bearer verified" else None

    async def socket_authenticate(_headers: Mapping[str, str]) -> RealtimeSession | None:
        return session()

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(browser_origins=(ORIGIN,)),
        authenticate=authenticate,
        socket_authenticate=socket_authenticate if socket_credentials else None,
        resolve_room=policy.resolve,
        allow_insecure_loopback=True,
        clock=clock,
    )
    app = Vertebra()
    app.mount("/live", mount)
    harness = IngressRealtimeHarness(app)
    harness.open()
    return harness, mount


async def _issue_ticket(mount: LiveStateTicketMount) -> str:
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=mount, root_path="/live"), base_url="http://127.0.0.1"
    ) as http:
        response = await http.post(
            "/ticket", headers={"Origin": ORIGIN, "Authorization": "Bearer verified"}, json={"topic": "document"}
        )
    assert response.status_code == 200
    ticket: str = response.json()["ticket"]
    return ticket


async def _connect(
    mount: LiveStateTicketMount,
    harness: IngressRealtimeHarness,
    *,
    ticket: str | None = None,
    use_ticket: bool = True,
    origin: str = ORIGIN,
) -> AsyncWebSocketTestSession:
    if use_ticket and ticket is None:
        ticket = await _issue_ticket(mount)
    target = harness.match("/live/document")
    assert target is not None
    scope = build_websocket_scope(
        scheme="ws",
        netloc="127.0.0.1",
        stripped_path="/document",
        raw_query="",
        full_root_path="/live",
        headers=[("origin", origin)],
        client=("127.0.0.1", 50000),
        subprotocols=[LIVE_STATE_PROTOCOL, *([ticket] if ticket else [])],
        lifespan_state={},
        extensions=None,
    )
    session = AsyncWebSocketTestSession(
        target, scope, cookie_jar={}, raise_server_exceptions=True, max_unread_frames=SOCKET_QUEUE_DEPTH
    )
    await session.connect()
    return session


async def _close_code(session: AsyncWebSocketTestSession) -> int:
    with pytest.raises(WebSocketDisconnect) as closed:
        await session.receive_bytes()
    return closed.value.code


def _sync_request() -> bytes:
    return StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode()


def _title_set(state: LiveState, title: str) -> bytes:
    return StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=type(state).compute_field_id("title"),
        timestamp_ns=time.time_ns(),
        value=title,
    ).encode()


def _ops_clock() -> Callable[[], float]:
    return lambda: OPS_NOW


def _put(table: IngressGrantTable, digest: bytes = DIGEST, *, topic: str = "room-1", expires_in: float = 30) -> bool:
    return table.put_grant(
        digest,
        "/live",
        "app",
        TAURI_ORIGIN,
        topic,
        b"session",
        int((OPS_NOW + expires_in) * 1000),
        int((OPS_NOW + 60) * 1000),
    )


def _full_table() -> IngressGrantTable:
    table = IngressGrantTable(1, _ops_clock())
    assert _put(table, bytes(32))
    return table


@pytest.mark.parametrize("case", CASES, ids=[case["name"] for case in CASES])
def test_admission_vectors(case: dict[str, Any]) -> None:
    """Every shared vector matches the mount and admits or rejects exactly as the ingress does."""
    mount = msgspec.convert(case["mount"], IngressMountConfig)
    matched = match_ingress_mount([mount], case["path"])
    expect = case["expect"]
    if expect == {"match": False}:
        assert matched is None
        return
    assert matched is not None
    matched_mount, topic = matched
    outcome = admit_upgrade(
        matched_mount,
        topic,
        [(name, value) for name, value in case["headers"]],
        secure=case["secure"],
        bind_is_loopback=case["bind_is_loopback"],
        grants=_vector_table(case),
    )
    if "status" in expect:
        assert outcome == expect["status"]
        return
    assert isinstance(outcome, Admission)
    session_hex = outcome.session.hex() if outcome.session is not None else None
    assert (outcome.topic, outcome.origin, outcome.selected, session_hex) == (
        expect["topic"],
        expect["origin"],
        expect["selected"],
        expect["session_hex"],
    )


def test_binding_mismatch_spends_grant() -> None:
    """A ticket offered for the wrong topic is spent, so the right topic then fails too."""
    table = IngressGrantTable(4, lambda: 1_000.0)
    digest = hashlib.sha256(TICKET.encode("ascii")).digest()
    assert table.put_grant(digest, "/live", "app", ORIGIN, "room-1", b"s", 1_030_000, 1_060_000)
    headers = [("origin", ORIGIN), ("sec-websocket-protocol", f"vertebra.livestate.v1, {TICKET}")]
    mount = _mount()
    assert admit_upgrade(mount, "room-2", headers, secure=True, bind_is_loopback=False, grants=table) == 401
    assert admit_upgrade(mount, "room-1", headers, secure=True, bind_is_loopback=False, grants=table) == 401


@pytest.mark.parametrize(
    ("mount", "headers", "expected"),
    [
        pytest.param(
            _mount(),
            [
                ("Origin", ORIGIN),
                ("Sec-WebSocket-Protocol", f"vertebra.livestate.v1, {TICKET}"),
                ("Authorization", "Bearer token"),
                ("Cookie", "sid=1"),
                ("X-Trace", "abc"),
            ],
            (("origin", ORIGIN), ("x-trace", "abc")),
            id="ticket-drops-credentials",
        ),
        pytest.param(
            _mount(socket_credentials=True, cookie_credentials=True),
            [("Origin", ORIGIN), ("Authorization", "Bearer token"), ("Cookie", "sid=1")],
            (("origin", ORIGIN), ("authorization", "Bearer token"), ("cookie", "sid=1")),
            id="credentials-keep-cookie-with-origin",
        ),
        pytest.param(
            _mount(socket_credentials=True),
            [("Origin", ORIGIN), ("Authorization", "Bearer token"), ("Cookie", "sid=1")],
            (("origin", ORIGIN), ("authorization", "Bearer token")),
            id="credentials-drop-cookie-without-cookie-credentials",
        ),
        pytest.param(
            _mount(socket_credentials=True, cookie_credentials=True),
            [("Authorization", "Bearer token"), ("Cookie", "sid=1"), ("Sec-WebSocket-Protocol", "app.v2")],
            (("authorization", "Bearer token"),),
            id="credentials-drop-cookie-without-origin",
        ),
    ],
)
def test_open_headers_filtering(
    mount: IngressMountConfig, headers: list[tuple[str, str]], expected: tuple[tuple[str, str], ...]
) -> None:
    """Forwarded headers drop the subprotocol header and the credentials the path does not use."""
    table = IngressGrantTable(4, lambda: 1_000.0)
    digest = hashlib.sha256(TICKET.encode("ascii")).digest()
    assert table.put_grant(digest, "/live", "app", ORIGIN, "room-1", b"s", 1_030_000, 1_060_000)
    outcome = admit_upgrade(mount, "room-1", headers, secure=True, bind_is_loopback=False, grants=table)
    assert isinstance(outcome, Admission)
    assert outcome.open_headers == expected


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/live/doc/room-1", ("/live/doc", "room-1")),
        ("/live/doc", ("/live", "doc")),
        ("/live/a/b", None),
        ("/live", None),
        ("/livex/doc", None),
        ("/live/" + "a" * 129, None),
    ],
)
def test_match_ingress_mount_longest_prefix_and_topic(path: str, expected: tuple[str, str] | None) -> None:
    """The longest matching prefix wins, and an invalid topic falls through to shorter prefixes."""
    matched = match_ingress_mount([_mount(), _mount(path_prefix="/live/doc")], path)
    assert (None if matched is None else (matched[0].path_prefix, matched[1])) == expected


async def test_ticket_open_and_sync_roundtrip() -> None:
    """A ticket opens the socket with the LiveState protocol, and a sync request gets the snapshot."""
    harness, mount = _harness(Clock(), Policy(LiveStateRoom("team:document", Document())))
    session = await _connect(mount, harness)
    assert session.accepted_subprotocol == LIVE_STATE_PROTOCOL

    await session.send_bytes(_sync_request())
    reply = StateDeltaFrame.decode(await session.receive_bytes())

    assert reply.opcode == StateOpcode.SYNC_RESPONSE
    await session.close()


@pytest.mark.parametrize(
    ("frame", "code"),
    [pytest.param("sync", 1003, id="text"), pytest.param(b"\xc1garbage", 1007, id="malformed")],
)
async def test_unusable_frames_close_the_socket(frame: str | bytes, code: int) -> None:
    """A text frame closes 1003 and a malformed binary frame closes 1007."""
    harness, mount = _harness(Clock(), Policy(LiveStateRoom("team:document", Document())))
    session = await _connect(mount, harness)

    if isinstance(frame, str):
        await session.send_text(frame)
    else:
        await session.send_bytes(frame)
    assert await _close_code(session) == code


@pytest.mark.parametrize(
    ("origin", "ticket", "status"),
    [
        pytest.param("https://evil.test", "issued", 403, id="disallowed-origin"),
        pytest.param(ORIGIN, "wsct." + "A" * 22 + "." + "A" * 43, 401, id="unknown-ticket"),
    ],
)
async def test_open_denials_map_401_and_403(origin: str, ticket: str, status: int) -> None:
    """Admission denials answer with the ingress status and ``cache-control: no-store``."""
    harness, mount = _harness(Clock(), Policy(LiveStateRoom("team:document", Document())))
    issued = await _issue_ticket(mount)

    with pytest.raises(WebSocketDenialError) as denied:
        await _connect(mount, harness, ticket=issued if ticket == "issued" else ticket, origin=origin)

    assert denied.value.status_code == status
    assert denied.value.headers["cache-control"] == "no-store"


async def test_expired_session_at_open_sends_close_op() -> None:
    """A session that ends within the open millisecond is closed in the worker and denied 401."""
    room = LiveStateRoom("team:document", Document(), project_snapshot=lambda snapshot, _principal: snapshot)
    resolved: list[str] = []
    harness, mount = _harness(Clock(), Policy(room, resolved=resolved), session_seconds=0.0005, socket_credentials=True)

    with pytest.raises(WebSocketDenialError) as denied:
        await _connect(mount, harness, use_ticket=False)

    assert denied.value.status_code == 401
    assert resolved == ["document"]
    assert room.active_viewer_channels == ()


async def test_room_publication_fans_out() -> None:
    """A mutation from one socket reaches every socket of the room, the sender included."""
    room = LiveStateRoom("team:document", Document())
    harness, mount = _harness(Clock(), Policy(room))
    first = await _connect(mount, harness)
    second = await _connect(mount, harness)

    await first.send_bytes(_title_set(room.state, "Final"))

    for session in (second, first):
        frame = StateDeltaFrame.decode(await session.receive_bytes())
        assert (frame.opcode, frame.value) == (StateOpcode.FIELD_SET, "Final")
    await harness.aclose()


@pytest.mark.parametrize(("unread", "lags"), [(1024, False), (1025, True)])
async def test_lag_close_after_1025_unread(unread: int, lags: bool) -> None:
    """A socket holds 1024 unread room publications and closes 1013 on the 1025th."""
    room = LiveStateRoom("team:document", Document())
    harness, mount = _harness(Clock(), Policy(room))
    session = await _connect(mount, harness)

    for index in range(unread):
        await mount.publish(room.channel, index.to_bytes(2, "little"))

    if lags:
        assert await _close_code(session) == 1013
    else:
        assert [await session.receive_bytes() for _ in range(unread)][-1] == (unread - 1).to_bytes(2, "little")
        await session.send_bytes(_sync_request())
        assert StateDeltaFrame.decode(await session.receive_bytes()).opcode == StateOpcode.SYNC_RESPONSE
    await harness.aclose()


async def test_recheck_revocation_closes_1008() -> None:
    """A recheck keeps an authorized socket and closes a revoked one with 1008."""
    room = LiveStateRoom("team:document", Document())
    policy = Policy(room)
    harness, mount = _harness(Clock(), policy)
    session = await _connect(mount, harness)

    assert await harness.recheck() == 0
    policy.allowed = False
    assert await harness.recheck() == 1

    assert await _close_code(session) == 1008
    await harness.aclose()


async def test_recheck_of_stalled_socket_closes_after_queued_frames() -> None:
    """A recheck does not wait on a socket whose queue is full; the test reads the queued frames, then 1008."""
    room = LiveStateRoom("team:document", Document())
    policy = Policy(room)
    harness, mount = _harness(Clock(), policy)
    session = await _connect(mount, harness)
    payloads = [index.to_bytes(2, "little") for index in range(100)]
    for payload in payloads:
        await mount.publish(room.channel, payload)
        await asyncio.sleep(0)

    policy.allowed = False
    async with asyncio.timeout(1.0):
        assert await harness.recheck() == 1

    received: list[bytes] = []
    with pytest.raises(WebSocketDisconnect) as closed:
        while True:
            received.append(await session.receive_bytes())
    assert closed.value.code == 1008
    assert received == payloads[: SOCKET_QUEUE_DEPTH + 1]
    await harness.aclose()


async def test_aclose_does_not_wait_on_stalled_socket() -> None:
    """Shutdown returns while a socket queue is full; the socket closes 1001 once the test reads."""
    room = LiveStateRoom("team:document", Document())
    harness, mount = _harness(Clock(), Policy(room))
    session = await _connect(mount, harness)
    for index in range(100):
        await mount.publish(room.channel, index.to_bytes(2, "little"))
        await asyncio.sleep(0)

    async with asyncio.timeout(1.0):
        await harness.aclose()

    for _ in range(SOCKET_QUEUE_DEPTH + 1):
        await session.receive_bytes()
    assert await _close_code(session) == 1001


async def test_session_expiry_while_open_closes_1008() -> None:
    """Once the clock passes the session expiry, the next event closes the socket with 1008."""
    clock = Clock()
    room = LiveStateRoom("team:document", Document())
    harness, mount = _harness(clock, Policy(room))
    session = await _connect(mount, harness)

    clock.now += 60
    await session.send_bytes(_sync_request())

    assert await _close_code(session) == 1008
    await harness.aclose()


async def test_aclose_sends_1001_and_detaches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Shutdown closes sockets with 1001, closes them in the worker, and restores the server sink."""
    room = LiveStateRoom("team:document", Document(), project_snapshot=lambda snapshot, _principal: snapshot)
    harness, mount = _harness(Clock(), Policy(room))
    session = await _connect(mount, harness)
    assert room.active_viewer_channels != ()

    await harness.aclose()

    assert await _close_code(session) == 1001
    assert room.active_viewer_channels == ()
    with pytest.raises(RuntimeError, match="not attached"):
        await mount.publish(room.channel, b"frame")
    published: list[tuple[Any, ...]] = []
    monkeypatch.setattr(realtime_auth, "pubsub_publish", lambda *args: published.append(args))
    mount.attach_ingress("/live")
    await mount.publish(room.channel, b"frame")
    assert published == [("\x00rt:/live:team:document", b"frame")]


@pytest.mark.parametrize(
    ("table", "digest", "topic", "expires_in", "expected"),
    [
        pytest.param(IngressGrantTable(4, _ops_clock()), DIGEST[:31], "room-1", 30, ValueError, id="31-byte-digest"),
        pytest.param(IngressGrantTable(4, _ops_clock()), DIGEST, "t" * 129, 30, ValueError, id="129-byte-topic"),
        pytest.param(IngressGrantTable(4, _ops_clock()), DIGEST, "room-1", 0, False, id="expired"),
        pytest.param(_full_table(), DIGEST, "room-1", 30, False, id="full"),
        pytest.param(IngressGrantTable(4, _ops_clock()), DIGEST, "room-1", 30, True, id="stored"),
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
    now = [OPS_NOW]
    table = IngressGrantTable(1, lambda: now[0])
    assert _put(table, expires_in=1)
    assert not _put(table, expires_in=1)
    assert not _put(table, bytes(32))
    now[0] += 1
    assert _put(table, bytes(32))


def test_consume_returns_session_once() -> None:
    """A matching consume returns the session once; a mismatch spends the grant."""
    table = IngressGrantTable(4, _ops_clock())
    assert _put(table)
    binding = {"mount": "/live", "audience": "app", "origin": TAURI_ORIGIN}
    assert table.consume(DIGEST, **binding, topic="room-1") == b"session"
    assert table.consume(DIGEST, **binding, topic="room-1") is None

    assert _put(table)
    assert table.consume(DIGEST, **binding, topic="room-2") is None
    assert table.consume(DIGEST, **binding, topic="room-1") is None

    now = [OPS_NOW]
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
        RealtimeRequest(path="/live/doc", body=encode_open_op(7, "10.0.0.7", TAURI_ORIGIN, session), headers={})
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
