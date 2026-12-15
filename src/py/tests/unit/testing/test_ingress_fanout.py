"""Verify room fan-out, lag, rechecks, expiry, and shutdown in the in-process ingress harness."""

import asyncio
import time
from collections.abc import Mapping
from typing import Any

import httpx2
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
from vertebra.testing._ingress import SOCKET_QUEUE_DEPTH, IngressRealtimeHarness
from vertebra.testing._websocket import AsyncWebSocketTestSession, build_websocket_scope

pytestmark = pytest.mark.anyio

ORIGIN = "https://app.test"
NOW = 1_700_000_000.0


class Document(LiveState):
    """A room with one typed field."""

    title: str = "Draft"


class Clock:
    """A settable Unix clock shared by the mount and the harness."""

    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> float:
        return self.now


class Policy:
    """Room policy the test can revoke."""

    def __init__(self, room: LiveStateRoom) -> None:
        self.room = room
        self.allowed = True

    async def resolve(self, context: SecurityContext, topic: str) -> LiveStateRoom | None:
        principal = context.principal
        if self.allowed and topic == "document" and principal is not None and principal.tenant_id == "team":
            return self.room
        return None


def _harness(clock: Clock, policy: Policy) -> tuple[IngressRealtimeHarness, LiveStateTicketMount]:
    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer verified":
            return None
        return RealtimeSession(Principal(subject="editor", tenant_id="team"), clock() + 60)

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(browser_origins=(ORIGIN,)),
        authenticate=authenticate,
        resolve_room=policy.resolve,
        allow_insecure_loopback=True,
        clock=clock,
    )
    app = Vertebra()
    app.mount("/live", mount)
    harness = IngressRealtimeHarness(app)
    harness.open()
    return harness, mount


async def _connect(mount: LiveStateTicketMount, harness: IngressRealtimeHarness) -> AsyncWebSocketTestSession:
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=mount, root_path="/live"), base_url="http://127.0.0.1"
    ) as http:
        response = await http.post(
            "/ticket", headers={"Origin": ORIGIN, "Authorization": "Bearer verified"}, json={"topic": "document"}
        )
    target = harness.match("/live/document")
    assert target is not None
    scope = build_websocket_scope(
        scheme="ws",
        netloc="127.0.0.1",
        stripped_path="/document",
        raw_query="",
        full_root_path="/live",
        headers=[("origin", ORIGIN)],
        client=("127.0.0.1", 50000),
        subprotocols=[LIVE_STATE_PROTOCOL, f"vertebra.ticket.{response.json()['ticket']}"],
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
    """Shutdown returns while a socket's queue is full; the socket closes 1001 once the test reads."""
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
