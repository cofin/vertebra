"""Verify one LiveState socket driven end to end through the in-process ingress harness."""

from collections.abc import Mapping
from typing import Any

import httpx2
import pytest

from vertebra.framework import Vertebra
from vertebra.framework._exceptions import WebSocketDisconnect
from vertebra.framework.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.realtime_auth import (
    LIVE_STATE_PROTOCOL,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.security import Principal, SecurityContext
from vertebra.testing._ingress import SOCKET_QUEUE_DEPTH, IngressRealtimeHarness
from vertebra.testing._websocket import AsyncWebSocketTestSession, WebSocketDenialError, build_websocket_scope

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


def _harness(
    clock: Clock,
    room: LiveStateRoom,
    *,
    session_seconds: float = 60,
    socket_credentials: bool = False,
    resolved: list[str] | None = None,
) -> IngressRealtimeHarness:
    def session() -> RealtimeSession:
        return RealtimeSession(Principal(subject="editor", tenant_id="team"), clock() + session_seconds)

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        return session() if headers.get("authorization") == "Bearer verified" else None

    async def socket_authenticate(_headers: Mapping[str, str]) -> RealtimeSession | None:
        return session()

    async def resolve(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        principal = context.principal
        if resolved is not None:
            resolved.append(topic)
        return room if topic == "document" and principal is not None and principal.tenant_id == "team" else None

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(browser_origins=(ORIGIN,)),
        authenticate=authenticate,
        socket_authenticate=socket_authenticate if socket_credentials else None,
        resolve_room=resolve,
        allow_insecure_loopback=True,
        clock=clock,
    )
    app = Vertebra()
    app.mount("/live", mount)
    harness = IngressRealtimeHarness(app)
    harness.open()
    return harness


async def _ticket(harness: IngressRealtimeHarness) -> str:
    ((_prefix, mount),) = harness._mounts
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
    harness: IngressRealtimeHarness,
    *,
    ticket: str | None = None,
    origin: str = ORIGIN,
    extensions: dict[str, dict[str, Any]] | None = None,
) -> AsyncWebSocketTestSession:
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
        subprotocols=[LIVE_STATE_PROTOCOL, *([f"vertebra.ticket.{ticket}"] if ticket else [])],
        lifespan_state={},
        extensions=extensions,
    )
    session = AsyncWebSocketTestSession(
        target, scope, cookie_jar={}, raise_server_exceptions=True, max_unread_frames=SOCKET_QUEUE_DEPTH
    )
    await session.connect()
    return session


def _sync_request() -> bytes:
    return StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode()


async def test_ticket_open_and_sync_roundtrip() -> None:
    """A ticket opens the socket with the LiveState protocol, and a sync request gets the snapshot."""
    harness = _harness(Clock(), LiveStateRoom("team:document", Document()))
    session = await _connect(harness, ticket=await _ticket(harness))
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
    harness = _harness(Clock(), LiveStateRoom("team:document", Document()))
    session = await _connect(harness, ticket=await _ticket(harness))

    if isinstance(frame, str):
        await session.send_text(frame)
    else:
        await session.send_bytes(frame)
    with pytest.raises(WebSocketDisconnect) as closed:
        await session.receive_bytes()

    assert closed.value.code == code


@pytest.mark.parametrize(
    ("origin", "ticket", "status"),
    [
        pytest.param("https://evil.test", "issued", 403, id="disallowed-origin"),
        pytest.param(ORIGIN, "z" * 43, 401, id="unknown-ticket"),
    ],
)
async def test_open_denials_map_401_and_403(origin: str, ticket: str, status: int) -> None:
    """Admission denials answer with the ingress status and ``cache-control: no-store``."""
    harness = _harness(Clock(), LiveStateRoom("team:document", Document()))
    issued = await _ticket(harness)

    with pytest.raises(WebSocketDenialError) as denied:
        await _connect(harness, ticket=issued if ticket == "issued" else ticket, origin=origin)

    assert denied.value.status_code == status
    assert denied.value.headers["cache-control"] == "no-store"


async def test_expired_session_at_open_sends_close_op() -> None:
    """A session that ends within the open's millisecond is closed in the worker and denied 401."""
    room = LiveStateRoom("team:document", Document(), project_snapshot=lambda snapshot, _principal: snapshot)
    resolved: list[str] = []
    harness = _harness(Clock(), room, session_seconds=0.0005, socket_credentials=True, resolved=resolved)

    with pytest.raises(WebSocketDenialError) as denied:
        await _connect(harness)

    assert denied.value.status_code == 401
    assert resolved == ["document"]
    assert room.active_viewer_channels == ()


async def test_missing_http_response_extension_raises() -> None:
    """The ingress transport needs the HTTP response extension to deny upgrades."""
    harness = _harness(Clock(), LiveStateRoom("team:document", Document()))

    with pytest.raises(ValueError, match="extensions=None"):
        await _connect(harness, extensions={})
