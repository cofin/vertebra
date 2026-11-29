"""Verify single-use browser ticket exchange at the WebSocket handshake boundary."""

import asyncio
import time
from collections.abc import AsyncIterator, Mapping
from typing import Any

import anyio
import httpx
import pytest

from vertebra.framework.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.realtime_auth import (
    LIVE_STATE_PROTOCOL,
    LiveStateTicketMount,
    MemoryRealtimeTicketStore,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.security import Principal, SecurityContext
from vertebra.server._asgi import run_asgi_websocket

ORIGIN = "tauri://localhost"


class Document(LiveState):
    """A room with a typed field for encoded binary synchronization."""

    title: str = "Draft"


async def _authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
    if headers.get("authorization") != "Bearer verified":
        return None
    return RealtimeSession(Principal(subject="editor", tenant_id="team"), time.time() + 60)


@pytest.fixture
def mount() -> LiveStateTicketMount:
    """Build an ASGI fixture with a policy that rechecks the exact tenant and room."""
    room = LiveStateRoom("team:document", Document())

    async def resolve(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if context.principal and context.principal.tenant_id == "team" and topic == "document":
            assert "authorization" not in context.headers
            assert "sec-websocket-protocol" not in context.headers
            return room
        return None

    return LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True, browser_origins=("https://app.test",)),
        store=MemoryRealtimeTicketStore(),
        authenticate=_authenticate,
        resolve_room=resolve,
    )


async def _open(
    mount: LiveStateTicketMount,
    ticket: str | None = None,
    *,
    path: str = "/document",
    origin: str | None = ORIGIN,
    headers: tuple[tuple[bytes, bytes], ...] = (),
) -> tuple[Any, list[dict[str, Any]]]:
    incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    outgoing: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    handshake = asyncio.get_running_loop().create_future()
    scope = {
        "type": "websocket",
        "scheme": "wss",
        "path": path,
        "root_path": "/live",
        "client": ("127.0.0.1", 9000),
        "headers": [*headers, *([(b"origin", origin.encode())] if origin is not None else [])],
        "subprotocols": [LIVE_STATE_PROTOCOL, *([f"vertebra.ticket.{ticket}"] if ticket else [])],
    }
    incoming.put_nowait(
        {"type": "websocket.receive", "bytes": StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0).encode()}
    )
    incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})
    await run_asgi_websocket(mount, scope, incoming=incoming, outgoing=outgoing, handshake_future=handshake)
    frames = []
    while not outgoing.empty():
        frames.append(outgoing.get_nowait())
    return handshake.result(), frames


@pytest.mark.anyio
async def test_native_origin_preflight_and_protected_ticket_exchange(mount: LiveStateTicketMount) -> None:
    """The ticket route authenticates bearer use and emits a non-cacheable response."""
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mount, root_path="/live"), base_url="https://api.test"
    ) as http:
        preflight = {
            "Origin": ORIGIN,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization, content-type",
        }
        allowed = await http.options("/ticket", headers=preflight)
        assert allowed.status_code == 204 and allowed.headers["access-control-allow-origin"] == ORIGIN
        assert "authorization" in allowed.headers["access-control-allow-headers"].lower()
        assert "Access-Control-Request-Method" in allowed.headers["vary"]
        assert "access-control-allow-credentials" not in allowed.headers
        denied = await http.options("/ticket", headers={**preflight, "Origin": "null"})
        assert denied.status_code == 403 and "access-control-allow-origin" not in denied.headers
        invalid_header = await http.options(
            "/ticket", headers={**preflight, "Access-Control-Request-Headers": "x-unknown"}
        )
        assert invalid_header.status_code == 403
        forbidden = await http.post("/ticket", headers={"Origin": ORIGIN}, json={"topic": "document"})
        assert forbidden.status_code == 401
        response = await http.post(
            "/ticket", headers={"Origin": ORIGIN, "Authorization": "Bearer verified"}, json={"topic": "document"}
        )
        assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
        assert response.headers["access-control-allow-origin"] == ORIGIN
        ticket = response.json()["ticket"]

    wrong_origin, _ = await _open(mount, ticket, origin="https://app.test")
    assert (wrong_origin.accepted, wrong_origin.status) == (False, 401)
    wrong_topic, _ = await _open(mount, ticket, path="/another")
    assert (wrong_topic.accepted, wrong_topic.status) == (False, 401)

    accepted, frames = await _open(mount, ticket)
    assert accepted.accepted and accepted.subprotocol == LIVE_STATE_PROTOCOL
    assert StateDeltaFrame.decode(frames[0]["bytes"]).opcode == StateOpcode.SYNC_RESPONSE
    replay, _ = await _open(mount, ticket)
    assert (replay.accepted, replay.status) == (False, 401)


@pytest.mark.anyio
async def test_denied_session_cannot_redeem_and_room_rechecks_authority() -> None:
    """Expired and revoked credentials cannot authorize a new socket."""
    now = 100.0
    revoked = False
    room = LiveStateRoom("team:document", Document())

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        return RealtimeSession(Principal(subject="editor", tenant_id="team"), 105) if headers else None

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
        return None if revoked else room

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        store=MemoryRealtimeTicketStore(),
        authenticate=authenticate,
        resolve_room=resolve,
        clock=lambda: now,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mount, root_path="/live"), base_url="https://api.test"
    ) as http:
        headers = {"Origin": ORIGIN, "Authorization": "Bearer verified"}
        first = await http.post("/ticket", headers=headers, json={"topic": "document"})
        second = await http.post("/ticket", headers=headers, json={"topic": "document"})
    revoked = True
    denied, _ = await _open(mount, first.json()["ticket"])
    assert (denied.accepted, denied.status) == (False, 403)
    revoked = False
    now = 105
    denied, _ = await _open(mount, second.json()["ticket"])
    assert (denied.accepted, denied.status) == (False, 401)


@pytest.mark.anyio
async def test_cookie_and_native_bearer_have_the_same_verified_room_identity() -> None:
    """Both opt-in socket credentials populate the same safe room security context."""
    owner = Principal(subject="editor", tenant_id="team")
    room = LiveStateRoom("team:document", Document())

    async def verify(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("cookie") == "id=session" or headers.get("authorization") == "Bearer verified":
            return RealtimeSession(owner, time.time() + 60)
        raise ValueError("Invalid client credential")

    identities: list[Principal | None] = []

    async def resolve(context: SecurityContext, _topic: str) -> LiveStateRoom:
        assert "cookie" not in context.headers and "authorization" not in context.headers
        identities.append(context.principal)
        return room

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True, allow_credentials=True),
        store=MemoryRealtimeTicketStore(),
        authenticate=verify,
        socket_authenticate=verify,
        resolve_room=resolve,
    )
    cookie = ((b"cookie", b"id=session"),)
    bearer = ((b"authorization", b"Bearer verified"),)
    assert (await _open(mount, headers=cookie))[0].accepted
    assert (await _open(mount, origin=None, headers=bearer))[0].accepted
    assert (await _open(mount, origin=None, headers=cookie))[0].status == 401
    assert (await _open(mount, origin="null", headers=cookie))[0].status == 403
    assert (await _open(mount, origin=None, headers=((b"authorization", b"Bearer invalid"),)))[0].status == 401
    assert identities == [owner, owner]


@pytest.mark.anyio
async def test_policy_revocation_cancels_blocked_actions_and_publications() -> None:
    """An active operation cannot delay policy revocation for the rest of its socket."""
    entered = anyio.Event()
    stopped = anyio.Event()
    published = anyio.Event()

    class WaitingRoom(LiveStateRoom):
        async def handle_client_frame(self, raw_bytes: bytes) -> list[bytes]:
            entered.set()
            try:
                await anyio.sleep_forever()
            finally:
                stopped.set()
            return []

    room = WaitingRoom("team:document", Document())

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
        return None if entered.is_set() else room

    async def updates(_room: LiveStateRoom) -> AsyncIterator[bytes]:
        try:
            await anyio.sleep_forever()
            yield b"publication"
        finally:
            published.set()

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        store=MemoryRealtimeTicketStore(),
        authenticate=_authenticate,
        socket_authenticate=_authenticate,
        resolve_room=resolve,
        subscribe=updates,
        recheck_seconds=0.01,
    )
    with anyio.fail_after(1):
        handshake, frames = await _open(mount, headers=((b"authorization", b"Bearer verified"),))
    assert handshake.accepted
    assert stopped.is_set() and published.is_set()
    assert frames == [{"type": "websocket.close", "code": 1008, "reason": ""}]
