"""Verify single-use browser ticket exchange at the WebSocket handshake boundary."""

import asyncio
import hashlib
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any

import httpx2
import pytest

from vertebra._vertebra import Request
from vertebra.di import TypeDependency
from vertebra.framework import Vertebra
from vertebra.framework.realtime import auth as realtime_auth
from vertebra.framework.realtime.auth import (
    LIVE_STATE_PROTOCOL,
    LiveStatePlugin,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.channels import ChannelBus, ChannelsPlugin
from vertebra.framework.realtime.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode, live_action
from vertebra.framework.realtime.streams import HubStreamBroker
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import (
    CONNECT_TOKEN_PREFIX,
    MemoryWebSocketConnectTokenStore,
    is_valid_connect_token,
)
from vertebra.server import channels as server_channels
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.protocols.asgi import run_asgi_websocket
from vertebra.server.routing.paths import make_handler_id
from vertebra.utils.concurrency import MemoryReceiveStream, MemorySendStream, create_memory_channel
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

ORIGIN = "tauri://localhost"


class Document(LiveState):
    """A room with a typed field for encoded binary synchronization."""

    title: str = "Draft"


class Counter(LiveState):
    """A room whose action changes a field and returns the new value."""

    count: int = 0

    @live_action
    def increment(self) -> int:
        """Advance the counter by one."""
        self.count += 1
        return self.count


async def _authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
    if headers.get("authorization") != "Bearer verified":
        return None
    return RealtimeSession(Principal(subject="editor", tenant_id="team"), time.time() + 60)


@pytest.fixture
def mount() -> LiveStateTicketMount:
    """Build an ASGI fixture with a policy that rechecks the exact tenant and room."""
    return _document_mount(MemoryWebSocketConnectTokenStore())


def _document_mount(store: MemoryWebSocketConnectTokenStore) -> LiveStateTicketMount:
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
        store=store,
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
        "subprotocols": [LIVE_STATE_PROTOCOL, *([ticket] if ticket else [])],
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


async def test_native_origin_preflight_and_protected_ticket_exchange(mount: LiveStateTicketMount) -> None:
    """The ticket route authenticates bearer use and emits a non-cacheable response."""
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=mount, root_path="/live"), base_url="https://api.test"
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
        ticket_wrong_origin = response.json()["ticket"]
        assert ticket_wrong_origin.startswith(CONNECT_TOKEN_PREFIX)
        assert is_valid_connect_token(ticket_wrong_origin)
        assert len(ticket_wrong_origin) == 71

        ticket_wrong_topic = (
            await http.post(
                "/ticket", headers={"Origin": ORIGIN, "Authorization": "Bearer verified"}, json={"topic": "document"}
            )
        ).json()["ticket"]
        ticket = (
            await http.post(
                "/ticket", headers={"Origin": ORIGIN, "Authorization": "Bearer verified"}, json={"topic": "document"}
            )
        ).json()["ticket"]

    wrong_origin, _ = await _open(mount, ticket_wrong_origin, origin="https://app.test")
    assert (wrong_origin.accepted, wrong_origin.status) == (False, 401)
    wrong_topic, _ = await _open(mount, ticket_wrong_topic, path="/another")
    assert (wrong_topic.accepted, wrong_topic.status) == (False, 401)

    accepted, frames = await _open(mount, ticket)
    assert accepted.accepted and accepted.subprotocol == LIVE_STATE_PROTOCOL
    assert StateDeltaFrame.decode(frames[0]["bytes"]).opcode == StateOpcode.SYNC_RESPONSE
    replay, _ = await _open(mount, ticket)
    assert (replay.accepted, replay.status) == (False, 401)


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
        store=MemoryWebSocketConnectTokenStore(),
        authenticate=authenticate,
        resolve_room=resolve,
        clock=lambda: now,
    )
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=mount, root_path="/live"), base_url="https://api.test"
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
        store=MemoryWebSocketConnectTokenStore(),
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


async def test_policy_revocation_cancels_blocked_actions_and_publications() -> None:
    """An active operation cannot delay policy revocation for the rest of its socket."""
    entered = asyncio.Event()
    stopped = asyncio.Event()
    published = asyncio.Event()

    class WaitingRoom(LiveStateRoom):
        async def handle_client_frame(
            self,
            raw_bytes: bytes,
            *,
            principal: Principal[Any] | None = None,
            publish_fn: Callable[[str, bytes], Awaitable[None]] | None = None,
        ) -> list[bytes]:
            del raw_bytes, principal, publish_fn
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()
            return []

    room = WaitingRoom("team:document", Document())

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom | None:
        return None if entered.is_set() else room

    async def updates(_room: LiveStateRoom) -> AsyncIterator[bytes]:
        try:
            await asyncio.Event().wait()
            yield b"publication"
        finally:
            published.set()

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        store=MemoryWebSocketConnectTokenStore(),
        authenticate=_authenticate,
        socket_authenticate=_authenticate,
        resolve_room=resolve,
        subscribe=updates,
        recheck_seconds=0.01,
    )
    async with asyncio.timeout(1):
        handshake, frames = await _open(mount, headers=((b"authorization", b"Bearer verified"),))
    assert handshake.accepted
    assert stopped.is_set() and published.is_set()
    assert frames == [{"type": "websocket.close", "code": 1008, "reason": ""}]


class _Socket:
    """An accepted room socket whose frames are exchanged one at a time."""

    def __init__(self, mount: LiveStateTicketMount, headers: tuple[tuple[bytes, bytes], ...]) -> None:
        self.incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.outgoing: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.handshake = asyncio.get_running_loop().create_future()
        scope = {
            "type": "websocket",
            "scheme": "wss",
            "path": "/document",
            "root_path": "/live",
            "client": ("127.0.0.1", 9000),
            "headers": list(headers),
            "subprotocols": [LIVE_STATE_PROTOCOL],
        }
        self.task = asyncio.ensure_future(
            run_asgi_websocket(
                mount, scope, incoming=self.incoming, outgoing=self.outgoing, handshake_future=self.handshake
            )
        )

    def send(self, frame: StateDeltaFrame) -> None:
        """Queue one client frame."""
        self.incoming.put_nowait({"type": "websocket.receive", "bytes": frame.encode()})

    async def receive(self) -> StateDeltaFrame:
        """Return the next server frame."""
        return StateDeltaFrame.decode((await self.outgoing.get())["bytes"])

    async def finish(self) -> list[dict[str, Any]]:
        """Disconnect, wait for the application to return, and return the undelivered events."""
        self.incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})
        await self.task
        events = []
        while not self.outgoing.empty():
            events.append(self.outgoing.get_nowait())
        return events


@pytest.mark.parametrize(
    ("rechecked_channel", "stays_open"),
    [("team:document", True), ("team:other", False)],
    ids=["same-channel", "other-channel"],
)
async def test_recheck_identifies_the_room_by_channel(rechecked_channel: str, stays_open: bool) -> None:
    """A resolver that builds a room per call keeps the socket only while the channel is unchanged."""
    resolved = 0
    rechecked_twice = asyncio.Event()

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        nonlocal resolved
        resolved += 1
        if resolved > 3:
            rechecked_twice.set()
        return LiveStateRoom("team:document" if resolved == 1 else rechecked_channel, Document())

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        store=MemoryWebSocketConnectTokenStore(),
        authenticate=_authenticate,
        socket_authenticate=_authenticate,
        resolve_room=resolve,
        recheck_seconds=0.01,
    )
    async with asyncio.timeout(20):
        socket = _Socket(mount, ((b"authorization", b"Bearer verified"),))
        assert (await socket.handshake).accepted
        if stays_open:
            await rechecked_twice.wait()
            socket.send(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=0))
            assert (await socket.receive()).opcode == StateOpcode.SYNC_RESPONSE
            assert await socket.finish() == []
        else:
            await socket.task
            assert socket.outgoing.get_nowait() == {"type": "websocket.close", "code": 1008, "reason": ""}
            assert resolved == 2


async def test_action_result_is_direct_and_its_delta_arrives_once_through_the_stream() -> None:
    """With a publication stream the socket writes the action result itself and leaves the delta to the stream."""
    publish: MemorySendStream[bytes]
    published: MemoryReceiveStream[bytes]
    publish, published = create_memory_channel(16)

    async def publish_frame(_channel: str, payload: bytes) -> None:
        await publish.send(payload)

    state = Counter()
    room = LiveStateRoom("team:document", state, publish_frame)

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        return room

    async def updates(_room: LiveStateRoom) -> AsyncIterator[bytes]:
        async for payload in published:
            yield payload

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        store=MemoryWebSocketConnectTokenStore(),
        authenticate=_authenticate,
        socket_authenticate=_authenticate,
        resolve_room=resolve,
        subscribe=updates,
    )
    async with asyncio.timeout(20):
        socket = _Socket(mount, ((b"authorization", b"Bearer verified"),))
        assert (await socket.handshake).accepted
        socket.send(
            StateDeltaFrame(
                opcode=StateOpcode.ACTION_CALL,
                state_id=state.state_id,
                field_id=Counter.compute_field_id("increment"),
                call_id=7,
                value={},
            )
        )
        received = [await socket.receive(), await socket.receive()]
        assert await socket.finish() == []
    result = next(frame for frame in received if frame.opcode == StateOpcode.ACTION_RESULT)
    assert (result.call_id, result.value) == (7, 1)
    assert sorted(frame.opcode for frame in received) == [StateOpcode.FIELD_SET, StateOpcode.ACTION_RESULT]
    assert len(room.published_frames) == 1


@pytest.mark.parametrize(
    ("allow_credentials", "origin", "cookie_visible"),
    [(True, ORIGIN, True), (False, ORIGIN, False), (True, None, False)],
    ids=["credentialed-origin", "credentials-disabled", "no-origin"],
)
async def test_authenticate_callback_sees_only_allowed_credentials(
    allow_credentials: bool, origin: str | None, cookie_visible: bool
) -> None:
    """The callback reads the bearer and an allowed cookie; the room policy reads neither."""
    seen: list[Mapping[str, str]] = []
    policy_headers: list[dict[str, str]] = []

    async def verify(headers: Mapping[str, str]) -> RealtimeSession | None:
        seen.append(headers)
        return await _authenticate(headers)

    async def resolve(context: SecurityContext, _topic: str) -> LiveStateRoom:
        policy_headers.append(context.headers)
        return LiveStateRoom("team:document", Document())

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True, allow_credentials=allow_credentials),
        store=MemoryWebSocketConnectTokenStore(),
        authenticate=verify,
        socket_authenticate=verify,
        resolve_room=resolve,
    )
    request = (
        (b"Authorization", b"Bearer verified"),
        (b"Cookie", b"id=session"),
        (b"Sec-WebSocket-Protocol", LIVE_STATE_PROTOCOL.encode()),
        (b"X-Request-Id", b"r1"),
    )
    handshake, _ = await _open(mount, origin=origin, headers=request)
    assert handshake.accepted

    fields = {"x-request-id": "r1"} | ({"origin": origin} if origin is not None else {})
    expected = fields | {"authorization": "Bearer verified"} | ({"cookie": "id=session"} if cookie_visible else {})
    (headers,) = seen
    assert dict(headers) == expected
    assert len(headers) == len(expected)
    assert headers.get("cookie") == expected.get("cookie")
    assert ("cookie" in headers) is cookie_visible
    assert "sec-websocket-protocol" not in headers
    assert policy_headers == [fields]


class _GrantRecorder:
    """Stand-in for ``realtime_grant_put`` that records each grant and returns a fixed outcome."""

    def __init__(self, outcome: bool | type[Exception]) -> None:
        self.outcome = outcome
        self.calls: list[tuple[Any, ...]] = []

    def __call__(self, *args: Any) -> bool:
        self.calls.append(args)
        if isinstance(self.outcome, bool):
            return self.outcome
        raise self.outcome("refused")


async def _post_ticket(mount: LiveStateTicketMount) -> httpx2.Response:
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=mount, root_path="/live"), base_url="https://api.test"
    ) as http:
        return await http.post(
            "/ticket", headers={"Origin": ORIGIN, "Authorization": "Bearer verified"}, json={"topic": "document"}
        )


async def test_attached_mount_inserts_grant_through_ingress_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """An ingress-attached mount sends the grant to the ingress store and leaves the Python store empty."""
    store = MemoryWebSocketConnectTokenStore()
    mount = _document_mount(store)
    recorder = _GrantRecorder(True)
    monkeypatch.setattr(realtime_auth, "realtime_grant_put", recorder)
    mount.attach_ingress("/live/")
    before = time.time()
    response = await _post_ticket(mount)
    assert response.status_code == 200
    ticket = response.json()["ticket"]

    ((digest, prefix, audience, origin, topic, session_blob, expires_at_ms, session_expires_at_ms),) = recorder.calls
    assert digest == hashlib.sha256(ticket.encode("ascii")).digest()
    assert (prefix, audience, origin, topic) == ("/live", "project", ORIGIN, "document")
    session = decode_msgpack(session_blob, type=RealtimeSession)
    assert session.principal == Principal(subject="editor", tenant_id="team")
    assert expires_at_ms == pytest.approx((before + 30) * 1000, abs=2000)
    assert session_expires_at_ms == int(session.expires_at * 1000)
    consumed = await mount.token_service.consume(
        ticket, route_name=mount._token_route_name("/live", "document"), origin=ORIGIN
    )
    assert consumed.authorized is False


@pytest.mark.parametrize("outcome", [False, RuntimeError, ValueError], ids=["full", "no-store", "too-large"])
async def test_attached_mount_answers_503_when_store_refuses(
    monkeypatch: pytest.MonkeyPatch, mount: LiveStateTicketMount, outcome: bool | type[Exception]
) -> None:
    """A full, unreachable, or rejecting ingress store answers the ticket POST with 503."""
    monkeypatch.setattr(realtime_auth, "realtime_grant_put", _GrantRecorder(outcome))
    mount.attach_ingress("/live")
    response = await _post_ticket(mount)
    assert response.status_code == 503
    assert "ticket" not in response.text


class _RecordingSink:
    """Ingress sink that keeps every grant and publication it receives."""

    def __init__(self) -> None:
        self.grants: list[tuple[Any, ...]] = []
        self.publications: list[tuple[str, bytes]] = []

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
        self.grants.append((digest, mount, audience, origin, topic, session, expires_at_ms, session_expires_at_ms))
        return True

    def publish(self, topic: str, payload: bytes) -> None:
        self.publications.append((topic, payload))


async def test_ticket_grant_goes_to_bound_sink(mount: LiveStateTicketMount) -> None:
    """A bound sink receives the ingress grant with every binding and the MessagePack session."""
    sink = _RecordingSink()
    mount._bind_ingress_sink(sink)
    mount.attach_ingress("/live")
    response = await _post_ticket(mount)
    assert response.status_code == 200
    ticket = response.json()["ticket"]

    ((digest, prefix, audience, origin, topic, session_blob, _expires_at_ms, session_expires_at_ms),) = sink.grants
    assert digest == hashlib.sha256(ticket.encode("ascii")).digest()
    assert (prefix, audience, origin, topic) == ("/live", "project", ORIGIN, "document")
    session = decode_msgpack(session_blob, type=RealtimeSession)
    assert session.principal == Principal(subject="editor", tenant_id="team")
    assert session_expires_at_ms == int(session.expires_at * 1000)


async def test_publish_goes_to_bound_sink_topic(mount: LiveStateTicketMount) -> None:
    """Room publications reach the bound sink on the mount's private room topic."""
    sink = _RecordingSink()
    mount._bind_ingress_sink(sink)
    mount.attach_ingress("/live")
    await mount.publish("team:document", b"frame")
    assert sink.publications == [("\x00rt:/live:team:document", b"frame")]


async def test_unbinding_restores_server_sink(monkeypatch: pytest.MonkeyPatch, mount: LiveStateTicketMount) -> None:
    """Unbinding a sink sends grants to the native ingress store again."""
    native = _GrantRecorder(True)
    monkeypatch.setattr(realtime_auth, "realtime_grant_put", native)
    sink = _RecordingSink()
    mount._bind_ingress_sink(sink)
    mount._bind_ingress_sink(None)
    mount.attach_ingress("/live")
    response = await _post_ticket(mount)
    assert response.status_code == 200
    assert sink.grants == []
    assert len(native.calls) == 1


async def test_detach_ingress_returns_tickets_to_store() -> None:
    """A detached mount stores tickets in its Python store and can attach at another prefix."""
    store = MemoryWebSocketConnectTokenStore()
    mount = _document_mount(store)
    sink = _RecordingSink()
    mount._bind_ingress_sink(sink)
    mount.attach_ingress("/live")
    mount._detach_ingress()
    response = await _post_ticket(mount)
    assert response.status_code == 200
    ticket = response.json()["ticket"]
    assert sink.grants == []
    grant = await mount.token_service.consume(
        ticket, route_name=mount._token_route_name("/live", "document"), origin=ORIGIN
    )
    assert grant.authorized is True
    mount.attach_ingress("/other")
    assert mount.ingress_config("/other")["path_prefix"] == "/other"


def test_ingress_config_and_attach_rules(mount: LiveStateTicketMount) -> None:
    """The offload entry carries the nine ingress fields and the mount attaches at one prefix only."""
    config = mount.ingress_config("/live/")
    assert config == {
        "path_prefix": "/live",
        "audience": "project",
        "origins": ["https://app.test", "tauri://localhost"],
        "protocols": [LIVE_STATE_PROTOCOL],
        "socket_credentials": False,
        "cookie_credentials": False,
        "recheck_ms": 30000,
        "max_pending": 4096,
        "allow_insecure_loopback": False,
    }
    with pytest.raises(ValueError, match="non-root"):
        mount.ingress_config("/")
    with pytest.raises(RuntimeError, match="not attached"):
        asyncio.run(mount.publish("team:document", b"frame"))
    mount.attach_ingress("/live")
    mount.attach_ingress("live")
    with pytest.raises(ValueError, match="one prefix"):
        mount.attach_ingress("/other")


@pytest.mark.parametrize("prefix", ["_live", "/_live/", "/_live"])
def test_live_state_plugin_mounts_at_normalized_prefix_and_registers_rooms_and_di(
    mount: LiveStateTicketMount, prefix: str
) -> None:
    """LiveStatePlugin registers the mount and rooms in state and DI and mounts once at the normalized prefix."""
    room = LiveStateRoom("team:counter", Counter())
    plugin = LiveStatePlugin(mount, prefix=prefix, rooms=[room])
    app = Vertebra(plugins=[plugin])

    @app.get("/live-check")
    def live_check(m: TypeDependency[LiveStateTicketMount]) -> bool:
        return m is mount

    assert app.plugins.get(LiveStatePlugin) is plugin
    assert plugin.prefix == "/_live"
    assert app.state["live_state_mount"] is mount
    assert app.state["live_state_rooms"]["team:counter"] is room
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("live_state_mount") is mount
    check_spec = compile_handler_spec(app._handlers[make_handler_id("GET", "/live-check")])
    assert check_spec.invoker(Request.from_parts("GET", "/live-check", b"")) is True
    assert [(mounted_prefix, target) for mounted_prefix, target, _ in app.mounts] == [("/_live", mount)]


def test_live_state_plugin_rejects_the_root_prefix(mount: LiveStateTicketMount) -> None:
    """A LiveState mount cannot take over the application root."""
    with pytest.raises(ValueError, match="non-root prefix"):
        LiveStatePlugin(mount, prefix="/")


def test_split_headers_joins_repeated_http2_cookie_headers() -> None:
    """Repeated HTTP/2 cookie headers are joined with '; ' instead of overwriting."""
    parsed = realtime_auth._split_headers([("cookie", "a=1"), ("cookie", "b=2"), ("cookie", "c=3")])
    assert parsed.cookie == "a=1; b=2; c=3"


async def test_sync_request_replay_and_ping_are_direct_only_with_subscription_stream() -> None:
    """SYNC_REQUEST(last_sequence) replay and PING/PONG reply directly without broadcasting to the room."""
    publish_tx: MemorySendStream[bytes]
    publish_rx: MemoryReceiveStream[bytes]
    publish_tx, publish_rx = create_memory_channel(16)
    published_calls: list[bytes] = []
    forward_to_stream = False

    async def publish_frame(_channel: str, payload: bytes) -> None:
        published_calls.append(payload)
        if forward_to_stream:
            await publish_tx.send(payload)

    state = Document(title="v0")
    room = LiveStateRoom("team:document", state, publish_frame)
    state.title = "v1"
    await room.broadcast_pending()
    state.title = "v2"
    await room.broadcast_pending()
    published_calls.clear()
    forward_to_stream = True

    async def resolve(_context: SecurityContext, _topic: str) -> LiveStateRoom:
        return room

    async def updates(_room: LiveStateRoom) -> AsyncIterator[bytes]:
        async for payload in publish_rx:
            yield payload

    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        store=MemoryWebSocketConnectTokenStore(),
        authenticate=_authenticate,
        socket_authenticate=_authenticate,
        resolve_room=resolve,
        subscribe=updates,
    )
    async with asyncio.timeout(10):
        socket = _Socket(mount, ((b"authorization", b"Bearer verified"),))
        assert (await socket.handshake).accepted
        socket.send(StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id, last_sequence=1))
        replayed = await socket.receive()
        assert replayed.opcode == StateOpcode.FIELD_SET
        assert replayed.sequence == 2
        assert replayed.value == "v2"

        socket.send(StateDeltaFrame(opcode=StateOpcode.PING, state_id=state.state_id, timestamp_ns=9876))
        pong = await socket.receive()
        assert pong.opcode == StateOpcode.PONG
        assert pong.timestamp_ns == 9876
        assert pong.sequence == 2
        assert await socket.finish() == []
    assert published_calls == []


async def test_live_state_plugin_wires_channel_bus_stream_broker_and_shutdown_bridges() -> None:
    """LiveStatePlugin binds ChannelBus publishing/subscriptions, stream_broker, and shutdown bridge cleanup."""
    bus = ChannelBus(history=4)
    broker = HubStreamBroker(namespace="liveplug")
    state = Document(title="start")
    room = LiveStateRoom("team:doc", state)
    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        authenticate=_authenticate,
        resolve_room=lambda _ctx, _topic: asyncio.sleep(0, result=room),
    )
    plugin = LiveStatePlugin(mount, prefix="/_live", rooms=[room], channel_bus=bus, stream_broker=broker)
    app = Vertebra(plugins=[plugin])

    assert room.has_publisher is True
    assert room.stream_broker is broker
    assert mount._subscribe is not None
    assert app.state["live_state_stream_broker"] is broker

    await bus.on_startup()
    try:
        bridge_task = room.bridge_channel_bus(
            bus, ["team:updates"], lambda st, msg: setattr(st, "title", msg.data.decode())
        )
        await asyncio.sleep(0)
        await bus.publish(b"bridged", ["team:updates"])
        for _ in range(50):
            if state.title == "bridged":
                break
            await asyncio.sleep(0.01)
        assert state.title == "bridged"
        await app.shutdown()
        assert bridge_task.done()
    finally:
        await bus.on_shutdown()


async def test_live_state_plugin_publishes_to_ingress_sink_when_channels_plugin_is_registered() -> None:
    """LiveStatePlugin with ChannelsPlugin forwards room broadcasts to both ChannelBus and ingress sink."""
    state = Document(title="v0")
    room = LiveStateRoom("team:doc", state)
    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        authenticate=_authenticate,
        resolve_room=lambda _ctx, _topic: asyncio.sleep(0, result=room),
    )
    channels_plugin = ChannelsPlugin("memory", history=4)
    live_plugin = LiveStatePlugin(mount, prefix="/_live", rooms=[room])
    _app = Vertebra(plugins=[channels_plugin, live_plugin])

    sink = _RecordingSink()
    mount._bind_ingress_sink(sink)
    mount.attach_ingress("/_live")

    state.title = "v1"
    published = await room.broadcast_pending()
    assert len(published) == 1
    assert await channels_plugin.backend.get_history("team:doc") == published
    assert sink.publications == [("\x00rt:/_live:team:doc", published[0])]

    session = encode_msgpack_bytes(RealtimeSession(Principal(subject="editor", tenant_id="team"), time.time() + 60))
    socket = await mount.open_socket(
        topic="document",
        origin=ORIGIN,
        client_ip="127.0.0.1",
        headers={"origin": ORIGIN},
        session=session,
    )
    assert not isinstance(socket, int)
    sink.publications.clear()
    delta = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=Document.compute_field_id("title"),
        timestamp_ns=time.time_ns() + 1_000_000_000,
        value="v2",
    ).encode()
    direct, publications = await mount.socket_frame(socket, delta)
    assert direct == []
    assert publications == []
    assert len(sink.publications) == 1
    assert sink.publications[0][0] == "\x00rt:/_live:team:doc"
    assert StateDeltaFrame.decode(sink.publications[0][1]).value == "v2"
    mount.close_socket(socket)


async def test_live_state_plugin_avoids_double_ingress_publish_when_bus_targets_same_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When ChannelBus already forwards to the exact ingress prefix, _publish_via_bus publishes once."""
    native_calls: list[tuple[str, bytes]] = []

    def fake_pubsub(topic: str, payload: Any, idempotency_key: str | None = None) -> int:
        native_calls.append((topic, bytes(payload)))
        return 1

    monkeypatch.setattr(realtime_auth, "pubsub_publish", fake_pubsub)
    monkeypatch.setattr(server_channels, "pubsub_publish", fake_pubsub)

    bus = ChannelBus(native_pubsub=True, pubsub_topic_prefix="\x00rt:/_live:")
    state = Document(title="v0")
    room = LiveStateRoom("team:doc", state)
    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        authenticate=_authenticate,
        resolve_room=lambda _ctx, _topic: asyncio.sleep(0, result=room),
    )
    _app = Vertebra(plugins=[LiveStatePlugin(mount, prefix="/_live", rooms=[room], channel_bus=bus)])
    mount.attach_ingress("/_live")

    state.title = "v1"
    published = await room.broadcast_pending()
    assert native_calls == [("\x00rt:/_live:team:doc", published[0])]


class _OverflowState(LiveState):
    """State with a low pending-delta cap and a bulk-delete action triggering _delete_overflow."""

    _max_pending_deltas = 2
    title: str = "init"
    secret: str = "classified"
    a: int
    b: int
    c: int

    @live_action
    def clear_many(self) -> str:
        """Delete more fields than _max_pending_deltas to trigger a SYNC_RESPONSE resync."""
        self.delete_field("a")
        self.delete_field("b")
        self.delete_field("c")
        return "cleared"


async def test_socket_frame_routes_delete_overflow_sync_response_to_room_and_sync_request_direct() -> None:
    """Action-triggered _delete_overflow SYNC_RESPONSE broadcasts to the room while SYNC_REQUEST stays direct."""
    state = _OverflowState(a=1, b=2, c=3)
    room = LiveStateRoom("team:overflow", state)
    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        authenticate=_authenticate,
        resolve_room=lambda _ctx, _topic: asyncio.sleep(0, result=room),
    )
    session = encode_msgpack_bytes(RealtimeSession(Principal(subject="editor", tenant_id="team"), time.time() + 60))
    socket = await mount.open_socket(
        topic="overflow",
        origin=ORIGIN,
        client_ip="127.0.0.1",
        headers={"origin": ORIGIN},
        session=session,
    )
    assert not isinstance(socket, int)

    sync_req = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id).encode()
    direct_sync, pub_sync = await mount.socket_frame(socket, sync_req)
    assert [StateDeltaFrame.decode(item).opcode for item in direct_sync] == [StateOpcode.SYNC_RESPONSE]
    assert pub_sync == []

    noncanonical_sync_req = b"\xdc\x00\x02" + sync_req[1:]
    direct_nc, pub_nc = await mount.socket_frame(socket, noncanonical_sync_req)
    assert [StateDeltaFrame.decode(item).opcode for item in direct_nc] == [StateOpcode.SYNC_RESPONSE]
    assert pub_nc == []

    action_call = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=_OverflowState.compute_field_id("clear_many"),
        call_id=11,
        value={},
    ).encode()
    direct, publications = await mount.socket_frame(socket, action_call)
    assert [StateDeltaFrame.decode(item).opcode for item in direct] == [StateOpcode.ACTION_RESULT]
    assert [StateDeltaFrame.decode(item).opcode for item in publications] == [StateOpcode.SYNC_RESPONSE]
    assert StateDeltaFrame.decode(publications[0]).value == {"title": "init", "secret": "classified"}
    mount.close_socket(socket)


async def test_socket_frame_projects_delete_overflow_sync_response_per_viewer_without_duplicate() -> None:
    """Attached projected room publishes redacted _delete_overflow SYNC_RESPONSE per viewer and returns ACTION_RESULT."""

    def project_snap(snapshot: dict[str, Any], principal: Principal | None) -> dict[str, Any]:
        if principal is not None and "admin" in principal.roles:
            return snapshot
        return {**snapshot, "secret": "***"}

    state = _OverflowState(a=1, b=2, c=3)
    room = LiveStateRoom(
        "team:projected-overflow",
        state,
        project_snapshot=project_snap,
        viewer_key=lambda p: "admin" if p is not None and "admin" in p.roles else "member",
    )
    mount = LiveStateTicketMount(
        audience="project",
        origins=WebViewOriginPolicy(tauri=True),
        authenticate=_authenticate,
        resolve_room=lambda _ctx, _topic: asyncio.sleep(0, result=room),
    )
    sink = _RecordingSink()
    mount._bind_ingress_sink(sink)
    mount.attach_ingress("/_live")

    admin_session = encode_msgpack_bytes(
        RealtimeSession(Principal(subject="adm", tenant_id="team", roles=frozenset({"admin"})), time.time() + 60)
    )
    member_session = encode_msgpack_bytes(
        RealtimeSession(Principal(subject="mem", tenant_id="team", roles=frozenset({"member"})), time.time() + 60)
    )
    admin_socket = await mount.open_socket(
        topic="overflow", origin=ORIGIN, client_ip="127.0.0.1", headers={"origin": ORIGIN}, session=admin_session
    )
    member_socket = await mount.open_socket(
        topic="overflow", origin=ORIGIN, client_ip="127.0.0.1", headers={"origin": ORIGIN}, session=member_session
    )
    assert not isinstance(admin_socket, int)
    assert not isinstance(member_socket, int)

    action_call = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=_OverflowState.compute_field_id("clear_many"),
        call_id=12,
        value={},
    ).encode()
    direct, publications = await mount.socket_frame(admin_socket, action_call)
    assert [StateDeltaFrame.decode(item).opcode for item in direct] == [StateOpcode.ACTION_RESULT]
    assert publications == []

    by_topic = {topic: StateDeltaFrame.decode(payload) for topic, payload in sink.publications}
    assert set(by_topic) == {
        "\x00rt:/_live:team:projected-overflow#admin",
        "\x00rt:/_live:team:projected-overflow#member",
    }
    assert by_topic["\x00rt:/_live:team:projected-overflow#admin"].opcode == StateOpcode.SYNC_RESPONSE
    assert by_topic["\x00rt:/_live:team:projected-overflow#admin"].value == {"title": "init", "secret": "classified"}
    assert by_topic["\x00rt:/_live:team:projected-overflow#member"].opcode == StateOpcode.SYNC_RESPONSE
    assert by_topic["\x00rt:/_live:team:projected-overflow#member"].value == {"title": "init", "secret": "***"}

    mount.close_socket(admin_socket)
    mount.close_socket(member_socket)
