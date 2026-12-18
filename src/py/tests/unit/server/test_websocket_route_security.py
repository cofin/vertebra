"""Tests for connect tokens and SecurityPlugin policies on native WebSocket handshakes."""

import asyncio
import struct
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import msgspec
import pytest

from tests.unit.server._server_doubles import AsgiWebSocketPeer
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import PermissionDeniedException
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security import Principal, SecurityContext, SecurityPlugin, requires_capability, requires_role
from vertebra.framework.security.config import SecurityConfig
from vertebra.framework.security.jwt import JWTAuthGuard
from vertebra.framework.security.policy import RUNTIME_PLAN_OPT_KEY, public
from vertebra.framework.security.principal import AuthorizationSnapshot, CredentialRestrictions
from vertebra.framework.security.websocket import (
    MemoryWebSocketConnectTokenStore,
    WebSocketCloseCodes,
    WebSocketConnectAuthorization,
    WebSocketConnectTokenIssuer,
    WebSocketHandshakeResult,
    WebSocketSecurityConfig,
)
from vertebra.server.dispatch.websocket import WebSocketRouteApp, WebSocketRouter
from vertebra.server.protocols.asgi.ws_bridge import (
    FLAG_FINAL,
    OP_CLOSE,
    OP_OPEN,
    OUT_CLOSE,
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
    AsgiWebSocketTarget,
)
from vertebra.typing import ImproperConfigurationError

pytestmark = pytest.mark.anyio

ORIGIN = "https://app.test"
_SEEN: list[Any] = []


class _FailingStore(MemoryWebSocketConnectTokenStore):
    async def consume(
        self,
        token_id: str,
        secret_digest: bytes,
        *,
        now: datetime,
    ) -> WebSocketConnectAuthorization | None:
        msg = "store offline"
        raise RuntimeError(msg)


def _config(store: MemoryWebSocketConnectTokenStore | None = None) -> WebSocketSecurityConfig:
    return WebSocketSecurityConfig(
        allowed_origins=(ORIGIN,),
        connect_token_store=store if store is not None else MemoryWebSocketConnectTokenStore(),
    )


def _secured_app(
    config: WebSocketSecurityConfig,
    *,
    plugins: Sequence[Any] = (),
    role: str = "member",
) -> Vertebra:
    app = Vertebra(plugins=list(plugins))

    @app.websocket("/rooms", name="rooms", ws_security=config, guards=[requires_role(role)])
    async def rooms(
        socket: WebSocket,
        auth: WebSocketConnectAuthorization,
        context: SecurityContext,
        principal: Principal[Any],
        authorization: AuthorizationSnapshot,
    ) -> None:
        _SEEN.append((auth, context, principal, authorization))
        await socket.accept()

    return app


async def _connect(
    app: Vertebra,
    *,
    query: bytes = b"",
    origin: str = ORIGIN,
    http_response: bool = True,
    headers: Sequence[tuple[str, str]] = (),
    path: str = "/rooms",
) -> AsgiWebSocketPeer:
    matched = WebSocketRouter.from_app(app).match(path)
    assert matched is not None
    peer = AsgiWebSocketPeer(
        path,
        query=query,
        headers=[("origin", origin), ("host", "api.test"), *headers],
        http_response=http_response,
    )
    await peer.run(WebSocketRouteApp(matched))
    return peer


async def _issue(
    config: WebSocketSecurityConfig,
    *,
    route_name: str = "/rooms",
    origin: str = ORIGIN,
    claims: dict[str, Any] | None = None,
    restrictions: Any = None,
    policy_fingerprint: str | None = None,
) -> str:
    issued = await WebSocketConnectTokenIssuer(config).issue(
        route_name,
        subject_id="user-1",
        origin=origin,
        claims=claims
        if claims is not None
        else {"roles": ["member"], "capabilities": ["chat.read"], "tenant_id": "t1"},
        restrictions=restrictions,
        policy_fingerprint=policy_fingerprint,
    )
    return issued.token


async def test_connect_token_success_injects_authorization_and_principal() -> None:
    _SEEN.clear()
    config = _config()
    app = _secured_app(config)
    token = await _issue(
        config, claims={"roles": ["member"], "capabilities": ["chat.read"], "tenant_id": "t1", "scope": "a b"}
    )

    peer = await _connect(app, query=f"connect_token={token}".encode())

    assert peer.types() == ["websocket.accept", "websocket.close"]
    auth, context, principal, authorization = _SEEN[0]
    assert auth.subject_id == "user-1"
    assert context.principal == principal
    assert (principal.subject, principal.tenant_id) == ("user-1", "t1")
    assert principal.roles == frozenset({"member"})
    assert principal.capabilities == frozenset({"chat.read"})
    assert principal.scopes == frozenset({"a", "b"})
    assert authorization.roles == frozenset({"member"})


@pytest.mark.parametrize("http_response", [True, False])
@pytest.mark.parametrize(
    ("scenario", "code"),
    [("missing", 4401), ("wrong_route", 4403), ("wrong_origin", 4403), ("store_down", 1013)],
)
async def test_connect_token_failures_accept_then_close(scenario: str, code: int, http_response: bool) -> None:
    config = _config(_FailingStore() if scenario == "store_down" else None)
    app = _secured_app(config)
    query = b""
    origin = ORIGIN
    if scenario == "wrong_route":
        query = f"connect_token={await _issue(config, route_name='other')}".encode()
    elif scenario == "wrong_origin":
        issuing = WebSocketSecurityConfig(
            allowed_origins=(ORIGIN, "https://other.test"),
            connect_token_store=config.connect_token_store,
        )
        query = f"connect_token={await _issue(issuing, origin='https://other.test')}".encode()
    elif scenario == "store_down":
        query = b"connect_token=wsct.AAAAAAAAAAAAAAAAAAAAAA.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

    peer = await _connect(app, query=query, origin=origin, http_response=http_response)

    assert peer.types() == ["websocket.accept", "websocket.close"]
    assert peer.sent[1]["code"] == code


async def test_untrusted_origin_under_ws_security_closes_4403() -> None:
    config = _config()
    app = _secured_app(config)
    token = await _issue(config)

    peer = await _connect(app, query=f"connect_token={token}".encode(), origin="https://evil.test")

    assert peer.types() == ["websocket.accept", "websocket.close"]
    assert peer.sent[1]["code"] == 4403


async def test_policy_fingerprint_mismatch_closes_4403() -> None:
    config = _config()
    app = _secured_app(config, plugins=[SecurityPlugin()])
    token = await _issue(config, policy_fingerprint="another-policy")

    peer = await _connect(app, query=f"connect_token={token}".encode())

    assert peer.sent[1]["code"] == 4403


async def test_restrictions_narrow_authorization() -> None:
    _SEEN.clear()
    config = _config()
    app = _secured_app(config)
    claims = {"roles": ["member"], "capabilities": ["chat.read", "chat.admin"]}
    token = await _issue(
        config,
        claims=claims,
        restrictions=CredentialRestrictions(capabilities=frozenset({"chat.read"})),
    )

    await _connect(app, query=f"connect_token={token}".encode())

    _auth, context, principal, authorization = _SEEN[0]
    assert principal.capabilities == frozenset({"chat.read", "chat.admin"})
    assert authorization.capabilities == frozenset({"chat.read"})
    assert context.effective_authorization == authorization


def _required_plugin() -> SecurityPlugin:
    return SecurityPlugin(SecurityConfig(require_default=True), jwt_auth=JWTAuthGuard(secret="s" * 32))


async def test_security_plugin_required_policy_rejects_handshake_401() -> None:
    app = Vertebra(plugins=[_required_plugin()])

    @app.websocket("/private")
    async def private(socket: WebSocket) -> None:
        await socket.accept()

    @app.websocket("/open", auth=public())
    async def open_route(socket: WebSocket) -> None:
        await socket.accept()

    rejected = await _connect(app, path="/private", origin="https://api.test")
    allowed = await _connect(app, path="/open", origin="https://api.test")

    assert rejected.sent[0]["type"] == "websocket.http.response.start"
    assert rejected.sent[0]["status"] == 401
    assert any(name == b"www-authenticate" for name, _ in rejected.sent[0]["headers"])
    assert allowed.types()[0] == "websocket.accept"


async def test_security_plugin_accepts_connect_token_principal() -> None:
    _SEEN.clear()
    config = _config()
    app = _secured_app(config, plugins=[_required_plugin()])
    (route,) = app.websocket_routes
    token = await _issue(config, policy_fingerprint=route.opt[RUNTIME_PLAN_OPT_KEY].policy_fingerprint)

    peer = await _connect(app, query=f"connect_token={token}".encode())

    assert peer.types() == ["websocket.accept", "websocket.close"]
    assert peer.sent[1]["code"] == 1000
    assert _SEEN[0][2].subject == "user-1"


def _mounted_chat_app(config: WebSocketSecurityConfig) -> Vertebra:
    root = Vertebra()
    for prefix in ("/a", "/b"):
        child = Vertebra()

        @child.websocket("/chat", name="chat", ws_security=config)
        async def chat(socket: WebSocket) -> None:
            await socket.accept()

        root.mount(prefix, child)
    return root


async def test_token_for_one_mounted_route_is_refused_on_another() -> None:
    config = _config()
    app = _mounted_chat_app(config)
    for_a = await _issue(config, route_name="/a/chat")
    by_name = await _issue(config, route_name="chat")
    by_path = await _issue(config, route_name="/chat")

    on_a = await _connect(
        app, path="/a/chat", query=f"connect_token={await _issue(config, route_name='/a/chat')}".encode()
    )
    refused = [
        await _connect(app, path="/b/chat", query=f"connect_token={token}".encode())
        for token in (for_a, by_name, by_path)
    ]

    assert on_a.sent[1]["code"] == 1000
    assert [peer.sent[1]["code"] for peer in refused] == [4403, 4403, 4403]


def test_secured_routes_sharing_a_token_route_name_fail_at_build() -> None:
    config = _config()
    root = Vertebra()
    child = Vertebra()

    @root.websocket("/a/chat", ws_security=config)
    async def root_chat(socket: WebSocket) -> None:
        await socket.accept()

    @child.websocket("/chat", ws_security=config)
    async def child_chat(socket: WebSocket) -> None:
        await socket.accept()

    root.mount("/a", child)

    with pytest.raises(ImproperConfigurationError, match="/a/chat"):
        WebSocketRouter.from_app(root)


def _fingerprint(app: Vertebra) -> str:
    (route,) = app.websocket_routes
    return str(route.opt[RUNTIME_PLAN_OPT_KEY].policy_fingerprint)


def _resolver_plugin(**config: Any) -> SecurityPlugin:
    return SecurityPlugin(SecurityConfig(**config), jwt_auth=JWTAuthGuard(secret="s" * 32))


async def test_identity_resolver_rejecting_a_disabled_user_refuses_handshake() -> None:
    _SEEN.clear()
    disabled = {"user-1"}

    def identity_resolver(principal: Principal[Any]) -> Principal[Any] | None:
        return None if principal.subject in disabled else principal

    config = _config()
    app = _secured_app(config, plugins=[_resolver_plugin(identity_resolver=identity_resolver)])

    peer = await _connect(
        app, query=f"connect_token={await _issue(config, policy_fingerprint=_fingerprint(app))}".encode()
    )

    assert peer.sent[1] == {
        "type": "websocket.close",
        "code": 4403,
        "reason": "Authentication identity could not be resolved",
    }
    assert _SEEN == []


@pytest.mark.parametrize("hook", ["identity", "authorization"])
async def test_resolved_roles_are_what_guards_see(hook: str) -> None:
    _SEEN.clear()

    def identity_resolver(principal: Principal[Any]) -> Principal[Any]:
        return msgspec.structs.replace(principal, roles=frozenset({"admin"}))

    def authorization_resolver(principal: Principal[Any]) -> AuthorizationSnapshot:
        return AuthorizationSnapshot(roles=frozenset({"admin"}))

    resolvers: dict[str, Any] = (
        {"identity_resolver": identity_resolver}
        if hook == "identity"
        else {"authorization_resolver": authorization_resolver}
    )
    config = _config()
    app = _secured_app(config, plugins=[_resolver_plugin(**resolvers)], role="admin")

    peer = await _connect(
        app, query=f"connect_token={await _issue(config, policy_fingerprint=_fingerprint(app))}".encode()
    )

    assert peer.sent[1]["code"] == 1000
    assert _SEEN[0][3].roles == frozenset({"admin"})


async def test_without_plugin_claims_drive_guards() -> None:
    _SEEN.clear()
    config = _config()
    admin_only = _secured_app(config, role="admin")
    member = _secured_app(config)

    refused = await _connect(admin_only, query=f"connect_token={await _issue(config)}".encode())
    allowed = await _connect(member, query=f"connect_token={await _issue(config)}".encode())

    assert refused.sent[0]["status"] == 403
    assert allowed.sent[1]["code"] == 1000
    assert _SEEN[0][2].roles == frozenset({"member"})


@pytest.mark.parametrize(("subject", "code"), [("user-1", 1000), ("someone-else", 4403)])
async def test_custom_context_provider_must_confirm_token_subject(subject: str, code: int) -> None:
    def provider() -> SecurityContext:
        return SecurityContext(principal=Principal(subject=subject, roles=frozenset({"member"})))

    config = _config()
    plugin = SecurityPlugin(SecurityConfig(), security_context_provider=provider)
    app = _secured_app(config, plugins=[plugin])

    peer = await _connect(
        app, query=f"connect_token={await _issue(config, policy_fingerprint=_fingerprint(app))}".encode()
    )

    assert peer.sent[1]["code"] == code


async def test_resolver_permission_error_closes_unauthorized() -> None:
    def identity_resolver(principal: Principal[Any]) -> Principal[Any]:
        msg = "account locked"
        raise PermissionDeniedException(msg)

    config = _config()
    app = _secured_app(config, plugins=[_resolver_plugin(identity_resolver=identity_resolver)])

    peer = await _connect(
        app, query=f"connect_token={await _issue(config, policy_fingerprint=_fingerprint(app))}".encode()
    )

    assert peer.sent[1] == {"type": "websocket.close", "code": 4403, "reason": "account locked"}


@pytest.mark.parametrize("narrowing", ["restrictions", "authorization_resolver"])
async def test_plugin_without_auth_source_keeps_the_handshake_context(narrowing: str) -> None:
    def authorization_resolver(principal: Principal[Any]) -> AuthorizationSnapshot:
        return AuthorizationSnapshot(capabilities=frozenset({"chat.read"}))

    config = _config()
    resolvers: dict[str, Any] = (
        {"authorization_resolver": authorization_resolver} if narrowing == "authorization_resolver" else {}
    )
    app = Vertebra(plugins=[SecurityPlugin(SecurityConfig(**resolvers))])

    @app.websocket("/rooms", ws_security=config, guards=[requires_capability("chat.admin")])
    async def rooms(socket: WebSocket) -> None:
        await socket.accept()

    restrictions = (
        CredentialRestrictions(capabilities=frozenset({"chat.read"})) if narrowing == "restrictions" else None
    )
    token = await _issue(
        config,
        claims={"capabilities": ["chat.read", "chat.admin"]},
        restrictions=restrictions,
        policy_fingerprint=_fingerprint(app),
    )

    peer = await _connect(app, query=f"connect_token={token}".encode())

    assert peer.sent[0]["type"] == "websocket.http.response.start"
    assert peer.sent[0]["status"] == 403


class _GuardAdder(InitPlugin):
    def on_app_init(self, app_config: Any) -> Any:
        app_config.guards.append(lambda: True)
        return app_config


async def test_plugin_registered_after_routes_keeps_the_security_plan() -> None:
    def identity_resolver(principal: Principal[Any]) -> Principal[Any] | None:
        return None

    config = _config()
    app = _secured_app(config, plugins=[_resolver_plugin(identity_resolver=identity_resolver)])
    fingerprint = _fingerprint(app)
    app.register(_GuardAdder())

    resolved = await _connect(
        app, query=f"connect_token={await _issue(config, policy_fingerprint=fingerprint)}".encode()
    )
    unbound = await _connect(app, query=f"connect_token={await _issue(config)}".encode())

    assert _fingerprint(app) == fingerprint
    assert resolved.sent[1] == {
        "type": "websocket.close",
        "code": 4403,
        "reason": "Authentication identity could not be resolved",
    }
    assert unbound.sent[1]["code"] == 4403
    assert unbound.sent[1]["reason"] != "Authentication identity could not be resolved"


def _pack_open_frame(conn_id: int, raw_path: bytes) -> bytes:
    host_bytes = b"127.0.0.1"
    return (
        struct.pack("<BQBHH", OP_OPEN, conn_id, 1, 8443, len(host_bytes))
        + host_bytes
        + struct.pack("<I", len(raw_path))
        + raw_path
    )


def _pack_close_frame(conn_id: int, code: int = 1000, reason: str = "") -> bytes:
    return struct.pack("<BQH", OP_CLOSE, conn_id, code) + reason.encode("utf-8")


def _decode_close_frames(stream_frames: Sequence[tuple[int, int, int, Any, bytes]]) -> list[tuple[int, str]]:
    closed: list[tuple[int, str]] = []
    for _req_id, _status, _flags, _hdrs, body in stream_frames:
        if body and body[0] == OUT_CLOSE:
            code, reason_len = struct.unpack_from("<HH", body, 1)
            reason = body[5 : 5 + reason_len].decode("utf-8")
            closed.append((code, reason))
    return closed


@pytest.mark.parametrize(
    ("trigger", "expected_code"),
    [
        ("revoked", 4401),
        ("epoch_bumped", 4401),
        ("snapshot_denied", 4403),
        ("recheck_error", 1011),
    ],
)
async def test_asgi_ws_registry_periodic_recheck_closes_session_cleanly(trigger: str, expected_code: int) -> None:
    """Active sessions with refresh_interval close cleanly when revoked, epoch-bumped, denied, or failing."""
    revoked_ids: set[str] = set()
    epoch = 1
    snapshot_ok = True
    received_events: list[dict[str, Any]] = []
    stream_frames: list[tuple[int, int, int, Any, bytes]] = []
    app_exited = asyncio.Event()
    close_emitted = asyncio.Event()

    def lookup_epoch(_subject_id: str) -> int:
        return epoch

    async def is_revoked(auth: WebSocketConnectAuthorization) -> bool:
        return auth.token_id in revoked_ids

    async def refresh_snapshot(_auth: WebSocketConnectAuthorization) -> bool:
        return snapshot_ok

    class _RaisingPolicy:
        def __init__(self, inner: WebSocketSecurityConfig) -> None:
            self._inner = inner
            self.close_codes = inner.close_codes
            self.refresh_interval = inner.refresh_interval

        async def verify_handshake(
            self,
            headers: Any,
            raw_query: bytes,
            *,
            route_name: str,
        ) -> WebSocketHandshakeResult:
            return await self._inner.verify_handshake(headers, raw_query, route_name=route_name)

        async def verify_active_session(self, _authorization: Any) -> WebSocketHandshakeResult:
            msg = "unexpected recheck failure"
            raise RuntimeError(msg)

    base_config = WebSocketSecurityConfig(
        allowed_origins=(ORIGIN,),
        connect_token_store=MemoryWebSocketConnectTokenStore(),
        current_security_epoch=lookup_epoch,
        revocation_source=is_revoked,
        snapshot_refresher=refresh_snapshot,
        refresh_interval=timedelta(milliseconds=20),
    )
    policy: Any = _RaisingPolicy(base_config) if trigger == "recheck_error" else base_config

    async def ws_app(_scope: dict[str, Any], receive: Any, send: Any) -> None:
        connect_event = await receive()
        received_events.append(connect_event)
        await send({"type": "websocket.accept"})
        try:
            while True:
                event = await receive()
                received_events.append(event)
                if event["type"] == "websocket.disconnect":
                    break
        finally:
            app_exited.set()

    def on_stream(req_id: int, status: int, flags: int, hdrs: Any, body: bytes) -> None:
        raw_body = bytes(body)
        stream_frames.append((req_id, status, flags, hdrs, raw_body))
        if (flags & FLAG_FINAL) and raw_body and raw_body[0] == OUT_CLOSE:
            close_emitted.set()

    registry = AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(app=ws_app, ws_security_config=policy, ws_route_name="chat.ws"),
        submit_raw=lambda _req_id, _status, _body: None,
        submit_rejection=lambda _req_id, _status, _hdrs, _body: None,
        submit_stream=on_stream,
    )
    issued = await WebSocketConnectTokenIssuer(base_config).issue(
        "chat.ws",
        subject_id="user-1",
        origin=ORIGIN,
        security_epoch=1,
    )
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=10,
            path="/chat",
            raw_path=b"/chat",
            raw_query=f"connect_token={issued.token}".encode("ascii"),
            headers=[(b"origin", ORIGIN.encode("ascii"))],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50010),
            body=_pack_open_frame(10, b"/chat"),
        )
    )
    assert registry.active_count == 1

    if trigger == "revoked":
        revoked_ids.add(issued.authorization.token_id)
    elif trigger == "epoch_bumped":
        epoch = 2
    elif trigger == "snapshot_denied":
        snapshot_ok = False

    await asyncio.wait_for(close_emitted.wait(), timeout=2.0)
    await asyncio.wait_for(app_exited.wait(), timeout=2.0)
    if registry._tasks:
        await asyncio.wait_for(asyncio.gather(*list(registry._tasks)), timeout=2.0)
        await asyncio.sleep(0)

    assert _decode_close_frames(stream_frames) == [
        (
            expected_code,
            "WebSocket session verification failed" if trigger == "recheck_error" else received_events[-1]["reason"],
        )
    ]
    assert received_events[-1]["type"] == "websocket.disconnect"
    assert received_events[-1]["code"] == expected_code
    assert registry.active_count == 0
    assert registry._tasks == set()
    await registry.close_all()


@pytest.mark.parametrize("use_custom_policy", [False, True])
async def test_asgi_ws_registry_zero_watcher_tasks_when_recheck_disabled_and_clean_client_close(
    use_custom_policy: bool,
) -> None:
    """Unconfigured refresh_interval spawns zero watcher tasks; client close cancels active watchers."""

    class _CustomHandshakeOnlyPolicy:
        close_codes = WebSocketCloseCodes()

        async def verify_handshake(
            self,
            _headers: Any,
            _raw_query: bytes,
            *,
            route_name: str,
        ) -> WebSocketHandshakeResult:
            del route_name
            return WebSocketHandshakeResult(
                authorized=True,
                authorization=WebSocketConnectAuthorization(
                    token_id="tok-custom",
                    subject_id="user-1",
                    security_epoch=1,
                    route_name="ws",
                    origin=None,
                    expires_at=datetime.now(UTC) + timedelta(minutes=5),
                ),
            )

    app_exited = asyncio.Event()

    async def ws_app(_scope: dict[str, Any], receive: Any, send: Any) -> None:
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        try:
            while True:
                event = await receive()
                if event["type"] == "websocket.disconnect":
                    break
        finally:
            app_exited.set()

    no_recheck_config: Any = (
        _CustomHandshakeOnlyPolicy()
        if use_custom_policy
        else WebSocketSecurityConfig(
            allowed_origins=(ORIGIN,),
            connect_token_store=MemoryWebSocketConnectTokenStore(),
        )
    )
    registry_no_recheck = AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(app=ws_app, ws_security_config=no_recheck_config, ws_route_name="chat.ws"),
        submit_raw=lambda _req_id, _status, _body: None,
        submit_rejection=lambda _req_id, _status, _hdrs, _body: None,
        submit_stream=lambda _req_id, _status, _flags, _hdrs, _body: None,
    )
    query = b""
    if not use_custom_policy:
        token = await WebSocketConnectTokenIssuer(no_recheck_config).issue(
            "chat.ws",
            subject_id="user-1",
            origin=ORIGIN,
        )
        query = f"connect_token={token.token}".encode("ascii")

    await registry_no_recheck.handle(
        AsgiWebSocketRequest(
            request_id=20,
            path="/chat",
            raw_path=b"/chat",
            raw_query=query,
            headers=[(b"origin", ORIGIN.encode("ascii"))],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50020),
            body=_pack_open_frame(20, b"/chat"),
        )
    )
    assert all("recheck" not in task.get_name() for task in registry_no_recheck._tasks)
    await registry_no_recheck.close_all()
    await asyncio.wait_for(app_exited.wait(), timeout=2.0)
    assert registry_no_recheck._tasks == set()

    app_exited.clear()
    recheck_config = WebSocketSecurityConfig(
        allowed_origins=(ORIGIN,),
        connect_token_store=MemoryWebSocketConnectTokenStore(),
        refresh_interval=timedelta(seconds=30),
    )
    registry_with_recheck = AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(app=ws_app, ws_security_config=recheck_config, ws_route_name="chat.ws"),
        submit_raw=lambda _req_id, _status, _body: None,
        submit_rejection=lambda _req_id, _status, _hdrs, _body: None,
        submit_stream=lambda _req_id, _status, _flags, _hdrs, _body: None,
    )
    long_token = await WebSocketConnectTokenIssuer(recheck_config).issue(
        "chat.ws",
        subject_id="user-1",
        origin=ORIGIN,
    )
    await registry_with_recheck.handle(
        AsgiWebSocketRequest(
            request_id=21,
            path="/chat",
            raw_path=b"/chat",
            raw_query=f"connect_token={long_token.token}".encode("ascii"),
            headers=[(b"origin", ORIGIN.encode("ascii"))],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50021),
            body=_pack_open_frame(21, b"/chat"),
        )
    )
    assert any("recheck" in task.get_name() for task in registry_with_recheck._tasks)
    await registry_with_recheck.handle(
        AsgiWebSocketRequest(
            request_id=22,
            path="/chat",
            raw_path=b"/chat",
            raw_query=b"",
            headers=[],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50021),
            body=_pack_close_frame(21, 1000, "client done"),
        )
    )
    await asyncio.wait_for(app_exited.wait(), timeout=2.0)
    if registry_with_recheck._tasks:
        await asyncio.wait_for(asyncio.gather(*list(registry_with_recheck._tasks)), timeout=2.0)
        await asyncio.sleep(0)
    assert registry_with_recheck.active_count == 0
    assert registry_with_recheck._tasks == set()


async def test_asgi_ws_registry_recheck_propagates_refreshed_authorization_and_scope_state() -> None:
    """Periodic active session recheck passes refreshed authorization to subsequent checks and updates scope state."""
    initial_auth = WebSocketConnectAuthorization(
        token_id="tok-0",
        subject_id="user-1",
        security_epoch=1,
        route_name="chat.ws",
        origin=ORIGIN,
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    refreshed_1 = WebSocketConnectAuthorization(
        token_id="tok-1",
        subject_id="user-1",
        security_epoch=1,
        route_name="chat.ws",
        origin=ORIGIN,
        expires_at=datetime.now(UTC) + timedelta(minutes=6),
    )
    refreshed_2 = WebSocketConnectAuthorization(
        token_id="tok-2",
        subject_id="user-1",
        security_epoch=1,
        route_name="chat.ws",
        origin=ORIGIN,
        expires_at=datetime.now(UTC) + timedelta(minutes=7),
    )
    seen_authorizations: list[Any] = []
    two_checks_done = asyncio.Event()
    captured_scope: dict[str, Any] = {}
    app_exited = asyncio.Event()

    class _RefreshingPolicy:
        close_codes = WebSocketCloseCodes()
        refresh_interval = timedelta(milliseconds=15)

        async def verify_handshake(
            self,
            _headers: Any,
            _raw_query: bytes,
            *,
            route_name: str,
        ) -> WebSocketHandshakeResult:
            del route_name
            return WebSocketHandshakeResult(authorized=True, authorization=initial_auth)

        async def verify_active_session(self, authorization: Any) -> WebSocketHandshakeResult:
            seen_authorizations.append(authorization)
            if len(seen_authorizations) == 1:
                return WebSocketHandshakeResult(authorized=True, authorization=refreshed_1)
            if len(seen_authorizations) == 2:
                two_checks_done.set()
                return WebSocketHandshakeResult(authorized=True, authorization=refreshed_2)
            return WebSocketHandshakeResult(authorized=True, authorization=authorization)

    async def ws_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        captured_scope.update(scope)
        await receive()
        await send({"type": "websocket.accept"})
        try:
            while True:
                event = await receive()
                if event["type"] == "websocket.disconnect":
                    break
        finally:
            app_exited.set()

    registry = AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(
            app=ws_app,
            ws_security_config=_RefreshingPolicy(),
            ws_route_name="chat.ws",
        ),
        submit_raw=lambda _req_id, _status, _body: None,
        submit_rejection=lambda _req_id, _status, _hdrs, _body: None,
        submit_stream=lambda _req_id, _status, _flags, _hdrs, _body: None,
    )
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=31,
            path="/chat",
            raw_path=b"/chat",
            raw_query=b"",
            headers=[(b"origin", ORIGIN.encode("ascii"))],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50031),
            body=_pack_open_frame(31, b"/chat"),
        )
    )
    assert captured_scope["state"]["websocket_authorization"] is initial_auth

    await asyncio.wait_for(two_checks_done.wait(), timeout=2.0)
    await asyncio.sleep(0)
    assert seen_authorizations[:2] == [initial_auth, refreshed_1]
    assert captured_scope["state"]["websocket_authorization"] is refreshed_2

    await registry.close_all()
    await asyncio.wait_for(app_exited.wait(), timeout=2.0)
    if registry._tasks:
        await asyncio.wait_for(asyncio.gather(*list(registry._tasks)), timeout=2.0)
        await asyncio.sleep(0)
    assert registry.active_count == 0
