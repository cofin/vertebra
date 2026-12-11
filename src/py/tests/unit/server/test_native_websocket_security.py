"""Tests for connect tokens and SecurityPlugin policies on native WebSocket handshakes."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import msgspec
import pytest

from tests.unit.server._server_doubles import AsgiWebSocketPeer
from vertebra.framework._app import Vertebra
from vertebra.framework._exceptions import PermissionDeniedException
from vertebra.framework._plugins import InitPlugin
from vertebra.framework._websocket import WebSocket
from vertebra.framework.security import Principal, SecurityContext, requires_capability, requires_role
from vertebra.framework.security._config import SecurityConfig
from vertebra.framework.security._policy import RUNTIME_PLAN_OPT_KEY, public
from vertebra.framework.security._principal import AuthorizationSnapshot, CredentialRestrictions
from vertebra.framework.security.jwt import JWTAuthGuard
from vertebra.framework.security.plugin import SecurityPlugin
from vertebra.framework.security.websocket import (
    MemoryWebSocketConnectTokenStore,
    WebSocketConnectAuthorization,
    WebSocketConnectTokenIssuer,
    WebSocketSecurityConfig,
)
from vertebra.server._native_websocket import NativeWebSocketApp, NativeWebSocketRouter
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
    matched = NativeWebSocketRouter.from_app(app).match(path)
    assert matched is not None
    peer = AsgiWebSocketPeer(
        path,
        query=query,
        headers=[("origin", origin), ("host", "api.test"), *headers],
        http_response=http_response,
    )
    await peer.run(NativeWebSocketApp(matched))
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
        NativeWebSocketRouter.from_app(root)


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
