"""Tests for connect tokens and SecurityPlugin policies on native WebSocket handshakes."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import pytest

from tests.unit.server._server_doubles import AsgiWebSocketPeer
from vertebra.framework._app import Vertebra
from vertebra.framework._websocket import WebSocket
from vertebra.framework.security import Principal, SecurityContext, requires_role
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


def _secured_app(config: WebSocketSecurityConfig, *, plugins: Sequence[Any] = ()) -> Vertebra:
    app = Vertebra(plugins=list(plugins))

    @app.websocket("/rooms", name="rooms", ws_security=config, guards=[requires_role("member")])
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
    route_name: str = "rooms",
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
