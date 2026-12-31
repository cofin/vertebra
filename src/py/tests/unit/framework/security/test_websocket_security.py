"""Unit tests for WebViewOriginPolicy.allowed_native_origins and WebSocket connect token security."""

import asyncio
import struct
import time
from collections.abc import AsyncIterator, Mapping, MutableMapping
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx2
import pytest

from vertebra.framework.realtime.auth import (
    LIVE_STATE_PROTOCOL,
    LiveStateTicketMount,
    RealtimeSession,
    WebViewOriginPolicy,
)
from vertebra.framework.realtime.live import LiveState, LiveStateRoom, StateDeltaFrame, StateOpcode, live_action
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import (
    IssuedWebSocketConnectToken,
    MemoryWebSocketConnectTokenStore,
    WebSocketCloseCodes,
    WebSocketConnectAuthorization,
    WebSocketConnectTokenIssuer,
    WebSocketConnectTokenService,
    WebSocketSecurityConfig,
    extract_websocket_handshake,
    validate_websocket_origin,
)
from vertebra.server.protocols.asgi import run_asgi_websocket
from vertebra.server.protocols.asgi.ws_bridge import (
    CHUNK_FLAG_FINAL,
    FLAG_FINAL,
    FLAG_HEADERS_SENT,
    OP_OPEN,
    OUT_BINARY,
    OUT_CLOSE,
    OUT_TEXT,
    AsgiWebSocketRegistry,
    AsgiWebSocketRequest,
    AsgiWebSocketTarget,
)
from vertebra.typing import ImproperConfigurationError

BASE_TIME = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


class _SampleState(LiveState):
    """Minimal LiveState model for native origin mount verification."""

    label: str = "ready"


class _ProjectedRoomState(LiveState):
    """LiveState model with public and confidential fields plus a state-mutating action."""

    title: str = "Initial"
    secret: str = "vault-key"

    @live_action
    def update_both(self, title: str, secret: str) -> str:
        """Mutate both public and confidential fields and return a status tag."""
        self.title = title
        self.secret = secret
        return f"ok:{title}"


class _FailingStore:
    """Connect token store that raises on consume to verify fail-closed 1013 behavior."""

    async def store(self, authorization: WebSocketConnectAuthorization, secret_digest: bytes) -> None:
        del authorization, secret_digest

    async def consume(
        self,
        token_id: str,
        secret_digest: bytes,
        *,
        now: datetime,
    ) -> WebSocketConnectAuthorization | None:
        del token_id, secret_digest, now
        msg = "redis backend unavailable"
        raise RuntimeError(msg)


def _pack_open(
    conn_id: int,
    raw_path: bytes,
    *,
    secure: bool = True,
    host: str = "127.0.0.1",
    port: int = 8443,
) -> bytes:
    host_bytes = host.encode("utf-8")
    return (
        struct.pack("<BQBHH", OP_OPEN, conn_id, int(secure), port, len(host_bytes))
        + host_bytes
        + struct.pack("<I", len(raw_path))
        + raw_path
    )


def _decode_out_stream(chunks: list[bytes]) -> list[tuple[int, bytes | tuple[int, str]]]:
    buf = b"".join(chunks)
    pos = 0
    out: list[tuple[int, bytes | tuple[int, str]]] = []
    while pos < len(buf):
        kind = buf[pos]
        if kind in (OUT_TEXT, OUT_BINARY):
            flags = buf[pos + 1]
            (length,) = struct.unpack_from("<I", buf, pos + 2)
            pos += 6
            payload = buf[pos : pos + length]
            pos += length
            assert flags & CHUNK_FLAG_FINAL
            out.append((kind, payload))
        elif kind == OUT_CLOSE:
            code, reason_len = struct.unpack_from("<HH", buf, pos + 1)
            pos += 5
            reason = buf[pos : pos + reason_len].decode("utf-8")
            pos += reason_len
            out.append((OUT_CLOSE, (code, reason)))
        else:
            msg = f"Unexpected frame kind: {kind}"
            raise AssertionError(msg)
    return out


@pytest.mark.parametrize(
    "origin",
    [
        "myapp://app",
        "com.acme.app://webview",
        "custom-scheme+1://host.local",
        "capacitor://localhost",
        "tauri://localhost",
        "app://127.0.0.1",
        "app://[::1]",
    ],
)
def test_webview_origin_policy_accepts_canonical_native_origins(origin: str) -> None:
    """WebViewOriginPolicy accepts canonical custom-scheme ASCII origins and exposes them in origins and CORS."""
    policy = WebViewOriginPolicy(
        browser_origins=("https://app.example.com",),
        allowed_native_origins=(origin,),
    )
    assert policy.origins == ("https://app.example.com", origin)
    cors = policy.cors()
    assert origin in cors.allow_origins
    assert "https://app.example.com" in cors.allow_origins


@pytest.mark.parametrize(
    "invalid_origin",
    [
        "http://app",
        "https://app.example.com",
        "file://localhost",
        "ws://app",
        "wss://app",
        "ftp://app",
        "myapp://app:8080",
        "myapp://app:",
        "myapp://app/path",
        "myapp://app/",
        "myapp://app?query=1",
        "myapp://app#frag",
        "myapp://user@app",
        "myapp://user:pass@app",
        "myapp://*",
        "myapp://*.app",
        "myapp://app.",
        "myapp://",
        "MyApp://app",
        "myapp://App",
        "myapp://app\u00e9",
        "myapp://app%20name",
    ],
)
def test_webview_origin_policy_rejects_invalid_native_origins(invalid_origin: str) -> None:
    """WebViewOriginPolicy rejects special schemes, ports, userinfo, paths, wildcards, trailing dots, and non-ASCII."""
    with pytest.raises(ValueError, match="canonical"):
        WebViewOriginPolicy(allowed_native_origins=(invalid_origin,))


def test_webview_origin_policy_rejects_duplicate_native_and_preset_origins() -> None:
    """Duplicate entries in allowed_native_origins or overlapping enabled presets fail loudly."""
    with pytest.raises(ValueError, match="unique"):
        WebViewOriginPolicy(allowed_native_origins=("myapp://app", "myapp://app"))
    with pytest.raises(ValueError, match="unique"):
        WebViewOriginPolicy(tauri=True, allowed_native_origins=("tauri://localhost",))
    with pytest.raises(ValueError, match="unique"):
        WebViewOriginPolicy(capacitor=True, allowed_native_origins=("capacitor://localhost",))


def test_validate_websocket_origin_web_and_close_code_validation() -> None:
    """Canonical web origin checks and close code invariants enforce strict bounds."""
    assert validate_websocket_origin("https://app.test") == "https://app.test"
    assert validate_websocket_origin("http://localhost:3000") == "http://localhost:3000"
    with pytest.raises(ValueError, match="canonical"):
        validate_websocket_origin("https://app.test:443")
    with pytest.raises(ValueError, match="canonical"):
        validate_websocket_origin("myapp://app", native=False)

    default_codes = WebSocketCloseCodes()
    assert (default_codes.unauthenticated, default_codes.unauthorized, default_codes.verification_unavailable) == (
        4401,
        4403,
        1013,
    )
    with pytest.raises(ValueError, match="invalid"):
        WebSocketCloseCodes(unauthenticated=4403, unauthorized=4404)
    with pytest.raises(ValueError, match="invalid"):
        WebSocketCloseCodes(unauthenticated=1000)


def test_websocket_security_config_validation() -> None:
    """WebSocketSecurityConfig rejects invalid TTLs, duplicate origins, and reserved query parameter names."""
    with pytest.raises(ValueError, match="120 seconds"):
        WebSocketSecurityConfig(maximum_connect_token_ttl=timedelta(seconds=121))
    with pytest.raises(ValueError, match="maximum_connect_token_ttl"):
        WebSocketSecurityConfig(
            connect_token_ttl=timedelta(seconds=61),
            maximum_connect_token_ttl=timedelta(seconds=60),
        )
    with pytest.raises(ValueError, match="reserved"):
        WebSocketSecurityConfig(connect_token_query_parameter="access_token")
    with pytest.raises(ValueError, match="unique"):
        WebSocketSecurityConfig(allowed_origins=("https://app.test", "https://app.test"))
    with pytest.raises(ValueError, match="refresh_interval"):
        WebSocketSecurityConfig(refresh_interval=timedelta(seconds=0))


async def test_connect_token_service_issue_consume_replay_and_bindings() -> None:
    """Connect tokens are single-use, redacted in repr, and bound to exact route, origin, and policy."""
    now = BASE_TIME
    store = MemoryWebSocketConnectTokenStore()
    config = WebSocketSecurityConfig(
        allowed_origins=("https://app.test", "https://other.test"),
        allowed_native_origins=("myapp://app",),
        connect_token_store=store,
        connect_token_ttl=timedelta(seconds=30),
        maximum_connect_token_ttl=timedelta(seconds=120),
        clock=lambda: now,
    )
    service = WebSocketConnectTokenService(config)

    issued = await service.issue(
        subject_id="user-1",
        route_name="chat.room",
        origin="https://app.test",
        security_epoch=3,
        credential_expires_at=now + timedelta(hours=1),
        policy_fingerprint="fp-v1",
        claims={"role": "member"},
    )
    assert isinstance(issued, IssuedWebSocketConnectToken)
    assert issued.token.startswith("wsct.")
    assert issued.token not in repr(issued)
    assert issued.authorization.expires_at == now + timedelta(seconds=30)
    assert issued.authorization.credential_expires_at == now + timedelta(hours=1)
    assert issued.authorization.claims == {"role": "member"}
    assert len(store) == 1

    ok = await service.consume(
        issued.token,
        route_name="chat.room",
        origin="https://app.test",
        policy_fingerprint="fp-v1",
    )
    assert ok.authorized is True
    assert ok.authorization == issued.authorization
    assert ok.close_code is None
    assert len(store) == 0

    replay = await service.consume(
        issued.token,
        route_name="chat.room",
        origin="https://app.test",
        policy_fingerprint="fp-v1",
    )
    assert replay.authorized is False
    assert replay.close_code == 4401

    wrong_route_token = await service.issue(
        subject_id="user-1",
        route_name="chat.room",
        origin="https://app.test",
    )
    wrong_route = await service.consume(
        wrong_route_token.token,
        route_name="admin.stream",
        origin="https://app.test",
    )
    assert wrong_route.authorized is False
    assert wrong_route.close_code == 4403

    wrong_origin_token = await service.issue(
        subject_id="user-1",
        route_name="chat.room",
        origin="myapp://app",
    )
    wrong_origin = await service.consume(
        wrong_origin_token.token,
        route_name="chat.room",
        origin="https://other.test",
    )
    assert wrong_origin.authorized is False
    assert wrong_origin.close_code == 4403

    with pytest.raises(ValueError, match="TTL"):
        await service.issue(
            subject_id="user-1",
            route_name="chat.room",
            origin="https://app.test",
            ttl=timedelta(seconds=121),
        )
    with pytest.raises(ValueError, match="not allowed"):
        await service.issue(
            subject_id="user-1",
            route_name="chat.room",
            origin="https://evil.test",
        )


async def test_connect_token_expiry_handshake_vs_credential_and_ttl_pruning() -> None:
    """Expired handshake deadlines and expired credentials both fail with 4401 and prune expired entries."""
    now = BASE_TIME
    store = MemoryWebSocketConnectTokenStore()
    config = WebSocketSecurityConfig(
        allowed_origins=("https://app.test",),
        connect_token_store=store,
        clock=lambda: now,
    )
    service = WebSocketConnectTokenService(config)

    short_handshake = await service.issue(
        subject_id="user-1",
        route_name="events",
        origin="https://app.test",
        ttl=timedelta(seconds=15),
        credential_expires_at=now + timedelta(hours=1),
    )
    now = BASE_TIME + timedelta(seconds=20)
    expired_handshake = await service.consume(
        short_handshake.token,
        route_name="events",
        origin="https://app.test",
    )
    assert expired_handshake.authorized is False
    assert expired_handshake.close_code == 4401
    assert len(store) == 0

    now = BASE_TIME
    raw_token = await service.issue(
        subject_id="user-2",
        route_name="events",
        origin="https://app.test",
        ttl=timedelta(seconds=60),
    )
    _, token_id, _secret = raw_token.token.split(".")
    stale_auth = WebSocketConnectAuthorization(
        token_id=token_id,
        subject_id="user-2",
        security_epoch=0,
        route_name="events",
        origin="https://app.test",
        expires_at=BASE_TIME + timedelta(seconds=60),
        credential_expires_at=BASE_TIME + timedelta(seconds=10),
        issued_at=BASE_TIME,
    )
    stored_digest = store._entries[token_id][1]
    store._entries[token_id] = (stale_auth, stored_digest)
    now = BASE_TIME + timedelta(seconds=20)
    expired_credential = await service.consume(
        raw_token.token,
        route_name="events",
        origin="https://app.test",
    )
    assert expired_credential.authorized is False
    assert expired_credential.close_code == 4401

    with pytest.raises(ValueError, match="expired credential"):
        await service.issue(
            subject_id="user-2",
            route_name="events",
            origin="https://app.test",
            credential_expires_at=now - timedelta(seconds=1),
        )


async def test_connect_token_epoch_revocation_and_fail_closed_1013() -> None:
    """Epoch mismatch and revocation return 4401; store, epoch, or revocation failures fail closed with 1013."""
    now = BASE_TIME
    epoch_by_subject: dict[str, int] = {"user-1": 2}
    revoked_ids: set[str] = set()
    fail_epoch = False
    fail_revocation = False

    async def lookup_epoch(subject_id: str) -> int:
        if fail_epoch:
            msg = "epoch store timeout"
            raise RuntimeError(msg)
        return epoch_by_subject[subject_id]

    async def is_revoked(auth: WebSocketConnectAuthorization) -> bool:
        if fail_revocation:
            msg = "revocation feed unreachable"
            raise RuntimeError(msg)
        return auth.token_id in revoked_ids

    store = MemoryWebSocketConnectTokenStore()
    config = WebSocketSecurityConfig(
        allowed_native_origins=("com.acme.app://webview",),
        connect_token_store=store,
        current_security_epoch=lookup_epoch,
        revocation_source=is_revoked,
        clock=lambda: now,
    )
    issuer = WebSocketConnectTokenIssuer(config)
    principal = Principal(subject="user-1", claims={"tenant": "acme"})

    good = await issuer.issue(
        "live.feed",
        principal=principal,
        origin="com.acme.app://webview",
        security_epoch=2,
    )
    ok = await issuer.service.consume(good.token, route_name="live.feed", origin="com.acme.app://webview")
    assert ok.authorized is True
    assert ok.authorization is not None
    assert ok.authorization.subject_id == "user-1"
    assert ok.authorization.claims == {"tenant": "acme"}

    stale_epoch_token = await issuer.issue(
        "live.feed",
        subject_id="user-1",
        origin="com.acme.app://webview",
        security_epoch=2,
    )
    epoch_by_subject["user-1"] = 3
    mismatch = await issuer.service.consume(
        stale_epoch_token.token,
        route_name="live.feed",
        origin="com.acme.app://webview",
    )
    assert mismatch.authorized is False
    assert mismatch.close_code == 4401

    revoked_token = await issuer.issue(
        "live.feed",
        subject_id="user-1",
        origin="com.acme.app://webview",
        security_epoch=3,
    )
    revoked_ids.add(revoked_token.authorization.token_id)
    revoked_result = await issuer.service.consume(
        revoked_token.token,
        route_name="live.feed",
        origin="com.acme.app://webview",
    )
    assert revoked_result.authorized is False
    assert revoked_result.close_code == 4401

    epoch_err_token = await issuer.issue(
        "live.feed",
        subject_id="user-1",
        origin="com.acme.app://webview",
        security_epoch=3,
    )
    fail_epoch = True
    epoch_err = await issuer.service.consume(
        epoch_err_token.token,
        route_name="live.feed",
        origin="com.acme.app://webview",
    )
    assert epoch_err.authorized is False
    assert epoch_err.close_code == 1013
    fail_epoch = False

    rev_err_token = await issuer.issue(
        "live.feed",
        subject_id="user-1",
        origin="com.acme.app://webview",
        security_epoch=3,
    )
    fail_revocation = True
    rev_err = await issuer.service.consume(
        rev_err_token.token,
        route_name="live.feed",
        origin="com.acme.app://webview",
    )
    assert rev_err.authorized is False
    assert rev_err.close_code == 1013
    fail_revocation = False

    failing_store_config = WebSocketSecurityConfig(
        allowed_native_origins=("com.acme.app://webview",),
        connect_token_store=_FailingStore(),
        clock=lambda: now,
    )
    store_err_token = await issuer.issue(
        "live.feed",
        subject_id="user-1",
        origin="com.acme.app://webview",
        security_epoch=3,
    )
    store_err = await WebSocketConnectTokenService(failing_store_config).consume(
        store_err_token.token,
        route_name="live.feed",
        origin="com.acme.app://webview",
    )
    assert store_err.authorized is False
    assert store_err.close_code == 1013


@pytest.mark.parametrize("param", ["access_token", "authorization", "bearer", "jwt", "token", "Access_Token"])
async def test_extract_websocket_handshake_rejects_reusable_query_params(param: str) -> None:
    """Reusable credential query parameters are always rejected with 4401."""
    config = WebSocketSecurityConfig(
        allowed_origins=("https://app.test",),
        connect_token_store=MemoryWebSocketConnectTokenStore(),
    )
    result = await extract_websocket_handshake(
        [(b"origin", b"https://app.test")],
        f"{param}=reusable-secret".encode("ascii"),
        config,
        route_name="chat",
        now=BASE_TIME,
    )
    assert result.authorized is False
    assert result.close_code == 4401


async def test_extract_websocket_handshake_origin_query_and_subprotocol_fallback() -> None:
    """Handshake extraction validates Origin before consuming tokens and supports Sec-WebSocket-Protocol fallback."""
    store = MemoryWebSocketConnectTokenStore()
    config = WebSocketSecurityConfig(
        allowed_origins=("https://app.test",),
        allowed_native_origins=("myapp://app",),
        connect_token_store=store,
        clock=lambda: BASE_TIME,
    )
    issuer = WebSocketConnectTokenIssuer(config)
    issued = await issuer.issue("chat", subject_id="u1", origin="myapp://app")

    missing_origin = await extract_websocket_handshake(
        [],
        f"connect_token={issued.token}".encode("ascii"),
        config,
        route_name="chat",
        now=BASE_TIME,
    )
    assert missing_origin.authorized is False
    assert missing_origin.close_code == 4403
    assert len(store) == 1

    bad_origin = await extract_websocket_handshake(
        [(b"origin", b"https://evil.test")],
        f"connect_token={issued.token}".encode("ascii"),
        config,
        route_name="chat",
        now=BASE_TIME,
    )
    assert bad_origin.authorized is False
    assert bad_origin.close_code == 4403
    assert len(store) == 1

    accepted_via_protocol = await extract_websocket_handshake(
        [
            (b"origin", b"myapp://app"),
            (b"sec-websocket-protocol", f"chat.v1, {issued.token}".encode("ascii")),
        ],
        b"",
        config,
        route_name="chat",
        now=BASE_TIME,
    )
    assert accepted_via_protocol.authorized is True
    assert accepted_via_protocol.authorization == issued.authorization
    assert len(store) == 0


async def test_asgi_ws_bridge_security_enforcement_close_codes_and_state() -> None:
    """AsgiWebSocketRegistry closes rejected handshakes with 4401/4403/1013 and attaches authorization on success."""
    now = BASE_TIME
    store = MemoryWebSocketConnectTokenStore()
    epoch = 5
    fail_epoch = False

    def lookup_epoch(_subject_id: str) -> int:
        if fail_epoch:
            msg = "epoch backend down"
            raise RuntimeError(msg)
        return epoch

    config = WebSocketSecurityConfig(
        allowed_origins=("https://app.test",),
        allowed_native_origins=("myapp://app",),
        connect_token_store=store,
        current_security_epoch=lookup_epoch,
        clock=lambda: now,
    )
    issuer = WebSocketConnectTokenIssuer(config)

    invoked_scopes: list[dict[str, Any]] = []
    stream_frames: list[tuple[int, int, int, list[tuple[bytes | str, bytes | str]] | None, bytes]] = []
    rejections: list[tuple[int, int, list[tuple[bytes, bytes]], bytes]] = []

    async def ws_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        invoked_scopes.append(scope)
        event = await receive()
        assert event["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close", "code": 1000, "reason": "done"})

    registry = AsgiWebSocketRegistry(
        root_target=AsgiWebSocketTarget(
            app=ws_app,
            lifespan_state={"service": "chat"},
            ws_security_config=config,
            ws_route_name="chat.ws",
        ),
        submit_raw=lambda _req_id, _status, _body: None,
        submit_rejection=lambda req_id, status, hdrs, body: rejections.append((req_id, status, hdrs, body)),
        submit_stream=lambda req_id, status, flags, hdrs, body: stream_frames.append(
            (req_id, status, flags, list(hdrs) if hdrs is not None else None, bytes(body))
        ),
    )

    await registry.handle(
        AsgiWebSocketRequest(
            request_id=1,
            path="/ws",
            raw_path=b"/ws",
            raw_query=b"access_token=reusable",
            headers=[(b"origin", b"https://app.test")],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50001),
            body=_pack_open(1, b"/ws"),
        )
    )
    assert invoked_scopes == []
    assert stream_frames[0][1] == 101
    assert stream_frames[0][2] & FLAG_HEADERS_SENT
    assert stream_frames[1][2] & FLAG_FINAL
    assert _decode_out_stream([stream_frames[1][4]])[0][1][0] == 4401

    stream_frames.clear()
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=2,
            path="/ws",
            raw_path=b"/ws",
            raw_query=b"",
            headers=[(b"origin", b"https://untrusted.test")],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50002),
            body=_pack_open(2, b"/ws"),
        )
    )
    assert invoked_scopes == []
    assert _decode_out_stream([stream_frames[1][4]])[0][1][0] == 4403

    stream_frames.clear()
    outage_token = await issuer.issue("chat.ws", subject_id="alice", origin="myapp://app", security_epoch=5)
    fail_epoch = True
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=3,
            path="/ws",
            raw_path=b"/ws",
            raw_query=f"connect_token={outage_token.token}".encode("ascii"),
            headers=[(b"origin", b"myapp://app")],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50003),
            body=_pack_open(3, b"/ws"),
        )
    )
    fail_epoch = False
    assert invoked_scopes == []
    assert _decode_out_stream([stream_frames[1][4]])[0][1][0] == 1013

    stream_frames.clear()
    valid_token = await issuer.issue("chat.ws", subject_id="alice", origin="myapp://app", security_epoch=5)
    await registry.handle(
        AsgiWebSocketRequest(
            request_id=4,
            path="/ws",
            raw_path=b"/ws",
            raw_query=f"connect_token={valid_token.token}".encode("ascii"),
            headers=[(b"origin", b"myapp://app")],
            http_version="1.1",
            tls=True,
            client=("127.0.0.1", 50004),
            body=_pack_open(4, b"/ws"),
        )
    )
    await registry.close_all()
    assert len(invoked_scopes) == 1
    assert invoked_scopes[0]["state"]["service"] == "chat"
    assert invoked_scopes[0]["state"]["websocket_authorization"] == valid_token.authorization
    assert rejections == []


async def test_livestate_ticket_mount_native_origin_and_security_epoch_close_codes() -> None:
    """LiveStateTicketMount admits custom allowed_native_origins and enforces optional epoch and close codes."""
    current_epoch = 1
    epoch_error = False
    room = LiveStateRoom("team:notes", _SampleState())

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer verified":
            return None
        return RealtimeSession(Principal(subject="alice", tenant_id="team"), time.time() + 60, security_epoch=1)

    async def resolve(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if context.principal and topic == "notes":
            return room
        return None

    async def lookup_epoch(_subject: str) -> int:
        if epoch_error:
            msg = "epoch store unavailable"
            raise RuntimeError(msg)
        return current_epoch

    mount = LiveStateTicketMount(
        audience="app",
        origins=WebViewOriginPolicy(allowed_native_origins=("myapp://app",)),
        store=MemoryWebSocketConnectTokenStore(),
        authenticate=authenticate,
        socket_authenticate=authenticate,
        resolve_room=resolve,
        current_security_epoch=lookup_epoch,
        close_codes=WebSocketCloseCodes(),
    )

    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=mount, root_path="/live"), base_url="https://api.test"
    ) as http:
        response = await http.post(
            "/ticket",
            headers={"Origin": "myapp://app", "Authorization": "Bearer verified"},
            json={"topic": "notes"},
        )
        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == "myapp://app"
        ticket = response.json()["ticket"]

    incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    outgoing: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    handshake = asyncio.get_running_loop().create_future()
    scope = {
        "type": "websocket",
        "scheme": "wss",
        "path": "/notes",
        "root_path": "/live",
        "client": ("127.0.0.1", 9000),
        "headers": [(b"origin", b"myapp://app")],
        "subprotocols": [LIVE_STATE_PROTOCOL, ticket],
    }
    incoming.put_nowait({"type": "websocket.disconnect", "code": 1000})
    await run_asgi_websocket(mount, scope, incoming=incoming, outgoing=outgoing, handshake_future=handshake)
    assert handshake.result().accepted is True

    current_epoch = 2
    sent_events: list[MutableMapping[str, Any]] = []

    async def receive_connect() -> MutableMapping[str, Any]:
        return {"type": "websocket.connect"}

    async def send_capture(message: MutableMapping[str, Any]) -> None:
        sent_events.append(message)

    no_ext_scope: dict[str, Any] = {
        "type": "websocket",
        "scheme": "wss",
        "path": "/notes",
        "root_path": "/live",
        "client": ("127.0.0.1", 9000),
        "headers": [(b"origin", b"myapp://app"), (b"authorization", b"Bearer verified")],
        "subprotocols": [LIVE_STATE_PROTOCOL],
    }
    await mount(no_ext_scope, receive_connect, send_capture)
    assert sent_events == [{"type": "websocket.close", "code": 4401}]

    sent_events.clear()
    epoch_error = True
    await mount(no_ext_scope, receive_connect, send_capture)
    assert sent_events == [{"type": "websocket.close", "code": 1013}]

    sent_events.clear()
    epoch_error = False
    current_epoch = 1
    denied_topic_scope = {**no_ext_scope, "path": "/forbidden"}
    await mount(denied_topic_scope, receive_connect, send_capture)
    assert sent_events == [{"type": "websocket.close", "code": 4403}]


async def test_livestate_ticket_post_and_socket_fail_closed_on_missing_stale_or_outage_epoch() -> None:
    """POST /ticket and WebSocket admission fail closed when current_security_epoch is configured."""
    current_epoch = 2
    epoch_error = False
    session_epoch: int | None = None
    room = LiveStateRoom("team:notes", _SampleState())
    ticket_store = MemoryWebSocketConnectTokenStore()

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer verified":
            return None
        return RealtimeSession(
            Principal(subject="alice", tenant_id="team"),
            time.time() + 60,
            security_epoch=session_epoch,
        )

    async def resolve(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        if context.principal and topic == "notes":
            return room
        return None

    async def lookup_epoch(_subject: str) -> int:
        if epoch_error:
            msg = "epoch store unavailable"
            raise RuntimeError(msg)
        return current_epoch

    mount = LiveStateTicketMount(
        audience="app",
        origins=WebViewOriginPolicy(allowed_native_origins=("myapp://app",)),
        store=ticket_store,
        authenticate=authenticate,
        socket_authenticate=authenticate,
        resolve_room=resolve,
        current_security_epoch=lookup_epoch,
        close_codes=WebSocketCloseCodes(),
    )

    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=mount, root_path="/live"),
        base_url="https://api.test",
    ) as http:
        missing_epoch_resp = await http.post(
            "/ticket",
            headers={"Origin": "myapp://app", "Authorization": "Bearer verified"},
            json={"topic": "notes"},
        )
        assert missing_epoch_resp.status_code == 401
        assert missing_epoch_resp.headers.get("www-authenticate") == "Bearer"
        assert len(ticket_store._entries) == 0

        session_epoch = 1
        stale_epoch_resp = await http.post(
            "/ticket",
            headers={"Origin": "myapp://app", "Authorization": "Bearer verified"},
            json={"topic": "notes"},
        )
        assert stale_epoch_resp.status_code == 401
        assert stale_epoch_resp.headers.get("www-authenticate") == "Bearer"
        assert len(ticket_store._entries) == 0

        session_epoch = 2
        epoch_error = True
        outage_resp = await http.post(
            "/ticket",
            headers={"Origin": "myapp://app", "Authorization": "Bearer verified"},
            json={"topic": "notes"},
        )
        assert outage_resp.status_code == 503
        assert len(ticket_store._entries) == 0

        epoch_error = False
        valid_resp = await http.post(
            "/ticket",
            headers={"Origin": "myapp://app", "Authorization": "Bearer verified"},
            json={"topic": "notes"},
        )
        assert valid_resp.status_code == 200
        assert "ticket" in valid_resp.json()
        assert len(ticket_store._entries) == 1

    session_epoch = None
    sent_events: list[MutableMapping[str, Any]] = []

    async def receive_connect() -> MutableMapping[str, Any]:
        return {"type": "websocket.connect"}

    async def send_capture(message: MutableMapping[str, Any]) -> None:
        sent_events.append(message)

    ws_scope: dict[str, Any] = {
        "type": "websocket",
        "scheme": "wss",
        "path": "/notes",
        "root_path": "/live",
        "client": ("127.0.0.1", 9000),
        "headers": [(b"origin", b"myapp://app"), (b"authorization", b"Bearer verified")],
        "subprotocols": [LIVE_STATE_PROTOCOL],
    }
    await mount(ws_scope, receive_connect, send_capture)
    assert sent_events == [{"type": "websocket.close", "code": 4401}]

    open_result = await mount.open_socket(
        topic="notes",
        origin="myapp://app",
        client_ip="127.0.0.1",
        headers={"origin": "myapp://app", "authorization": "Bearer verified"},
        session=None,
    )
    assert open_result == 401


def _ws_scope(path: str, token: str) -> dict[str, Any]:
    return {
        "type": "websocket",
        "scheme": "wss",
        "path": path,
        "root_path": "/live",
        "client": ("127.0.0.1", 9000),
        "headers": [(b"origin", b"myapp://app"), (b"authorization", f"Bearer {token}".encode("ascii"))],
        "subprotocols": [LIVE_STATE_PROTOCOL],
    }


async def test_livestate_asgi_two_viewers_projected_pubsub_no_double_projection_or_overwrite() -> None:
    """Two concurrent ASGI viewers receive distinct projected frames once with zero double-projection."""
    state = _ProjectedRoomState()
    title_fid = _ProjectedRoomState.compute_field_id("title")
    secret_fid = _ProjectedRoomState.compute_field_id("secret")
    subscribers: dict[str, list[asyncio.Queue[bytes]]] = {}
    subscribed_channels: list[str] = []
    projection_calls: list[tuple[str, int]] = []

    async def broker_publish(channel: str, payload: bytes) -> None:
        for queue in list(subscribers.get(channel, ())):
            await queue.put(payload)

    async def broker_subscribe(_room: LiveStateRoom, viewer_channel: str) -> AsyncIterator[bytes]:
        queue: asyncio.Queue[bytes] = asyncio.Queue()
        subscribers.setdefault(viewer_channel, []).append(queue)
        subscribed_channels.append(viewer_channel)
        try:
            while True:
                yield await queue.get()
        finally:
            bucket = subscribers.get(viewer_channel)
            if bucket is not None and queue in bucket:
                bucket.remove(queue)

    def viewer_key(principal: Principal | None) -> str:
        return "admin" if principal is not None and "admin" in principal.roles else "guest"

    def project_snapshot(snapshot: dict[str, Any], principal: Principal | None) -> dict[str, Any]:
        if principal is not None and "admin" in principal.roles:
            return dict(snapshot)
        return {k: v for k, v in snapshot.items() if k != "secret"}

    def project_delta(frame: StateDeltaFrame, principal: Principal | None) -> StateDeltaFrame | None:
        subject = principal.subject if principal is not None else "anonymous"
        projection_calls.append((subject, frame.field_id))
        if principal is not None and "admin" in principal.roles:
            return frame
        if frame.opcode == StateOpcode.BATCH_PATCH and isinstance(frame.value, dict):
            projected_patch = {
                k: (f"masked[{v}]" if k == "title" else v) for k, v in frame.value.items() if k != "secret"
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
                value=f"masked[{frame.value}]",
            )
        return frame

    room = LiveStateRoom(
        "team:notes",
        state,
        publish_fn=broker_publish,
        project_snapshot=project_snapshot,
        project_delta=project_delta,
        viewer_key=viewer_key,
    )

    tokens = {
        "Bearer admin-test-token-placeholder": Principal(subject="alice", tenant_id="team", roles=frozenset({"admin"})),
        "Bearer guest-test-token-placeholder": Principal(subject="bob", tenant_id="team", roles=frozenset({"guest"})),
    }

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        principal = tokens.get(headers.get("authorization", ""))
        if principal is None:
            return None
        return RealtimeSession(principal, time.time() + 60)

    async def resolve(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        return room if context.principal and topic == "notes" else None

    mount = LiveStateTicketMount(
        audience="app",
        origins=WebViewOriginPolicy(allowed_native_origins=("myapp://app",)),
        authenticate=authenticate,
        socket_authenticate=authenticate,
        resolve_room=resolve,
        subscribe=broker_subscribe,
        close_codes=WebSocketCloseCodes(),
    )

    admin_in: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    admin_out: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    guest_in: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    guest_out: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()

    admin_in.put_nowait({"type": "websocket.connect"})
    guest_in.put_nowait({"type": "websocket.connect"})

    admin_task = asyncio.create_task(
        mount(_ws_scope("/notes", "admin-test-token-placeholder"), admin_in.get, admin_out.put)
    )
    guest_task = asyncio.create_task(
        mount(_ws_scope("/notes", "guest-test-token-placeholder"), guest_in.get, guest_out.put)
    )

    assert (await asyncio.wait_for(admin_out.get(), timeout=2.0))["type"] == "websocket.accept"
    assert (await asyncio.wait_for(guest_out.get(), timeout=2.0))["type"] == "websocket.accept"
    while len(subscribed_channels) < 2:
        await asyncio.sleep(0.005)
    assert set(subscribed_channels) == {"team:notes#admin", "team:notes#guest"}
    assert set(room.active_viewer_channels) == {"team:notes#admin", "team:notes#guest"}

    sync_bytes = StateDeltaFrame(opcode=StateOpcode.SYNC_REQUEST, state_id=state.state_id).encode()
    await admin_in.put({"type": "websocket.receive", "bytes": sync_bytes})
    await guest_in.put({"type": "websocket.receive", "bytes": sync_bytes})

    admin_sync = StateDeltaFrame.decode((await asyncio.wait_for(admin_out.get(), timeout=2.0))["bytes"])
    guest_sync = StateDeltaFrame.decode((await asyncio.wait_for(guest_out.get(), timeout=2.0))["bytes"])
    assert admin_sync.opcode == StateOpcode.SYNC_RESPONSE
    assert admin_sync.value == {"title": "Initial", "secret": "vault-key"}
    assert guest_sync.opcode == StateOpcode.SYNC_RESPONSE
    assert guest_sync.value == {"title": "Initial"}

    projection_calls.clear()
    base_ts = time.time_ns() + 1_000_000_000
    title_delta = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=title_fid,
        timestamp_ns=base_ts,
        value="Launch",
    ).encode()
    await admin_in.put({"type": "websocket.receive", "bytes": title_delta})

    admin_msg = StateDeltaFrame.decode((await asyncio.wait_for(admin_out.get(), timeout=2.0))["bytes"])
    guest_msg = StateDeltaFrame.decode((await asyncio.wait_for(guest_out.get(), timeout=2.0))["bytes"])
    assert admin_msg.value == "Launch"
    assert guest_msg.value == "masked[Launch]"
    await asyncio.sleep(0.02)
    assert admin_out.empty()
    assert guest_out.empty()

    secret_delta = StateDeltaFrame(
        opcode=StateOpcode.FIELD_SET,
        state_id=state.state_id,
        field_id=secret_fid,
        timestamp_ns=base_ts + 1,
        value="restricted",
    ).encode()
    await admin_in.put({"type": "websocket.receive", "bytes": secret_delta})

    admin_secret = StateDeltaFrame.decode((await asyncio.wait_for(admin_out.get(), timeout=2.0))["bytes"])
    assert admin_secret.value == "restricted"
    await asyncio.sleep(0.02)
    assert guest_out.empty()

    action_bytes = StateDeltaFrame(
        opcode=StateOpcode.ACTION_CALL,
        state_id=state.state_id,
        field_id=_ProjectedRoomState.compute_field_id("update_both"),
        call_id=11,
        value={"title": "GoLive", "secret": "vault-v2"},
    ).encode()
    await admin_in.put({"type": "websocket.receive", "bytes": action_bytes})

    admin_action_frames = [
        StateDeltaFrame.decode((await asyncio.wait_for(admin_out.get(), timeout=2.0))["bytes"]) for _ in range(2)
    ]
    guest_action_frame = StateDeltaFrame.decode((await asyncio.wait_for(guest_out.get(), timeout=2.0))["bytes"])
    assert guest_action_frame.opcode == StateOpcode.BATCH_PATCH
    assert guest_action_frame.value == {"title": "masked[GoLive]"}

    action_results = [f for f in admin_action_frames if f.opcode == StateOpcode.ACTION_RESULT]
    batch_patches = [f for f in admin_action_frames if f.opcode == StateOpcode.BATCH_PATCH]
    assert len(action_results) == 1
    assert action_results[0].value == "ok:GoLive"
    assert len(batch_patches) == 1
    assert batch_patches[0].value == {"title": "GoLive", "secret": "vault-v2"}
    await asyncio.sleep(0.02)
    assert admin_out.empty()
    assert guest_out.empty()

    await admin_in.put({"type": "websocket.disconnect", "code": 1000})
    await guest_in.put({"type": "websocket.disconnect", "code": 1000})
    await asyncio.gather(admin_task, guest_task)
    assert room.active_viewer_channels == ()


async def test_livestate_asgi_one_arg_subscribe_contract_for_projected_rooms() -> None:
    """One-arg subscribe rejects projected rooms with publish_fn and projects raw frames once without publish_fn."""
    state = _ProjectedRoomState()
    title_fid = _ProjectedRoomState.compute_field_id("title")
    secret_fid = _ProjectedRoomState.compute_field_id("secret")

    def project_delta(frame: StateDeltaFrame, _principal: Principal | None) -> StateDeltaFrame | None:
        if frame.field_id == secret_fid:
            return None
        if frame.field_id == title_fid:
            return StateDeltaFrame(
                opcode=frame.opcode,
                state_id=frame.state_id,
                field_id=frame.field_id,
                timestamp_ns=frame.timestamp_ns,
                value=f"masked[{frame.value}]",
            )
        return frame

    async def noop_publish(_channel: str, _payload: bytes) -> None:
        return None

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        if headers.get("authorization") != "Bearer test-token-placeholder":
            return None
        return RealtimeSession(Principal(subject="guest", tenant_id="team"), time.time() + 60)

    raw_stream: asyncio.Queue[bytes] = asyncio.Queue()

    async def one_arg_subscribe(_room: LiveStateRoom) -> AsyncIterator[bytes]:
        while True:
            yield await raw_stream.get()

    published_room = LiveStateRoom(
        "team:notes",
        state,
        publish_fn=noop_publish,
        project_delta=project_delta,
    )

    async def resolve_published(_ctx: SecurityContext, _topic: str) -> LiveStateRoom:
        return published_room

    misconfigured_mount = LiveStateTicketMount(
        audience="app",
        origins=WebViewOriginPolicy(allowed_native_origins=("myapp://app",)),
        authenticate=authenticate,
        socket_authenticate=authenticate,
        resolve_room=resolve_published,
        subscribe=one_arg_subscribe,
    )

    sent_misconfigured: list[MutableMapping[str, Any]] = []

    async def receive_connect() -> MutableMapping[str, Any]:
        return {"type": "websocket.connect"}

    async def send_capture(message: MutableMapping[str, Any]) -> None:
        sent_misconfigured.append(message)

    with pytest.raises(ImproperConfigurationError, match="subscribe"):
        await misconfigured_mount(_ws_scope("/notes", "test-token-placeholder"), receive_connect, send_capture)
    assert sent_misconfigured == []
    assert published_room.active_viewer_channels == ()

    unpub_room = LiveStateRoom(
        "team:notes",
        state,
        project_delta=project_delta,
    )

    async def resolve_unpub(_ctx: SecurityContext, _topic: str) -> LiveStateRoom:
        return unpub_room

    external_stream_mount = LiveStateTicketMount(
        audience="app",
        origins=WebViewOriginPolicy(allowed_native_origins=("myapp://app",)),
        authenticate=authenticate,
        socket_authenticate=authenticate,
        resolve_room=resolve_unpub,
        subscribe=one_arg_subscribe,
    )

    incoming: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    outgoing: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    incoming.put_nowait({"type": "websocket.connect"})

    task = asyncio.create_task(
        external_stream_mount(_ws_scope("/notes", "test-token-placeholder"), incoming.get, outgoing.put)
    )
    assert (await asyncio.wait_for(outgoing.get(), timeout=2.0))["type"] == "websocket.accept"

    ts = time.time_ns() + 1_000_000_000
    await raw_stream.put(
        StateDeltaFrame(
            opcode=StateOpcode.FIELD_SET,
            state_id=state.state_id,
            field_id=secret_fid,
            timestamp_ns=ts,
            value="dropped",
        ).encode()
    )
    await raw_stream.put(
        StateDeltaFrame(
            opcode=StateOpcode.FIELD_SET,
            state_id=state.state_id,
            field_id=title_fid,
            timestamp_ns=ts + 1,
            value="External",
        ).encode()
    )

    delivered = StateDeltaFrame.decode((await asyncio.wait_for(outgoing.get(), timeout=2.0))["bytes"])
    assert delivered.field_id == title_fid
    assert delivered.value == "masked[External]"
    await asyncio.sleep(0.02)
    assert outgoing.empty()

    await incoming.put({"type": "websocket.disconnect", "code": 1000})
    await task
    assert unpub_room.active_viewer_channels == ()


async def test_livestate_asgi_visibility_group_downgrade_revokes_4403_and_preserves_public_bucket() -> None:
    """Visibility-group downgrade closes with 4403 and detaches only the originally attached staff bucket."""
    groups = {"alice": "staff", "bob": "public"}
    room = LiveStateRoom(
        "team:notes",
        _ProjectedRoomState(),
        project_snapshot=lambda snap, _p: snap,
        viewer_key=lambda p: groups[p.subject] if p is not None else "public",
    )

    tokens = {
        "Bearer staff-test-token-placeholder": Principal(subject="alice", tenant_id="team"),
        "Bearer public-test-token-placeholder": Principal(subject="bob", tenant_id="team"),
    }

    async def authenticate(headers: Mapping[str, str]) -> RealtimeSession | None:
        principal = tokens.get(headers.get("authorization", ""))
        if principal is None:
            return None
        return RealtimeSession(principal, time.time() + 60)

    async def resolve(context: SecurityContext, topic: str) -> LiveStateRoom | None:
        return room if context.principal and topic == "notes" else None

    mount = LiveStateTicketMount(
        audience="app",
        origins=WebViewOriginPolicy(allowed_native_origins=("myapp://app",)),
        authenticate=authenticate,
        socket_authenticate=authenticate,
        resolve_room=resolve,
        recheck_seconds=0.02,
        close_codes=WebSocketCloseCodes(),
    )

    alice_in: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    alice_out: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    bob_in: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()
    bob_out: asyncio.Queue[MutableMapping[str, Any]] = asyncio.Queue()

    alice_in.put_nowait({"type": "websocket.connect"})
    bob_in.put_nowait({"type": "websocket.connect"})

    alice_task = asyncio.create_task(
        mount(_ws_scope("/notes", "staff-test-token-placeholder"), alice_in.get, alice_out.put)
    )
    bob_task = asyncio.create_task(mount(_ws_scope("/notes", "public-test-token-placeholder"), bob_in.get, bob_out.put))

    assert (await asyncio.wait_for(alice_out.get(), timeout=2.0))["type"] == "websocket.accept"
    assert (await asyncio.wait_for(bob_out.get(), timeout=2.0))["type"] == "websocket.accept"
    assert set(room.active_viewer_channels) == {"team:notes#staff", "team:notes#public"}

    groups["alice"] = "public"
    close_event = await asyncio.wait_for(alice_out.get(), timeout=2.0)
    assert close_event == {"type": "websocket.close", "code": 4403}
    await asyncio.wait_for(alice_task, timeout=2.0)
    assert list(room.active_viewer_channels) == ["team:notes#public"]

    await bob_in.put({"type": "websocket.disconnect", "code": 1000})
    await asyncio.wait_for(bob_task, timeout=2.0)
    assert room.active_viewer_channels == ()


@pytest.mark.parametrize(
    ("scenario", "expected_authorized", "expected_code"),
    [
        ("valid", True, None),
        ("revoked", False, 4401),
        ("epoch_bumped", False, 4401),
        ("credential_expired", False, 4401),
        ("snapshot_denied", False, 4403),
        ("snapshot_none", True, None),
        ("epoch_error", False, 1013),
        ("revocation_error", False, 1013),
        ("snapshot_error", False, 1013),
        ("missing_auth", False, 4401),
    ],
)
async def test_websocket_security_config_verify_active_session(
    scenario: str,
    expected_authorized: bool,
    expected_code: int | None,
) -> None:
    """verify_active_session enforces credential expiry, security epoch, revocation, and snapshot refresher."""
    now = BASE_TIME
    epoch = 2
    revoked_ids: set[str] = set()
    snapshot_result: Any = True

    def lookup_epoch(_subject_id: str) -> int:
        if scenario == "epoch_error":
            msg = "epoch store unavailable"
            raise RuntimeError(msg)
        return epoch

    async def is_revoked(auth: WebSocketConnectAuthorization) -> bool:
        if scenario == "revocation_error":
            msg = "revocation feed down"
            raise RuntimeError(msg)
        return auth.token_id in revoked_ids

    async def refresh_snapshot(_auth: WebSocketConnectAuthorization) -> Any:
        if scenario == "snapshot_error":
            msg = "snapshot store down"
            raise RuntimeError(msg)
        return snapshot_result

    config = WebSocketSecurityConfig(
        allowed_origins=("https://app.test",),
        connect_token_store=MemoryWebSocketConnectTokenStore(),
        current_security_epoch=lookup_epoch,
        revocation_source=is_revoked,
        snapshot_refresher=refresh_snapshot,
        refresh_interval=timedelta(seconds=5),
        clock=lambda: now,
    )
    issued = await WebSocketConnectTokenIssuer(config).issue(
        "chat.room",
        subject_id="user-1",
        origin="https://app.test",
        security_epoch=2,
        ttl=timedelta(seconds=30),
        credential_expires_at=BASE_TIME + timedelta(minutes=10),
    )
    authorization: Any = issued.authorization

    now = BASE_TIME + timedelta(seconds=60)
    if scenario == "revoked":
        revoked_ids.add(issued.authorization.token_id)
    elif scenario == "epoch_bumped":
        epoch = 3
    elif scenario == "credential_expired":
        now = BASE_TIME + timedelta(minutes=10)
    elif scenario == "snapshot_denied":
        snapshot_result = False
    elif scenario == "snapshot_none":
        snapshot_result = None
    elif scenario == "missing_auth":
        authorization = None

    result = await config.verify_active_session(authorization)
    assert result.authorized is expected_authorized
    assert result.close_code == expected_code


async def test_websocket_security_config_verify_active_session_custom_auth_expiry() -> None:
    """Custom non-token authorization objects check expires_at when present."""

    class _CustomAuth:
        def __init__(self, expires_at: datetime) -> None:
            self.subject_id = "user-1"
            self.security_epoch = 0
            self.expires_at = expires_at

    now = BASE_TIME
    config = WebSocketSecurityConfig(
        allowed_origins=("https://app.test",),
        clock=lambda: now,
    )
    valid = await config.verify_active_session(_CustomAuth(BASE_TIME + timedelta(seconds=10)))
    assert valid.authorized is True

    now = BASE_TIME + timedelta(seconds=10)
    expired = await config.verify_active_session(_CustomAuth(BASE_TIME + timedelta(seconds=10)))
    assert expired.authorized is False
    assert expired.close_code == 4401
