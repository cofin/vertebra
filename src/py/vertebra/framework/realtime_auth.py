"""First-party browser and native authorization for LiveState WebSocket sessions."""

import hashlib
import math
import re
import secrets
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, MutableMapping
from typing import Annotated, Any, Protocol
from urllib.parse import urlsplit

import anyio
import msgspec

from vertebra.framework.live import LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.security import PermissionDeniedError, Principal, SecurityContext
from vertebra.server._offload import CorsOffloadSpec, evaluate_cors_preflight, evaluate_cors_response_headers
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "LIVE_STATE_PROTOCOL",
    "LiveStateTicketMount",
    "MemoryRealtimeTicketStore",
    "RealtimeSession",
    "RealtimeTicket",
    "RealtimeTicketStore",
    "WebViewOriginPolicy",
)

LIVE_STATE_PROTOCOL = "vertebra.livestate.v1"
_TICKET_PREFIX = "vertebra.ticket."
_TICKET = re.compile(r"[A-Za-z0-9_-]{43}")
_TOPIC = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")
_PROTOCOL = re.compile(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+")
_LOOPBACK = frozenset({"localhost", "127.0.0.1", "::1"})
_CREDENTIAL_HEADERS = frozenset({"authorization", "cookie", "sec-websocket-protocol"})

type _Message = MutableMapping[str, Any]
type _Receive = Callable[[], Awaitable[_Message]]
type _Send = Callable[[_Message], Awaitable[None]]
type _Authenticate = Callable[[Mapping[str, str]], Awaitable["RealtimeSession | None"]]
type _ResolveRoom = Callable[[SecurityContext, str], Awaitable[LiveStateRoom | None]]


class WebViewOriginPolicy(msgspec.Struct, frozen=True, kw_only=True):
    """Exact browser and platform origins shared by CORS and WebSocket admission."""

    browser_origins: tuple[str, ...] = ()
    dev_origins: tuple[str, ...] = ()
    tauri: bool = False
    tauri_http: bool = False
    tauri_https: bool = False
    capacitor: bool = False
    allow_credentials: bool = False

    def __post_init__(self) -> None:
        """Validate explicitly configured browser and loopback development origins."""
        for origin in self.browser_origins:
            _validate_web_origin(origin, allow_loopback=False)
        for origin in self.dev_origins:
            _validate_web_origin(origin, allow_loopback=True)
        if len(set(self.origins)) != len(self.origins):
            raise ValueError("WebView origins must be unique")

    @property
    def origins(self) -> tuple[str, ...]:
        """Return enabled serialized origins as seen by HTTP and WebSocket clients."""
        selected = (
            (self.tauri, "tauri://localhost"),
            (self.tauri_http, "http://tauri.localhost"),
            (self.tauri_https, "https://tauri.localhost"),
            (self.capacitor, "capacitor://localhost"),
        )
        return (*self.browser_origins, *self.dev_origins, *(origin for enabled, origin in selected if enabled))

    def cors(
        self,
        *,
        methods: tuple[str, ...] = ("POST",),
        headers: tuple[str, ...] = ("Authorization", "Content-Type"),
        expose_headers: tuple[str, ...] = (),
        max_age: int = 600,
    ) -> CorsOffloadSpec:
        """Build Vertebra's shared CORS configuration using explicit methods and headers."""
        if (
            max_age < 0
            or not methods
            or any(not _PROTOCOL.fullmatch(item) or item == "*" for item in (*methods, *headers))
        ):
            raise ValueError("WebView CORS requires explicit methods and headers")
        return CorsOffloadSpec(self.origins, methods, headers, self.allow_credentials, expose_headers, max_age)


class RealtimeSession(msgspec.Struct, frozen=True):
    """A verified principal and the absolute expiry of their session."""

    principal: Principal
    expires_at: float

    def __repr__(self) -> str:
        """Omit credentials and identity data from diagnostics."""
        return "RealtimeSession(<redacted>)"


class RealtimeTicket(msgspec.Struct, frozen=True, kw_only=True):
    """A server-side grant bound to the same application, mount, browser origin, and topic."""

    digest: bytes
    audience: str
    mount: str
    origin: str
    topic: str
    session: RealtimeSession
    expires_at: float

    def __repr__(self) -> str:
        """Omit ticket binding data from diagnostics."""
        return "RealtimeTicket(<redacted>)"


class RealtimeTicketStore(Protocol):
    """Atomic grant storage model for worker-local or shared backends."""

    async def put(self, ticket: RealtimeTicket, *, now: float) -> bool:
        """Insert a grant only if its digest is unused."""
        ...

    async def consume(
        self, digest: bytes, *, audience: str, mount: str, origin: str, topic: str, now: float
    ) -> RealtimeTicket | None:
        """Return and delete a valid matching grant atomically."""
        ...


class MemoryRealtimeTicketStore:
    """Bounded in-process ticket storage for a single worker."""

    def __init__(self, *, max_pending: int = 4096) -> None:
        """Configure a positive limit for concurrent outstanding grants."""
        if max_pending <= 0:
            raise ValueError("Ticket capacity must be positive")
        self._max_pending = max_pending
        self._tickets: dict[bytes, RealtimeTicket] = {}
        self._lock = threading.Lock()

    async def put(self, ticket: RealtimeTicket, *, now: float) -> bool:
        """Clear expired entries as needed and store a fresh digest."""
        with self._lock:
            if len(self._tickets) >= self._max_pending:
                self._tickets = {key: value for key, value in self._tickets.items() if value.expires_at > now}
            if len(self._tickets) >= self._max_pending or ticket.digest in self._tickets:
                return False
            self._tickets[ticket.digest] = ticket
            return True

    async def consume(
        self, digest: bytes, *, audience: str, mount: str, origin: str, topic: str, now: float
    ) -> RealtimeTicket | None:
        """Consume only when the audience, mount, origin, and topic match the issued grant."""
        with self._lock:
            saved = self._tickets.get(digest)
            if saved is None:
                return None
            if saved.expires_at <= now:
                del self._tickets[digest]
                return None
            if (saved.audience, saved.mount, saved.origin, saved.topic) != (audience, mount, origin, topic):
                return None
            return self._tickets.pop(digest)


class _TicketRequest(msgspec.Struct, forbid_unknown_fields=True):
    topic: Annotated[str, msgspec.Meta(min_length=1, max_length=128)]


class LiveStateTicketMount:
    """ASGI ticket route and MessagePack WebSocket endpoint for authorized rooms."""

    def __init__(
        self,
        *,
        audience: str,
        origins: WebViewOriginPolicy,
        store: RealtimeTicketStore,
        authenticate: _Authenticate,
        resolve_room: _ResolveRoom,
        socket_authenticate: _Authenticate | None = None,
        subscribe: Callable[[LiveStateRoom], AsyncIterator[bytes]] | None = None,
        protocols: tuple[str, ...] = (),
        ticket_ttl: float = 30,
        recheck_seconds: float = 30,
        allow_insecure_loopback: bool = False,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Configure verified credential and room policies and an optional room publication stream."""
        if not audience.strip() or not origins.origins:
            raise ValueError("A LiveState mount requires an application audience and allowed origins")
        if not math.isfinite(ticket_ttl) or not 0 < ticket_ttl <= 300:
            raise ValueError("Ticket lifetime must be between zero and 300 seconds")
        if not math.isfinite(recheck_seconds) or recheck_seconds <= 0:
            raise ValueError("Socket policy recheck interval must be positive")
        if any(not _PROTOCOL.fullmatch(item) or item.startswith(_TICKET_PREFIX) for item in protocols):
            raise ValueError("Invalid LiveState application subprotocol")
        self._audience = audience
        self._cors = origins.cors()
        self._origins = frozenset(origins.origins)
        self._store = store
        self._authenticate = authenticate
        self._socket_authenticate = socket_authenticate
        self._resolve_room = resolve_room
        self._subscribe = subscribe
        self._protocols = (*protocols, LIVE_STATE_PROTOCOL)
        self._ticket_ttl = ticket_ttl
        self._recheck_seconds = recheck_seconds
        self._allow_insecure_loopback = allow_insecure_loopback
        self._clock = clock

    async def __call__(self, scope: _Message, receive: _Receive, send: _Send) -> None:
        """Serve ASGI lifespan, ticket POST/preflight, and pre-upgrade WebSocket authorization."""
        root = str(scope.get("root_path", "")).rstrip("/")
        path = str(scope.get("path", ""))
        if root and path.startswith(root + "/"):
            path = path[len(root) :]
        kind = scope["type"]
        if kind == "http":
            await self._http(scope, root, path, receive, send)
        elif kind == "websocket":
            await self._websocket(scope, root, path, receive, send)
        elif kind == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return

    async def _http(self, scope: _Message, root: str, path: str, receive: _Receive, send: _Send) -> None:
        headers = _headers(scope)
        method = scope["method"]
        origin = headers.get("origin")
        cors = evaluate_cors_response_headers(self._cors, origin=origin)
        headers_out = [*cors, ("cache-control", "no-store")]
        if not cors:
            headers_out.append(("vary", "Origin"))
        if path != "/ticket":
            await _response(send, 404, headers_out)
            return
        if method == "OPTIONS":
            requested = {item.strip().lower() for item in headers.get("access-control-request-headers", "").split(",")}
            preflight = evaluate_cors_preflight(self._cors, list(headers.items()), origin=origin)
            explicit_headers = {header.lower() for header in self._cors.allow_headers}
            status, policy_headers = preflight or (403, [])
            if requested - explicit_headers - {""}:
                status, policy_headers = 403, []
            vary = ("vary", "Origin, Access-Control-Request-Method, Access-Control-Request-Headers")
            await _response(send, status, [*(item for item in policy_headers if item[0] != "vary"), vary])
            return
        if method != "POST":
            await _response(send, 405, [*headers_out, ("allow", "POST, OPTIONS")])
            return
        if origin is None or origin not in self._origins or not self._secure(scope):
            await _response(send, 403, headers_out)
            return
        authorization = headers.get("authorization", "")
        session = (
            await _authenticate_session(self._authenticate, _auth_headers(headers, allow_cookie=False))
            if _is_bearer(authorization)
            else None
        )
        if session is None or not _active(session, self._clock()):
            await _response(send, 401, [*headers_out, ("www-authenticate", "Bearer")])
            return
        try:
            request = decode_json(await _read_body(receive), type=_TicketRequest)
        except (msgspec.DecodeError, ValueError):
            await _response(send, 400, headers_out)
            return
        topic = request.topic
        if not _TOPIC.fullmatch(topic) or await self._authorized_room(_context(session, headers, scope), topic) is None:
            await _response(send, 403, headers_out)
            return
        ticket = secrets.token_urlsafe(32)
        now = self._clock()
        expires_at = min(now + self._ticket_ttl, session.expires_at)
        if expires_at <= now:
            await _response(send, 401, [*headers_out, ("www-authenticate", "Bearer")])
            return
        record = RealtimeTicket(
            digest=_digest(ticket),
            audience=self._audience,
            mount=root,
            origin=origin,
            topic=topic,
            session=session,
            expires_at=expires_at,
        )
        if not await self._store.put(record, now=now):
            await _response(send, 503, headers_out)
            return
        await _response(send, 200, headers_out, encode_json_bytes({"ticket": ticket}))

    async def _websocket(self, scope: _Message, root: str, path: str, receive: _Receive, send: _Send) -> None:
        if (await receive())["type"] != "websocket.connect":
            return
        topic = path.removeprefix("/")
        headers = _headers(scope)
        origin = headers.get("origin")
        if (
            not _TOPIC.fullmatch(topic)
            or not self._secure(scope)
            or (origin is not None and origin not in self._origins)
        ):
            await _deny(scope, send, 403)
            return
        offered = scope.get("subprotocols", ())
        tickets = [item.removeprefix(_TICKET_PREFIX) for item in offered if item.startswith(_TICKET_PREFIX)]
        protocol = next((name for name in self._protocols if name in offered), None)
        session = None
        if tickets:
            if origin is None or protocol is None or len(tickets) != 1 or not _TICKET.fullmatch(tickets[0]):
                await _deny(scope, send, 403)
                return
            grant = await self._store.consume(
                _digest(tickets[0]), audience=self._audience, mount=root, origin=origin, topic=topic, now=self._clock()
            )
            if grant is not None:
                session = grant.session
        elif self._socket_authenticate is not None and (
            origin is not None or _is_bearer(headers.get("authorization", ""))
        ):
            session = await _authenticate_session(
                self._socket_authenticate,
                _auth_headers(headers, allow_cookie=origin is not None and self._cors.allow_credentials),
            )
        if session is None or not _active(session, self._clock()):
            await _deny(scope, send, 401)
            return
        context = _context(session, headers, scope)
        room = await self._authorized_room(context, topic)
        if room is None or not _active(session, self._clock()):
            await _deny(scope, send, 403)
            return
        await send({"type": "websocket.accept", "subprotocol": protocol})
        revoked = False
        with anyio.move_on_after(max(0, session.expires_at - self._clock())) as validity:
            async with anyio.create_task_group() as tasks:

                async def watch_authority() -> None:
                    nonlocal revoked
                    while True:
                        await anyio.sleep(self._recheck_seconds)
                        if await self._authorized_room(context, topic) is not room:
                            revoked = True
                            tasks.cancel_scope.cancel()
                            return

                tasks.start_soon(watch_authority)
                if self._subscribe is not None:
                    tasks.start_soon(self._forward_publications, room, send)
                try:
                    await self._handle_frames(room, receive, send)
                finally:
                    tasks.cancel_scope.cancel()
        if revoked or validity.cancelled_caught:
            await send({"type": "websocket.close", "code": 1008})

    async def _handle_frames(self, room: LiveStateRoom, receive: _Receive, send: _Send) -> None:
        while True:
            event = await receive()
            if event["type"] == "websocket.disconnect":
                return
            payload = event.get("bytes")
            if not isinstance(payload, bytes):
                await send({"type": "websocket.close", "code": 1003})
                return
            try:
                frames = await room.handle_client_frame(payload)
            except ValueError:
                await send({"type": "websocket.close", "code": 1007})
                return
            for frame in frames:
                if self._subscribe is None or StateDeltaFrame.decode(frame).opcode in {
                    StateOpcode.SYNC_RESPONSE,
                    StateOpcode.ACTION_RESULT,
                }:
                    await send({"type": "websocket.send", "bytes": frame})

    async def _forward_publications(self, room: LiveStateRoom, send: _Send) -> None:
        if self._subscribe is not None:
            async for payload in self._subscribe(room):
                await send({"type": "websocket.send", "bytes": payload})

    async def _authorized_room(self, context: SecurityContext, topic: str) -> LiveStateRoom | None:
        try:
            return await self._resolve_room(context, topic)
        except PermissionDeniedError:
            return None

    def _secure(self, scope: _Message) -> bool:
        scheme = scope.get("scheme")
        if scheme in {"https", "wss"}:
            return True
        server = scope.get("server")
        return bool(self._allow_insecure_loopback and scheme in {"http", "ws"} and server and server[0] in _LOOPBACK)


def _validate_web_origin(origin: str, *, allow_loopback: bool) -> None:
    parts = urlsplit(origin)
    host = parts.hostname
    canonical = f"[{host}]" if host and ":" in host else host
    if parts.port is not None:
        canonical = f"{canonical}:{parts.port}"
    if (
        not host
        or "*" in host
        or origin != f"{parts.scheme}://{canonical}"
        or (allow_loopback and host not in _LOOPBACK)
        or (parts.scheme != "https" and not (allow_loopback and parts.scheme == "http"))
    ):
        raise ValueError("WebView browser origins must be exact HTTPS or explicit loopback origins")


def _headers(scope: _Message) -> dict[str, str]:
    result: dict[str, str] = {}
    for name_raw, value_raw in scope.get("headers", ()):
        name = name_raw.decode("ascii").lower()
        value = value_raw.decode("latin-1")
        if name in {"origin", "authorization"} and name in result:
            result[name] = ""
        else:
            result[name] = value
    return result


def _auth_headers(headers: Mapping[str, str], *, allow_cookie: bool) -> dict[str, str]:
    excluded = {"sec-websocket-protocol"} if allow_cookie else {"sec-websocket-protocol", "cookie"}
    return {name: value for name, value in headers.items() if name not in excluded}


async def _authenticate_session(authenticate: _Authenticate, headers: Mapping[str, str]) -> RealtimeSession | None:
    try:
        return await authenticate(headers)
    except (PermissionDeniedError, ValueError):
        return None


def _is_bearer(value: str) -> bool:
    prefix, _, token = value.partition(" ")
    return prefix.lower() == "bearer" and bool(token.strip())


def _context(session: RealtimeSession, headers: Mapping[str, str], scope: _Message) -> SecurityContext:
    client = scope.get("client")
    return SecurityContext(
        principal=session.principal,
        client_ip=client[0] if client else "",
        headers={name: value for name, value in headers.items() if name not in _CREDENTIAL_HEADERS},
    )


def _active(session: RealtimeSession, now: float) -> bool:
    return bool(session.principal.subject) and math.isfinite(session.expires_at) and session.expires_at > now


def _digest(ticket: str) -> bytes:
    return hashlib.sha256(ticket.encode("ascii")).digest()


async def _read_body(receive: _Receive) -> bytes:
    body = bytearray()
    while True:
        message = await receive()
        if message["type"] != "http.request" or len(body) + len(message.get("body", b"")) > 2048:
            raise ValueError("Invalid ticket request")
        body.extend(message.get("body", b""))
        if not message.get("more_body"):
            return bytes(body)


async def _response(send: _Send, status: int, headers: list[tuple[str, str]], body: bytes = b"") -> None:
    fields = [(name.encode("ascii"), value.encode("ascii")) for name, value in headers]
    if body:
        fields.append((b"content-type", b"application/json"))
    await send({"type": "http.response.start", "status": status, "headers": fields})
    await send({"type": "http.response.body", "body": body})


async def _deny(scope: _Message, send: _Send, status: int) -> None:
    if "websocket.http.response" in scope.get("extensions", {}):
        await send(
            {"type": "websocket.http.response.start", "status": status, "headers": [(b"cache-control", b"no-store")]}
        )
        await send({"type": "websocket.http.response.body", "body": b""})
    else:
        await send({"type": "websocket.close", "code": 1008})
