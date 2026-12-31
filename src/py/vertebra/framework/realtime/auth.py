"""First-party browser and native authorization for LiveState WebSocket sessions."""

import asyncio
import base64
import hashlib
import inspect
import logging
import math
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping, MutableMapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Annotated, Any, Protocol, cast
from urllib.parse import quote, urlsplit

import msgspec

from vertebra._vertebra import realtime_grant_put
from vertebra.di import Provider
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.realtime.live import LiveStateRoom, StateDeltaFrame, StateOpcode
from vertebra.framework.security import PermissionDeniedError, Principal, SecurityContext
from vertebra.framework.security.websocket import (
    CONNECT_TOKEN_PREFIX,
    MAXIMUM_CONNECT_TOKEN_TTL,
    MemoryWebSocketConnectTokenStore,
    WebSocketCloseCodes,
    WebSocketConnectAuthorization,
    WebSocketConnectTokenService,
    WebSocketConnectTokenStore,
    WebSocketConnectTokenUnavailableError,
    WebSocketSecurityConfig,
    is_valid_connect_token,
    mint_connect_token_material,
    validate_websocket_origin,
)
from vertebra.server.channels import ChannelBus, pubsub_publish
from vertebra.server.offload import CorsOffloadSpec, evaluate_cors_preflight, evaluate_cors_response_headers
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import TaskGroup, move_on_after
from vertebra.utils.serializers import decode_json, decode_msgpack, encode_json_bytes, encode_msgpack_bytes

if TYPE_CHECKING:
    from vertebra.agent.core.sse import SseStreamBroker
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.typing import LifecycleHook

__all__ = (
    "CONNECT_TOKEN_PREFIX",
    "LIVE_STATE_PROTOCOL",
    "LiveStatePlugin",
    "LiveStateTicketMount",
    "RealtimeSession",
    "RoomSocket",
    "WebViewOriginPolicy",
)

logger = logging.getLogger(__name__)

LIVE_STATE_PROTOCOL = "vertebra.livestate.v1"


class WebViewOriginPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Exact browser and platform origins shared by CORS and WebSocket admission."""

    browser_origins: tuple[str, ...] = ()
    dev_origins: tuple[str, ...] = ()
    allowed_native_origins: tuple[str, ...] = ()
    tauri: bool = False
    tauri_http: bool = False
    tauri_https: bool = False
    capacitor: bool = False
    allow_credentials: bool = False

    def __post_init__(self) -> None:
        """Validate explicitly configured browser, loopback development, and custom-scheme native origins."""
        for origin in self.browser_origins:
            self._validate_web_origin(origin, allow_loopback=False)
        for origin in self.dev_origins:
            self._validate_web_origin(origin, allow_loopback=True)
        for origin in self.allowed_native_origins:
            validate_websocket_origin(origin, native=True)
        if len(set(self.origins)) != len(self.origins):
            raise ValueError("WebView origins must be unique")

    @property
    def origins(self) -> tuple[str, ...]:
        """Enabled serialized origins accepted by HTTP CORS and WebSocket admission."""
        selected = (
            (self.tauri, "tauri://localhost"),
            (self.tauri_http, "http://tauri.localhost"),
            (self.tauri_https, "https://tauri.localhost"),
            (self.capacitor, "capacitor://localhost"),
        )
        return (
            *self.browser_origins,
            *self.dev_origins,
            *(origin for enabled, origin in selected if enabled),
            *self.allowed_native_origins,
        )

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

    @staticmethod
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


class RealtimeSession(msgspec.Struct, frozen=True):
    """A verified principal, the absolute expiry of their session, and an optional security epoch."""

    principal: Principal
    expires_at: float
    security_epoch: int | None = None

    def __repr__(self) -> str:
        """Omit credentials and identity data from diagnostics."""
        return "RealtimeSession(<redacted>)"


class IngressSink(Protocol):
    """Destination of an ingress-attached mount's ticket grants and room publications."""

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
        """Store a ticket grant and return whether it was stored.

        Raises:
            ValueError: When the digest or a field is out of bounds.
            RuntimeError: When no grant store is available.
        """
        ...

    def publish(self, topic: str, payload: bytes) -> None:
        """Deliver ``payload`` to every socket subscribed to the private room ``topic``."""
        ...


class _ServerIngressSink:
    """Sink that writes grants to the ingress store and publishes through the pub/sub broker."""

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
        return realtime_grant_put(digest, mount, audience, origin, topic, session, expires_at_ms, session_expires_at_ms)

    def publish(self, topic: str, payload: bytes) -> None:
        pubsub_publish(topic, payload)


_SERVER_INGRESS_SINK = _ServerIngressSink()


class RoomSocket(msgspec.Struct, frozen=True):
    """An authorized room connection served by the Vertebra ingress."""

    room: LiveStateRoom
    context: SecurityContext
    session: RealtimeSession
    topic: str
    viewer_channel: str | None = None

    def __repr__(self) -> str:
        """Omit the principal and request headers from diagnostics."""
        return f"RoomSocket(topic={self.topic!r})"


class LiveStateTicketMount:
    """Connect-token route and authorized LiveState room sockets unified on ``wsct.`` tokens.

    Mounted on a ``Vertebra`` app, the ingress serves the room WebSockets and holds the grant
    digests; Python authenticates, resolves rooms, rechecks, and handles client frames. On any
    other ASGI server the mount serves the WebSocket itself and issues/consumes single-use
    ``wsct.<id>.<secret>`` tokens through ``WebSocketConnectTokenService``.
    """

    def __init__(
        self,
        *,
        audience: str,
        origins: WebViewOriginPolicy,
        authenticate: "_Authenticate",
        resolve_room: "_ResolveRoom",
        socket_authenticate: "_Authenticate | None" = None,
        subscribe: Callable[[LiveStateRoom], AsyncIterator[bytes]]
        | Callable[[LiveStateRoom, str], AsyncIterator[bytes]]
        | None = None,
        protocols: tuple[str, ...] = (),
        ticket_ttl: float = 30,
        recheck_seconds: float = 30,
        allow_insecure_loopback: bool = False,
        clock: Callable[[], float] = time.time,
        store: WebSocketConnectTokenStore | None = None,
        max_pending: int = 4096,
        current_security_epoch: "_SecurityEpochLookup | None" = None,
        close_codes: WebSocketCloseCodes | None = None,
        ws_security_config: WebSocketSecurityConfig | None = None,
    ) -> None:
        """Configure verified credential and room policies and an optional room publication stream.

        Args:
            audience: Application audience every connect token is bound to.
            origins: Exact origins allowed to mint tokens and open sockets.
            authenticate: Resolves a bearer credential to a session on the ticket POST.
            resolve_room: Returns the room a security context may join, or ``None``.
            socket_authenticate: Resolves socket credentials when no token is offered.
            subscribe: Room or viewer-channel publication stream for the ASGI WebSocket path.
            protocols: Application subprotocols, in server preference order.
            ticket_ttl: Connect token lifetime in seconds, at most ``MAXIMUM_CONNECT_TOKEN_TTL`` (120).
            recheck_seconds: Interval between room authorization rechecks.
            allow_insecure_loopback: Accept plain HTTP on a loopback server address.
            clock: Unix time source.
            store: Single-use ``WebSocketConnectTokenStore`` for the ASGI path; defaults to an
                in-process ``MemoryWebSocketConnectTokenStore``.
            max_pending: Bound on outstanding tokens in the default store and the ingress store.
            current_security_epoch: Optional hook returning the authoritative security epoch for a subject.
            close_codes: Optional WebSocket close code policy for auth/authz/unavailable disconnects.
            ws_security_config: Optional ``WebSocketSecurityConfig`` supplying epoch lookup, store, and close codes.

        Raises:
            ValueError: When a policy value is out of range.
        """
        max_ttl_s = MAXIMUM_CONNECT_TOKEN_TTL.total_seconds()
        if not audience.strip() or not origins.origins:
            raise ValueError("A LiveState mount requires an application audience and allowed origins")
        if not math.isfinite(ticket_ttl) or not 0 < ticket_ttl <= max_ttl_s:
            raise ValueError(f"Ticket lifetime must be between zero and {int(max_ttl_s)} seconds")
        if not math.isfinite(recheck_seconds) or recheck_seconds <= 0:
            raise ValueError("Socket policy recheck interval must be positive")
        if any(not _PROTOCOL.fullmatch(item) or item.startswith(CONNECT_TOKEN_PREFIX) for item in protocols):
            raise ValueError("Invalid LiveState application subprotocol")
        if max_pending <= 0:
            raise ValueError("Ticket capacity must be positive")
        self._audience = audience
        self._cors = origins.cors()
        self._origin_list = origins.origins
        self._origins = frozenset(origins.origins)
        self._max_pending = max_pending
        self._ingress_prefix: str | None = None
        self._ingress_sink: IngressSink = _SERVER_INGRESS_SINK
        self._grant_error_logged = False
        self._authenticate = authenticate
        self._socket_authenticate = socket_authenticate
        self._resolve_room = resolve_room
        self._subscribe = subscribe
        self._subscribe_accepts_channel = _subscribe_accepts_channel(subscribe) if subscribe is not None else False
        self._protocols = (*protocols, LIVE_STATE_PROTOCOL)
        self._ticket_ttl = ticket_ttl
        self._recheck_seconds = recheck_seconds
        self._allow_insecure_loopback = allow_insecure_loopback
        self._clock = clock
        self._current_security_epoch: _SecurityEpochLookup | None = (
            current_security_epoch
            if current_security_epoch is not None
            else (ws_security_config.current_security_epoch if ws_security_config is not None else None)
        )
        self._close_codes: WebSocketCloseCodes | None = (
            close_codes
            if close_codes is not None
            else (ws_security_config.close_codes if ws_security_config is not None else None)
        )
        resolved_store: WebSocketConnectTokenStore = (
            store
            if store is not None
            else (
                ws_security_config.connect_token_store
                if ws_security_config is not None and ws_security_config.connect_token_store is not None
                else MemoryWebSocketConnectTokenStore(max_entries=max_pending)
            )
        )
        http_origins = tuple(
            origin for origin in self._origin_list if origin.lower().startswith(("http://", "https://"))
        )
        native_origins = tuple(
            origin for origin in self._origin_list if not origin.lower().startswith(("http://", "https://"))
        )
        self._token_config = WebSocketSecurityConfig(
            allowed_origins=http_origins,
            allowed_native_origins=native_origins,
            connect_token_store=resolved_store,
            connect_token_ttl=timedelta(seconds=ticket_ttl),
            maximum_connect_token_ttl=MAXIMUM_CONNECT_TOKEN_TTL,
            close_codes=self._close_codes if self._close_codes is not None else WebSocketCloseCodes(),
            clock=self._utc_now,
        )
        self._token_service = WebSocketConnectTokenService(
            self._token_config,
            store=resolved_store,
            clock=self._utc_now,
        )

    @property
    def token_service(self) -> WebSocketConnectTokenService:
        """Unified ``WebSocketConnectTokenService`` issuing and consuming ``wsct.`` tokens."""
        return self._token_service

    @property
    def store(self) -> WebSocketConnectTokenStore:
        """Backing ``WebSocketConnectTokenStore`` for the ASGI WebSocket path."""
        return self._token_service.store

    def bind_channel_bus(self, bus: ChannelBus) -> None:
        """Wire a ``ChannelBus`` subscription stream when no custom ``subscribe`` callback is configured."""
        if self._subscribe is not None:
            return

        async def _subscribe_channel(_room: LiveStateRoom, channel: str) -> AsyncIterator[bytes]:
            async with bus.subscription((channel,)) as stream:
                async for message in stream:
                    yield message.data

        self._subscribe = _subscribe_channel
        self._subscribe_accepts_channel = True

    async def __call__(self, scope: "_Message", receive: "_Receive", send: "_Send") -> None:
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

    def ingress_config(self, prefix: str) -> dict[str, Any]:
        """Return the ``realtime_mounts`` offload entry for this mount at ``prefix``.

        Raises:
            ValueError: When ``prefix`` is the application root.
        """
        return {
            "path_prefix": _ingress_prefix(prefix),
            "audience": self._audience,
            "origins": list(self._origin_list),
            "protocols": list(self._protocols),
            "socket_credentials": self._socket_authenticate is not None,
            "cookie_credentials": self._cors.allow_credentials,
            "recheck_ms": math.ceil(self._recheck_seconds * 1000),
            "max_pending": self._max_pending,
            "allow_insecure_loopback": self._allow_insecure_loopback,
        }

    def attach_ingress(self, prefix: str) -> None:
        """Serve this mount's sockets and ticket grants through the Vertebra ingress at ``prefix``.

        Raises:
            ValueError: When the mount is attached at another prefix or at the application root.
        """
        normalized = _ingress_prefix(prefix)
        if self._ingress_prefix not in {None, normalized}:
            raise ValueError("A LiveState mount is attached to the ingress at one prefix only")
        self._ingress_prefix = normalized

    def _detach_ingress(self) -> None:
        """Stop serving through the ingress, so tokens go back to ``store`` and the mount can attach again."""
        self._ingress_prefix = None

    async def publish(self, channel: str, payload: bytes) -> None:
        """Publish a room frame to every ingress socket of ``channel``; use as a room ``publish_fn``.

        Raises:
            RuntimeError: When the mount is not attached to a Vertebra ingress.
        """
        self._ingress_sink.publish(self._room_topic(channel), payload)

    async def open_socket(
        self,
        *,
        topic: str,
        origin: str | None,
        client_ip: str,
        headers: Mapping[str, str],
        session: bytes | None,
    ) -> RoomSocket | int:
        """Authorize a socket the ingress admitted and return it, or the HTTP status that denies it."""
        upgrade = _split_headers(headers.items())
        if session is not None:
            try:
                realtime_session: RealtimeSession | None = decode_msgpack(session, type=RealtimeSession)
            except (msgspec.DecodeError, msgspec.ValidationError):
                return 401
        elif self._socket_authenticate is None:
            return 401
        else:
            realtime_session = await _authenticate_session(
                self._socket_authenticate,
                _CredentialView(upgrade, allow_cookie=origin is not None and self._cors.allow_credentials),
            )
        if realtime_session is None or not _active(realtime_session, self._clock()):
            return 401
        epoch_status = await self._check_security_epoch(realtime_session)
        if epoch_status is not None:
            return epoch_status
        context = SecurityContext(principal=realtime_session.principal, client_ip=client_ip, headers=upgrade.fields)
        room = await self._authorized_room(context, topic)
        if room is None or not _active(realtime_session, self._clock()):
            return 403
        viewer_channel = room.attach_viewer(realtime_session.principal)
        return RoomSocket(
            room=room,
            context=context,
            session=realtime_session,
            topic=topic,
            viewer_channel=viewer_channel,
        )

    def close_socket(self, socket: RoomSocket) -> None:
        """Detach the viewer subscription recorded when the socket opened."""
        channel = (
            socket.viewer_channel
            if socket.viewer_channel is not None
            else socket.room.viewer_channel(socket.context.principal)
        )
        socket.room.detach_viewer(channel)

    async def socket_frame(self, socket: RoomSocket, payload: bytes) -> tuple[list[bytes], list[bytes]]:
        """Handle one client frame and split the replies into direct sends and room publications.

        Replies to ``SYNC_REQUEST`` (including replayed missed deltas) and ``PING`` are always
        delivered directly to the requesting socket and never broadcast to other room viewers.

        Raises:
            ValueError: When the frame is malformed.
        """
        direct_only = _is_direct_request_frame(payload)
        if not socket.room.is_projected:
            frames = await socket.room.handle_client_frame(payload)
            if direct_only:
                return frames, []
            direct: list[bytes] = []
            publications: list[bytes] = []
            publish = not socket.room.has_publisher
            for frame in frames:
                if _is_direct_frame(frame):
                    direct.append(frame)
                elif publish:
                    publications.append(frame)
            return direct, publications
        if socket.room.has_publisher:
            frames = await socket.room.handle_client_frame(payload, principal=socket.context.principal)
            if direct_only:
                return frames, []
            return [frame for frame in frames if _is_direct_frame(frame)], []
        publish_fn = self.publish if self._ingress_prefix is not None else None
        frames = await socket.room.handle_client_frame(
            payload,
            principal=socket.context.principal,
            publish_fn=publish_fn,
        )
        if direct_only:
            return frames, []
        if publish_fn is not None:
            return [frame for frame in frames if _is_direct_frame(frame)], []
        direct = []
        publications = []
        for frame in frames:
            if _is_direct_frame(frame):
                direct.append(frame)
            else:
                publications.append(frame)
        return direct, publications

    async def recheck_socket(self, socket: RoomSocket) -> bool:
        """Return whether the session is active, matches epoch, and keeps the same room and viewer channel."""
        if not _active(socket.session, self._clock()):
            return False
        if await self._check_security_epoch(socket.session) is not None:
            return False
        resolved = await self._authorized_room(socket.context, socket.topic)
        if resolved is None or not _same_room(socket.room, resolved):
            return False
        expected_channel = (
            socket.viewer_channel
            if socket.viewer_channel is not None
            else socket.room.viewer_channel(socket.context.principal)
        )
        return resolved.viewer_channel(socket.context.principal) == expected_channel

    def room_topic(self, socket: RoomSocket) -> str:
        """Return the private ingress pub/sub topic of the socket's room or viewer channel.

        Raises:
            RuntimeError: When the mount is not attached to a Vertebra ingress.
        """
        channel = (
            socket.viewer_channel
            if socket.viewer_channel is not None
            else socket.room.viewer_channel(socket.context.principal)
        )
        return self._room_topic(channel)

    def _utc_now(self) -> datetime:
        return datetime.fromtimestamp(self._clock(), tz=UTC)

    def _token_route_name(self, root: str, topic: str) -> str:
        return f"{quote(self._audience, safe='')}:{quote(root, safe='')}:{quote(topic, safe='')}"

    async def _http(self, scope: "_Message", root: str, path: str, receive: "_Receive", send: "_Send") -> None:
        upgrade = _upgrade_headers(scope)
        headers = upgrade.fields
        method = scope["method"]
        origin = upgrade.origin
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
        session = (
            await _authenticate_session(self._authenticate, _CredentialView(upgrade, allow_cookie=False))
            if _is_bearer(upgrade.authorization)
            else None
        )
        if session is None or not _active(session, self._clock()):
            await _response(send, 401, [*headers_out, ("www-authenticate", "Bearer")])
            return
        epoch_status = await self._check_security_epoch(session)
        if epoch_status is not None:
            response_headers = [*headers_out, ("www-authenticate", "Bearer")] if epoch_status == 401 else headers_out
            await _response(send, epoch_status, response_headers)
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
        now = self._clock()
        expires_at = min(now + self._ticket_ttl, session.expires_at)
        if expires_at <= now:
            await _response(send, 401, [*headers_out, ("www-authenticate", "Bearer")])
            return
        if self._ingress_prefix is not None:
            ticket, _, _ = mint_connect_token_material()
            stored = self._put_ingress_grant(_digest(ticket), origin, topic, session, expires_at)
            if not stored:
                await _response(send, 503, headers_out)
                return
        else:
            session_b64 = base64.b64encode(encode_msgpack_bytes(session)).decode("ascii")
            try:
                issued = await self._token_service.issue(
                    subject_id=session.principal.subject,
                    route_name=self._token_route_name(root, topic),
                    origin=origin,
                    security_epoch=session.security_epoch if session.security_epoch is not None else 0,
                    ttl=timedelta(seconds=self._ticket_ttl),
                    credential_expires_at=datetime.fromtimestamp(session.expires_at, tz=UTC),
                    restrictions=session,
                    claims={"_livestate_session_b64": session_b64},
                )
            except (RuntimeError, ValueError):
                await _response(send, 503, headers_out)
                return
            ticket = issued.token
        await _response(send, 200, headers_out, encode_json_bytes({"ticket": ticket}))

    def _put_ingress_grant(
        self, digest: bytes, origin: str, topic: str, session: RealtimeSession, expires_at: float
    ) -> bool:
        try:
            return self._ingress_sink.put_grant(
                digest,
                self._ingress_prefix or "",
                self._audience,
                origin,
                topic,
                encode_msgpack_bytes(session),
                int(expires_at * 1000),
                int(session.expires_at * 1000),
            )
        except RuntimeError:
            return False
        except ValueError as exc:
            if not self._grant_error_logged:
                self._grant_error_logged = True
                logger.warning("LiveState ticket grant rejected by the ingress store: %s", exc)
            return False

    def _bind_ingress_sink(self, sink: IngressSink | None) -> None:
        self._ingress_sink = sink if sink is not None else _SERVER_INGRESS_SINK

    def _room_topic(self, channel: str) -> str:
        if self._ingress_prefix is None:
            raise RuntimeError("LiveState mount is not attached to a Vertebra ingress")
        return f"{_PRIVATE_TOPIC_PREFIX}{self._ingress_prefix}:{channel}"

    async def _websocket(self, scope: "_Message", root: str, path: str, receive: "_Receive", send: "_Send") -> None:
        if (await receive())["type"] != "websocket.connect":
            return
        topic = path.removeprefix("/")
        upgrade = _upgrade_headers(scope)
        origin = upgrade.origin
        if (
            not _TOPIC.fullmatch(topic)
            or not self._secure(scope)
            or (origin is not None and origin not in self._origins)
        ):
            await _deny(scope, send, 403, close_codes=self._close_codes)
            return
        offered = scope.get("subprotocols", ())
        tickets = [item for item in offered if item.startswith(CONNECT_TOKEN_PREFIX)]
        protocol = next((name for name in self._protocols if name in offered), None)
        session: RealtimeSession | None = None
        if tickets:
            if origin is None or protocol is None or len(tickets) != 1 or not is_valid_connect_token(tickets[0]):
                await _deny(scope, send, 403, close_codes=self._close_codes)
                return
            handshake_result = await self._token_service.consume(
                tickets[0],
                route_name=self._token_route_name(root, topic),
                origin=origin,
                now=self._utc_now(),
            )
            if not handshake_result.authorized:
                if handshake_result.close_code == self._token_config.close_codes.verification_unavailable:
                    await _deny(scope, send, 503, close_codes=self._close_codes)
                    return
                await _deny(scope, send, 401, close_codes=self._close_codes)
                return
            session = _extract_realtime_session(handshake_result.authorization)
        elif self._socket_authenticate is not None and (origin is not None or _is_bearer(upgrade.authorization)):
            session = await _authenticate_session(
                self._socket_authenticate,
                _CredentialView(upgrade, allow_cookie=origin is not None and self._cors.allow_credentials),
            )
        if session is None or not _active(session, self._clock()):
            await _deny(scope, send, 401, close_codes=self._close_codes)
            return
        epoch_status = await self._check_security_epoch(session)
        if epoch_status is not None:
            await _deny(scope, send, epoch_status, close_codes=self._close_codes)
            return
        context = _context(session, upgrade.fields, scope)
        room = await self._authorized_room(context, topic)
        if room is None or not _active(session, self._clock()):
            await _deny(scope, send, 403, close_codes=self._close_codes)
            return
        if (
            self._subscribe is not None
            and not self._subscribe_accepts_channel
            and room.is_projected
            and room.has_publisher
        ):
            msg = (
                "Projected LiveStateRoom with publish_fn requires a two-argument "
                "subscribe(room, viewer_channel) callback"
            )
            raise ImproperConfigurationError(msg)
        await send({"type": "websocket.accept", "subprotocol": protocol})
        viewer_channel = room.attach_viewer(session.principal)
        revoked_status: int | None = None
        try:
            async with (
                move_on_after(max(0, session.expires_at - self._clock())) as validity,
                TaskGroup() as tasks,
            ):

                async def watch_authority() -> None:
                    nonlocal revoked_status
                    while True:
                        await asyncio.sleep(self._recheck_seconds)
                        recheck_epoch = await self._check_security_epoch(session)
                        if recheck_epoch is not None:
                            revoked_status = recheck_epoch
                            tasks.cancel()
                            return
                        resolved = await self._authorized_room(context, topic)
                        if (
                            resolved is None
                            or not _same_room(room, resolved)
                            or resolved.viewer_channel(session.principal) != viewer_channel
                        ):
                            revoked_status = 403
                            tasks.cancel()
                            return

                tasks.start_soon(watch_authority)
                if self._subscribe is not None:
                    tasks.start_soon(
                        self._forward_publications,
                        room,
                        send,
                        viewer_channel,
                        session.principal,
                    )
                try:
                    await self._handle_frames(room, session.principal, receive, send)
                finally:
                    tasks.cancel()
        finally:
            room.detach_viewer(viewer_channel)
        if revoked_status is not None:
            await send({"type": "websocket.close", "code": _status_to_close_code(revoked_status, self._close_codes)})
        elif validity.cancelled_caught:
            await send({"type": "websocket.close", "code": _status_to_close_code(401, self._close_codes)})

    async def _handle_frames(
        self,
        room: LiveStateRoom,
        principal: Principal,
        receive: "_Receive",
        send: "_Send",
    ) -> None:
        while True:
            event = await receive()
            if event["type"] == "websocket.disconnect":
                return
            payload = event.get("bytes")
            if not isinstance(payload, bytes):
                await send({"type": "websocket.close", "code": 1003})
                return
            direct_only = _is_direct_request_frame(payload)
            try:
                frames = (
                    await room.handle_client_frame(payload, principal=principal)
                    if room.is_projected
                    else await room.handle_client_frame(payload)
                )
            except ValueError:
                await send({"type": "websocket.close", "code": 1007})
                return
            for frame in frames:
                if direct_only or self._subscribe is None or _is_direct_frame(frame):
                    await send({"type": "websocket.send", "bytes": frame})

    async def _forward_publications(
        self,
        room: LiveStateRoom,
        send: "_Send",
        viewer_channel: str | None = None,
        principal: Principal | None = None,
    ) -> None:
        if self._subscribe is None:
            return
        if self._subscribe_accepts_channel:
            channel = viewer_channel if viewer_channel is not None else room.viewer_channel(principal)
            channel_subscribe = cast("_ChannelSubscribe", self._subscribe)
            async for payload in channel_subscribe(room, channel):
                await send({"type": "websocket.send", "bytes": payload})
            return
        room_subscribe = cast("_RoomSubscribe", self._subscribe)
        if not room.is_projected:
            async for payload in room_subscribe(room):
                await send({"type": "websocket.send", "bytes": payload})
            return
        async for payload in room_subscribe(room):
            projected = room.project_frame(StateDeltaFrame.decode(payload), principal)
            if projected is not None:
                await send({"type": "websocket.send", "bytes": projected.encode()})

    async def _check_security_epoch(self, session: RealtimeSession) -> int | None:
        if self._current_security_epoch is None:
            return None
        if session.security_epoch is None:
            return 401
        try:
            current_epoch = await _resolve_security_epoch(self._current_security_epoch, session.principal.subject)
        except WebSocketConnectTokenUnavailableError:
            return 503
        if current_epoch is None or current_epoch != session.security_epoch:
            return 401
        return None

    async def _authorized_room(self, context: SecurityContext, topic: str) -> LiveStateRoom | None:
        try:
            return await self._resolve_room(context, topic)
        except PermissionDeniedError:
            return None

    def _secure(self, scope: "_Message") -> bool:
        scheme = scope.get("scheme")
        if scheme in {"https", "wss"}:
            return True
        server = scope.get("server")
        return bool(self._allow_insecure_loopback and scheme in {"http", "ws"} and server and server[0] in _LOOPBACK)


class LiveStatePlugin(InitPlugin):
    """Init plugin mounting a LiveStateTicketMount, wiring room publishers/brokers, and managing bridges."""

    __slots__ = ("_channel_bus", "_mount", "_prefix", "_rooms", "_state_key", "_stream_broker", "_wire_channels")

    def __init__(
        self,
        mount: LiveStateTicketMount,
        *,
        prefix: str = "/_live",
        rooms: Mapping[str, LiveStateRoom] | Sequence[LiveStateRoom] = (),
        state_key: str = "live_state_mount",
        channel_bus: ChannelBus | None = None,
        stream_broker: "SseStreamBroker | None" = None,
        wire_channels: bool = True,
    ) -> None:
        """Initialize the LiveState plugin with a ticket mount, prefix, rooms, and optional transport bindings."""
        _ingress_prefix(prefix)
        self._mount = mount
        self._prefix = "/" + prefix.strip("/")
        if isinstance(rooms, Mapping):
            self._rooms: dict[str, LiveStateRoom] = dict(rooms)
        else:
            self._rooms = {room.channel: room for room in rooms}
        self._state_key = state_key
        self._channel_bus = channel_bus
        self._stream_broker = stream_broker
        self._wire_channels = bool(wire_channels)

    @property
    def mount(self) -> LiveStateTicketMount:
        """Configured LiveStateTicketMount serving ticket and room endpoints."""
        return self._mount

    @property
    def prefix(self) -> str:
        """Normalized non-root mount prefix starting with ``/``."""
        return self._prefix

    @property
    def rooms(self) -> dict[str, LiveStateRoom]:
        """Shallow copy of registered LiveStateRoom instances keyed by channel."""
        return dict(self._rooms)

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register the mount, rooms, transport bindings, and shutdown hooks on the application."""
        app_config.state[self._state_key] = self._mount
        app_config.state["live_state_plugin"] = self
        if self._rooms:
            app_config.state["live_state_rooms"] = dict(self._rooms)
        if self._stream_broker is not None:
            app_config.state["live_state_stream_broker"] = self._stream_broker
        app_config.dependencies.setdefault(
            LiveStateTicketMount,
            Provider.value(self._mount, key=LiveStateTicketMount, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._state_key,
            Provider.value(self._mount, key=self._state_key, scope="app"),
        )
        app_config.on_app_ready.append(self._mount_on_app)
        app_config.on_shutdown.append(cast("LifecycleHook", self._on_shutdown))
        return app_config

    def _mount_on_app(self, app: "Vertebra") -> None:
        """Mount the LiveStateTicketMount handler and wire configured ChannelBus / stream_broker bindings."""
        app.mount(self._prefix, self._mount)
        bus = self._channel_bus
        if bus is None and self._wire_channels:
            candidate = app.state.get("channels")
            if isinstance(candidate, ChannelBus):
                bus = candidate
        if bus is not None:
            self._mount.bind_channel_bus(bus)

            async def _publish_via_bus(channel: str, payload: bytes) -> None:
                await bus.publish(payload, (channel,))
                if self._mount._ingress_prefix is not None and not (
                    bus.native_pubsub
                    and self._mount._ingress_sink is _SERVER_INGRESS_SINK
                    and bus._pubsub_topic_prefix == f"{_PRIVATE_TOPIC_PREFIX}{self._mount._ingress_prefix}:"
                ):
                    await self._mount.publish(channel, payload)

            for room in self._rooms.values():
                if not room.has_publisher:
                    room.bind_publisher(_publish_via_bus)
        if self._stream_broker is not None:
            for room in self._rooms.values():
                if room.stream_broker is None:
                    room.bind_stream_broker(self._stream_broker)

    async def _on_shutdown(self) -> None:
        for room in self._rooms.values():
            await room.stop_bridges()


_TOPIC = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")
_PROTOCOL = re.compile(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+")
_LOOPBACK = frozenset({"localhost", "127.0.0.1", "::1"})
_DIRECT_OPCODE_BYTES: frozenset[int] = frozenset({StateOpcode.ACTION_RESULT, StateOpcode.PONG})
_DIRECT_REQUEST_OPCODES: frozenset[int] = frozenset({StateOpcode.SYNC_REQUEST, StateOpcode.PING})
_PRIVATE_TOPIC_PREFIX = "\x00rt:"

type _Message = MutableMapping[str, Any]
type _Receive = Callable[[], Awaitable[_Message]]
type _Send = Callable[[_Message], Awaitable[None]]
type _Authenticate = Callable[[Mapping[str, str]], Awaitable["RealtimeSession | None"]]
type _ResolveRoom = Callable[[SecurityContext, str], Awaitable[LiveStateRoom | None]]
type _SecurityEpochLookup = Callable[[str], Awaitable[int | None] | int | None]
type _RoomSubscribe = Callable[[LiveStateRoom], AsyncIterator[bytes]]
type _ChannelSubscribe = Callable[[LiveStateRoom, str], AsyncIterator[bytes]]
type _Subscribe = _RoomSubscribe | _ChannelSubscribe


class _TicketRequest(msgspec.Struct, frozen=True, gc=False, forbid_unknown_fields=True):
    topic: Annotated[str, msgspec.Meta(min_length=1, max_length=128)]


class _UpgradeHeaders(msgspec.Struct, frozen=True):
    """Request headers split once into credentials and the fields a room policy may read."""

    origin: str | None
    authorization: str
    cookie: str | None
    fields: dict[str, str]


class _CredentialView(Mapping[str, str]):
    """Read-only headers for an authenticate callback: policy fields plus the allowed credentials."""

    __slots__ = ("_cookie", "_headers")

    def __init__(self, headers: _UpgradeHeaders, *, allow_cookie: bool) -> None:
        self._headers = headers
        self._cookie = headers.cookie if allow_cookie else None

    def __getitem__(self, name: str) -> str:
        if name == "authorization":
            if self._headers.authorization:
                return self._headers.authorization
            raise KeyError(name)
        if name == "cookie":
            if self._cookie is not None:
                return self._cookie
            raise KeyError(name)
        return self._headers.fields[name]

    def __iter__(self) -> Iterator[str]:
        yield from self._headers.fields
        if self._headers.authorization:
            yield "authorization"
        if self._cookie is not None:
            yield "cookie"

    def __len__(self) -> int:
        return len(self._headers.fields) + bool(self._headers.authorization) + (self._cookie is not None)


def _extract_realtime_session(authorization: WebSocketConnectAuthorization | None) -> RealtimeSession | None:
    if authorization is None:
        return None
    if isinstance(authorization.restrictions, RealtimeSession):
        return authorization.restrictions
    raw_b64 = authorization.claims.get("_livestate_session_b64")
    if isinstance(raw_b64, str):
        try:
            return decode_msgpack(base64.b64decode(raw_b64.encode("ascii")), type=RealtimeSession)
        except (ValueError, msgspec.DecodeError, msgspec.ValidationError):
            return None
    return None


def _ingress_prefix(prefix: str) -> str:
    normalized = "/" + prefix.strip("/")
    if normalized == "/":
        raise ValueError("A LiveState mount on the Vertebra ingress needs a non-root prefix")
    return normalized


def _upgrade_headers(scope: _Message) -> _UpgradeHeaders:
    return _split_headers(
        (name_raw.decode("ascii").lower(), value_raw.decode("latin-1"))
        for name_raw, value_raw in scope.get("headers", ())
    )


def _split_headers(pairs: Iterable[tuple[str, str]]) -> _UpgradeHeaders:
    origin: str | None = None
    authorization: str | None = None
    cookie: str | None = None
    fields: dict[str, str] = {}
    for name, value in pairs:
        if name == "authorization":
            authorization = value if authorization is None else ""
        elif name == "cookie":
            cookie = value if cookie is None else f"{cookie}; {value}"
        elif name == "origin":
            origin = fields[name] = value if origin is None else ""
        elif name != "sec-websocket-protocol":
            fields[name] = value
    return _UpgradeHeaders(origin, authorization or "", cookie, fields)


def _subscribe_accepts_channel(subscribe: _Subscribe) -> bool:
    positional = 0
    for param in inspect.signature(subscribe).parameters.values():
        if param.kind is inspect.Parameter.VAR_POSITIONAL:
            return True
        if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD):
            positional += 1
            if positional >= 2:
                return True
    return False


def _is_direct_frame(frame: bytes) -> bool:
    return len(frame) >= 2 and 0x92 <= frame[0] <= 0x9F and frame[1] in _DIRECT_OPCODE_BYTES


def _is_direct_request_frame(payload: bytes) -> bool:
    if len(payload) >= 2 and 0x92 <= payload[0] <= 0x9F and payload[1] < 0x80:
        return payload[1] in _DIRECT_REQUEST_OPCODES
    try:
        return StateDeltaFrame.decode(payload).opcode in _DIRECT_REQUEST_OPCODES
    except ValueError:
        return False


def _same_room(current: LiveStateRoom, resolved: LiveStateRoom | None) -> bool:
    return resolved is not None and resolved.channel == current.channel


async def _authenticate_session(authenticate: _Authenticate, headers: Mapping[str, str]) -> RealtimeSession | None:
    try:
        return await authenticate(headers)
    except (PermissionDeniedError, ValueError):
        return None


def _is_bearer(value: str) -> bool:
    prefix, _, token = value.partition(" ")
    return prefix.lower() == "bearer" and bool(token.strip())


def _context(session: RealtimeSession, fields: dict[str, str], scope: _Message) -> SecurityContext:
    client = scope.get("client")
    return SecurityContext(principal=session.principal, client_ip=client[0] if client else "", headers=fields)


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


async def _resolve_security_epoch(lookup: _SecurityEpochLookup, subject: str) -> int | None:
    try:
        result = lookup(subject)
        if inspect.isawaitable(result):
            result = await result
    except Exception as exc:
        msg = "LiveState security epoch lookup failed"
        raise WebSocketConnectTokenUnavailableError(msg) from exc
    if result is None:
        return None
    if result.__class__ is not int or result < 0:
        msg = "LiveState security epoch lookup returned invalid value"
        raise WebSocketConnectTokenUnavailableError(msg)
    return result


def _status_to_close_code(status: int, close_codes: WebSocketCloseCodes | None) -> int:
    if close_codes is None:
        return 1008
    if status == 401:
        return close_codes.unauthenticated
    if status == 403:
        return close_codes.unauthorized
    if status == 503:
        return close_codes.verification_unavailable
    return 1008


async def _deny(
    scope: _Message,
    send: _Send,
    status: int,
    *,
    close_codes: WebSocketCloseCodes | None = None,
) -> None:
    if "websocket.http.response" in scope.get("extensions", {}):
        await send(
            {"type": "websocket.http.response.start", "status": status, "headers": [(b"cache-control", b"no-store")]}
        )
        await send({"type": "websocket.http.response.body", "body": b""})
    else:
        await send({"type": "websocket.close", "code": _status_to_close_code(status, close_codes)})
