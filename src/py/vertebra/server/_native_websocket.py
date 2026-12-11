"""Native WebSocket route matching and the ASGI adapter that runs WebSocket handlers."""

import inspect
from collections.abc import Awaitable, Callable, Iterator, Mapping
from typing import Any, Final, cast
from urllib.parse import urlsplit

import msgspec

from vertebra._vertebra import Request
from vertebra.framework._app import Vertebra
from vertebra.framework._exceptions import HTTPException, WebSocketException
from vertebra.framework._router import (
    WEBSOCKET_METHOD,
    ParamSpec,
    Route,
    WebSocketRouteOptions,
    _coerce_param,
    _split_path,
    handler_id,
    is_servable_websocket_handler,
)
from vertebra.framework._websocket import WEBSOCKET_AUTHORIZATION_STATE_KEY, WEBSOCKET_STATE_KEY, WebSocket
from vertebra.framework.middleware._builtin import (
    _ip_in_networks,
    _IpNetwork,
    _is_valid_forwarded_host,
    _parse_ip,
    _parse_trusted_networks,
    _split_host_and_port,
)
from vertebra.framework.security._policy import SecurityRuntimePlan
from vertebra.framework.security.plugin import _SECURITY_CONTEXT_STATE_KEY, SecurityPlugin
from vertebra.framework.security.websocket import (
    extract_websocket_handshake,
    security_context_from_connect_authorization,
)
from vertebra.server._handler_spec import HandlerSpec, compile_handler_spec
from vertebra.server._realtime import _join_prefix, collect_realtime_mounts, ingress_eligible_mounts
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "NativeWebSocketApp",
    "NativeWebSocketMatch",
    "NativeWebSocketRouter",
)

type AsgiReceive = Callable[[], Awaitable[dict[str, Any]]]
type AsgiSend = Callable[[dict[str, Any]], Awaitable[None]]

_HTTP_RESPONSE_EXTENSION: Final = "websocket.http.response"
_NO_STORE: Final = (b"cache-control", b"no-store")
_DEFAULT_OPTIONS: Final = WebSocketRouteOptions()
_DEFAULT_CONNECT_TOKEN_PARAMETER: Final = "connect_token"
_CLOSE_NORMAL: Final = 1000
_CLOSE_POLICY: Final = 1008
_CLOSE_INTERNAL: Final = 1011
_CLOSE_UNAUTHENTICATED: Final = 4401
_CLOSE_FORBIDDEN: Final = 4403
_STATUS_FORBIDDEN: Final = 403
_MAX_REASON_BYTES: Final = 123
_DEFAULT_PORTS: Final = {"http": "80", "https": "443", "ws": "80", "wss": "443"}
_SCHEME_FOR_WEBSOCKET: Final = {"ws": "http", "wss": "https"}


class NativeWebSocketMatch(msgspec.Struct, frozen=True, gc=False):
    """A native WebSocket route matched for one request path."""

    route: Route
    """Registered route, with app-level layers merged."""
    app: Vertebra
    """Application that owns the route."""
    spec: HandlerSpec
    """Compiled handler specification."""
    root_path: str
    """Mount prefix of the owning application, empty for the root application."""
    path: str
    """Request path with ``root_path`` removed."""
    raw_path_params: dict[str, str]
    """Path parameters as matched, before type conversion."""
    full_path: str
    """Route template with the mount prefix, the route name connect tokens are bound to."""
    security_plugin: SecurityPlugin | None = None
    """SecurityPlugin installed on the owning application, if any."""
    security_plan: SecurityRuntimePlan | None = None
    """Security plan the plugin compiled for the route; its fingerprint binds connect tokens."""
    trusted_proxies: tuple[_IpNetwork, ...] | None = None
    """Networks whose forwarded proto and host headers the Origin check honours; ``None`` without proxy config."""


class NativeWebSocketRouter:
    """Matches request paths to the native WebSocket routes of an application tree.

    Construction collects every servable ``WEBSOCKET`` route of the application and of
    ``Vertebra`` applications mounted under it, checks them for conflicts, and compiles
    each handler, so configuration errors surface before any connection arrives.
    """

    __slots__ = ("_entries", "_trusted_proxies")

    def __init__(
        self,
        entries: tuple["_RouteEntry", ...],
        trusted_proxies: tuple[_IpNetwork, ...] | None = None,
    ) -> None:
        """Store pre-sorted route entries.

        Args:
            entries: Compiled entries, most specific first.
            trusted_proxies: Parsed trusted proxy networks of the root application.
        """
        self._entries = entries
        self._trusted_proxies = trusted_proxies

    @classmethod
    def from_app(cls, app: Vertebra) -> "NativeWebSocketRouter":
        """Collect, check, and compile the servable WebSocket routes under ``app``.

        Args:
            app: Root application.

        Returns:
            Router over every servable route.

        Raises:
            ImproperConfigurationError: Two applications register the same full path, and
                so the same connect-token route name; a route sits under a LiveState
                prefix that the ingress serves; or a handler fails to compile.
        """
        live_prefixes = tuple(
            prefix.rstrip("/") for prefix, _ in ingress_eligible_mounts(collect_realtime_mounts(app.mounts))
        )
        entries: list[_RouteEntry] = []
        seen: set[str] = set()
        for root_path, owner in _walk_apps(app, ""):
            for route in owner.websocket_routes:
                if not is_servable_websocket_handler(route.handler):
                    continue
                full_path = _join_prefix(root_path, route.path) if root_path else route.path
                if full_path in seen:
                    msg = f"WebSocket route {full_path!r} is registered by more than one application"
                    raise ImproperConfigurationError(msg)
                seen.add(full_path)
                for prefix in live_prefixes:
                    if full_path == prefix or full_path.startswith(f"{prefix}/"):
                        msg = f"WebSocket route {full_path!r} is under the LiveState prefix {prefix!r}"
                        raise ImproperConfigurationError(msg)
                route_id = handler_id(WEBSOCKET_METHOD, route.path)
                wrapper = owner.websocket_handlers[route_id]
                try:
                    spec = compile_handler_spec(wrapper)
                except Exception as exc:
                    msg = f"WebSocket route {full_path!r} failed to compile: {exc}"
                    raise ImproperConfigurationError(msg) from exc
                bound_route = cast("Route", cast("Any", wrapper).__vertebra_bound_route__)
                segments = tuple(_parse_full_segments(root_path, bound_route))
                plugin = next((p for p in owner.plugins if isinstance(p, SecurityPlugin)), None)
                plan = plugin.runtime_plan(owner, route_id) if plugin is not None else None
                entries.append(_RouteEntry(segments, bound_route, owner, spec, root_path, full_path, plugin, plan))
        entries.sort(key=lambda entry: (-entry.static_count, -len(entry.segments)))
        proxy_config = app.proxy_headers_config
        trusted = _parse_trusted_networks(proxy_config.trusted_hosts) if proxy_config is not None else None
        return cls(tuple(entries), trusted)

    def __bool__(self) -> bool:
        """Return whether the router holds any route."""
        return bool(self._entries)

    def match(self, path: str) -> NativeWebSocketMatch | None:
        """Return the most specific route matching ``path``.

        A typed path parameter that does not convert is not a match.

        Args:
            path: Decoded request path.

        Returns:
            The match, or ``None``.
        """
        parts = _split_path(path)
        for entry in self._entries:
            raw = entry.match(parts)
            if raw is None:
                continue
            stripped = path[len(entry.root_path) :] if entry.root_path else path
            return NativeWebSocketMatch(
                route=entry.route,
                app=entry.app,
                spec=entry.spec,
                root_path=entry.root_path,
                path=stripped or "/",
                raw_path_params=raw,
                full_path=entry.full_path,
                security_plugin=entry.security_plugin,
                security_plan=entry.security_plan,
                trusted_proxies=self._trusted_proxies,
            )
        return None


class NativeWebSocketApp:
    """ASGI WebSocket application that runs one matched native route handler.

    It reads `websocket.connect`, builds the handshake `Request`, runs the admission
    checks, then invokes the compiled handler with a `WebSocket` stored on the request.
    Guards and dependencies run inside the invoker, so generator dependencies stay open
    until the connection ends. `HTTPException` and `WebSocketException` map to an HTTP
    denial or a close code; other exceptions propagate to the caller.
    """

    __slots__ = ("_match",)

    def __init__(self, match: NativeWebSocketMatch) -> None:
        """Bind the adapter to a matched route.

        Args:
            match: Route match from `NativeWebSocketRouter.match`.
        """
        self._match = match

    async def __call__(self, scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None:
        """Serve one ASGI WebSocket session.

        Args:
            scope: ASGI WebSocket scope with the mount-relative `path` and mount `root_path`.
            receive: ASGI receive callable.
            send: ASGI send callable.
        """
        message = await receive()
        if message.get("type") != "websocket.connect":
            return
        match = self._match
        route = match.route
        options = route.websocket or _DEFAULT_OPTIONS
        request = self._build_request(scope)
        if not await self._admit(scope, send, request):
            return
        security = options.ws_security
        socket = WebSocket(
            scope,
            receive,
            send,
            request=request,
            path_params=self._typed_path_params(),
            subprotocol_preference=options.subprotocols,
            connect_token_parameter=(
                security.connect_token_query_parameter if security is not None else _DEFAULT_CONNECT_TOKEN_PARAMETER
            ),
            authorization=request.state.get(WEBSOCKET_AUTHORIZATION_STATE_KEY),
            type_encoders=route.type_encoders,
        )
        request.state[WEBSOCKET_STATE_KEY] = socket
        try:
            result = match.spec.invoker(request)
            if inspect.isawaitable(result):
                await result
        except HTTPException as exc:
            if socket.connection_state == "connecting":
                await self._deny(scope, send, exc.status_code, exc.headers, _close_code_for_status(exc.status_code))
            else:
                await socket.close(_CLOSE_POLICY if exc.status_code < 500 else _CLOSE_INTERNAL)
            return
        except WebSocketException as exc:
            if socket.connection_state == "connecting":
                await self._deny(scope, send, _STATUS_FORBIDDEN, None, exc.code)
            else:
                await socket.close(exc.code, exc.reason)
            return
        if socket.connection_state == "connecting":
            await self._deny(scope, send, _STATUS_FORBIDDEN, None, _CLOSE_NORMAL)
        else:
            await socket.close()

    def _build_request(self, scope: Mapping[str, Any]) -> Request:
        match = self._match
        path = f"{scope.get('root_path') or ''}{scope['path']}"
        query = bytes(scope.get("query_string") or b"").decode("latin-1")
        client = scope.get("client")
        return Request.from_parts(
            "GET",
            f"{path}?{query}" if query else path,
            headers=[(bytes(name), bytes(value)) for name, value in scope.get("headers") or ()],
            handler_id=handler_id(WEBSOCKET_METHOD, match.route.path),
            tls=scope.get("scheme") == "wss",
            path_params=match.raw_path_params,
            client=(str(client[0]), int(client[1])) if client else None,
        )

    def _typed_path_params(self) -> dict[str, Any]:
        raw = self._match.raw_path_params
        return {
            segment.name: _coerce_param(segment.param_type, raw[segment.name])
            for segment in self._match.route.segments
            if isinstance(segment, ParamSpec) and segment.name in raw
        }

    async def _admit(self, scope: Mapping[str, Any], send: AsgiSend, request: Request) -> bool:
        route = self._match.route
        options = route.websocket or _DEFAULT_OPTIONS
        security = options.ws_security
        if security is None:
            if _origin_allowed(scope, request, options, self._match.trusted_proxies):
                return True
            await self._deny(scope, send, _STATUS_FORBIDDEN, None, _CLOSE_FORBIDDEN)
            return False
        plan = self._match.security_plan
        handshake = await extract_websocket_handshake(
            scope.get("headers") or (),
            bytes(scope.get("query_string") or b""),
            security,
            route_name=self._match.full_path,
            policy_fingerprint=plan.policy_fingerprint if plan is not None else None,
        )
        authorization = handshake.authorization
        if not handshake.authorized or authorization is None:
            close_code = (
                handshake.close_code if handshake.close_code is not None else security.close_codes.unauthenticated
            )
            await _accept_and_close(send, close_code, handshake.reason or "")
            return False
        client = request.client
        request.state[WEBSOCKET_AUTHORIZATION_STATE_KEY] = authorization
        context = security_context_from_connect_authorization(
            authorization,
            client_ip=client[0] if client is not None else "",
            headers=request.headers_dict(),
        )
        plugin = self._match.security_plugin
        if plugin is not None:
            try:
                context = await plugin.resolve_connect_token_context(context, request)
            except HTTPException as exc:
                await _accept_and_close(send, security.close_codes.unauthorized, exc.detail)
                return False
        request.state[_SECURITY_CONTEXT_STATE_KEY] = context
        return True

    @staticmethod
    async def _deny(
        scope: Mapping[str, Any],
        send: AsgiSend,
        status: int,
        headers: Mapping[str, str] | None,
        close_code: int,
    ) -> None:
        if _HTTP_RESPONSE_EXTENSION not in (scope.get("extensions") or {}):
            await send({"type": "websocket.close", "code": close_code, "reason": ""})
            return
        response_headers = [
            (name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in (headers or {}).items()
        ]
        response_headers.append(_NO_STORE)
        await send({"type": "websocket.http.response.start", "status": status, "headers": response_headers})
        await send({"type": "websocket.http.response.body", "body": b"", "more_body": False})


class _RouteEntry:
    """One compiled route with its full-path segments."""

    __slots__ = (
        "app",
        "full_path",
        "root_path",
        "route",
        "security_plan",
        "security_plugin",
        "segments",
        "spec",
        "static_count",
    )

    def __init__(
        self,
        segments: tuple[str | ParamSpec, ...],
        route: Route,
        app: Vertebra,
        spec: HandlerSpec,
        root_path: str,
        full_path: str,
        security_plugin: SecurityPlugin | None,
        security_plan: SecurityRuntimePlan | None,
    ) -> None:
        self.full_path = full_path
        self.security_plugin = security_plugin
        self.security_plan = security_plan
        self.segments = segments
        self.route = route
        self.app = app
        self.spec = spec
        self.root_path = root_path
        self.static_count = sum(1 for segment in segments if isinstance(segment, str))

    def match(self, parts: list[str]) -> dict[str, str] | None:
        """Return raw path parameters when ``parts`` fits the template, else ``None``."""
        raw: dict[str, str] = {}
        index = 0
        count = len(parts)
        for segment in self.segments:
            if isinstance(segment, str):
                if index >= count or parts[index] != segment:
                    return None
                index += 1
                continue
            if segment.param_type == "path":
                remainder = "/".join(parts[index:])
                if not remainder:
                    return None
                raw[segment.name] = remainder
                return raw
            if index >= count:
                return None
            value = parts[index]
            try:
                _coerce_param(segment.param_type, value)
            except ValueError:
                return None
            raw[segment.name] = value
            index += 1
        return raw if index == count else None


def _walk_apps(app: Vertebra, root_path: str) -> Iterator[tuple[str, Vertebra]]:
    yield root_path, app
    for prefix, target, _protocol in app.mounts:
        if isinstance(target, Vertebra):
            joined = _join_prefix(root_path, prefix)
            yield from _walk_apps(target, "" if joined == "/" else joined)


def _parse_full_segments(root_path: str, route: Route) -> Iterator[str | ParamSpec]:
    yield from _split_path(root_path)
    yield from route.segments


async def _accept_and_close(send: AsgiSend, code: int, reason: str) -> None:
    """Complete the upgrade and close at once, so a browser client can read ``code``."""
    truncated = reason.encode("utf-8")[:_MAX_REASON_BYTES].decode("utf-8", errors="ignore")
    await send({"type": "websocket.accept", "headers": []})
    await send({"type": "websocket.close", "code": code, "reason": truncated})


def _close_code_for_status(status: int) -> int:
    if status == 401:
        return _CLOSE_UNAUTHENTICATED
    if status == _STATUS_FORBIDDEN:
        return _CLOSE_FORBIDDEN
    return _CLOSE_POLICY if status < 500 else _CLOSE_INTERNAL


def _origin_allowed(
    scope: Mapping[str, Any],
    request: Request,
    options: WebSocketRouteOptions,
    trusted_proxies: tuple[_IpNetwork, ...] | None,
) -> bool:
    """Apply the native route Origin policy to a handshake without ``ws_security``.

    A missing ``Origin`` passes and repeated ``Origin`` headers fail. With
    ``allowed_origins`` the origin must equal one entry exactly; otherwise its host and
    port must match the request host, with default ports dropped on both sides.
    Forwarded proto and host replace the request scheme and host when the peer is a
    trusted proxy.
    """
    origins = request.headers.get_all("origin")
    if not origins:
        return True
    if len(origins) > 1:
        return False
    origin = origins[0]
    if options.allowed_origins is not None:
        return origin in options.allowed_origins
    origin_authority = _origin_authority(origin)
    if origin_authority is None:
        return False
    scheme = _SCHEME_FOR_WEBSOCKET.get(str(scope.get("scheme") or "ws"), "http")
    host = request.headers.get("host")
    if trusted_proxies is not None and _is_trusted_peer(request.client, trusted_proxies):
        forwarded_proto = _last_csv_value(request.headers.get_all("x-forwarded-proto"))
        if forwarded_proto is not None:
            scheme = _SCHEME_FOR_WEBSOCKET.get(forwarded_proto.lower(), forwarded_proto.lower())
        for candidate in reversed(_csv_values(request.headers.get_all("x-forwarded-host"))):
            if _is_valid_forwarded_host(candidate):
                host = candidate
                break
    if host is None:
        return False
    host_parts = _split_host_and_port(host)
    if host_parts is None:
        return False
    host_name, host_port = host_parts
    return origin_authority == _authority(host_name, host_port, scheme)


def _origin_authority(origin: str) -> str | None:
    try:
        parts = urlsplit(origin)
        port = parts.port
    except ValueError:
        return None
    hostname = parts.hostname
    if not parts.scheme or not hostname or parts.path or parts.query or parts.fragment:
        return None
    return _authority(hostname, str(port) if port is not None else None, parts.scheme.lower())


def _authority(host: str, port: str | None, scheme: str) -> str:
    normalized = host.lower()
    if port is None or _DEFAULT_PORTS.get(scheme) == port:
        return normalized
    return f"{normalized}:{port}"


def _is_trusted_peer(client: tuple[str, int] | None, trusted_proxies: tuple[_IpNetwork, ...]) -> bool:
    if client is None:
        return False
    peer_ip = _parse_ip(client[0])
    return peer_ip is not None and _ip_in_networks(peer_ip, trusted_proxies)


def _csv_values(lines: list[str]) -> list[str]:
    return [part.strip() for line in lines for part in line.split(",") if part.strip()]


def _last_csv_value(lines: list[str]) -> str | None:
    values = _csv_values(lines)
    return values[-1] if values else None
