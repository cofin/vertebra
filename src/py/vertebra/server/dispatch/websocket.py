"""Native WebSocket route matching and the ASGI adapter that runs WebSocket handlers."""

import inspect
from collections.abc import Awaitable, Callable, Iterator, Mapping
from typing import Any, Final, cast
from urllib.parse import urlsplit

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import HTTPException, WebSocketException
from vertebra.framework.middleware.builtin import _split_host_and_port
from vertebra.framework.routing.router import (
    WEBSOCKET_METHOD,
    ParamSpec,
    Route,
    WebSocketRouteOptions,
    _coerce_param,
    _split_path,
    handler_id,
    is_servable_websocket_handler,
)
from vertebra.framework.routing.websocket import (
    WEBSOCKET_AUTHORIZATION_STATE_KEY,
    WEBSOCKET_STATE_KEY,
    WebSocket,
    _truncate_close_reason,
)
from vertebra.framework.security.plugin import _SECURITY_CONTEXT_STATE_KEY, SecurityPlugin
from vertebra.framework.security.policy import SecurityRuntimePlan
from vertebra.framework.security.websocket import (
    extract_websocket_handshake,
    security_context_from_connect_authorization,
)
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_spec
from vertebra.server.realtime.sessions import _join_prefix, collect_realtime_mounts, ingress_eligible_mounts
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "WebSocketRouteApp",
    "WebSocketRouteMatch",
    "WebSocketRouter",
    "wrap_websocket_app",
)

type AsgiReceive = Callable[[], Awaitable[dict[str, Any]]]
type AsgiSend = Callable[[dict[str, Any]], Awaitable[None]]
type LazyMountResolver = Callable[[Vertebra, str, str], Any | None]

_HTTP_RESPONSE_EXTENSION: Final = "websocket.http.response"
_NO_STORE: Final = (b"cache-control", b"no-store")
_DEFAULT_CONNECT_TOKEN_PARAMETER: Final = "connect_token"
_CLOSE_NORMAL: Final = 1000
_CLOSE_POLICY: Final = 1008
_CLOSE_INTERNAL: Final = 1011
_CLOSE_UNAUTHENTICATED: Final = 4401
_CLOSE_FORBIDDEN: Final = 4403
_STATUS_FORBIDDEN: Final = 403
_DEFAULT_PORTS: Final = {"http": "80", "https": "443", "ws": "80", "wss": "443"}
_SCHEME_FOR_WEBSOCKET: Final = {"ws": "http", "wss": "https"}
_EXCLUDED_WS_STATE_KEYS: Final = frozenset(
    {
        "_vertebra_mount_matched",
        "root_path",
        WEBSOCKET_STATE_KEY,
        WEBSOCKET_AUTHORIZATION_STATE_KEY,
        _SECURITY_CONTEXT_STATE_KEY,
    }
)


class WebSocketRouteMatch(msgspec.Struct, frozen=True):
    """A native WebSocket route matched for one request path."""

    entry: "_RouteEntry"
    """Compiled route the path matched."""
    path: str
    """Request path with the owning application's mount prefix removed."""
    raw_path_params: dict[str, str]
    """Path parameters as matched, before type conversion."""
    path_params: dict[str, Any]
    """Path parameters converted to their declared types."""


class WebSocketRouter:
    """Matches request paths to the native WebSocket routes of an application tree.

    Construction collects every servable ``WEBSOCKET`` route of the application and of
    ``Vertebra`` applications mounted under it, live or lazily resolved, checks them for
    conflicts, and compiles each handler, so configuration errors surface before any
    connection arrives.
    """

    __slots__ = ("_entries",)

    def __init__(self, entries: tuple["_RouteEntry", ...]) -> None:
        """Store pre-sorted route entries.

        Args:
            entries: Compiled entries, most specific first.
        """
        self._entries = entries

    @classmethod
    def from_app(cls, app: Vertebra, *, resolve_lazy: LazyMountResolver | None = None) -> "WebSocketRouter":
        """Collect, check, and compile the servable WebSocket routes under ``app``.

        Args:
            app: Root application.
            resolve_lazy: Returns the resolved target of a lazy mount, given the parent
                application, the prefix as declared in ``parent.mounts``, and the target
                spec string, or ``None`` when the target is not resolved. Without it, lazy
                mounts are skipped.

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
        for root_path, owner, ws_middlewares in _walk_apps(app, "", resolve_lazy, app.websocket_middleware):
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
                wrapper = owner._websocket_handlers[route_id]
                try:
                    spec = compile_handler_spec(wrapper)
                except Exception as exc:
                    msg = f"WebSocket route {full_path!r} failed to compile: {exc}"
                    raise ImproperConfigurationError(msg) from exc
                bound_route = cast("Route", cast("Any", wrapper).__vertebra_bound_route__)
                plugin = next((p for p in owner.plugins if isinstance(p, SecurityPlugin)), None)
                entries.append(
                    _RouteEntry(
                        app=owner,
                        segments=(*_split_path(root_path), *bound_route.segments),
                        route=bound_route,
                        options=cast("WebSocketRouteOptions", bound_route.websocket),
                        spec=spec,
                        root_path=root_path,
                        full_path=full_path,
                        security_plugin=plugin,
                        security_plan=plugin._runtime_plan(owner, route_id) if plugin is not None else None,
                        ws_middlewares=ws_middlewares,
                    )
                )
        entries.sort(key=lambda entry: (-entry.static_count, -len(entry.segments)))
        return cls(tuple(entries))

    def __bool__(self) -> bool:
        """Return whether the router holds any route."""
        return bool(self._entries)

    def match(self, path: str) -> WebSocketRouteMatch | None:
        """Return the most specific route matching ``path``.

        A typed path parameter that does not convert is not a match.

        Args:
            path: Decoded request path.

        Returns:
            The match, or ``None``.
        """
        parts = _split_path(path)
        for entry in self._entries:
            params = entry.match(parts)
            if params is None:
                continue
            stripped = path[len(entry.root_path) :] if entry.root_path else path
            return WebSocketRouteMatch(entry, stripped or "/", *params)
        return None


class WebSocketRouteApp:
    """ASGI WebSocket application that runs one matched native route handler.

    It reads `websocket.connect`, builds the handshake `Request`, runs the admission
    checks, then invokes the compiled handler with a `WebSocket` stored on the request.
    Guards and dependencies run inside the invoker, so generator dependencies stay open
    until the connection ends. `HTTPException` and `WebSocketException` map to an HTTP
    denial or a close code; other exceptions propagate to the caller.
    """

    __slots__ = ("_app", "_match")

    def __init__(self, match: WebSocketRouteMatch) -> None:
        """Bind the adapter to a matched route.

        Args:
            match: Route match from `WebSocketRouter.match`.
        """
        self._match = match
        ws_middlewares = match.entry.ws_middlewares
        self._app = (
            wrap_websocket_app(ws_middlewares, self._handle_connection) if ws_middlewares else self._handle_connection
        )

    async def __call__(self, scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None:
        """Serve one ASGI WebSocket session, running any configured WebSocket middleware."""
        await self._app(scope, receive, send)

    async def _handle_connection(self, scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None:
        """Run admission checks and invoke the native WebSocket handler."""
        message = await receive()
        if message.get("type") != "websocket.connect":
            return
        match = self._match
        entry = match.entry
        options = entry.options
        request = self._build_request(scope)
        if not await self._admit(scope, send, request):
            return
        security = options.ws_security
        socket = WebSocket(
            scope,
            receive,
            send,
            request=request,
            path_params=match.path_params,
            subprotocol_preference=options.subprotocols,
            connect_token_parameter=(
                security.connect_token_query_parameter if security is not None else _DEFAULT_CONNECT_TOKEN_PARAMETER
            ),
            authorization=request.state.get(WEBSOCKET_AUTHORIZATION_STATE_KEY),
            type_encoders=entry.route.type_encoders,
        )
        request.state[WEBSOCKET_STATE_KEY] = socket
        try:
            result = entry.spec.invoker(request)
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
        request = Request.from_parts(
            "GET",
            f"{path}?{query}" if query else path,
            headers=[(bytes(name), bytes(value)) for name, value in scope.get("headers") or ()],
            handler_id=handler_id(WEBSOCKET_METHOD, match.entry.route.path),
            tls=scope.get("scheme") == "wss",
            path_params=match.raw_path_params,
            app=match.entry.app,
            client=(str(client[0]), int(client[1])) if client else None,
        )
        scope_state = scope.get("state")
        if isinstance(scope_state, Mapping) and scope_state:
            for key, value in scope_state.items():
                if key not in _EXCLUDED_WS_STATE_KEYS:
                    request.state[key] = value
        return request

    async def _admit(self, scope: Mapping[str, Any], send: AsgiSend, request: Request) -> bool:
        entry = self._match.entry
        options = entry.options
        security = options.ws_security
        if security is None:
            if _origin_allowed(scope, request, options):
                return True
            await self._deny(scope, send, _STATUS_FORBIDDEN, None, _CLOSE_FORBIDDEN)
            return False
        plan = entry.security_plan
        handshake = await extract_websocket_handshake(
            scope.get("headers") or (),
            bytes(scope.get("query_string") or b""),
            security,
            route_name=entry.full_path,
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
        plugin = entry.security_plugin
        if plugin is not None:
            try:
                context = await plugin._resolve_connect_token_context(context, request)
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
        "options",
        "root_path",
        "route",
        "security_plan",
        "security_plugin",
        "segments",
        "spec",
        "static_count",
        "ws_middlewares",
    )

    def __init__(
        self,
        *,
        app: Vertebra,
        segments: tuple[str | ParamSpec, ...],
        route: Route,
        options: WebSocketRouteOptions,
        spec: HandlerSpec,
        root_path: str,
        full_path: str,
        security_plugin: SecurityPlugin | None,
        security_plan: SecurityRuntimePlan | None,
        ws_middlewares: tuple[Any, ...] = (),
    ) -> None:
        self.app = app
        self.segments = segments
        self.route = route
        self.options = options
        self.spec = spec
        self.root_path = root_path
        self.full_path = full_path
        self.security_plugin = security_plugin
        self.security_plan = security_plan
        self.static_count = sum(1 for segment in segments if isinstance(segment, str))
        self.ws_middlewares = ws_middlewares

    def match(self, parts: list[str]) -> tuple[dict[str, str], dict[str, Any]] | None:
        """Return the raw and converted path parameters when ``parts`` fits the template, else ``None``."""
        raw: dict[str, str] = {}
        typed: dict[str, Any] = {}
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
                raw[segment.name] = typed[segment.name] = remainder
                return raw, typed
            if index >= count:
                return None
            value = parts[index]
            try:
                typed[segment.name] = _coerce_param(segment.param_type, value)
            except ValueError:
                return None
            raw[segment.name] = value
            index += 1
        return (raw, typed) if index == count else None


def _walk_apps(
    app: Vertebra,
    root_path: str,
    resolve_lazy: LazyMountResolver | None,
    ws_middlewares: tuple[Any, ...] = (),
) -> Iterator[tuple[str, Vertebra, tuple[Any, ...]]]:
    yield root_path, app, ws_middlewares
    for index, (prefix, declared, _protocol) in enumerate(app.mounts):
        target = declared
        if isinstance(declared, str):
            target = resolve_lazy(app, prefix, declared) if resolve_lazy is not None else None
        if isinstance(target, Vertebra):
            opts = app.mount_options_at(index)
            base_ws = ws_middlewares if opts.inherit_websocket_middleware else ()
            child_ws = (*base_ws, *opts.websocket_middleware, *target.websocket_middleware)
            joined = _join_prefix(root_path, prefix)
            yield from _walk_apps(target, "" if joined == "/" else joined, resolve_lazy, child_ws)


def wrap_websocket_app(middlewares: Any, app: Any) -> Any:
    """Wrap an ASGI WebSocket callable with ``middlewares`` outer-to-inner."""
    if not middlewares:
        return app
    wrapped = app
    for mw in reversed(middlewares):
        wrapped = _apply_ws_middleware(mw, wrapped)
    return wrapped


def _apply_ws_middleware(middleware: Any, next_app: Any) -> Any:
    """Wrap ``next_app`` in a single ASGI factory, 4-arg ASGI middleware, or 2-arg handshake middleware."""
    if inspect.isclass(middleware):
        cls_factory: Any = middleware
        return cls_factory(next_app)
    arity = _positional_arity(middleware)
    if arity == 4:

        async def _asgi_step(scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None:
            result = middleware(scope, receive, send, next_app)
            if inspect.isawaitable(result):
                await result

        return _asgi_step
    if arity == 2:
        return _wrap_handshake_middleware(middleware, next_app)
    return middleware(next_app)


def _positional_arity(fn: Any) -> int:
    """Return the count of required positional parameters on ``fn``."""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return 1
    return sum(
        1
        for param in sig.parameters.values()
        if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        and param.default is inspect.Parameter.empty
    )


def _wrap_handshake_middleware(middleware: Any, next_app: Any) -> Any:
    """Adapt a 2-arg ``(request, call_next)`` middleware to wrap an ASGI WebSocket handshake."""

    async def _handshake_wrapper(scope: dict[str, Any], receive: AsgiReceive, send: AsgiSend) -> None:
        path = f"{scope.get('root_path') or ''}{scope.get('path') or '/'}"
        query = bytes(scope.get("query_string") or b"").decode("latin-1")
        client = scope.get("client")
        request = Request.from_parts(
            "GET",
            f"{path}?{query}" if query else path,
            headers=[(bytes(name), bytes(value)) for name, value in scope.get("headers") or ()],
            tls=scope.get("scheme") == "wss",
            path_params=scope.get("path_params") or None,
            client=(str(client[0]), int(client[1])) if client else None,
        )
        scope_state = scope.get("state")
        if isinstance(scope_state, Mapping) and scope_state:
            for key, value in scope_state.items():
                if key not in _EXCLUDED_WS_STATE_KEYS:
                    request.state[key] = value
        called_next = False

        async def _call_next(req: Request | None = None) -> Response:
            nonlocal called_next
            effective_req = request if req is None else req
            called_next = True
            if effective_req.state:
                target_state = scope.setdefault("state", {})
                if isinstance(target_state, dict):
                    for key, value in effective_req.state.items():
                        if key not in _EXCLUDED_WS_STATE_KEYS:
                            target_state[key] = value
            return Response(101, b"", None, effective_req.request_id)

        result = middleware(request, _call_next)
        if inspect.isawaitable(result):
            result = await result
        if not called_next:
            status = int(getattr(result, "status", _STATUS_FORBIDDEN))
            raw_hdrs = [
                (
                    k if isinstance(k, bytes) else str(k).encode("latin-1"),
                    v if isinstance(v, bytes) else str(v).encode("latin-1"),
                )
                for k, v in getattr(result, "headers", ())
            ]
            body = bytes(getattr(result, "body", b""))
            if _HTTP_RESPONSE_EXTENSION in (scope.get("extensions") or {}):
                await send({"type": "websocket.http.response.start", "status": status, "headers": raw_hdrs})
                await send({"type": "websocket.http.response.body", "body": body, "more_body": False})
            else:
                await send({"type": "websocket.close", "code": _close_code_for_status(status), "reason": ""})
            return

        extra_headers: list[tuple[bytes, bytes]] = []
        if isinstance(result, Response):
            extra_headers = [(k, v) for k, v in result.headers]
        if not extra_headers:
            await next_app(scope, receive, send)
            return

        async def _wrapped_send(message: dict[str, Any]) -> None:
            if message.get("type") in {"websocket.accept", "websocket.http.response.start"}:
                existing = list(message.get("headers") or ())
                message = {**message, "headers": [*existing, *extra_headers]}
            await send(message)

        await next_app(scope, receive, _wrapped_send)

    return _handshake_wrapper


async def _accept_and_close(send: AsgiSend, code: int, reason: str) -> None:
    """Complete the upgrade and close at once, so a browser client can read ``code``."""
    await send({"type": "websocket.accept", "headers": []})
    await send({"type": "websocket.close", "code": code, "reason": _truncate_close_reason(reason)})


def _close_code_for_status(status: int) -> int:
    if status == 401:
        return _CLOSE_UNAUTHENTICATED
    if status == _STATUS_FORBIDDEN:
        return _CLOSE_FORBIDDEN
    return _CLOSE_POLICY if status < 500 else _CLOSE_INTERNAL


def _origin_allowed(scope: Mapping[str, Any], request: Request, options: WebSocketRouteOptions) -> bool:
    """Apply the native route Origin policy to a handshake without ``ws_security``.

    A missing ``Origin`` passes and repeated ``Origin`` headers fail. With
    ``allowed_origins`` the origin must equal one entry exactly; otherwise its host and
    port must match the ``Host`` header, with default ports dropped on both sides. The
    ingress applies trusted proxy headers to ``Host`` and the scope scheme before the
    upgrade reaches the worker, so forwarded headers are not read here.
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
    host = request.headers.get("host")
    if origin_authority is None or host is None:
        return False
    host_parts = _split_host_and_port(host)
    if host_parts is None:
        return False
    host_name, host_port = host_parts
    scheme = _SCHEME_FOR_WEBSOCKET.get(str(scope.get("scheme") or "ws"), "http")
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
