"""Native WebSocket route matching and the ASGI adapter that runs WebSocket handlers."""

import inspect
from collections.abc import Awaitable, Callable, Iterator, Mapping
from typing import Any, Final, cast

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


class NativeWebSocketRouter:
    """Matches request paths to the native WebSocket routes of an application tree.

    Construction collects every servable ``WEBSOCKET`` route of the application and of
    ``Vertebra`` applications mounted under it, checks them for conflicts, and compiles
    each handler, so configuration errors surface before any connection arrives.
    """

    __slots__ = ("_entries",)

    def __init__(self, entries: tuple["_RouteEntry", ...]) -> None:
        """Store pre-sorted route entries.

        Args:
            entries: Compiled entries, most specific first.
        """
        self._entries = entries

    @classmethod
    def from_app(cls, app: Vertebra) -> "NativeWebSocketRouter":
        """Collect, check, and compile the servable WebSocket routes under ``app``.

        Args:
            app: Root application.

        Returns:
            Router over every servable route.

        Raises:
            ImproperConfigurationError: Two applications register the same full path, a
                route sits under a LiveState prefix that the ingress serves, or a handler
                fails to compile.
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
                wrapper = owner.websocket_handlers[handler_id(WEBSOCKET_METHOD, route.path)]
                try:
                    spec = compile_handler_spec(wrapper)
                except Exception as exc:
                    msg = f"WebSocket route {full_path!r} failed to compile: {exc}"
                    raise ImproperConfigurationError(msg) from exc
                bound_route = cast("Route", cast("Any", wrapper).__vertebra_bound_route__)
                segments = tuple(_parse_full_segments(root_path, bound_route))
                entries.append(_RouteEntry(segments, bound_route, owner, spec, root_path))
        entries.sort(key=lambda entry: (-entry.static_count, -len(entry.segments)))
        return cls(tuple(entries))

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
            )
        return None


class _RouteEntry:
    """One compiled route with its full-path segments."""

    __slots__ = ("app", "root_path", "route", "segments", "spec", "static_count")

    def __init__(
        self,
        segments: tuple[str | ParamSpec, ...],
        route: Route,
        app: Vertebra,
        spec: HandlerSpec,
        root_path: str,
    ) -> None:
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


def _close_code_for_status(status: int) -> int:
    if status == 401:
        return _CLOSE_UNAUTHENTICATED
    if status == _STATUS_FORBIDDEN:
        return _CLOSE_FORBIDDEN
    return _CLOSE_POLICY if status < 500 else _CLOSE_INTERNAL
