"""Shared WSGI/ASGI fastpath dispatcher skeleton for Flask and Django extensions."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Protocol, cast

from vertebra._vertebra import Request, Response
from vertebra.server._fastpath import (
    extract_scope_body_fast,
    resolve_relative_path,
    wrap_asgi_fastpath,
)
from vertebra.server._fastpath_core import CompiledRouteBase, resolve_wsgi_relative_path

if TYPE_CHECKING:
    from vertebra._vertebra import WsgiEnviron

__all__ = (
    "CompiledRouterProtocol",
    "RouteCompilerProtocol",
    "WsgiFastPathBase",
    "http_status_line",
)


def http_status_line(status: int) -> str:
    """Format an HTTP status line using ``http.HTTPStatus`` reason phrases with safe fallbacks."""
    try:
        phrase = HTTPStatus(status).phrase
    except ValueError:
        phrase = "OK" if status < 400 else "ERROR"
    return f"{status} {phrase}"


class CompiledRouterProtocol(Protocol):
    """Structural router contract supporting ``match_route(method, path)``."""

    def match_route(self, method: str, path: str) -> tuple[int, dict[str, str]] | None:
        """Match ``(method, path)`` and return ``(handler_id, path_params)`` or ``None``."""
        ...


class RouteCompilerProtocol(Protocol):
    """Structural route-compiler contract exposing a compiled router."""

    @property
    def router(self) -> CompiledRouterProtocol:
        """Compiled router instance."""
        ...


class WsgiFastPathBase[CompilerT: RouteCompilerProtocol, RouteT: CompiledRouteBase]:
    """Shared WSGI/ASGI fastpath route-table and wrapper skeleton for WSGI host extensions."""

    __slots__ = ("_compiler", "_mount_prefix", "_routes", "_wsgi_fallback")

    def __init__(
        self,
        compiler: CompilerT,
        *,
        mount_prefix: str = "",
        wsgi_fallback: Callable[..., Any] | None = None,
    ) -> None:
        self._compiler: CompilerT = compiler
        self._mount_prefix: str = mount_prefix
        self._routes: dict[int, RouteT] = self._compile_routes(compiler)
        fallback = wsgi_fallback if wsgi_fallback is not None else self._resolve_wsgi_fallback(compiler)
        self._wsgi_fallback: Callable[..., Any] | None = fallback if callable(fallback) else None

    @property
    def routes(self) -> dict[int, RouteT]:
        """Mapping from ``handler_id`` to compiled route descriptor."""
        return self._routes

    def match(self, method: str, path: str) -> tuple[RouteT, dict[str, str]] | None:
        """Match ``(method, path)`` in the compiled router and return ``(route, params)``."""
        matched = self._compiler.router.match_route(method, path)
        if matched is None:
            return None
        handler_id, params = matched
        route = self._routes.get(handler_id)
        if route is None:
            return None
        return route, params

    def dispatch(self, request: Request) -> Response | None:
        """Dispatch ``request`` directly if it matches an opt-in fastpath route."""
        matched = self.match(request.method, request.path)
        if matched is None:
            return None
        compiled, params = matched
        if not self._is_route_eligible(compiled):
            return None
        dispatched = self._dispatch_view(compiled, request, params, allow_async=False)
        return dispatched if isinstance(dispatched, Response) else None

    async def dispatch_async(
        self,
        scope: Any,
        receive: Any,
        send: Any,
        *,
        body: bytes | None = None,
    ) -> tuple[int, list[tuple[bytes, bytes]], bytes] | None:
        """Dispatch an ASGI request directly through an opt-in sync or async host view."""
        _ = send
        scope_type = scope.get("type", "http")
        if scope_type != "http":
            return None
        method = str(scope.get("method", "GET")).upper()
        path = resolve_relative_path(scope, self._mount_prefix)
        matched = self.match(method, path)
        if matched is None:
            return None
        compiled, params = matched
        if not self._is_route_eligible(compiled):
            return None
        raw_body = await extract_scope_body_fast(scope, receive, body, method=method)
        raw_qs = scope.get("query_string", b"")
        if raw_qs:
            qs_text = (
                bytes(raw_qs).decode("latin-1") if isinstance(raw_qs, (bytes, bytearray, memoryview)) else str(raw_qs)
            )
            full_path = f"{path}?{qs_text}"
        else:
            full_path = path
        raw_headers = scope.get("headers", ())
        req_headers = [
            (
                bytes(k) if isinstance(k, (bytes, bytearray, memoryview)) else str(k).encode("latin-1"),
                bytes(v) if isinstance(v, (bytes, bytearray, memoryview)) else str(v).encode("latin-1"),
            )
            for k, v in (raw_headers or ())
        ]
        scheme = str(scope.get("scheme", "http")).lower()
        req_obj = Request.from_parts(
            method=method,
            path=full_path,
            body=raw_body,
            headers=req_headers,
            tls=scheme == "https",
            path_params=params,
        )
        dispatched = self._dispatch_view(compiled, req_obj, params, allow_async=True)
        if dispatched is None:
            return None
        resp = dispatched if isinstance(dispatched, Response) else await dispatched
        if resp is None:
            return None
        encoded_headers = [
            (
                k if isinstance(k, bytes) else str(k).encode("latin-1"),
                v if isinstance(v, bytes) else str(v).encode("latin-1"),
            )
            for k, v in resp.headers
        ]
        return int(resp.status), encoded_headers, bytes(resp.body)

    def dispatch_wsgi(
        self,
        environ: WsgiEnviron | dict[str, Any],
        start_response: Callable[..., Any],
    ) -> list[bytes] | None:
        """Attempt zero-copy fastpath dispatch for a PEP 3333 WSGI call."""
        method = str(environ.get("REQUEST_METHOD", "GET"))
        raw_path = resolve_wsgi_relative_path(environ, self._mount_prefix)
        matched = self.match(method, raw_path)
        if matched is None:
            return None
        compiled, params = matched
        if not self._is_route_eligible(compiled):
            return None
        dispatched = self._dispatch_view(compiled, environ, params, allow_async=False)
        if not isinstance(dispatched, Response):
            return None
        raw_send = getattr(start_response, "send_raw_response", None)
        if callable(raw_send):
            return cast("list[bytes]", raw_send(int(dispatched.status), dispatched.headers, bytes(dispatched.body)))
        status_line = http_status_line(int(dispatched.status))
        hdrs = [
            (
                k.decode("latin-1") if isinstance(k, bytes) else str(k),
                v.decode("latin-1") if isinstance(v, bytes) else str(v),
            )
            for k, v in dispatched.headers
        ]
        start_response(status_line, hdrs)
        return [bytes(dispatched.body)]

    def wrap_wsgi(self, wsgi_app: Callable[..., Any] | None = None) -> Callable[..., Any]:
        """Wrap a WSGI callable so eligible routes execute via the zero-copy fastpath."""
        resolved = wsgi_app if wsgi_app is not None else self._wsgi_fallback
        target = resolved if callable(resolved) else None

        def _wrapped_wsgi(environ: WsgiEnviron | dict[str, Any], start_response: Callable[..., Any]) -> Any:
            chunks = self.dispatch_wsgi(environ, start_response)
            if chunks is not None:
                return chunks
            if target is not None:
                return target(environ, start_response)
            start_response("404 Not Found", [("content-type", "text/plain")])
            return [b"Not Found"]

        dyn_wsgi = cast("Any", _wrapped_wsgi)
        dyn_wsgi.__vertebra_fastpath__ = self
        dyn_wsgi.__vertebra_fastpath_attached__ = True
        return _wrapped_wsgi

    def wrap_asgi(self, fallback_app: Callable[..., Any] | None = None) -> Callable[..., Any]:
        """Wrap an ASGI callable so eligible sync and async views execute via the fastpath."""
        return wrap_asgi_fastpath(self, fallback_app or _default_asgi_fallback)

    def _compile_routes(self, compiler: CompilerT) -> dict[int, RouteT]:
        """Compile routes from ``compiler`` into a handler-ID lookup mapping."""
        _ = compiler
        msg = f"{type(self).__name__} must implement _compile_routes()"
        raise NotImplementedError(msg)

    def _is_route_eligible(self, compiled: RouteT) -> bool:
        """Return whether ``compiled`` is opted into fastpath execution."""
        _ = compiled
        return True

    def _dispatch_view(
        self,
        compiled: RouteT,
        request_or_environ: Request | WsgiEnviron | dict[str, Any],
        path_params: dict[str, str],
        *,
        allow_async: bool = False,
    ) -> Response | Awaitable[Response | None] | None:
        """Execute ``compiled`` for a matched WSGI/native or ASGI request."""
        _ = (compiled, request_or_environ, path_params, allow_async)
        msg = f"{type(self).__name__} must implement _dispatch_view()"
        raise NotImplementedError(msg)

    def _resolve_wsgi_fallback(self, compiler: CompilerT) -> Callable[..., Any] | None:
        """Resolve an optional default WSGI fallback callable once during initialization."""
        _ = compiler
        return None


async def _default_asgi_fallback(_scope: Any, _receive: Any, send: Any) -> None:
    """Emit a plain-text 404 response when no ASGI fallback application is supplied."""
    await send({"type": "http.response.start", "status": 404, "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"Not Found", "more_body": False})
