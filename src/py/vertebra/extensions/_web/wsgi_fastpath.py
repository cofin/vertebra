"""Shared WSGI/ASGI fastpath dispatcher skeleton for Flask and Django extensions."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Protocol, cast

from vertebra.server._fastpath import wrap_asgi_fastpath
from vertebra.server._fastpath_core import CompiledRouteBase

if TYPE_CHECKING:
    from vertebra._vertebra import WsgiEnviron

__all__ = (
    "CompiledRouterProtocol",
    "RouteCompilerProtocol",
    "WsgiFastPathBase",
)


class CompiledRouterProtocol(Protocol):
    """Structural router contract supporting ``match_route(method, path)``."""

    def match_route(self, method: str, path: str) -> tuple[int, dict[str, str]] | None:
        """Match ``(method, path)`` and return ``(handler_id, path_params)`` or ``None``."""
        ...


class RouteCompilerProtocol(Protocol):
    """Structural route-compiler contract exposing a compiled router."""

    @property
    def router(self) -> CompiledRouterProtocol:
        """Return the compiled router instance."""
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
        """Return mapping from ``handler_id`` to compiled route descriptor."""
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

    def dispatch_wsgi(
        self,
        environ: WsgiEnviron | dict[str, Any],
        start_response: Callable[..., Any],
    ) -> list[bytes] | None:
        """Attempt zero-copy fastpath dispatch for a PEP 3333 WSGI call."""
        _ = (environ, start_response)
        msg = f"{type(self).__name__} must implement dispatch_wsgi()"
        raise NotImplementedError(msg)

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

    def _resolve_wsgi_fallback(self, compiler: CompilerT) -> Callable[..., Any] | None:
        """Resolve an optional default WSGI fallback callable once during initialization."""
        _ = compiler
        return None


async def _default_asgi_fallback(_scope: Any, _receive: Any, send: Any) -> None:
    """Emit a plain-text 404 response when no ASGI fallback application is supplied."""
    await send({"type": "http.response.start", "status": 404, "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"Not Found", "more_body": False})
