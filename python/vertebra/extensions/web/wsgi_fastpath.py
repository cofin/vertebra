"""Shared WSGI/ASGI fastpath dispatcher skeleton for Flask and Django extensions."""

from collections.abc import Awaitable, Callable, Iterable, Mapping
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Protocol, cast

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.server.routing.compiled import CompiledRouteBase, resolve_wsgi_relative_path
from vertebra.server.routing.direct import (
    DEFAULT_MAX_BODY_SIZE,
    PayloadTooLargeError,
    extract_scope_body_fast,
    resolve_relative_path,
    wrap_asgi_fastpath,
)
from vertebra.utils.serializers import decode_json, get_default_json_serializer
from vertebra.utils.serializers.pydantic import get_pydantic_type_adapter, get_pydantic_validator

if TYPE_CHECKING:
    from vertebra._vertebra import WsgiEnviron

__all__ = (
    "CompiledRouterProtocol",
    "InvalidRequestBodyError",
    "RouteCompilerProtocol",
    "WsgiDirectRouteBase",
    "WsgiStreamResponse",
    "decode_typed_json_body",
    "http_status_line",
    "read_bounded_wsgi_input",
)


class InvalidRequestBodyError(ValueError):
    """Raised when a plain WSGI request body carries an invalid ``CONTENT_LENGTH``."""


class WsgiStreamResponse(msgspec.Struct, frozen=True):
    """Streaming WSGI response returned after a view has already executed."""

    status: int
    headers: list[tuple[str, str]]
    chunks: Iterable[Any]


def read_bounded_wsgi_input(
    wsgi_inp: Any,
    environ: Mapping[str, Any],
    *,
    max_bytes: int = DEFAULT_MAX_BODY_SIZE,
) -> bytes:
    """Read a plain ``wsgi.input`` stream bounded by ``CONTENT_LENGTH`` and ``max_bytes``."""
    raw_len = environ.get("CONTENT_LENGTH")
    if raw_len not in (None, ""):
        try:
            content_length = int(str(raw_len).strip())
        except ValueError as exc:
            raise InvalidRequestBodyError from exc
        if content_length < 0:
            raise InvalidRequestBodyError
        if content_length > max_bytes:
            raise PayloadTooLargeError(max_bytes)
        raw = wsgi_inp.read(content_length)
        return _ensure_utf8_bytes(raw)
    data = _ensure_utf8_bytes(wsgi_inp.read(max_bytes + 1))
    if len(data) > max_bytes:
        raise PayloadTooLargeError(max_bytes)
    return data


def decode_typed_json_body(
    raw: bytes,
    body_type: Any,
    *,
    is_pydantic: bool,
    is_msgspec: bool,
) -> Any:
    """Decode raw JSON bytes for Pydantic, msgspec, or untyped WSGI request bodies."""
    if is_pydantic and body_type is not None:
        validator = get_pydantic_validator(body_type)
        if validator is not None:
            validate_json = getattr(validator, "validate_json", None)
            if callable(validate_json):
                return validate_json(raw)
        return get_pydantic_type_adapter(body_type).validate_json(raw)
    if is_msgspec and body_type is not None and body_type is not Any:
        return get_default_json_serializer().get_decoder(body_type)(raw)
    return decode_json(raw)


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


class WsgiDirectRouteBase[CompilerT: RouteCompilerProtocol, RouteT: CompiledRouteBase]:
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
        matched = self.match(request.method, request.raw_path.decode("latin-1"))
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
            if type(raw_qs) is bytes:
                qs_text = raw_qs.decode("latin-1")
            elif isinstance(raw_qs, (bytearray, memoryview)):
                qs_text = bytes(raw_qs).decode("latin-1")
            else:
                qs_text = str(raw_qs)
            full_path = f"{path}?{qs_text}"
        else:
            full_path = path
        raw_headers = scope.get("headers") or ()
        req_headers = [
            (
                k if type(k) is bytes else _ensure_bytes(k),
                v if type(v) is bytes else _ensure_bytes(v),
            )
            for k, v in raw_headers
        ]
        scheme = str(scope.get("scheme", "http")).lower()
        request_input: Request | dict[str, Any]
        if self._requires_request_object(compiled):
            request_input = Request.from_parts(
                method=method,
                path=full_path,
                body=raw_body,
                headers=req_headers,
                tls=scheme == "https",
                path_params=params,
            )
        else:
            request_input = {
                "method": method,
                "path": full_path,
                "headers": req_headers,
                "body": raw_body,
                "scheme": scheme,
            }
        dispatched = self._dispatch_view(compiled, request_input, params, allow_async=True)
        if dispatched is None:
            return None
        resp = dispatched if isinstance(dispatched, Response | WsgiStreamResponse) else await dispatched
        if resp is None:
            return None
        if isinstance(resp, WsgiStreamResponse):
            byte_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in resp.headers]
            if callable(send):
                send_fn = cast("Callable[[dict[str, Any]], Awaitable[Any]]", send)
                await send_fn({"type": "http.response.start", "status": int(resp.status), "headers": byte_headers})
                close_fn = getattr(resp.chunks, "close", None)
                try:
                    for chunk in resp.chunks:
                        chunk_bytes = _ensure_utf8_bytes(chunk)
                        if chunk_bytes:
                            await send_fn({"type": "http.response.body", "body": chunk_bytes, "more_body": True})
                    await send_fn({"type": "http.response.body", "body": b"", "more_body": False})
                finally:
                    if callable(close_fn):
                        close_fn()
                return None
            return int(resp.status), byte_headers, _collect_stream_bytes(resp.chunks)
        resp_headers = resp.headers
        headers_list = resp_headers if type(resp_headers) is list else list(resp_headers)
        resp_body = resp.body
        body_bytes = resp_body if type(resp_body) is bytes else bytes(resp_body)
        return int(resp.status), headers_list, body_bytes

    def dispatch_wsgi(
        self,
        environ: "WsgiEnviron | dict[str, Any]",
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
        if isinstance(dispatched, WsgiStreamResponse):
            start_response(http_status_line(int(dispatched.status)), dispatched.headers)
            return cast("list[bytes]", dispatched.chunks)
        if not isinstance(dispatched, Response):
            return None
        resp_body = dispatched.body
        body_bytes = resp_body if type(resp_body) is bytes else bytes(resp_body)
        raw_send = getattr(start_response, "send_raw_response", None)
        if callable(raw_send):
            return cast("list[bytes]", raw_send(int(dispatched.status), dispatched.headers, body_bytes))
        status_line = http_status_line(int(dispatched.status))
        hdrs = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in dispatched.headers]
        start_response(status_line, hdrs)
        return [body_bytes]

    def wrap_wsgi(self, wsgi_app: Callable[..., Any] | None = None) -> Callable[..., Any]:
        """Wrap a WSGI callable so eligible routes execute via the zero-copy fastpath."""
        resolved = wsgi_app if wsgi_app is not None else self._wsgi_fallback
        target = resolved if callable(resolved) else None

        def _wrapped_wsgi(environ: "WsgiEnviron | dict[str, Any]", start_response: Callable[..., Any]) -> Any:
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

    def _requires_request_object(self, compiled: RouteT) -> bool:
        """Return whether ``dispatch_async`` must allocate a native ``Request`` for ``compiled``."""
        _ = compiled
        return True

    def _dispatch_view(
        self,
        compiled: RouteT,
        request_or_environ: "Request | WsgiEnviron | dict[str, Any]",
        path_params: dict[str, str],
        *,
        allow_async: bool = False,
    ) -> Response | WsgiStreamResponse | Awaitable[Response | WsgiStreamResponse | None] | None:
        """Execute ``compiled`` for a matched WSGI/native or ASGI request."""
        _ = (compiled, request_or_environ, path_params, allow_async)
        msg = f"{type(self).__name__} must implement _dispatch_view()"
        raise NotImplementedError(msg)

    def _resolve_wsgi_fallback(self, compiler: CompilerT) -> Callable[..., Any] | None:
        """Resolve an optional default WSGI fallback callable once during initialization."""
        _ = compiler
        return None


def _ensure_bytes(value: Any) -> bytes:
    """Convert a header or payload value into ``bytes`` without copying exact ``bytes`` objects."""
    if type(value) is bytes:
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return str(value).encode("latin-1")


def _ensure_utf8_bytes(value: Any) -> bytes:
    """Convert a body chunk into ``bytes``, encoding text values as UTF-8."""
    if type(value) is bytes:
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return str(value).encode("utf-8")


def _collect_stream_bytes(chunks: Iterable[Any]) -> bytes:
    """Buffer a synchronous chunk iterable into ``bytes`` and close it when supported."""
    close_fn = getattr(chunks, "close", None)
    try:
        return b"".join(_ensure_utf8_bytes(chunk) for chunk in chunks)
    finally:
        if callable(close_fn):
            close_fn()


async def _default_asgi_fallback(_scope: Any, _receive: Any, send: Any) -> None:
    """Emit a plain-text 404 response when no ASGI fallback application is supplied."""
    await send({"type": "http.response.start", "status": 404, "headers": [(b"content-type", b"text/plain")]})
    await send({"type": "http.response.body", "body": b"Not Found", "more_body": False})
