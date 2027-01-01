"""Zero-copy C-API fastpath dispatcher for opt-in Flask view functions."""

import inspect
import io
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Self, cast, get_type_hints

import msgspec

from vertebra._vertebra import Request, Response, WsgiEnviron, WsgiInput
from vertebra.extensions.flask.router import RouteCompiler
from vertebra.extensions.web.wsgi_fastpath import (
    InvalidRequestBodyError,
    WsgiDirectRouteBase,
    decode_typed_json_body,
    read_bounded_wsgi_input,
)
from vertebra.server.routing.compiled import CompiledRouteBase, coerce_path_param
from vertebra.server.routing.direct import (
    DEFAULT_MAX_BODY_SIZE,
    PayloadTooLargeError,
    serialize_fastpath_special_result,
)
from vertebra.utils.serializers import encode_json_bytes
from vertebra.utils.type_guards import (
    is_coroutine_callable,
    is_msgspec_struct_type,
    is_pydantic_model_type,
)

__all__ = (
    "CompiledRoute",
    "DirectRouteDispatcher",
    "compile_fastpath_routes",
    "dispatch_wsgi_direct",
    "vertebra_route",
)


class CompiledRoute(CompiledRouteBase, frozen=True, kw_only=True):
    """Pre-compiled Flask fastpath execution plan for a single view function."""

    endpoint: str
    """Flask endpoint name."""

    rule: str
    """Werkzeug URL rule string."""

    view_func: Callable[..., Any]
    """Underlying Flask view callable."""

    body_param_name: str | None = None
    """Optional request body parameter name."""

    body_type: Any = None
    """Target request body annotation or ``None``."""

    body_is_msgspec: bool = False
    """Whether ``body_type`` is a ``msgspec.Struct`` subclass."""

    body_is_pydantic: bool = False
    """Whether ``body_type`` is a Pydantic ``BaseModel`` subclass."""

    accepts_request: bool = False
    """Whether the view accepts a native ``Request`` handle."""

    is_fastpath_eligible: bool = False
    """Whether the view opted into direct fastpath dispatch via ``@vertebra_route``."""

    param_converters_map: Mapping[str, str] = msgspec.field(default_factory=dict)
    """Pre-built mapping from path parameter name to Werkzeug converter type."""


class DirectRouteDispatcher(WsgiDirectRouteBase[RouteCompiler, CompiledRoute]):
    """Fastpath route table and dispatcher for opt-in Flask applications."""

    __slots__ = ()

    @classmethod
    def from_app(cls, app: Any, *, mount_prefix: str = "") -> Self:
        """Construct a bound ``DirectRouteDispatcher`` directly from a Flask application."""
        return cls(RouteCompiler(app), mount_prefix=mount_prefix)

    def _compile_routes(self, compiler: RouteCompiler) -> dict[int, CompiledRoute]:
        """Compile all Flask routes registered in ``compiler``."""
        return compile_fastpath_routes(compiler)

    def _is_route_eligible(self, compiled: CompiledRoute) -> bool:
        """Return whether ``compiled`` is opted into Flask fastpath dispatch."""
        return _is_route_opted_in(compiled)

    def _requires_request_object(self, compiled: CompiledRoute) -> bool:
        """Allocate a native ``Request`` in ASGI dispatch only when the view needs ``request`` or body decoding."""
        return compiled.accepts_request or compiled.body_param_name is not None

    def _dispatch_view(
        self,
        compiled: CompiledRoute,
        request_or_environ: Request | WsgiEnviron | dict[str, Any],
        path_params: dict[str, str],
        *,
        allow_async: bool = False,
    ) -> Response | Awaitable[Response | None] | None:
        """Execute a compiled Flask view synchronously or within an ASGI event loop."""
        max_bytes = _resolve_max_body_bytes(self._compiler._app)
        if allow_async:
            return _dispatch_flask_async(compiled, request_or_environ, path_params, max_bytes=max_bytes)
        return _dispatch_wsgi_direct(compiled, request_or_environ, path_params, max_bytes=max_bytes)

    def _resolve_wsgi_fallback(self, compiler: RouteCompiler) -> Callable[..., Any] | None:
        """Resolve the bound Flask ``app.wsgi_app`` callable once during initialization."""
        fallback = getattr(compiler._app, "wsgi_app", None)
        return fallback if callable(fallback) else None


def vertebra_route(
    fn: Callable[..., Any] | None = None,
    *,
    status_code: int = 200,
) -> Any:
    """Mark a Flask view function as eligible for the zero-copy Vertebra fastpath.

    Args:
        fn: Flask view function.
        status_code: Default HTTP status code for successful responses.

    Returns:
        Decorated callable with ``__vertebra_fastpath__ = True``.
    """

    def _decorate(target: Callable[..., Any]) -> Callable[..., Any]:
        dyn = cast("Any", target)
        dyn.__vertebra_fastpath__ = True
        dyn.__vertebra_status_code__ = status_code
        return target

    if fn is not None:
        return _decorate(fn)
    return _decorate


def compile_fastpath_routes(compiler: RouteCompiler) -> dict[int, CompiledRoute]:
    """Compile all Flask routes registered in ``compiler`` into ``CompiledRoute`` descriptors."""
    compiled: dict[int, CompiledRoute] = {}
    for handler_id, entry in compiler.entries.items():
        compiled[handler_id] = _compile_single_view(
            handler_id=handler_id,
            endpoint=entry.endpoint,
            rule=entry.rule,
            view_func=entry.view_func,
            param_converters=entry.param_converters,
            is_fastpath_eligible=entry.is_fastpath_eligible,
        )
    return compiled


def dispatch_wsgi_direct(
    compiled: CompiledRoute,
    request_or_environ: Request | WsgiEnviron | dict[str, Any],
    path_params: dict[str, str],
) -> Response | None:
    """Execute a synchronous Flask view directly, returning ``None`` for async views or invalid path params."""
    return _dispatch_wsgi_direct(compiled, request_or_environ, path_params, max_bytes=DEFAULT_MAX_BODY_SIZE)


def _resolve_max_body_bytes(app: Any) -> int:
    """Resolve the maximum buffered WSGI body length from Flask ``MAX_CONTENT_LENGTH``."""
    config = getattr(app, "config", None)
    if isinstance(config, Mapping):
        configured = config.get("MAX_CONTENT_LENGTH")
        if isinstance(configured, int) and not isinstance(configured, bool) and configured > 0:
            return configured
    return DEFAULT_MAX_BODY_SIZE


def _body_error_response(status: int, detail: str, request_id: int) -> Response:
    """Build a JSON error ``Response`` for bounded WSGI body failures."""
    return Response(
        status=status,
        headers=[("content-type", "application/json")],
        body=encode_json_bytes({"detail": detail}),
        request_id=request_id,
    )


def _dispatch_wsgi_direct(
    compiled: CompiledRoute,
    request_or_environ: Request | WsgiEnviron | dict[str, Any],
    path_params: dict[str, str],
    *,
    max_bytes: int = DEFAULT_MAX_BODY_SIZE,
) -> Response | None:
    """Execute a synchronous Flask view with an explicit buffered body ceiling."""
    if compiled.is_async:
        return None
    request_id = int(getattr(request_or_environ, "request_id", 0))
    try:
        prepared = _prepare_flask_kwargs(compiled, request_or_environ, path_params, max_bytes=max_bytes)
    except PayloadTooLargeError:
        return _body_error_response(413, "Request body too large", request_id)
    except InvalidRequestBodyError:
        return _body_error_response(400, "Invalid request body", request_id)
    if prepared is None:
        return None
    request_id, kwargs = prepared
    result = compiled.view_func(**kwargs)
    return _serialize_flask_result(result, compiled.status_code, request_id)


def _is_route_opted_in(compiled: CompiledRoute) -> bool:
    return bool(getattr(compiled.view_func, "__vertebra_fastpath__", compiled.is_fastpath_eligible))


def _compile_single_view(
    handler_id: int,
    endpoint: str,
    rule: str,
    view_func: Callable[..., Any],
    param_converters: tuple[tuple[str, str], ...],
    *,
    is_fastpath_eligible: bool = False,
) -> CompiledRoute:
    """Inspect a Flask view function signature and type hints to build a ``CompiledRoute``."""
    is_async = is_coroutine_callable(view_func)
    status_code = int(getattr(view_func, "__vertebra_status_code__", 200))
    sig = inspect.signature(view_func)
    try:
        hints = get_type_hints(view_func)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        hints = {}

    path_param_names = {name for name, _ in param_converters}
    body_param_name: str | None = None
    body_type: Any = None
    body_is_msgspec = False
    body_is_pydantic = False
    accepts_request = False

    for param_name, param in sig.parameters.items():
        ann = hints.get(param_name, param.annotation)
        if param_name == "request" or ann is Request:
            accepts_request = True
            continue
        if param_name in path_param_names:
            continue
        if is_msgspec_struct_type(ann):
            body_param_name = param_name
            body_type = ann
            body_is_msgspec = True
        elif is_pydantic_model_type(ann):
            body_param_name = param_name
            body_type = ann
            body_is_pydantic = True
        elif param_name in {"body", "data", "payload"} and body_param_name is None:
            body_param_name = param_name
            body_type = None if ann is inspect.Parameter.empty else ann
            body_is_msgspec = True

    return CompiledRoute(
        handler_id=handler_id,
        endpoint=endpoint,
        rule=rule,
        view_func=view_func,
        is_async=is_async,
        status_code=status_code,
        param_converters=param_converters,
        body_param_name=body_param_name,
        body_type=body_type,
        body_is_msgspec=body_is_msgspec,
        body_is_pydantic=body_is_pydantic,
        accepts_request=accepts_request,
        is_fastpath_eligible=bool(getattr(view_func, "__vertebra_fastpath__", is_fastpath_eligible)),
        param_converters_map=dict(param_converters),
    )


def _serialize_flask_result(
    result: Any,
    default_status: int,
    request_id: int,
) -> Response:
    """Convert a Flask view return value directly into a Rust ``Response``."""
    if isinstance(result, Response):
        return result

    special = serialize_fastpath_special_result(result, default_status=default_status)
    if special is not None:
        sp_status, sp_headers, sp_body = special
        str_headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in sp_headers]
        return Response.from_buffer(sp_status, sp_body, str_headers, request_id)

    status = default_status
    headers: list[tuple[str, str]] = []
    payload = result

    if isinstance(result, tuple):
        if len(result) == 2:
            payload, second = result
            if isinstance(second, int):
                status = second
            elif isinstance(second, dict):
                headers = [(str(k).lower(), str(v)) for k, v in second.items()]
            elif isinstance(second, list):
                headers = [(str(k).lower(), str(v)) for k, v in second]
        elif len(result) == 3:
            payload, status_raw, headers_raw = result
            status = int(status_raw)
            if isinstance(headers_raw, dict):
                headers = [(str(k).lower(), str(v)) for k, v in headers_raw.items()]
            elif isinstance(headers_raw, list):
                headers = [(str(k).lower(), str(v)) for k, v in headers_raw]

    if hasattr(payload, "get_data") and hasattr(payload, "status_code") and hasattr(payload, "headers"):
        resp_status = int(payload.status_code)
        resp_headers = [(str(k).lower(), str(v)) for k, v in payload.headers.items()]
        resp_body = payload.get_data(as_text=False)
        return Response(status=resp_status, body=resp_body, headers=resp_headers, request_id=request_id)

    has_ct = any(k == "content-type" for k, _ in headers)
    if isinstance(payload, bytes):
        if not has_ct:
            headers.append(("content-type", "application/octet-stream"))
        return Response(status=status, body=payload, headers=headers, request_id=request_id)

    if isinstance(payload, str):
        if not has_ct:
            headers.append(("content-type", "text/html; charset=utf-8"))
        return Response(status=status, body=payload.encode("utf-8"), headers=headers, request_id=request_id)

    if is_pydantic_model_type(type(payload)):
        serializer = getattr(type(payload), "__pydantic_serializer__", None)
        if serializer is not None:
            body_bytes = serializer.to_json(payload)
            if not has_ct:
                headers.append(("content-type", "application/json"))
            return Response(status=status, body=body_bytes, headers=headers, request_id=request_id)

    body_bytes = encode_json_bytes(payload)
    if not has_ct:
        headers.append(("content-type", "application/json"))
    return Response(status=status, body=body_bytes, headers=headers, request_id=request_id)


def _decode_native_body(compiled: CompiledRoute, source: Request | WsgiInput) -> Any:
    if compiled.body_is_pydantic and compiled.body_type is not None:
        return source.decode_pydantic_json(compiled.body_type)
    return source.decode_msgspec(compiled.body_type)


def _read_plain_wsgi_body(environ: dict[str, Any], *, max_bytes: int = DEFAULT_MAX_BODY_SIZE) -> bytes:
    """Read a plain WSGI body bounded by ``CONTENT_LENGTH`` and ``max_bytes``."""
    wsgi_inp = environ.get("wsgi.input")
    if wsgi_inp is not None and hasattr(wsgi_inp, "read"):
        return read_bounded_wsgi_input(wsgi_inp, environ, max_bytes=max_bytes)
    raw_body = environ.get("body")
    if isinstance(raw_body, bytes):
        if len(raw_body) > max_bytes:
            raise PayloadTooLargeError(max_bytes)
        return raw_body
    return b""


def _extract_wsgi_request_headers(environ: Mapping[str, Any]) -> list[tuple[bytes, bytes]]:
    """Extract PEP 3333 WSGI request headers into lowercase latin-1 byte pairs."""
    headers: list[tuple[bytes, bytes]] = []
    for key, value in environ.items():
        if value is None:
            continue
        if key.startswith("HTTP_"):
            header_name = key[5:].replace("_", "-").lower().encode("latin-1")
            headers.append((header_name, str(value).encode("latin-1")))
        elif key == "CONTENT_TYPE" and value:
            headers.append((b"content-type", str(value).encode("latin-1")))
        elif key == "CONTENT_LENGTH" and value:
            headers.append((b"content-length", str(value).encode("latin-1")))
    return headers


def _build_request_from_plain_wsgi(
    environ: dict[str, Any],
    path_params: dict[str, str],
    *,
    max_bytes: int = DEFAULT_MAX_BODY_SIZE,
) -> tuple[Request, bytes] | None:
    """Build a ``Request`` from a plain WSGI dict without exhausting ``wsgi.input`` on failure or ``WsgiInput``."""
    try:
        method = str(environ.get("REQUEST_METHOD", environ.get("method", "GET"))).upper()
        path_info = str(environ.get("PATH_INFO", environ.get("path", "/")) or "/")
        qs = str(environ.get("QUERY_STRING", "") or "")
        full_path = f"{path_info}?{qs}" if qs and "?" not in path_info else path_info
        scheme = str(environ.get("wsgi.url_scheme", environ.get("scheme", "http"))).lower()
        raw_headers = environ.get("headers")
        req_headers = (
            list(raw_headers)
            if isinstance(raw_headers, (list, tuple)) and "REQUEST_METHOD" not in environ
            else _extract_wsgi_request_headers(environ)
        )
    except (TypeError, ValueError):
        return None

    wsgi_inp = environ.get("wsgi.input")
    if isinstance(wsgi_inp, WsgiInput):
        with wsgi_inp.body_view as view:
            raw_body = view.tobytes()
        drained_stream = False
    else:
        drained_stream = wsgi_inp is not None and hasattr(wsgi_inp, "read")
        raw_body = _read_plain_wsgi_body(environ, max_bytes=max_bytes)

    try:
        built = Request.from_parts(
            method=method,
            path=full_path,
            body=raw_body,
            headers=req_headers,
            tls=scheme == "https",
            path_params=path_params,
        )
    except (TypeError, ValueError, RuntimeError):
        if drained_stream:
            environ["wsgi.input"] = io.BytesIO(raw_body)
        return None
    return built, raw_body


def _prepare_flask_kwargs(
    compiled: CompiledRoute,
    request_or_environ: Request | WsgiEnviron | dict[str, Any],
    path_params: dict[str, str],
    *,
    max_bytes: int = DEFAULT_MAX_BODY_SIZE,
) -> tuple[int, dict[str, Any]] | None:
    """Build keyword arguments for a compiled Flask view, returning ``None`` on invalid path params."""
    request_id = int(getattr(request_or_environ, "request_id", 0))
    kwargs: dict[str, Any] = {}
    if path_params:
        converter_map = compiled.param_converters_map or dict(compiled.param_converters)
        for k, v in path_params.items():
            try:
                kwargs[k] = coerce_path_param(v, converter_map.get(k, "string"))
            except (ValueError, TypeError):
                return None

    plain_body: bytes | None = None
    if compiled.accepts_request:
        if isinstance(request_or_environ, Request):
            kwargs["request"] = request_or_environ
        elif isinstance(request_or_environ, WsgiEnviron):
            kwargs["request"] = request_or_environ.request()
        else:
            built = _build_request_from_plain_wsgi(request_or_environ, path_params, max_bytes=max_bytes)
            if built is None:
                return None
            built_request, plain_body = built
            kwargs["request"] = built_request

    if compiled.body_param_name is not None:
        if isinstance(request_or_environ, Request):
            kwargs[compiled.body_param_name] = _decode_native_body(compiled, request_or_environ)
        elif isinstance(request_or_environ, WsgiEnviron):
            wsgi_inp = request_or_environ["wsgi.input"]
            source: Request | WsgiInput = wsgi_inp if isinstance(wsgi_inp, WsgiInput) else request_or_environ.request()
            kwargs[compiled.body_param_name] = _decode_native_body(compiled, source)
        else:
            wsgi_inp = request_or_environ.get("wsgi.input")
            if isinstance(wsgi_inp, WsgiInput):
                kwargs[compiled.body_param_name] = _decode_native_body(compiled, wsgi_inp)
            else:
                raw = (
                    plain_body
                    if plain_body is not None
                    else _read_plain_wsgi_body(request_or_environ, max_bytes=max_bytes)
                )
                if raw or wsgi_inp is not None:
                    kwargs[compiled.body_param_name] = decode_typed_json_body(
                        raw,
                        compiled.body_type,
                        is_pydantic=compiled.body_is_pydantic,
                        is_msgspec=compiled.body_is_msgspec,
                    )
    return request_id, kwargs


async def _dispatch_flask_async(
    compiled: CompiledRoute,
    request_or_environ: Request | WsgiEnviron | dict[str, Any],
    path_params: dict[str, str],
    *,
    max_bytes: int = DEFAULT_MAX_BODY_SIZE,
) -> Response | None:
    """Execute a synchronous or async Flask view within an ASGI event loop."""
    request_id = int(getattr(request_or_environ, "request_id", 0))
    try:
        prepared = _prepare_flask_kwargs(compiled, request_or_environ, path_params, max_bytes=max_bytes)
    except PayloadTooLargeError:
        return _body_error_response(413, "Request body too large", request_id)
    except InvalidRequestBodyError:
        return _body_error_response(400, "Invalid request body", request_id)
    if prepared is None:
        return None
    request_id, kwargs = prepared
    result = compiled.view_func(**kwargs)
    if inspect.isawaitable(result):
        result = await result
    return _serialize_flask_result(result, compiled.status_code, request_id)
