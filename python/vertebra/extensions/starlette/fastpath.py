"""Fused direct Starlette endpoint execution, 24-slot AsgiScope population, and Request._body pre-seeding."""

from typing import TYPE_CHECKING, Any, ClassVar, Self, cast

from msgspec.inspect import is_struct

from vertebra.extensions.web.asgi_headers import set_content_length
from vertebra.extensions.web.asgi_plugin import AsgiRouterTable as RouterTable
from vertebra.extensions.web.asgi_plugin import extract_starlette_routes as extract_routes
from vertebra.extensions.web.fastpath_base import (
    AsgiDirectRouteBase,
    get_buffered_response_types,
    get_starlette_request_cls,
    preseed_request_body,
    serialize_buffered_response,
)
from vertebra.extensions.web.offload import has_non_offloadable_starlette_middleware as has_non_offloadable_middleware
from vertebra.extensions.web.threadpool import run_asgi_sync
from vertebra.server.routing.compiled import (
    CompiledRouteBase,
    has_custom_exception_handlers,
    serialize_starlette_http_exception,
)
from vertebra.server.routing.direct import (
    extract_scope_body_fast,
    resolve_relative_path,
    serialize_fastpath_special_result,
)
from vertebra.utils.serializers import encode_json_bytes
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from collections.abc import Awaitable

    BUFFERED_RESPONSE_TYPES: frozenset[type]

__all__ = (
    "BUFFERED_RESPONSE_TYPES",
    "CompiledRoute",
    "DirectRouteDispatcher",
    "compile_fastpath_routes",
    "dispatch_handler_direct",
    "get_starlette_request_cls",
    "preseed_request_body",
    "serialize_buffered_response",
)


class CompiledRoute(CompiledRouteBase, frozen=True, kw_only=True):
    """Pre-compiled per-route dispatch metadata for Starlette endpoint invocation."""

    method: str
    path_template: str
    route: Any
    endpoint: Any
    has_middleware: bool
    has_custom_exception_handlers: bool = False
    sync_to_thread: bool = False
    is_asgi_endpoint: bool = False

    @property
    def is_bypass_eligible(self) -> bool:
        """Whether outer Starlette middleware and exception stacks can be bypassed safely."""
        return not self.has_middleware and not self.has_custom_exception_handlers


class DirectRouteDispatcher(AsgiDirectRouteBase[RouterTable, CompiledRoute]):
    """Fast-path bypass router dispatching directly to compiled Starlette routes."""

    __slots__ = ("_app_router", "_buffered_response_types", "_sync_to_thread")

    _app_router: Any
    _buffered_response_types: frozenset[type] | None
    _sync_to_thread: bool
    _router_table_cls: ClassVar[type[Any] | None] = RouterTable

    def __init__(
        self,
        router_table: Any = None,
        *,
        app: Any = None,
        compiled_routes: dict[int, CompiledRoute] | None = None,
        mount_prefix: str = "",
        sync_to_thread: bool = False,
    ) -> None:
        self._sync_to_thread = sync_to_thread
        self._app_router = None
        self._buffered_response_types = None
        super().__init__(
            router_table,
            app=app,
            compiled_routes=compiled_routes,
            mount_prefix=mount_prefix,
        )

    @classmethod
    def from_app(cls, app: Any, *, mount_prefix: str = "", sync_to_thread: bool = False) -> Self:
        """Construct a bound DirectRouteDispatcher directly from a Starlette application."""
        instance = super().from_app(app, mount_prefix=mount_prefix)
        instance._sync_to_thread = sync_to_thread
        return instance

    async def dispatch(
        self,
        scope: Any,
        receive: Any,
        send: Any,
        *,
        body: bytes | None = None,
    ) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
        """Attempt to dispatch the request directly via the compiled Starlette fastpath."""
        table = self._router_table
        if table is None or not table.routes:
            return None

        scope_type = scope.get("type", "http")
        if scope_type != "http":
            return None

        raw_method = scope.get("method", "GET")
        method = raw_method if isinstance(raw_method, str) and raw_method.isupper() else str(raw_method).upper()
        path = resolve_relative_path(scope, self._mount_prefix)

        try:
            matched = table.match_with_params(method, path)
        except (ValueError, TypeError):
            return None
        if matched is None:
            return None

        entry, path_params = matched
        compiled = self._compiled_routes.get(entry.handler_id)
        if compiled is None or not compiled.is_bypass_eligible:
            return None

        if self._app is not None:
            scope["app"] = self._app
            router_obj = self._app_router
            if router_obj is not None:
                scope["router"] = router_obj
        scope["path_params"] = path_params
        scope["endpoint"] = compiled.endpoint
        scope["route"] = compiled.route

        resolved_body = await extract_scope_body_fast(scope, receive, body, method=method, max_body_size=None)
        try:
            return await dispatch_handler_direct(
                compiled,
                scope=scope,
                body=resolved_body,
                receive=receive,
                send=send,
                sync_to_thread=self._sync_to_thread,
                method=method,
                buffered_types=self._buffered_response_types,
            )
        except Exception as exc:
            if self._app is not None and getattr(self._app, "debug", False):
                raise
            http_exc_resp = serialize_starlette_http_exception(exc)
            if http_exc_resp is not None:
                return http_exc_resp
            raise

    def _after_bind_app(self) -> None:
        self._app_router = getattr(self._app, "router", None) if self._app is not None else None
        self._buffered_response_types = get_buffered_response_types()

    @staticmethod
    def _extract_routes(app: Any) -> RouterTable:
        return extract_routes(app)

    @staticmethod
    def _compile_routes(router_table: RouterTable, app: Any) -> dict[int, CompiledRoute]:
        return _compile_routes_from_table(router_table, app)


def compile_fastpath_routes(
    app: Any,
    *,
    router_table: RouterTable | None = None,
) -> dict[int, CompiledRoute]:
    """Compile all Starlette routes into CompiledRoute descriptors keyed by handler_id."""
    table = router_table if router_table is not None else extract_routes(app)
    return _compile_routes_from_table(table, app)


async def dispatch_handler_direct(
    compiled: CompiledRoute,
    *,
    scope: Any,
    body: bytes,
    receive: Any,
    send: Any,
    sync_to_thread: bool = False,
    method: str | None = None,
    buffered_types: frozenset[type] | None = None,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview] | None:
    """Execute a middleware-free Starlette endpoint with pre-seeded Request._body."""
    if compiled.is_asgi_endpoint:
        await cast("Awaitable[Any]", compiled.endpoint(scope, receive, send))
        return None

    if method is None:
        raw_method = scope.get("method", "GET")
        method = raw_method if isinstance(raw_method, str) and raw_method.isupper() else str(raw_method).upper()
    req_cls = get_starlette_request_cls()
    request = req_cls(scope, receive=receive, send=send)
    preseed_request_body(scope, request, body)

    if compiled.is_async:
        response = await compiled.endpoint(request)
    elif compiled.sync_to_thread or sync_to_thread:
        response = await run_asgi_sync(compiled.endpoint, request)
    else:
        response = compiled.endpoint(request)

    if response is None:
        return 204, [], b""

    special = serialize_fastpath_special_result(response, default_status=200)
    if special is not None:
        return _strip_head_body(special, method)

    if isinstance(response, (dict, list)) or is_struct(response):
        payload = encode_json_bytes(response)
        return _strip_head_body(
            (
                200,
                [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(payload)).encode("ascii")),
                ],
                payload,
            ),
            method,
        )

    buffered = serialize_buffered_response(response, default_status=200, buffered_types=buffered_types)
    if buffered is not None:
        return _strip_head_body(buffered, method)

    if callable(response) and not isinstance(response, type):
        await cast("Awaitable[Any]", response(scope, receive, send))
        return None

    payload_bytes = encode_json_bytes(response)
    return _strip_head_body(
        (
            200,
            [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(payload_bytes)).encode("ascii")),
            ],
            payload_bytes,
        ),
        method,
    )


def _strip_head_body(
    result: tuple[int, list[tuple[bytes, bytes]], bytes | memoryview],
    method: str,
) -> tuple[int, list[tuple[bytes, bytes]], bytes | memoryview]:
    if method != "HEAD":
        return result
    status_code, headers, payload = result
    out_headers = list(headers)
    set_content_length(out_headers, len(payload))
    return status_code, out_headers, b""


def _compile_routes_from_table(
    router_table: RouterTable,
    app: Any,
) -> dict[int, CompiledRoute]:
    has_mw = has_non_offloadable_middleware(app) if app is not None else False
    has_exc = (
        has_custom_exception_handlers(getattr(app, "exception_handlers", None), ("starlette.", "fastapi."))
        if app is not None
        else False
    )
    compiled: dict[int, CompiledRoute] = {}
    for handler_id, entry in router_table.routes.items():
        endpoint = entry.endpoint
        is_asgi_cls = isinstance(endpoint, type) and hasattr(endpoint, "__await__")
        compiled[handler_id] = CompiledRoute(
            handler_id=handler_id,
            method=entry.method,
            path_template=entry.path_template,
            route=entry.route,
            endpoint=endpoint,
            is_async=is_coroutine_callable(endpoint),
            has_middleware=has_mw,
            has_custom_exception_handlers=has_exc,
            sync_to_thread=bool(getattr(endpoint, "__vertebra_sync_to_thread__", False)),
            is_asgi_endpoint=is_asgi_cls,
        )
    return compiled


def __getattr__(name: str) -> Any:
    """Lazily resolve buffered response types on first attribute access."""
    if name == "BUFFERED_RESPONSE_TYPES":
        return get_buffered_response_types()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
