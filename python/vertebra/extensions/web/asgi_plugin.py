"""Shared ASGI offload middleware, plugin config/lifecycle bases, route extraction, and Starlette plugin."""

import contextlib
import gzip
import hashlib
import inspect
import threading
import weakref
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import UUID

import msgspec

from vertebra.extensions.web.asgi_headers import (
    append_missing_byte_headers,
    append_missing_headers,
    append_missing_str_headers,
    encode_str_headers,
    get_header_value,
    merge_vary_header,
    set_content_length,
)
from vertebra.extensions.web.asgi_mcp import mount_asgi_mcp_routes
from vertebra.extensions.web.docs import mount_starlette_docs_routes, mount_starlette_health_endpoint
from vertebra.extensions.web.offload import (
    mount_has_wrapped_middleware,
    offload_starlette_middlewares,
    target_has_isolated_middleware,
)
from vertebra.extensions.web.state import ensure_app_state, get_state_item, join_mount_path, set_state_item
from vertebra.extensions.web.vite import ViteExtension
from vertebra.server.offload import (
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    evaluate_cors_preflight,
    evaluate_cors_response_headers,
    evaluate_openapi_cache_request,
    is_rust_offload_active,
)
from vertebra.server.routing.compiled import has_custom_exception_handlers, set_attached_fastpath
from vertebra.server.routing.direct import send_asgi_direct
from vertebra.server.routing.paths import (
    BaseRouteCompiler,
    compile_match_regex,
    make_handler_id,
    normalize_path_for_matchit,
)
from vertebra.server.routing.paths import ExtractedRoute as BaseExtractedRoute
from vertebra.server.routing.paths import RouterTable as BaseRouterTable
from vertebra.server.routing.paths import extract_param_types_from_path as extract_core_param_types
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Sequence

__all__ = (
    "AsgiExtractedRoute",
    "AsgiRouteCompiler",
    "AsgiRouterTable",
    "BaseAsgiConfig",
    "BaseAsgiOffloadMiddleware",
    "BaseAsgiPlugin",
    "FastAPIConfig",
    "FastAPIRouteCompiler",
    "StarletteConfig",
    "StarletteOffloadMiddleware",
    "TrackedAsgiSend",
    "VertebraPlugin",
    "enter_asgi_server_lifespan",
    "enter_starlette_server_lifespan",
    "extract_asgi_routes",
    "extract_fastapi_route_entries",
    "extract_fastapi_routes",
    "extract_route_entries",
    "extract_starlette_routes",
    "is_asgi_send_started",
    "send_fastpath_buffered_response",
    "wrap_asgi_lifespan",
    "wrap_fastpath_send",
)

_WRAPPED_LIFESPANS: weakref.WeakSet[Any] = weakref.WeakSet()
_ANNOTATION_TYPE_NAMES: dict[Any, str] = {
    int: "int",
    float: "float",
    UUID: "uuid",
    Decimal: "decimal",
    date: "date",
    datetime: "datetime",
    time: "time",
    timedelta: "timedelta",
}


class TrackedAsgiSend:
    """Slotted ASGI ``send`` wrapper tracking ``started`` with optional lazy CORS injection."""

    __slots__ = ("_cors_headers", "_cors_spec", "_raw_headers", "_send", "started")

    def __init__(
        self,
        send: "Callable[..., Awaitable[Any]]",
        *,
        cors_headers: "Sequence[tuple[str, str]] | None" = None,
        cors_spec: CorsOffloadSpec | None = None,
        raw_headers: Any = None,
    ) -> None:
        self._send = send
        self._cors_headers = cors_headers
        self._cors_spec = cors_spec
        self._raw_headers = raw_headers
        self.started: bool = False

    async def __call__(self, message: Any) -> None:
        """Forward ``message`` to the underlying ``send``, injecting CORS headers once on start."""
        self.started = True
        if (
            (self._cors_headers or self._cors_spec is not None)
            and isinstance(message, dict)
            and message.get("type") == "http.response.start"
        ):
            cors_headers = self._cors_headers
            if cors_headers is None and self._cors_spec is not None:
                cors_headers = evaluate_cors_response_headers(self._cors_spec, self._raw_headers)
                self._cors_headers = cors_headers
                self._cors_spec = None
            if cors_headers:
                base_hdrs: list[tuple[bytes, bytes]] = list(message.get("headers") or ())
                message = {**message, "headers": append_missing_byte_headers(base_hdrs, cors_headers)}
        await self._send(message)


def wrap_fastpath_send(
    send: Any,
    *,
    cors_headers: "Sequence[tuple[str, str]] | None" = None,
    cors_spec: CorsOffloadSpec | None = None,
    raw_headers: Any = None,
) -> Any:
    """Return ``send`` unchanged when no CORS injection is needed and it tracks ``started``."""
    if not cors_headers and cors_spec is None:
        if hasattr(send, "started"):
            return send
        send_owner = getattr(send, "__self__", None)
        if send_owner is not None and hasattr(send_owner, "started"):
            return send
    return TrackedAsgiSend(send, cors_headers=cors_headers, cors_spec=cors_spec, raw_headers=raw_headers)


def is_asgi_send_started(tracked_send: Any, raw_send: Any) -> bool:
    """Return True when either ``tracked_send`` or the underlying ``raw_send`` has started sending."""
    if bool(getattr(tracked_send, "started", False)) or bool(getattr(raw_send, "started", False)):
        return True
    tracked_owner = getattr(tracked_send, "__self__", None)
    if tracked_owner is not None and getattr(tracked_owner, "started", False):
        return True
    send_owner = getattr(raw_send, "__self__", None)
    return bool(send_owner is not None and getattr(send_owner, "started", False))


async def send_fastpath_buffered_response(
    send: Any,
    status: int,
    headers: list[tuple[bytes, bytes]],
    body: bytes | memoryview,
    *,
    method: str,
    cors_headers: "Sequence[tuple[str, str]]" = (),
) -> None:
    """Send a buffered fastpath response, injecting CORS headers and stripping ``HEAD`` bodies."""
    out_headers: list[tuple[bytes, bytes]] = (
        append_missing_byte_headers(list(headers), cors_headers) if cors_headers else headers
    )
    out_body: bytes | memoryview = body
    if method == "HEAD":
        if out_headers is headers:
            out_headers = list(headers)
        set_content_length(out_headers, len(out_body))
        out_body = b""
    await send_asgi_direct(send, status, out_headers, out_body)


class BaseAsgiOffloadMiddleware:
    """Shared base class for ASGI CORS preflight and OpenAPI offload middleware."""

    __slots__ = ("_next_app", "_plugin")

    def __init__(self, app: Any, *, plugin: Any) -> None:
        self._next_app = app
        self._plugin = plugin

    @staticmethod
    async def handle_cors_preflight(
        cors_spec: CorsOffloadSpec,
        raw_headers: Any,
        *,
        method: str,
        send: "Callable[..., Awaitable[Any]]",
    ) -> bool:
        """Evaluate and send a CORS preflight response when matched, returning True if handled."""
        preflight = evaluate_cors_preflight(cors_spec, raw_headers, method=method)
        if preflight is None:
            return False
        status_code, str_headers = preflight
        encoded = encode_str_headers(str_headers)
        encoded.append((b"content-length", b"0"))
        await send_asgi_direct(send, status_code, encoded, b"")
        return True

    @staticmethod
    async def handle_openapi_request(
        openapi_spec: OpenApiOffloadSpec,
        raw_headers: Any,
        *,
        method: str,
        send: "Callable[..., Awaitable[Any]]",
        cors_spec: CorsOffloadSpec | None = None,
        cors_headers: "Sequence[tuple[str, str]] | None" = None,
    ) -> None:
        """Serve an offloaded OpenAPI schema response with optional ETag 304 and CORS headers."""
        status_code, str_headers, body = evaluate_openapi_cache_request(openapi_spec, raw_headers)
        resolved_cors = (
            cors_headers
            if cors_headers is not None
            else (evaluate_cors_response_headers(cors_spec, raw_headers) if cors_spec is not None else ())
        )
        if resolved_cors:
            str_headers = append_missing_str_headers(str_headers, resolved_cors)
        payload = b"" if method == "HEAD" or status_code == 304 else body
        encoded = encode_str_headers(str_headers)
        if status_code != 304:
            set_content_length(encoded, len(openapi_spec.body))
        await send_asgi_direct(send, status_code, encoded, payload)


def wrap_asgi_lifespan(
    app: Any,
    *,
    on_enter: "Callable[[Any], None]",
    on_exit: "Callable[[Any], None] | None" = None,
    run_legacy_hooks: bool = False,
    set_lifespan_active_state: bool = False,
) -> bool:
    """Idempotently wrap ``app.router.lifespan_context`` with enter/exit callbacks."""
    router = getattr(app, "router", None)
    if router is None or not hasattr(router, "lifespan_context"):
        return False
    previous_lifespan = getattr(router, "lifespan_context", None)
    if previous_lifespan in _WRAPPED_LIFESPANS:
        return False
    state = ensure_app_state(app)
    if get_state_item(state, "_vertebra_lifespan_wrapped"):
        return False

    @contextlib.asynccontextmanager
    async def _vertebra_lifespan(target_app: Any) -> "AsyncGenerator[Any]":
        on_enter(target_app)
        if set_lifespan_active_state:
            target_state = ensure_app_state(target_app)
            set_state_item(target_state, "vertebra_lifespan_active", True)
        should_run_legacy = run_legacy_hooks and previous_lifespan is None
        if should_run_legacy:
            await _run_lifecycle_hooks(target_app, "on_startup")
        try:
            if callable(previous_lifespan):
                async with cast(
                    "contextlib.AbstractAsyncContextManager[Any]",
                    previous_lifespan(target_app),
                ) as lifespan_state:
                    on_enter(target_app)
                    yield lifespan_state
            else:
                yield None
        finally:
            try:
                if should_run_legacy:
                    await _run_lifecycle_hooks(target_app, "on_shutdown")
            finally:
                if on_exit is not None:
                    on_exit(target_app)

    _WRAPPED_LIFESPANS.add(_vertebra_lifespan)
    router.lifespan_context = _vertebra_lifespan
    set_state_item(state, "_vertebra_lifespan_wrapped", True)
    return True


async def _run_lifecycle_hooks(app: Any, attr: str) -> None:
    targets = (getattr(app, attr, None), getattr(getattr(app, "router", None), attr, None))
    seen: set[int] = set()
    for hooks in targets:
        if not hooks:
            continue
        for hook in hooks:
            hook_id = id(hook)
            if hook_id in seen or not callable(hook):
                continue
            seen.add(hook_id)
            res = hook()
            if inspect.isawaitable(res):
                await res


class BaseAsgiConfig(msgspec.Struct, frozen=True):
    """Shared configuration controlling ASGI Rust accelerations, fastpath bypass, and ecosystem bridges."""

    offload_compression: bool = True
    offload_cors: bool = True
    offload_static_files: bool = True
    offload_openapi: bool = True
    enable_fastpath_bypass: bool = True
    sync_to_thread: bool = False
    enable_health_endpoint: bool = False
    health_path: str = "/healthz"
    openapi_config: Any | None = None
    vite_config: Any | None = None
    webmcp_config: Any | None = None


class StarletteConfig(BaseAsgiConfig, frozen=True):
    """Configuration controlling Starlette Rust accelerations, fastpath dispatch, and ecosystem bridges."""

    enable_direct_endpoint_fastpath: bool = True


class FastAPIConfig(BaseAsgiConfig, frozen=True):
    """Configuration controlling FastAPI Rust accelerations, dependency compilation, and docs portal."""

    enable_compiled_dependencies: bool = True
    sync_to_thread: bool = True
    use_msgspec_json_response: bool = True


class AsgiExtractedRoute(BaseExtractedRoute, frozen=True, kw_only=True):
    """Pre-compiled Starlette or FastAPI route descriptor indexed by stable uint64 ``handler_id``."""

    route: Any = None
    endpoint: Any = None
    dependant: Any = None
    body_field: Any = None
    response_field: Any = None
    status_code: int = 200
    has_custom_handler: bool = False


class AsgiRouterTable(BaseRouterTable):
    """Lookup table mapping Rust ``handler_id`` and ``(method, path)`` to ``AsgiExtractedRoute``."""

    __slots__ = ()

    def get_by_handler_id(self, handler_id: int) -> AsgiExtractedRoute | None:
        """Look up an extracted route by its stable uint64 ``handler_id``."""
        entry = super().get_by_handler_id(handler_id)
        return entry if isinstance(entry, AsgiExtractedRoute) else None

    def match(self, method: str, path: str) -> AsgiExtractedRoute | None:
        """Match a request method and path to an ``AsgiExtractedRoute``."""
        entry = super().match(method, path)
        return entry if isinstance(entry, AsgiExtractedRoute) else None

    def match_with_params(self, method: str, path: str) -> tuple[AsgiExtractedRoute, dict[str, Any]] | None:
        """Match a request method and path and return the route entry with converted path parameters."""
        matched = super().match_with_params(method, path)
        if matched is None:
            return None
        entry, params = matched
        if isinstance(entry, AsgiExtractedRoute):
            return entry, params
        return None


class AsgiRouteCompiler(BaseRouteCompiler):
    """Compiler extracting Starlette or FastAPI Route and Mount trees into an ``AsgiRouterTable``."""

    __slots__ = ("_mode",)

    def __init__(self, *, mode: Literal["starlette", "fastapi"] = "starlette") -> None:
        super().__init__()
        self._mode: Literal["starlette", "fastapi"] = mode

    def compile(self, app: Any) -> AsgiRouterTable:
        """Compile all HTTP routes on ``app`` into an ``AsgiRouterTable``."""
        return extract_asgi_routes(app, mode=self._mode)

    def extract_entries(self, app: Any) -> list[AsgiExtractedRoute]:
        """Return all extracted route descriptors on ``app`` as a list."""
        return list(extract_asgi_routes(app, mode=self._mode).routes.values())


class FastAPIRouteCompiler(AsgiRouteCompiler):
    """Compiler extracting FastAPI ``APIRoute`` and ``Mount`` trees into an ``AsgiRouterTable``."""

    __slots__ = ()

    def __init__(self) -> None:
        super().__init__(mode="fastapi")


def extract_asgi_routes(
    app: Any,
    *,
    mode: Literal["starlette", "fastapi"] = "starlette",
) -> AsgiRouterTable:
    """Recursively extract all HTTP routes from a Starlette or FastAPI application or router."""
    extracted: dict[int, AsgiExtractedRoute] = {}
    raw_routes = getattr(app, "routes", None)
    if raw_routes is None and hasattr(app, "router"):
        raw_routes = getattr(app.router, "routes", ())
    _walk_asgi_routes(raw_routes or (), prefix="", out=extracted, mode=mode)
    return AsgiRouterTable(extracted)


def extract_starlette_routes(app: Any) -> AsgiRouterTable:
    """Recursively extract all HTTP routes from a Starlette application or router."""
    return extract_asgi_routes(app, mode="starlette")


def extract_fastapi_routes(app: Any) -> AsgiRouterTable:
    """Recursively extract all HTTP routes from a FastAPI application or ``APIRouter``."""
    return extract_asgi_routes(app, mode="fastapi")


def extract_route_entries(app: Any) -> list[AsgiExtractedRoute]:
    """Return a flat list of ``AsgiExtractedRoute`` descriptors from a Starlette app."""
    return list(extract_starlette_routes(app).routes.values())


def extract_fastapi_route_entries(app: Any) -> list[AsgiExtractedRoute]:
    """Return a flat list of ``AsgiExtractedRoute`` descriptors from a FastAPI app."""
    return list(extract_fastapi_routes(app).routes.values())


class BaseAsgiPlugin:
    """Shared lifecycle, properties, and bridge attachment helpers for Starlette and FastAPI plugins."""

    __slots__ = (
        "_compiled_routes",
        "_config",
        "_fastpath",
        "_finalize_lock",
        "_finalized_app",
        "_offload_plan",
        "_router_table",
    )

    def __init__(self, config: BaseAsgiConfig) -> None:
        self._config: Any = config
        self._offload_plan: OffloadPlan | None = None
        self._compiled_routes: dict[int, Any] = {}
        self._router_table: AsgiRouterTable | None = None
        self._fastpath: Any = None
        self._finalized_app: Any = None
        self._finalize_lock = threading.RLock()

    @property
    def config(self) -> Any:
        """Active plugin configuration struct."""
        return self._config

    @property
    def offload_plan(self) -> OffloadPlan | None:
        """Compiled ``OffloadPlan`` after app initialization."""
        return self._offload_plan

    @property
    def compiled_routes(self) -> dict[int, Any]:
        """Pre-compiled direct-dispatch route descriptors indexed by ``handler_id``."""
        return self._compiled_routes

    @property
    def router_table(self) -> AsgiRouterTable | None:
        """Extracted ``AsgiRouterTable``."""
        return self._router_table

    @property
    def fastpath(self) -> Any:
        """Active ``DirectRouteDispatcher`` when bypass is enabled."""
        return self._fastpath

    def ensure_finalized(self, app: Any) -> None:
        """Finalize route compilation, fastpath binding, and offload configuration on ``app``."""
        raise NotImplementedError

    def release_handles(self, app: Any = None) -> None:
        """Release transient runtime handles when the application lifespan exits."""
        _ = app

    @contextlib.contextmanager
    def server_lifespan(self, app: Any) -> "Generator[None]":
        """Ensure acceleration state is finalized when entering server lifespan."""
        self.ensure_finalized(app)
        try:
            yield
        finally:
            self.release_handles(app)

    def _attach_base_bridges(self, app: Any, *, register_vite_bridge: bool = True) -> None:
        if self._config.enable_health_endpoint:
            mount_starlette_health_endpoint(app, self._config.health_path)
        if self._config.openapi_config is not None:
            mount_starlette_docs_routes(app, self._config.openapi_config)
        if self._config.vite_config is not None:
            ViteExtension(config=self._config.vite_config).init_app(app, register_bridge=register_vite_bridge)
        if self._config.webmcp_config is not None:
            mount_asgi_mcp_routes(app, webmcp_config=self._config.webmcp_config)


@contextlib.contextmanager
def enter_asgi_server_lifespan(app: Any, *, plugin_cls: type[BaseAsgiPlugin]) -> "Generator[None]":
    """Finalize any registered ASGI ``plugin_cls`` instance on ``app`` before serving requests."""
    state = getattr(app, "state", None)
    plugin = get_state_item(state, "vertebra_plugin")
    if isinstance(plugin, plugin_cls):
        with plugin.server_lifespan(app):
            yield
        return
    yield


class StarletteOffloadMiddleware(BaseAsgiOffloadMiddleware):
    """ASGI middleware executing CORS, OpenAPI ETag, compression offload, and fastpath dispatch."""

    __slots__ = ()

    @property
    def app(self) -> Any:
        """Wrapped downstream Starlette ASGI application."""
        return self._next_app

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: "Callable[..., Any]",
        send: "Callable[..., Any]",
    ) -> None:
        """Handle HTTP offload fast paths before falling back to the Starlette ASGI stack."""
        if scope.get("type") != "http":
            await self._next_app(scope, receive, send)
            return

        plan = self._plugin.offload_plan
        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))
        req_headers = scope.get("headers")
        python_offload_active = self._plugin.python_middleware_stripped and not is_rust_offload_active()
        active_cors = plan.cors if (python_offload_active and plan is not None) else None
        active_compression = plan.compression if (python_offload_active and plan is not None) else None

        if (
            active_cors is not None
            and method == "OPTIONS"
            and await self.handle_cors_preflight(active_cors, req_headers, method=method, send=send)
        ):
            return

        cors_headers = (
            evaluate_cors_response_headers(active_cors, headers=req_headers) if active_cors is not None else ()
        )

        if method in {"GET", "HEAD"}:
            openapi_spec = self._plugin.resolve_openapi_spec(path, plan)
            if openapi_spec is not None:
                await self.handle_openapi_request(
                    openapi_spec,
                    req_headers,
                    method=method,
                    send=send,
                    cors_headers=cors_headers,
                )
                return

        fastpath = self._plugin.fastpath
        if fastpath is not None:
            tracked_send = wrap_fastpath_send(send, cors_headers=cors_headers or None)
            fast_res = await fastpath.dispatch(scope, receive, tracked_send)
            if fast_res is not None:
                status, fast_headers, body_view = fast_res
                out_headers: list[tuple[bytes, bytes]] = (
                    append_missing_byte_headers(list(fast_headers), cors_headers) if cors_headers else fast_headers
                )
                if active_compression is not None:
                    out_body, out_headers = await _maybe_compress_body_async(
                        body_view,
                        out_headers,
                        plan=plan,
                        req_headers=req_headers,
                        path=path,
                        status=status,
                    )
                else:
                    out_body = body_view
                await send_fastpath_buffered_response(send, status, out_headers, out_body, method=method)
                return
            if is_asgi_send_started(tracked_send, send):
                return

        capture_openapi = method == "GET" and self._plugin.should_cache_openapi(path, plan)
        needs_compression = active_compression is not None and _accepts_gzip(req_headers)
        if not capture_openapi and not cors_headers and not needs_compression:
            await self._next_app(scope, receive, send)
            return

        if not capture_openapi and not needs_compression:
            await self._next_app(scope, receive, TrackedAsgiSend(send, cors_headers=cors_headers))
            return

        start_message: dict[str, Any] | None = None
        body_chunks: list[bytes] = []

        async def _wrapped_send(message: dict[str, Any]) -> None:
            nonlocal start_message
            msg_type = message.get("type")
            if msg_type == "http.response.start":
                raw_hdrs = [(bytes(k), bytes(v)) for k, v in (message.get("headers") or ())]
                if cors_headers:
                    raw_hdrs = append_missing_byte_headers(raw_hdrs, cors_headers)
                status_code = int(message.get("status", 200))
                can_buffer = (
                    status_code == 200
                    and not _is_streaming_response_headers(raw_hdrs)
                    and (
                        capture_openapi
                        or (needs_compression and get_header_value(raw_hdrs, b"content-encoding") is None)
                    )
                )
                if can_buffer:
                    start_message = {**message, "headers": raw_hdrs}
                    return
                await send({**message, "headers": raw_hdrs})
                return

            if msg_type == "http.response.pathsend":
                if start_message is not None:
                    pending_start = start_message
                    start_message = None
                    await send(pending_start)
                await send(message)
                return

            if msg_type == "http.response.body" and start_message is not None:
                pending_start = start_message
                chunk = bytes(message.get("body", b""))
                more_body = bool(message.get("more_body", False))
                if more_body and not capture_openapi:
                    start_message = None
                    await send(pending_start)
                    await send(message)
                    return
                if chunk:
                    body_chunks.append(chunk)
                if more_body:
                    return

                full_body = b"".join(body_chunks)
                out_headers = list(pending_start["headers"])
                status_code = int(pending_start.get("status", 200))

                if capture_openapi:
                    ct_bytes = get_header_value(out_headers, b"content-type")
                    content_type = ct_bytes.decode("latin-1") if ct_bytes is not None else "application/json"
                    if "json" in content_type.lower():
                        existing_etag = get_header_value(out_headers, b"etag")
                        etag = (
                            existing_etag.decode("latin-1")
                            if existing_etag is not None
                            else f'"{hashlib.sha256(full_body).hexdigest()[:16]}"'
                        )
                        spec = OpenApiOffloadSpec(
                            schema_path=path,
                            body=full_body,
                            etag=etag,
                            content_type=content_type,
                        )
                        self._plugin.cache_openapi_spec(spec)
                        append_missing_headers(
                            out_headers,
                            [
                                (b"etag", etag.encode("latin-1")),
                                (b"cache-control", b"public, max-age=0, must-revalidate"),
                            ],
                        )

                if needs_compression:
                    out_body, out_headers = await _maybe_compress_body_async(
                        full_body,
                        out_headers,
                        plan=plan,
                        req_headers=req_headers,
                        path=path,
                        status=status_code,
                    )
                else:
                    out_body = full_body
                start_message = None
                await send({**pending_start, "headers": out_headers})
                await send({"type": "http.response.body", "body": out_body, "more_body": False})
                return

            await send(message)

        await self._next_app(scope, receive, _wrapped_send)


class VertebraPlugin(BaseAsgiPlugin):
    """Starlette plugin enabling Rust middleware offload, matchit route compilation, and C-API fastpath."""

    __slots__ = ("_cached_openapi_specs", "_python_middleware_stripped")

    def __init__(
        self,
        app: Any = None,
        *,
        config: StarletteConfig | None = None,
    ) -> None:
        super().__init__(config or StarletteConfig())
        self._python_middleware_stripped = False
        self._cached_openapi_specs: dict[str, OpenApiOffloadSpec] = {}
        if app is not None:
            self.init_app(app)

    @property
    def python_middleware_stripped(self) -> bool:
        """Whether Starlette's native CORS/GZip middleware was stripped during offload."""
        return self._python_middleware_stripped

    def resolve_openapi_spec(self, path: str, plan: OffloadPlan | None = None) -> OpenApiOffloadSpec | None:
        """Return pre-rendered or runtime-captured ``OpenApiOffloadSpec`` for ``path``."""
        active_plan = plan if plan is not None else self._offload_plan
        if active_plan is not None and active_plan.openapi is not None and active_plan.openapi.schema_path == path:
            return active_plan.openapi
        return self._cached_openapi_specs.get(path)

    def should_cache_openapi(self, path: str, plan: OffloadPlan | None = None) -> bool:
        """Return True if ``path`` matches the configured OpenAPI schema endpoint."""
        if not self._config.offload_openapi:
            return False
        if path != self._configured_openapi_path():
            return False
        return self.resolve_openapi_spec(path, plan) is None

    def cache_openapi_spec(self, spec: OpenApiOffloadSpec) -> None:
        """Store a runtime-captured OpenAPI schema payload and ETag for subsequent 304 responses."""
        self._cached_openapi_specs[spec.schema_path] = spec

    def init_app(self, app: Any) -> Any:
        """Attach Vertebra state, lifespan wrapper, ASGI offload middleware, and fastpath to a Starlette app."""
        ensure_module("starlette", package="starlette")
        state = ensure_app_state(app)
        already_initialized = bool(get_state_item(state, "_vertebra_initialized"))

        set_state_item(state, "vertebra_config", self._config)
        set_state_item(state, "vertebra_plugin", self)

        if not already_initialized:
            self._attach_base_bridges(app, register_vite_bridge=True)

        wrap_asgi_lifespan(
            app,
            on_enter=self.ensure_finalized,
            on_exit=self.release_handles,
            run_legacy_hooks=True,
            set_lifespan_active_state=True,
        )
        self._attach_middleware(app, state)
        with self._finalize_lock:
            self._finalized_app = None
            self._finalize(app, state, strip_python_middleware=self._python_middleware_stripped)
        if not already_initialized:
            set_state_item(state, "_vertebra_initialized", True)
        return app

    def ensure_finalized(self, app: Any) -> None:
        """Idempotently finalize route compilation, fastpath binding, and offload JSON on ``app``."""
        if app is None:
            return
        with self._finalize_lock:
            if self._finalized_app is app:
                return
            state = ensure_app_state(app)
            rust_active = is_rust_offload_active()
            self._finalize(app, state, strip_python_middleware=rust_active)
            self._python_middleware_stripped = rust_active
            self._finalized_app = app

    def release_handles(self, app: Any = None) -> None:
        """Release transient runtime handles when the application lifespan exits."""
        self._cached_openapi_specs.clear()
        if app is not None:
            state = getattr(app, "state", None)
            if state is not None:
                set_state_item(state, "vertebra_lifespan_active", False)

    def _finalize(
        self,
        app: Any,
        state: Any,
        *,
        strip_python_middleware: bool = False,
    ) -> None:
        fastpath_mod = ensure_module("vertebra.extensions.starlette.fastpath")
        direct_dispatcher_cls = fastpath_mod.DirectRouteDispatcher
        compile_fastpath_routes = fastpath_mod.compile_fastpath_routes

        self._offload_plan = offload_starlette_middlewares(
            app,
            config=self._config,
            strip_python_middleware=strip_python_middleware,
        )
        set_state_item(state, "vertebra_offload_config_json", self._offload_plan.to_server_config_json())
        self._router_table = extract_starlette_routes(app)
        if self._config.enable_direct_endpoint_fastpath:
            self._compiled_routes = compile_fastpath_routes(app, router_table=self._router_table)

        if self._config.enable_fastpath_bypass:
            bypass = direct_dispatcher_cls(
                self._router_table,
                app=app,
                compiled_routes=self._compiled_routes or None,
                sync_to_thread=self._config.sync_to_thread,
            )
            self._fastpath = bypass
            with contextlib.suppress(TypeError):
                set_attached_fastpath(app, bypass)

    def _configured_openapi_path(self) -> str:
        openapi_cfg = self._config.openapi_config
        if openapi_cfg is not None:
            path = getattr(openapi_cfg, "schema_path", None)
            if isinstance(path, str) and path:
                return path
        if self._finalized_app is not None:
            app_url = getattr(self._finalized_app, "openapi_url", None)
            if isinstance(app_url, str) and app_url:
                return app_url
        return "/openapi.json"

    def _attach_middleware(self, app: Any, state: Any) -> None:
        if get_state_item(state, "_vertebra_middleware_attached"):
            return
        add_mw = getattr(app, "add_middleware", None)
        if not callable(add_mw):
            return
        if getattr(app, "middleware_stack", None) is None:
            add_mw(StarletteOffloadMiddleware, plugin=self)
            set_state_item(state, "_vertebra_middleware_attached", True)
            return
        user_mw = getattr(app, "user_middleware", None)
        mw_mod = ensure_module("starlette.middleware", package="starlette")
        if isinstance(user_mw, list) and hasattr(mw_mod, "Middleware"):
            user_mw.insert(0, mw_mod.Middleware(StarletteOffloadMiddleware, plugin=self))
            build_stack = getattr(app, "build_middleware_stack", None)
            if callable(build_stack):
                app.middleware_stack = build_stack()
            set_state_item(state, "_vertebra_middleware_attached", True)


@contextlib.contextmanager
def enter_starlette_server_lifespan(app: Any) -> "Generator[None]":
    """Finalize any registered Starlette ``VertebraPlugin`` on ``app`` before serving requests."""
    with enter_asgi_server_lifespan(app, plugin_cls=VertebraPlugin):
        yield


def _mount_has_isolated_stack(route: Any, *, mode: Literal["starlette", "fastapi"]) -> bool:
    if mount_has_wrapped_middleware(route):
        return True
    mounted_app = getattr(route, "_base_app", getattr(route, "app", None))
    if mounted_app is None:
        return False
    if target_has_isolated_middleware(mounted_app) or getattr(mounted_app, "user_middleware", None):
        return True
    if mode == "fastapi":
        if getattr(mounted_app, "dependency_overrides", None):
            return True
        return has_custom_exception_handlers(
            getattr(mounted_app, "exception_handlers", None),
            ("starlette.", "fastapi."),
        )
    return bool(getattr(mounted_app, "exception_handlers", None))


def _route_has_middleware(route: Any, endpoint: Any, *, mode: Literal["starlette", "fastapi"]) -> bool:
    if getattr(route, "middleware", None):
        return True
    route_app = getattr(route, "app", None)
    if route_app is None or route_app is endpoint:
        return False
    allowed_modules = ("starlette.routing", "fastapi.routing") if mode == "fastapi" else ("starlette.routing",)
    return not (
        getattr(route_app, "__module__", "") in allowed_modules
        and getattr(route_app, "__qualname__", "") == "request_response.<locals>.app"
    )


def _extract_fastapi_param_types_from_path(path: str, dependant: Any = None) -> dict[str, str]:
    param_types = extract_core_param_types(path)
    for field in getattr(dependant, "path_params", None) or ():
        name = getattr(field, "name", None)
        if not isinstance(name, str) or param_types.get(name, "str") != "str":
            continue
        ann = getattr(field, "type_", None) or getattr(getattr(field, "field_info", None), "annotation", None)
        type_name = _ANNOTATION_TYPE_NAMES.get(ann)
        if type_name is not None:
            param_types[name] = type_name
    return param_types


def _allocate_handler_id(
    out: dict[int, AsgiExtractedRoute],
    method_upper: str,
    matchit_path: str,
    full_path: str,
    route_name: str | None,
) -> int:
    handler_id = make_handler_id(method_upper, matchit_path)
    if handler_id not in out:
        return handler_id
    typed_id = make_handler_id(method_upper, full_path)
    if typed_id not in out:
        return typed_id
    seq = 1
    while True:
        candidate = make_handler_id(method_upper, full_path, name=f"{route_name or 'route'}:{seq}")
        if candidate not in out:
            return candidate
        seq += 1


def _has_custom_route_handler(route: Any) -> bool:
    cls = type(route)
    get_handler = getattr(cls, "get_route_handler", None)
    if get_handler is None:
        return False
    for base in cls.__mro__:
        if base.__name__ == "APIRoute":
            base_get_handler = getattr(base, "get_route_handler", None)
            return base_get_handler is not None and get_handler is not base_get_handler
    return False


def _walk_asgi_routes(
    routes: Any,
    *,
    prefix: str,
    out: dict[int, AsgiExtractedRoute],
    mode: Literal["starlette", "fastapi"],
) -> None:
    ws_names = {"WebSocketRoute", "APIWebSocketRoute"} if mode == "fastapi" else {"WebSocketRoute"}
    for route in routes:
        cls_name = type(route).__name__
        route_path = getattr(route, "path", None)
        sub_routes = getattr(route, "routes", None)
        if sub_routes is not None and isinstance(route_path, str):
            if _mount_has_isolated_stack(route, mode=mode):
                continue
            _walk_asgi_routes(sub_routes, prefix=join_mount_path(prefix, route_path), out=out, mode=mode)
            continue

        if cls_name in ws_names:
            continue

        endpoint = getattr(route, "endpoint", None)
        methods = getattr(route, "methods", None)
        if not isinstance(route_path, str) or endpoint is None or _route_has_middleware(route, endpoint, mode=mode):
            continue

        full_path = join_mount_path(prefix, route_path)
        matchit_path = normalize_path_for_matchit(full_path)
        dependant = getattr(route, "dependant", None) if mode == "fastapi" else None
        param_types = (
            _extract_fastapi_param_types_from_path(full_path, dependant=dependant)
            if mode == "fastapi"
            else extract_core_param_types(full_path)
        )
        regex_pattern = compile_match_regex(full_path)
        route_name = getattr(route, "name", None)
        resolved_name = route_name if isinstance(route_name, str) else None
        body_field = getattr(route, "body_field", None) if mode == "fastapi" else None
        response_field = (
            (getattr(route, "secure_cloned_response_field", None) or getattr(route, "response_field", None))
            if mode == "fastapi"
            else None
        )
        raw_status = getattr(route, "status_code", None) if mode == "fastapi" else None
        status_code = int(raw_status) if isinstance(raw_status, int) else 200
        has_custom_handler = _has_custom_route_handler(route) if mode == "fastapi" else False

        resolved_methods = tuple(str(m).upper() for m in methods) if methods else ("GET", "HEAD")
        for method_upper in resolved_methods:
            handler_id = (
                _allocate_handler_id(out, method_upper, matchit_path, full_path, resolved_name)
                if mode == "fastapi"
                else make_handler_id(method_upper, matchit_path)
            )
            out[handler_id] = AsgiExtractedRoute(
                handler_id=handler_id,
                method=method_upper,
                path_template=full_path,
                matchit_path=matchit_path,
                route=route,
                endpoint=endpoint,
                handler=endpoint,
                dependant=dependant,
                body_field=body_field,
                response_field=response_field,
                status_code=status_code,
                name=resolved_name,
                param_types=param_types,
                regex_pattern=regex_pattern,
                has_custom_handler=has_custom_handler,
            )


def _is_streaming_response_headers(headers: "Sequence[tuple[bytes, bytes]]") -> bool:
    content_type = get_header_value(headers, b"content-type")
    if content_type is not None and b"text/event-stream" in content_type.lower():
        return True
    transfer_encoding = get_header_value(headers, b"transfer-encoding")
    return transfer_encoding is not None and b"chunked" in transfer_encoding.lower()


def _accepts_gzip(req_headers: Any) -> bool:
    if not req_headers:
        return False
    for raw_k, raw_v in req_headers:
        k = raw_k.decode("latin-1").lower() if isinstance(raw_k, bytes) else str(raw_k).lower()
        if k == "accept-encoding":
            v = raw_v.decode("latin-1").lower() if isinstance(raw_v, bytes) else str(raw_v).lower()
            return "gzip" in v
    return False


_GZIP_OFFLOAD_THRESHOLD_BYTES: int = 16 * 1024


def _compress_gzip(raw_bytes: bytes, compresslevel: int) -> bytes:
    """Compress ``raw_bytes`` with gzip at ``compresslevel``."""
    return gzip.compress(raw_bytes, compresslevel=compresslevel)


def _prepare_gzip_compression(
    body_view: bytes | memoryview,
    headers: list[tuple[bytes, bytes]],
    *,
    plan: OffloadPlan | None,
    req_headers: Any,
    path: str,
    status: int,
) -> tuple[bytes, int] | None:
    if plan is None or plan.compression is None or status in {204, 304}:
        return None
    if not _accepts_gzip(req_headers):
        return None
    if get_header_value(headers, b"content-encoding") is not None:
        return None
    if path in plan.compression.excluded_paths:
        return None
    if len(body_view) < plan.compression.minimum_size:
        return None
    raw_bytes = bytes(body_view) if isinstance(body_view, memoryview) else body_view
    level = max(1, min(9, plan.compression.gzip_compress_level))
    return raw_bytes, level


def _finish_gzip_headers(
    headers: list[tuple[bytes, bytes]],
    compressed: bytes,
) -> tuple[bytes, list[tuple[bytes, bytes]]]:
    updated = [(k, v) for k, v in headers if k.lower() != b"content-length"]
    updated.append((b"content-encoding", b"gzip"))
    updated.append((b"content-length", str(len(compressed)).encode("ascii")))
    merge_vary_header(updated, b"Accept-Encoding")
    return compressed, updated


def _maybe_compress_body(
    body_view: bytes | memoryview,
    headers: list[tuple[bytes, bytes]],
    *,
    plan: OffloadPlan | None,
    req_headers: Any,
    path: str,
    status: int,
) -> tuple[bytes | memoryview, list[tuple[bytes, bytes]]]:
    prepared = _prepare_gzip_compression(
        body_view,
        headers,
        plan=plan,
        req_headers=req_headers,
        path=path,
        status=status,
    )
    if prepared is None:
        return body_view, headers
    raw_bytes, level = prepared
    return _finish_gzip_headers(headers, _compress_gzip(raw_bytes, level))


async def _maybe_compress_body_async(
    body_view: bytes | memoryview,
    headers: list[tuple[bytes, bytes]],
    *,
    plan: OffloadPlan | None,
    req_headers: Any,
    path: str,
    status: int,
) -> tuple[bytes | memoryview, list[tuple[bytes, bytes]]]:
    if len(body_view) < _GZIP_OFFLOAD_THRESHOLD_BYTES:
        return _maybe_compress_body(
            body_view,
            headers,
            plan=plan,
            req_headers=req_headers,
            path=path,
            status=status,
        )
    prepared = _prepare_gzip_compression(
        body_view,
        headers,
        plan=plan,
        req_headers=req_headers,
        path=path,
        status=status,
    )
    if prepared is None:
        return body_view, headers
    raw_bytes, level = prepared
    compressed = await run_sync(_compress_gzip, raw_bytes, level)
    return _finish_gzip_headers(headers, compressed)
