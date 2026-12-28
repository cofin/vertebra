"""Starlette plugin activating Vertebra Rust accelerations, fastpath dispatch, and lifespans."""

import contextlib
import gzip
import hashlib
from typing import TYPE_CHECKING, Any

from vertebra.extensions.starlette.config import VertebraConfig
from vertebra.extensions.starlette.fastpath import (
    CompiledRoute,
    DirectRouteDispatcher,
    compile_fastpath_routes,
)
from vertebra.extensions.starlette.mcp import mount_mcp_routes
from vertebra.extensions.starlette.offload import (
    OffloadPlan,
    OpenApiOffloadSpec,
    evaluate_cors_response_headers,
    is_rust_offload_active,
    offload_middlewares,
)
from vertebra.extensions.starlette.openapi import mount_docs_routes
from vertebra.extensions.starlette.router import RouterTable, extract_routes
from vertebra.extensions.starlette.vite import ViteExtension
from vertebra.extensions.web.asgi_headers import (
    append_missing_byte_headers,
    append_missing_headers,
    get_header_value,
    merge_vary_header,
    set_content_length,
)
from vertebra.extensions.web.asgi_plugin import (
    BaseAsgiOffloadMiddleware,
    TrackedAsgiSend,
    is_asgi_send_started,
    wrap_asgi_lifespan,
)
from vertebra.extensions.web.docs import mount_starlette_health_endpoint
from vertebra.extensions.web.state import ensure_app_state, get_state_item, set_state_item
from vertebra.server.routing.compiled import set_attached_fastpath
from vertebra.server.routing.direct import send_asgi_direct
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Sequence

__all__ = (
    "StarletteOffloadMiddleware",
    "VertebraPlugin",
    "enter_starlette_server_lifespan",
)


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
            tracked_send = TrackedAsgiSend(send, cors_headers=cors_headers or None)
            fast_res = await fastpath.dispatch(scope, receive, tracked_send)
            if fast_res is not None:
                status, fast_headers, body_view = fast_res
                out_headers = (
                    append_missing_byte_headers(list(fast_headers), cors_headers)
                    if cors_headers
                    else list(fast_headers)
                )
                if active_compression is not None:
                    out_body, out_headers = _maybe_compress_body(
                        body_view,
                        out_headers,
                        plan=plan,
                        req_headers=req_headers,
                        path=path,
                        status=status,
                    )
                else:
                    out_body = body_view
                if method == "HEAD":
                    set_content_length(out_headers, len(out_body))
                    out_body = b""
                await send_asgi_direct(send, status, out_headers, out_body)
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
                    out_body, out_headers = _maybe_compress_body(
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


class VertebraPlugin:
    """Starlette plugin enabling Rust middleware offload, matchit route compilation, and C-API fastpath."""

    __slots__ = (
        "_cached_openapi_specs",
        "_compiled_routes",
        "_config",
        "_fastpath",
        "_finalized_app",
        "_offload_plan",
        "_python_middleware_stripped",
        "_router_table",
    )

    def __init__(
        self,
        app: Any = None,
        *,
        config: VertebraConfig | None = None,
    ) -> None:
        self._config = config or VertebraConfig()
        self._offload_plan: OffloadPlan | None = None
        self._compiled_routes: dict[int, CompiledRoute] = {}
        self._router_table: RouterTable | None = None
        self._fastpath: DirectRouteDispatcher | None = None
        self._finalized_app: Any = None
        self._python_middleware_stripped = False
        self._cached_openapi_specs: dict[str, OpenApiOffloadSpec] = {}
        if app is not None:
            self.init_app(app)

    @property
    def python_middleware_stripped(self) -> bool:
        """Whether Starlette's native CORS/GZip middleware was stripped during offload."""
        return self._python_middleware_stripped

    @property
    def config(self) -> VertebraConfig:
        """Active VertebraConfig."""
        return self._config

    @property
    def offload_plan(self) -> OffloadPlan | None:
        """Compiled OffloadPlan after app initialization."""
        return self._offload_plan

    @property
    def compiled_routes(self) -> dict[int, CompiledRoute]:
        """Pre-compiled direct-dispatch route descriptors indexed by handler_id."""
        return self._compiled_routes

    @property
    def router_table(self) -> RouterTable | None:
        """Extracted RouterTable."""
        return self._router_table

    @property
    def fastpath(self) -> DirectRouteDispatcher | None:
        """Active DirectRouteDispatcher when bypass is enabled."""
        return self._fastpath

    def resolve_openapi_spec(self, path: str, plan: OffloadPlan | None = None) -> OpenApiOffloadSpec | None:
        """Return pre-rendered or runtime-captured OpenApiOffloadSpec for ``path``."""
        active_plan = plan if plan is not None else self._offload_plan
        if active_plan is not None and active_plan.openapi is not None and active_plan.openapi.schema_path == path:
            return active_plan.openapi
        return self._cached_openapi_specs.get(path)

    def should_cache_openapi(self, path: str, plan: OffloadPlan | None = None) -> bool:
        """Return True if ``path`` matches the configured OpenAPI schema endpoint."""
        if not self._config.offload_openapi:
            return False
        schema_path = self._configured_openapi_path()
        if path != schema_path:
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
            if self._config.enable_health_endpoint:
                mount_starlette_health_endpoint(app, self._config.health_path)

            if self._config.openapi_config is not None:
                mount_docs_routes(app, self._config.openapi_config)

            if self._config.vite_config is not None:
                ViteExtension(config=self._config.vite_config).init_app(app)

            if self._config.webmcp_config is not None:
                mount_mcp_routes(app, webmcp_config=self._config.webmcp_config)

        wrap_asgi_lifespan(
            app,
            on_enter=self.ensure_finalized,
            on_exit=self.release_handles,
            run_legacy_hooks=True,
            set_lifespan_active_state=True,
        )
        self._attach_middleware(app, state)
        self._finalized_app = None
        self._finalize(app, state, strip_python_middleware=self._python_middleware_stripped)
        if not already_initialized:
            set_state_item(state, "_vertebra_initialized", True)
        return app

    def ensure_finalized(self, app: Any) -> None:
        """Idempotently finalize route compilation, fastpath binding, and offload JSON on ``app``."""
        if app is None or self._finalized_app is app:
            return
        self._finalized_app = app
        state = ensure_app_state(app)
        rust_active = is_rust_offload_active()
        self._finalize(app, state, strip_python_middleware=rust_active)
        self._python_middleware_stripped = rust_active

    def release_handles(self, app: Any = None) -> None:
        """Release transient runtime handles when the application lifespan exits."""
        self._cached_openapi_specs.clear()
        if app is not None:
            state = getattr(app, "state", None)
            if state is not None:
                set_state_item(state, "vertebra_lifespan_active", False)

    @contextlib.contextmanager
    def server_lifespan(self, app: Any) -> "Generator[None]":
        """Ensure acceleration state is finalized when entering server lifespan."""
        self.ensure_finalized(app)
        try:
            yield
        finally:
            self.release_handles(app)

    def _finalize(
        self,
        app: Any,
        state: Any,
        *,
        strip_python_middleware: bool = False,
    ) -> None:
        self._offload_plan = offload_middlewares(
            app,
            config=self._config,
            strip_python_middleware=strip_python_middleware,
        )
        set_state_item(state, "vertebra_offload_config_json", self._offload_plan.to_server_config_json())
        self._router_table = extract_routes(app)
        if self._config.enable_direct_endpoint_fastpath:
            self._compiled_routes = compile_fastpath_routes(app, router_table=self._router_table)

        if self._config.enable_fastpath_bypass:
            bypass = DirectRouteDispatcher(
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
    """Finalize any registered VertebraPlugin on ``app`` before serving requests."""
    state = getattr(app, "state", None)
    plugin = get_state_item(state, "vertebra_plugin")
    if isinstance(plugin, VertebraPlugin):
        with plugin.server_lifespan(app):
            yield
        return
    yield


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


def _maybe_compress_body(
    body_view: bytes | memoryview,
    headers: list[tuple[bytes, bytes]],
    *,
    plan: OffloadPlan | None,
    req_headers: Any,
    path: str,
    status: int,
) -> tuple[bytes | memoryview, list[tuple[bytes, bytes]]]:
    if plan is None or plan.compression is None or status in {204, 304}:
        return body_view, headers
    if not _accepts_gzip(req_headers):
        return body_view, headers
    if get_header_value(headers, b"content-encoding") is not None:
        return body_view, headers
    if path in plan.compression.excluded_paths:
        return body_view, headers
    if len(body_view) < plan.compression.minimum_size:
        return body_view, headers
    raw_bytes = bytes(body_view) if isinstance(body_view, memoryview) else body_view
    compressed = gzip.compress(raw_bytes, compresslevel=max(1, min(9, plan.compression.gzip_compress_level)))
    updated = [(k, v) for k, v in headers if k.lower() != b"content-length"]
    updated.append((b"content-encoding", b"gzip"))
    updated.append((b"content-length", str(len(compressed)).encode("ascii")))
    merge_vary_header(updated, b"Accept-Encoding")
    return compressed, updated
