"""FastAPI plugin activating Vertebra Rust accelerations, CompiledDependantPlan, and docs."""

import contextlib
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.extensions.fastapi import responses as fastapi_responses
from vertebra.extensions.fastapi.config import VertebraConfig
from vertebra.extensions.fastapi.fastpath import (
    CompiledRoute,
    DirectRouteDispatcher,
    compile_fastpath_routes,
)
from vertebra.extensions.fastapi.mcp import mount_mcp_routes
from vertebra.extensions.fastapi.offload import (
    OffloadPlan,
    evaluate_cors_response_headers,
    is_rust_offload_active,
    offload_middlewares,
)
from vertebra.extensions.fastapi.openapi import mount_docs_routes
from vertebra.extensions.fastapi.router import RouterTable, extract_routes
from vertebra.extensions.fastapi.vite import ViteExtension
from vertebra.extensions.web.asgi_headers import append_missing_byte_headers
from vertebra.extensions.web.asgi_plugin import (
    BaseAsgiOffloadMiddleware,
    TrackedAsgiSend,
    is_asgi_send_started,
    wrap_asgi_lifespan,
)
from vertebra.extensions.web.docs import mount_starlette_health_endpoint
from vertebra.extensions.web.state import ensure_app_state, get_state_item, set_state_item
from vertebra.server.routing.compiled import set_attached_fastpath
from vertebra.server.routing.direct import resolve_relative_path, send_asgi_direct
from vertebra.server.worker.lifespan import register_server_lifespan_hook

if TYPE_CHECKING:
    from collections.abc import Generator

__all__ = (
    "FastAPIOffloadMiddleware",
    "VertebraPlugin",
    "enter_fastapi_server_lifespan",
)

_FASTPATH_ATTEMPTED_KEY = "_vertebra_fastpath_attempted"


class FastAPIOffloadMiddleware(BaseAsgiOffloadMiddleware):
    """Outer ASGI middleware executing CORS/OpenAPI offload and DirectRouteDispatcher dispatch for FastAPI."""

    __slots__ = ("_app_ref",)

    def __init__(
        self,
        app: Any,
        *,
        plugin: "VertebraPlugin",
        app_ref: Any = None,
    ) -> None:
        super().__init__(app, plugin=plugin)
        self._app_ref = app_ref

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Handle HTTP offload and DirectRouteDispatcher dispatch before falling back to FastAPI's router."""
        if scope.get("type") != "http":
            await self._next_app(scope, receive, send)
            return

        plan = self._plugin.offload_plan
        config = self._plugin.config
        fastpath = self._plugin.fastpath
        mount_prefix = fastpath._mount_prefix if fastpath is not None else ""
        method = str(scope.get("method", "GET")).upper()
        path = resolve_relative_path(scope, mount_prefix)
        raw_headers = scope.get("headers")
        cors_spec = plan.cors if (plan is not None and config.offload_cors and not is_rust_offload_active()) else None

        if (
            cors_spec is not None
            and method == "OPTIONS"
            and await self.handle_cors_preflight(cors_spec, raw_headers, method=method, send=send)
        ):
            return

        if (
            plan is not None
            and plan.openapi is not None
            and config.offload_openapi
            and method in ("GET", "HEAD")
            and path == plan.openapi.schema_path
        ):
            cors_headers = evaluate_cors_response_headers(cors_spec, raw_headers) if cors_spec is not None else ()
            await self.handle_openapi_request(
                plan.openapi,
                raw_headers,
                method=method,
                send=send,
                cors_headers=cors_headers,
            )
            return

        already_attempted = scope.get(_FASTPATH_ATTEMPTED_KEY) == id(fastpath) if fastpath is not None else False
        if fastpath is not None and config.enable_fastpath_bypass and not already_attempted:
            tracked_send = TrackedAsgiSend(send, cors_spec=cors_spec, raw_headers=raw_headers)
            result = await fastpath.dispatch(scope, receive, tracked_send)
            if result is not None:
                status_code, resp_headers, resp_body = result
                if cors_spec is not None:
                    cors_headers = evaluate_cors_response_headers(cors_spec, raw_headers)
                    if cors_headers:
                        resp_headers = append_missing_byte_headers(resp_headers, cors_headers)
                await send_asgi_direct(send, status_code, resp_headers, resp_body)
                return
            if is_asgi_send_started(tracked_send, send):
                return

        await self._next_app(scope, receive, send)


class VertebraPlugin:
    """FastAPI plugin enabling Rust offload, CompiledDependantPlan fastpath, and Scalar/Swagger/MCP docs."""

    __slots__ = (
        "_compiled_routes",
        "_config",
        "_fastpath",
        "_finalized_app",
        "_finalized_routes_sig",
        "_generated_openapi_schema",
        "_offload_plan",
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
        self._finalized_routes_sig: tuple[int, ...] = ()
        self._generated_openapi_schema: Any = None
        if app is not None:
            self.init_app(app)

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

    def init_app(self, app: Any) -> Any:
        """Attach Vertebra state, lifespan wrapper, ASGI offload middleware, and fastpath to a FastAPI app."""
        state = ensure_app_state(app)
        set_state_item(state, "vertebra_config", self._config)
        set_state_item(state, "vertebra_plugin", self)
        already_initialized = bool(get_state_item(state, "_vertebra_initialized"))

        if self._config.use_msgspec_json_response and hasattr(app, "router"):
            with contextlib.suppress(AttributeError, TypeError):
                app.router.default_response_class = fastapi_responses.JSONResponse

        if self._config.enable_health_endpoint:
            mount_starlette_health_endpoint(app, self._config.health_path)

        if self._config.openapi_config is not None:
            mount_docs_routes(app, self._config.openapi_config)

        if self._config.vite_config is not None:
            ViteExtension(config=self._config.vite_config).init_app(app)

        if self._config.webmcp_config is not None:
            mount_mcp_routes(app, webmcp_config=self._config.webmcp_config)

        if not already_initialized:
            wrap_asgi_lifespan(app, on_enter=self.ensure_finalized)
            set_state_item(state, "_vertebra_middleware_installed", _install_asgi_middleware(self, app))
            set_state_item(state, "_vertebra_initialized", True)

        init_offload_cfg = msgspec.structs.replace(self._config, offload_openapi=False)
        self._finalize(
            app,
            state,
            offload_config=init_offload_cfg,
            strip_python_middleware=False,
        )
        return app

    def ensure_finalized(self, app: Any) -> None:
        """Idempotently finalize route compilation, fastpath binding, and offload JSON on ``app``.

        Re-finalizes automatically when new routes are registered between calls (for example
        during an application's custom lifespan startup hook).
        """
        if app is None:
            return
        route_sig = self._routes_signature(app)
        if self._finalized_app is app and self._finalized_routes_sig == route_sig:
            return
        if (
            self._finalized_app is app
            and self._generated_openapi_schema is not None
            and getattr(app, "openapi_schema", None) is self._generated_openapi_schema
        ):
            with contextlib.suppress(AttributeError, TypeError):
                app.openapi_schema = None
        self._finalized_app = app
        self._finalized_routes_sig = route_sig
        state = ensure_app_state(app)
        self._finalize(
            app,
            state,
            offload_config=self._config,
            strip_python_middleware=is_rust_offload_active(),
            track_generated_openapi=True,
        )

    @contextlib.contextmanager
    def server_lifespan(self, app: Any) -> "Generator[None]":
        """Ensure acceleration state is finalized when entering server lifespan."""
        self.ensure_finalized(app)
        yield

    def _finalize(
        self,
        app: Any,
        state: Any,
        *,
        offload_config: VertebraConfig | None = None,
        strip_python_middleware: bool = False,
        track_generated_openapi: bool = False,
    ) -> None:
        resolved_offload_cfg = self._config if offload_config is None else offload_config
        had_cached_schema = getattr(app, "openapi_schema", None) is not None if track_generated_openapi else False
        self._offload_plan = offload_middlewares(
            app,
            config=resolved_offload_cfg,
            strip_python_middleware=strip_python_middleware,
        )
        if track_generated_openapi and not had_cached_schema:
            self._generated_openapi_schema = getattr(app, "openapi_schema", None)
        set_state_item(state, "vertebra_offload_config_json", self._offload_plan.to_server_config_json())

        self._router_table = extract_routes(app)
        if self._config.enable_compiled_dependencies:
            self._compiled_routes = compile_fastpath_routes(app, router_table=self._router_table)
        else:
            self._compiled_routes = {}

        if self._config.enable_fastpath_bypass:
            prev_prefix = self._fastpath._mount_prefix if self._fastpath is not None else ""
            bypass = DirectRouteDispatcher(
                self._router_table,
                app=app,
                compiled_routes=self._compiled_routes or None,
                mount_prefix=prev_prefix,
                sync_to_thread=self._config.sync_to_thread,
            )
            self._fastpath = bypass
            with contextlib.suppress(TypeError):
                set_attached_fastpath(app, bypass)
            if bool(get_state_item(state, "_vertebra_middleware_installed")) and callable(app):
                with contextlib.suppress(AttributeError, TypeError):
                    cast("Any", app).__vertebra_fastpath_attached__ = True
        else:
            self._fastpath = None

    @staticmethod
    def _routes_signature(app: Any) -> tuple[int, ...]:
        """Return a tuple of route object identities for idempotent route-table finalization checks."""
        routes = getattr(app, "routes", None)
        if routes is None and hasattr(app, "router"):
            routes = getattr(app.router, "routes", None)
        if not routes:
            return ()
        return tuple(id(r) for r in routes)


@contextlib.contextmanager
def enter_fastapi_server_lifespan(app: Any) -> "Generator[None]":
    """Finalize any registered VertebraPlugin on ``app`` before serving requests."""
    state = getattr(app, "state", None)
    plugin = get_state_item(state, "vertebra_plugin")
    if isinstance(plugin, VertebraPlugin):
        with plugin.server_lifespan(app):
            yield
        return
    yield


register_server_lifespan_hook("fastapi", enter_fastapi_server_lifespan)


def _install_asgi_middleware(plugin: VertebraPlugin, app: Any) -> bool:
    add_middleware = getattr(app, "add_middleware", None)
    if not callable(add_middleware):
        return False
    for mw in getattr(app, "user_middleware", None) or ():
        if getattr(mw, "cls", None) is FastAPIOffloadMiddleware:
            return True
    if getattr(app, "middleware_stack", None) is not None:
        return False
    add_middleware(FastAPIOffloadMiddleware, plugin=plugin, app_ref=app)
    return True
