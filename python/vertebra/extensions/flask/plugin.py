"""VertebraPlugin: unifies Rust route compilation, WSGI C-API fastpath, and ecosystem bridges."""

import contextlib
import weakref
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import Request, Response, WsgiEnviron, run_wsgi_callable
from vertebra.extensions.flask import json_provider as flask_json_provider
from vertebra.extensions.flask import sessions as flask_sessions
from vertebra.extensions.flask.fastpath import DirectRouteDispatcher
from vertebra.extensions.flask.mcp import ToolRegistry, WsgiMCPApp, attach_mcp_routes
from vertebra.extensions.flask.offload import offload_middlewares
from vertebra.extensions.flask.openapi import attach_openapi_docs
from vertebra.extensions.flask.router import RouteCompiler
from vertebra.extensions.flask.vite import ViteAssetBridge, attach_vite
from vertebra.server.routing.compiled import set_attached_fastpath
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from flask import Flask

    from vertebra.extensions.flask.mcp import MCPConfig
    from vertebra.extensions.flask.offload import OffloadPlan
    from vertebra.extensions.flask.openapi import OpenAPIConfig
    from vertebra.extensions.flask.router import CompiledRouter
    from vertebra.extensions.flask.vite import ViteConfig

__all__ = (
    "FlaskPluginState",
    "VertebraConfig",
    "VertebraPlugin",
)


class VertebraConfig(msgspec.Struct, frozen=True):
    """Configuration for the Vertebra Flask extension."""

    compile_routes: bool = True
    enable_fastpath: bool = True
    offload_middlewares: bool = True
    use_msgspec_json: bool = True
    session_store: Any | None = None
    static_url_path: str | None = None
    static_folder: str | None = None
    openapi: "OpenAPIConfig | None" = None
    mcp: "MCPConfig | None" = None
    vite: "ViteConfig | None" = None
    app_attribute: str = "vertebra"


class FlaskPluginState:
    """Per-application runtime state stored under ``app.extensions['vertebra']``."""

    __slots__ = (
        "compiler",
        "fastpath",
        "mcp_app",
        "mcp_registry",
        "offload_bundle",
        "openapi_schema",
        "original_wsgi_app",
        "plugin",
        "vite_bridge",
        "wrapped_wsgi_app",
    )

    def __init__(self, plugin: "VertebraPlugin") -> None:
        self.plugin = plugin
        self.compiler: RouteCompiler | None = None
        self.fastpath: DirectRouteDispatcher | None = None
        self.offload_bundle: OffloadPlan | None = None
        self.openapi_schema: dict[str, Any] | None = None
        self.mcp_registry: ToolRegistry | None = None
        self.mcp_app: WsgiMCPApp | None = None
        self.vite_bridge: ViteAssetBridge | None = None
        self.original_wsgi_app: Callable[..., Iterable[bytes]] | None = None
        self.wrapped_wsgi_app: Callable[..., Iterable[bytes]] | None = None


class VertebraPlugin:
    """Vertebra integration plugin for Flask applications."""

    __slots__ = (
        "_app",
        "_app_states",
        "_compiler",
        "_config",
        "_fastpath",
        "_mcp_app",
        "_mcp_registry",
        "_offload_bundle",
        "_openapi_schema",
        "_original_wsgi_app",
        "_vite_bridge",
    )

    def __init__(
        self,
        app: "Flask | Any" = None,
        config: VertebraConfig | None = None,
    ) -> None:
        self._config = config or VertebraConfig()
        self._app: Any = None
        self._app_states: weakref.WeakKeyDictionary[Any, FlaskPluginState] = weakref.WeakKeyDictionary()
        self._compiler: RouteCompiler | None = None
        self._fastpath: DirectRouteDispatcher | None = None
        self._offload_bundle: OffloadPlan | None = None
        self._openapi_schema: dict[str, Any] | None = None
        self._mcp_registry: ToolRegistry | None = None
        self._mcp_app: WsgiMCPApp | None = None
        self._vite_bridge: ViteAssetBridge | None = None
        self._original_wsgi_app: Callable[..., Iterable[bytes]] | None = None
        if app is not None:
            self.init_app(app)

    @property
    def config(self) -> VertebraConfig:
        """Active ``VertebraConfig``."""
        return self._config

    @property
    def compiler(self) -> RouteCompiler | None:
        """``RouteCompiler`` instance for the most recently bound application."""
        return self._compiler

    @property
    def compiled_router(self) -> "CompiledRouter | None":
        """Compiled ``CompiledRouter``."""
        return self._compiler.router if self._compiler is not None else None

    @property
    def fastpath(self) -> DirectRouteDispatcher | None:
        """``DirectRouteDispatcher`` for the most recently bound application."""
        return self._fastpath

    @property
    def offload_bundle(self) -> "OffloadPlan | None":
        """``OffloadPlan`` for the most recently bound application."""
        return self._offload_bundle

    @property
    def openapi_schema(self) -> dict[str, Any] | None:
        """Generated OpenAPI 3.1.0 schema dictionary when configured."""
        return self._openapi_schema

    @property
    def mcp_registry(self) -> ToolRegistry | None:
        """``ToolRegistry`` when MCP is configured."""
        return self._mcp_registry

    @property
    def vite_bridge(self) -> ViteAssetBridge | None:
        """``ViteAssetBridge`` when Vite is configured."""
        return self._vite_bridge

    def get_app_state(self, app: "Flask | Any") -> FlaskPluginState | None:
        """Return the per-application ``FlaskPluginState`` for ``app`` when registered."""
        extensions = getattr(app, "extensions", None)
        if isinstance(extensions, dict):
            existing = extensions.get("vertebra")
            if isinstance(existing, FlaskPluginState):
                return existing
        with contextlib.suppress(TypeError):
            return self._app_states.get(app)
        return None

    def init_app(self, app: "Flask | Any") -> "VertebraPlugin":
        """Idempotently bind this ``VertebraPlugin`` to a Flask application with isolated per-app state."""
        ensure_module("flask", package="flask")
        state = self.get_app_state(app)
        if state is None:
            state = FlaskPluginState(self)
        else:
            state.plugin = self

        if self._config.use_msgspec_json and hasattr(app, "json"):
            provider_cls = flask_json_provider.JSONProvider
            if not isinstance(app.json, provider_cls):
                with contextlib.suppress(AttributeError, TypeError):
                    app.json = provider_cls(app)

        if self._config.session_store is not None and hasattr(app, "session_interface"):
            with contextlib.suppress(AttributeError, TypeError):
                app.session_interface = flask_sessions.CacheSessionInterface(store=self._config.session_store)

        if self._config.vite is not None:
            state.vite_bridge = attach_vite(app, self._config.vite)
        if self._config.mcp is not None:
            state.mcp_registry = attach_mcp_routes(app, self._config.mcp)
            state.mcp_app = getattr(state.mcp_registry, "_mcp_app", None)
        if self._config.openapi is not None:
            state.openapi_schema = attach_openapi_docs(app, self._config.openapi)
        else:
            state.openapi_schema = None

        if self._config.compile_routes:
            compiler = RouteCompiler()
            compiler.compile_app(app)
            state.compiler = compiler
            if self._config.enable_fastpath:
                prev_prefix = state.fastpath._mount_prefix if state.fastpath is not None else ""
                state.fastpath = DirectRouteDispatcher(compiler, mount_prefix=prev_prefix)
                with contextlib.suppress(TypeError):
                    set_attached_fastpath(app, state.fastpath)
            else:
                state.fastpath = None
        else:
            state.compiler = None
            state.fastpath = None

        if self._config.offload_middlewares:
            openapi_path = self._config.openapi.schema_path if self._config.openapi is not None else "/openapi.json"
            state.offload_bundle = offload_middlewares(
                app,
                openapi_schema=state.openapi_schema,
                openapi_path=openapi_path,
                static_folder=self._config.static_folder,
                static_url_path=self._config.static_url_path,
            )
        else:
            state.offload_bundle = None

        current_wsgi = getattr(app, "wsgi_app", None)
        if callable(current_wsgi):
            if state.wrapped_wsgi_app is not None and current_wsgi is state.wrapped_wsgi_app:
                self._sync_wsgi_fastpath_attrs(app, state.wrapped_wsgi_app, state.fastpath)
            else:
                base_wsgi = (
                    state.original_wsgi_app
                    if state.original_wsgi_app is not None
                    else cast("Callable[..., Iterable[bytes]]", current_wsgi)
                )
                state.original_wsgi_app = base_wsgi
                wrapped = self._wrap_wsgi_app(base_wsgi, state)
                self._sync_wsgi_fastpath_attrs(app, wrapped, state.fastpath)
                state.wrapped_wsgi_app = wrapped
                cast("Any", app).wsgi_app = wrapped

        setattr(app, self._config.app_attribute, self)
        extensions = getattr(app, "extensions", None)
        if isinstance(extensions, dict):
            extensions["vertebra"] = state
        with contextlib.suppress(TypeError):
            self._app_states[app] = state

        self._app = app
        self._compiler = state.compiler
        self._fastpath = state.fastpath
        self._offload_bundle = state.offload_bundle
        self._openapi_schema = state.openapi_schema
        self._mcp_registry = state.mcp_registry
        self._mcp_app = state.mcp_app
        self._vite_bridge = state.vite_bridge
        self._original_wsgi_app = state.original_wsgi_app
        return self

    def handle_request(self, request: Request, *, app: "Flask | Any" = None) -> Response:
        """Dispatch a Vertebra ``Request`` via fastpath or fallback to ``run_wsgi_callable``."""
        target_app = app if app is not None else self._app
        state = self.get_app_state(target_app) if target_app is not None else None
        mcp_app = state.mcp_app if state is not None else self._mcp_app
        fastpath = state.fastpath if state is not None else self._fastpath
        if mcp_app is not None and self._config.mcp is not None and request.path == self._config.mcp.path:
            return mcp_app.handle_vertebra_request(request)
        if fastpath is not None:
            fast_resp = fastpath.dispatch(request)
            if fast_resp is not None:
                return fast_resp
        environ = request.wsgi_environ()
        wsgi_target = getattr(target_app, "wsgi_app", target_app)
        return run_wsgi_callable(wsgi_target, environ, int(request.request_id))

    @staticmethod
    def _sync_wsgi_fastpath_attrs(
        app: Any,
        wrapped_wsgi: "Callable[..., Iterable[bytes]]",
        fastpath: DirectRouteDispatcher | None,
    ) -> None:
        dyn_wsgi = cast("Any", wrapped_wsgi)
        dyn_wsgi.__vertebra_fastpath_attached__ = True
        if fastpath is not None:
            set_attached_fastpath(dyn_wsgi, fastpath)
        with contextlib.suppress(AttributeError, TypeError):
            app.__vertebra_fastpath_attached__ = True

    def _wrap_wsgi_app(
        self,
        inner_wsgi: "Callable[..., Iterable[bytes]]",
        state: FlaskPluginState,
    ) -> "Callable[..., Iterable[bytes]]":
        """Wrap ``app.wsgi_app`` using per-app ``FlaskPluginState`` for multi-app safety."""
        mcp_path = self._config.mcp.path if self._config.mcp is not None else None

        def _wsgi_entry(
            environ: WsgiEnviron | dict[str, Any],
            start_response: "Callable[..., Any]",
        ) -> "Iterable[bytes]":
            if (
                state.mcp_app is not None
                and mcp_path is not None
                and str(environ.get("PATH_INFO", "/") or "/") == mcp_path
            ):
                return state.mcp_app(environ, start_response)
            if state.fastpath is not None:
                fast_chunks = state.fastpath.dispatch_wsgi(environ, start_response)
                if fast_chunks is not None:
                    return fast_chunks
            return inner_wsgi(environ, start_response)

        return _wsgi_entry
