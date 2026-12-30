"""Litestar plugin activating Vertebra Rust accelerations and CLI server lifespan hooks."""

import contextlib
import importlib.metadata
import os
import sys
import threading
from typing import TYPE_CHECKING, Any, Self, cast

from vertebra.agent.plugin import AgentPlugin, register_host_adapter
from vertebra.extensions.litestar import channels as litestar_channels
from vertebra.extensions.litestar.agent import on_litestar_app_init
from vertebra.extensions.litestar.config import VertebraConfig
from vertebra.extensions.litestar.fastpath import (
    CompiledRoute,
    DirectRouteDispatcher,
    compile_fastpath_routes,
)
from vertebra.extensions.litestar.mcp import LitestarA2AMount, configure_app_mcp
from vertebra.extensions.litestar.offload import (
    OffloadPlan,
    _has_app_blocking_middleware,
    offload_middlewares,
)
from vertebra.extensions.litestar.router import _claim_autowire_plugins, extract_routes
from vertebra.extensions.litestar.store import swap_response_cache_store
from vertebra.framework import stores as framework_stores
from vertebra.server.offload import is_rust_offload_active
from vertebra.server.routing.compiled import FASTPATH_ATTR, get_attached_fastpath, set_attached_fastpath
from vertebra.server.worker.lifespan import register_server_lifespan_hook
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

__all__ = (
    "VertebraPlugin",
    "enter_litestar_server_lifespan",
    "register_litestar_cli_builder",
)

type LitestarCliBuilder = "Callable[[VertebraPlugin, Callable[..., contextlib.AbstractContextManager[None]]], Any]"

_LITESTAR_CLI_BUILDER_GROUP = "vertebra.cli.litestar"
_LITESTAR_CLI_BUILDER: LitestarCliBuilder | None = None
_PLUGIN_SUBCLASS_LOCK = threading.Lock()
_PLUGIN_SUBCLASS_CACHE: dict[tuple[type[Any], tuple[type[Any], ...]], type[Any]] = {}
_OBJECT_CLASS: Any = object.__dict__["__class__"]


def _resolve_plugin_subclass[T](cls: type[T]) -> type[T]:
    plugins_mod = sys.modules.get("litestar.plugins")
    if plugins_mod is None:
        return cls
    candidates: list[type[Any]] = []
    for attr_name in ("InitPlugin", "CLIPlugin"):
        base = getattr(plugins_mod, attr_name, None)
        if isinstance(base, type) and base not in candidates:
            candidates.append(base)
    missing_bases = tuple(
        base
        for base in candidates
        if base not in cls.__mro__ and not any(other is not base and base in other.__mro__ for other in candidates)
    )
    if not missing_bases:
        return cls
    key = (cls, missing_bases)
    cached = _PLUGIN_SUBCLASS_CACHE.get(key)
    if cached is not None:
        return cast("type[T]", cached)
    with _PLUGIN_SUBCLASS_LOCK:
        cached = _PLUGIN_SUBCLASS_CACHE.get(key)
        if cached is not None:
            return cast("type[T]", cached)
        namespace: dict[str, Any] = {
            "__class__": _OBJECT_CLASS,
            "__module__": cls.__module__,
            "__qualname__": cls.__qualname__,
        }
        if all("__slots__" in base.__dict__ for base in missing_bases):
            namespace["__slots__"] = ()
        subcls = type(cls.__name__, (cls, *missing_bases), namespace)
        _PLUGIN_SUBCLASS_CACHE[key] = subcls
        return cast("type[T]", subcls)


def register_litestar_cli_builder(builder: LitestarCliBuilder) -> None:
    """Register the CLI builder used by ``VertebraPlugin.on_cli_init``."""
    global _LITESTAR_CLI_BUILDER
    _LITESTAR_CLI_BUILDER = builder


def _resolve_litestar_cli_builder() -> "LitestarCliBuilder | None":
    if _LITESTAR_CLI_BUILDER is not None:
        return _LITESTAR_CLI_BUILDER
    try:
        eps = importlib.metadata.entry_points(group=_LITESTAR_CLI_BUILDER_GROUP)
    except ImportError:
        return None
    for ep in eps:
        try:
            candidate = ep.load()
        except ImportError:
            continue
        if callable(candidate):
            register_litestar_cli_builder(cast("LitestarCliBuilder", candidate))
            return _LITESTAR_CLI_BUILDER
    return None


class VertebraPlugin:
    """Litestar plugin enabling zero-GIL Rust offload, direct handler dispatch, and CLI lifespans."""

    __slots__ = ("_compiled_routes", "_config", "_finalize_lock", "_finalized_app", "_offload_plan", "_router_table")

    def __new__(cls, *args: Any, **kwargs: Any) -> Self:
        """Lazily bind Litestar InitPlugin and CLIPlugin bases without eager module imports."""
        _ = (args, kwargs)
        return super().__new__(_resolve_plugin_subclass(cls))

    def __init__(self, config: VertebraConfig | None = None) -> None:
        framework_stores._register_stores()
        self._config = config or VertebraConfig()
        self._offload_plan: OffloadPlan | None = None
        self._compiled_routes: dict[int, CompiledRoute] = {}
        self._router_table: Any = None
        self._finalized_app: Any = None
        self._finalize_lock = threading.RLock()

    if not TYPE_CHECKING:

        @property
        def __class__(self) -> type[Self]:
            """Resolve Litestar plugin bases once ``litestar.plugins`` has been imported."""
            return cast("type[Self]", _resolve_plugin_subclass(type(self)))

        @__class__.setter
        def __class__(self, value: type[Self]) -> None:
            """Delegate dynamic class reassignment to ``object.__class__``."""
            _OBJECT_CLASS.__set__(self, value)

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
    def router_table(self) -> Any:
        """Extracted router table if fastpath bypass is enabled."""
        return self._router_table

    @property
    def finalized_app(self) -> Any:
        """Finalized Litestar application instance, or ``None`` before finalization."""
        return self._finalized_app

    def on_app_init(self, app_config: Any) -> Any:
        """Intercept CompressionConfig and CORSConfig before Litestar builds its routing trie."""
        framework_stores._register_stores()
        app_config.state["vertebra_config"] = self._config
        app_config.state["vertebra_plugin"] = self

        blocked_by_middleware = _has_app_blocking_middleware(app_config)
        if (
            self._config.offload_compression
            and app_config.compression_config is not None
            and not app_config.before_send
            and not blocked_by_middleware
        ):
            backend = str(getattr(app_config.compression_config, "backend", "gzip") or "gzip").strip().lower()
            if backend in {"gzip", "brotli", "br", "zstd"}:
                app_config.state["_vertebra_offloaded_compression_config"] = app_config.compression_config
                if is_rust_offload_active():
                    app_config.compression_config = None

        if self._config.offload_cors and app_config.cors_config is not None and not blocked_by_middleware:
            cors_cfg = app_config.cors_config
            allow_origins = tuple(str(x) for x in getattr(cors_cfg, "allow_origins", ()))
            allow_credentials = bool(getattr(cors_cfg, "allow_credentials", False))
            if not (allow_credentials and "*" in allow_origins):
                app_config.state["_vertebra_offloaded_cors_config"] = cors_cfg
                if is_rust_offload_active() and not app_config.before_send:
                    app_config.cors_config = None

        if self._config.enable_health_endpoint:
            health_path = self._config.health_path
            litestar_get = _load_litestar_get()

            @litestar_get(health_path, include_in_schema=False)
            async def _vertebra_health_probe() -> dict[str, str]:
                return {"status": "ok"}

            _vertebra_health_probe.opt["exclude_from_auth"] = True
            app_config.route_handlers.append(_vertebra_health_probe)

        if self._config.mcp_config is not None:
            mcp_mod = import_optional("litestar_mcp")
            litestar_mcp_cls = getattr(mcp_mod, "LitestarMCP", None) if mcp_mod is not None else None
            if litestar_mcp_cls is None:
                raise MissingDependencyError("litestar-mcp")
            configure_app_mcp(app_config, self._config.mcp_config)

        if self._config.a2a_config is not None:
            mount = self._config.a2a_config
            a2a_plugin: Any
            litestar_a2a_cls = getattr(import_optional("litestar_mcp"), "LitestarA2A", None)
            if isinstance(mount, LitestarA2AMount):
                a2a_plugin = mount.build_plugin()
            elif isinstance(litestar_a2a_cls, type) and isinstance(mount, litestar_a2a_cls):
                a2a_plugin = mount
            else:
                raise TypeError("VertebraConfig.a2a_config requires a LitestarA2AMount or LitestarA2A plugin")
            plugins = getattr(app_config, "plugins", None)
            if isinstance(plugins, list) and a2a_plugin not in plugins:
                plugins.append(a2a_plugin)
            app_config.state["litestar_a2a_plugin"] = a2a_plugin

        if self._config.agent_config is not None:
            agent_plugin = (
                self._config.agent_config
                if isinstance(self._config.agent_config, AgentPlugin)
                else AgentPlugin(self._config.agent_config)
            )
            agent_plugin.on_app_init(app_config)

        for raw_plugin, original_on_init in _claim_autowire_plugins(app_config):
            with contextlib.suppress(AttributeError, TypeError):
                raw_plugin.on_app_init = lambda cfg: cfg
            app_config = original_on_init(app_config)

        if self._config.swap_memory_channels:
            self._swap_memory_channels(app_config)

        if self._config.enable_fastpath_bypass:
            try:
                self._router_table = extract_routes(app_config)
            except (AttributeError, TypeError, ValueError, KeyError):
                self._router_table = None
            app_config.state[FASTPATH_ATTR] = DirectRouteDispatcher(self._router_table)

        self._offload_plan = offload_middlewares(
            app_config,
            config=self._config,
            strip_python_middleware=False,
        )
        app_config.state["vertebra_offload_config_json"] = self._offload_plan.to_server_config_json()

        lifespan_hooks = getattr(app_config, "lifespan", None)
        if isinstance(lifespan_hooks, list):
            plugin_ref = self

            @contextlib.asynccontextmanager
            async def _vertebra_finalize_lifespan(app: Any) -> "AsyncGenerator[None]":
                plugin_ref.ensure_finalized(app)
                yield

            lifespan_hooks.append(_vertebra_finalize_lifespan)

        return app_config

    def ensure_finalized(self, app: Any) -> None:
        """Idempotently finalize route compilation, fastpath binding, and offload JSON on ``app``."""
        if app is None:
            return
        with self._finalize_lock:
            if self._finalized_app is app:
                return
            self._finalize_app_acceleration(app)
            self._finalized_app = app

    def on_cli_init(self, cli: Any) -> None:
        """Override Litestar's default ``run`` command so ``litestar run`` launches the Vertebra supervisor."""
        if getattr(cli, "_is_vertebra_cli", False) or getattr(cli, "name", None) in {"vtb", "cli"}:
            return
        add_cmd = getattr(cli, "add_command", None)
        if callable(add_cmd):
            builder = _resolve_litestar_cli_builder()
            if builder is not None:
                add_cmd(builder(self, enter_litestar_server_lifespan), name="run")

    @contextlib.contextmanager
    def server_lifespan(self, app: Any) -> "Generator[None]":
        """Ensure acceleration state is finalized when entering Litestar's server lifespan."""
        self.ensure_finalized(app)
        yield

    def _swap_memory_channels(self, app_config: Any) -> None:
        configured_plugins = getattr(app_config, "plugins", None) or ()
        mem_mod = import_optional("litestar.channels.backends.memory")
        mem_backend_cls = getattr(mem_mod, "MemoryChannelsBackend", None) if mem_mod is not None else None
        for raw_plugin in configured_plugins:
            backend = getattr(raw_plugin, "_backend", None)
            if backend is None:
                continue
            is_memory_backend = (
                isinstance(backend, mem_backend_cls)
                if mem_backend_cls is not None
                else type(backend).__name__ == "MemoryChannelsBackend"
            )
            if is_memory_backend:
                history = int(getattr(backend, "_max_history_length", getattr(backend, "history", 0)) or 0)
                raw_plugin._backend = litestar_channels.ChannelsBackend(history=history)

    def _finalize_app_acceleration(self, app: Any) -> None:
        rust_active = is_rust_offload_active()
        self._offload_plan = offload_middlewares(
            app,
            config=self._config,
            strip_python_middleware=rust_active,
        )
        offload_json = self._offload_plan.to_server_config_json()
        state = getattr(app, "state", None)
        if state is not None:
            with contextlib.suppress(TypeError, AttributeError):
                state["vertebra_offload_config_json"] = offload_json

        if self._config.swap_memory_response_cache:
            swap_response_cache_store(app)
        if self._config.enable_direct_handler_fastpath:
            self._compiled_routes = compile_fastpath_routes(app)

        if self._config.enable_fastpath_bypass:
            try:
                self._router_table = extract_routes(app)
            except (AttributeError, TypeError, ValueError, KeyError):
                self._router_table = None

            bypass: DirectRouteDispatcher | None = None
            existing = get_attached_fastpath(app)
            if isinstance(existing, DirectRouteDispatcher):
                bypass = existing

            if bypass is None:
                bypass = DirectRouteDispatcher(
                    self._router_table,
                    app=app,
                    compiled_routes=self._compiled_routes or None,
                )
            else:
                bypass.bind_app(
                    app,
                    router_table=self._router_table,
                    compiled_routes=self._compiled_routes or None,
                )

            with contextlib.suppress(TypeError):
                set_attached_fastpath(app, bypass)


@contextlib.contextmanager
def enter_litestar_server_lifespan(app: Any, *, app_path: str | None = None) -> "Generator[None]":
    """Export LITESTAR_APP and enter all registered CLIPlugin.server_lifespan context managers."""
    saved_env = {key: os.environ.get(key) for key in ("LITESTAR_APP", "VERTEBRA_APP", "VERTEBRA_OFFLOAD_CONFIG")}
    try:
        if app_path:
            os.environ["LITESTAR_APP"] = app_path
            os.environ["VERTEBRA_APP"] = app_path

        plugins = getattr(app, "plugins", None)
        state = getattr(app, "state", None)
        candidates: list[Any] = []
        if plugins is not None:
            candidates.extend(getattr(plugins, "cli", None) or ())
            raw_list = getattr(plugins, "plugins", None)
            if raw_list is None and hasattr(plugins, "__iter__"):
                raw_list = list(plugins)
            candidates.extend(raw_list or ())
        if state is not None and hasattr(state, "get"):
            state_plugin = state.get("vertebra_plugin")
            if state_plugin is not None:
                candidates.append(state_plugin)

        cli_plugins: list[Any] = []
        seen: set[int] = set()
        for p in candidates:
            if id(p) not in seen and hasattr(p, "server_lifespan"):
                seen.add(id(p))
                cli_plugins.append(p)

        with contextlib.ExitStack() as stack:
            for plugin in cli_plugins:
                lifespan_fn = getattr(plugin, "server_lifespan", None)
                if callable(lifespan_fn):
                    stack.enter_context(cast("contextlib.AbstractContextManager[Any]", lifespan_fn(app)))
            if state is not None and hasattr(state, "get"):
                offload_json = state.get("vertebra_offload_config_json")
                if isinstance(offload_json, str) and offload_json:
                    os.environ["VERTEBRA_OFFLOAD_CONFIG"] = offload_json
            yield
    finally:
        for key, prev_val in saved_env.items():
            if prev_val is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = prev_val


def _load_litestar_get() -> "Callable[..., Callable[[Callable[..., Any]], Any]]":
    mod = ensure_module("litestar", package="litestar")
    get_fn: Callable[..., Callable[[Callable[..., Any]], Any]] = mod.get
    return get_fn


register_host_adapter("litestar", on_litestar_app_init)
register_server_lifespan_hook("litestar", enter_litestar_server_lifespan)
