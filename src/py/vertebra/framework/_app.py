"""Application container for Vertebra.

Provides routing, Controller and ProcedureRouter registration, hierarchical DI,
sub-application mounting, handler ID indexing, and startup/shutdown lifecycle hooks.
"""

import contextlib
import functools
import inspect
import logging
import os
import threading
from collections.abc import Awaitable, Callable, Collection, Generator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

import vertebra._vertebra as _native_ext
from vertebra._vertebra import Request, Response, discovery_publish
from vertebra.framework._config import AppConfig, CrossOriginIsolationMode, CrossOriginIsolationPolicy
from vertebra.framework._exceptions import (
    ExceptionHandler,
    NoRouteMatchFoundException,
    NotFoundException,
    RouteNameCollisionError,
)
from vertebra.framework._plugins import (
    CLIPluginProtocol,
    DIPlugin,
    InitPluginProtocol,
    MsgspecDIPlugin,
    OpenAPISchemaPlugin,
    PluginRegistry,
    ReceiveRoutePlugin,
    SerializationPlugin,
)
from vertebra.framework._router import (
    WEBSOCKET_METHOD,
    Controller,
    DependencyInput,
    ParametersInput,
    Route,
    Router,
    TypeEncodersInput,
    _compile_path_template,
    _make_handler_id,
    _merge_layer_auth_opt,
    _normalize_path,
    _websocket_route_builder,
    is_servable_websocket_handler,
    normalize_prefix,
    validate_websocket_options,
)
from vertebra.framework._websocket import WEBSOCKET_AUTHORIZATION_STATE_KEY, WEBSOCKET_STATE_KEY, WebSocket
from vertebra.framework.di import (
    DEFAULT_SCOPES,
    DependencyKey,
    DIContext,
    DIRegistry,
    Provider,
    check_divergence,
    coerce_dependencies,
)
from vertebra.framework.params import LayerParameters, coerce_layer_parameters
from vertebra.framework.procedures import Procedure, ProcedureRouter
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security._policy import RUNTIME_PLAN_OPT_KEY
from vertebra.framework.security._principal import AuthorizationSnapshot
from vertebra.framework.security.plugin import _SECURITY_CONTEXT_STATE_KEY
from vertebra.framework.security.websocket import WebSocketConnectAuthorization, WebSocketSecurityConfig
from vertebra.typing import ImproperConfigurationError, LifecycleHook
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import encode_grpc_frame_into

if TYPE_CHECKING:
    from vertebra.framework.middleware._config import (
        AllowedHostsConfig,
        CompressionConfig,
        CORSConfig,
        ProxyHeadersConfig,
    )
    from vertebra.framework.middleware._types import MiddlewareCallable, MiddlewareInput
    from vertebra.framework.security._policy import AuthenticationPolicy
    from vertebra.server._discovery import DiscoveryDocument
    from vertebra.server._offload import OffloadPlan, StaticMountOffloadSpec
    from vertebra.telemetry.logger import RequestLoggingConfig

__all__ = (
    "CrossOriginIsolationPolicy",
    "FlattenedMountRoute",
    "HandlerInfo",
    "LifecycleHook",
    "MountAncestor",
    "State",
    "Vertebra",
    "_make_handler_id",
)

logger = logging.getLogger(__name__)
_RESERVED_HANDLER_ID_BASE: int = 0xFFFE_0000_0000_0000
discovery_withdraw: Callable[[str, str], bool] = cast("Any", _native_ext).discovery_withdraw
normalize_request_path: Callable[[str], str] = cast("Any", _native_ext).normalize_request_path


class State(dict[str, Any]):
    """Mutable application state dictionary seeded at app scope."""

    __slots__ = ()


class HandlerInfo(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    """Metadata stored per registered handler, serializable via msgspec."""

    handler_id: int
    method: str
    path: str
    handler_name: str
    sync_to_thread: bool = False


class MountAncestor(msgspec.Struct, frozen=True):
    """Mounted ``Vertebra`` ancestor along a flattened route's mount chain."""

    app: "Vertebra"
    relative_prefix: str


class FlattenedMountRoute(msgspec.Struct, frozen=True):
    """Mounted ``Vertebra`` route flattened into the root ingress routing table."""

    handler_id: int
    method: str
    full_path: str
    ancestors: tuple[MountAncestor, ...]
    child_handler_id: int
    child_handler: HandlerInfo
    child_callable: Callable[..., Any]


def _normalize_mount_prefix(prefix: str) -> str:
    """Normalize and validate a mount prefix, permitting typed parameter segments.

    Args:
        prefix: Raw mount prefix such as ``"/api"`` or ``"/tenants/{tenant_id:int}"``.

    Returns:
        Empty string for root mounts or a leading-slash path without repeated or trailing slashes.

    Raises:
        ValueError: If any parameter segment contains unmatched braces, empty names, or empty types.
    """
    cleaned = prefix.strip()
    if not cleaned:
        return ""
    if not cleaned.startswith("/"):
        cleaned = f"/{cleaned}"
    while "//" in cleaned:
        cleaned = cleaned.replace("//", "/")
    cleaned = cleaned.rstrip("/")
    if not cleaned:
        return ""
    for segment in cleaned[1:].split("/"):
        if "{" not in segment and "}" not in segment:
            continue
        if not (segment.startswith("{") and segment.endswith("}")):
            msg = f"Invalid parameterized mount prefix segment {segment!r} in {prefix!r}"
            raise ValueError(msg)
        inner = segment[1:-1]
        if "{" in inner or "}" in inner:
            msg = f"Nested braces are not allowed in mount prefix segment {segment!r} in {prefix!r}"
            raise ValueError(msg)
        inner = inner.strip()
        if not inner:
            msg = f"Empty parameter segment in mount prefix {prefix!r}"
            raise ValueError(msg)
        if ":" in inner:
            name, param_type = inner.split(":", 1)
            if not name.strip() or not param_type.strip():
                msg = f"Invalid parameter expression {segment!r} in mount prefix {prefix!r}"
                raise ValueError(msg)
    return cleaned


def _join_mount_prefix(parent_prefix: str, relative_prefix: str) -> str:
    """Join two normalized mount prefixes without duplicate or trailing slashes."""
    if not parent_prefix:
        return relative_prefix
    if not relative_prefix:
        return parent_prefix
    joined = f"{parent_prefix}{relative_prefix}"
    while "//" in joined:
        joined = joined.replace("//", "/")
    return joined.rstrip("/")


def _join_route_path(prefix: str, route_path: str) -> str:
    """Join a normalized mount prefix with a child route path."""
    if not prefix:
        joined = route_path
    elif route_path == "/":
        joined = prefix
    else:
        joined = f"{prefix}{route_path}"
    while "//" in joined:
        joined = joined.replace("//", "/")
    return joined or "/"


class Vertebra:
    """High-performance application container for routing, DI, procedures, plugins, and lifecycle hooks."""

    __slots__ = (
        "__weakref__",
        "_after_exception",
        "_allowed_hosts_config",
        "_before_send",
        "_compression_config",
        "_controllers",
        "_cors_config",
        "_cross_origin_isolation",
        "_databases",
        "_debug",
        "_dependencies",
        "_dependency_context",
        "_dependency_registry",
        "_dependency_scopes",
        "_di_check_graph_divergence",
        "_di_check_graph_divergence_ignore",
        "_discovery_documents",
        "_discovery_lock",
        "_discovery_revision",
        "_exception_handlers",
        "_guards",
        "_handler_index",
        "_handlers",
        "_middleware",
        "_mount_paths",
        "_mounts",
        "_openapi_builder",
        "_openapi_config",
        "_opt",
        "_parameters",
        "_plugins",
        "_procedure_router",
        "_proxy_headers_config",
        "_request_logging_config",
        "_route_di_registries",
        "_route_layers",
        "_routers",
        "_routes",
        "_routes_by_name",
        "_shutdown_hooks",
        "_startup_hooks",
        "_state",
        "_static_mounts",
        "_stores",
        "_tags",
        "_type_encoders",
        "_websocket_handlers",
        "_websocket_routes",
        "_welcome_route_active",
    )

    def __init__(
        self,
        route_handlers: Sequence[Any] = (),
        *,
        dependencies: DependencyInput = None,
        dependency_scopes: Sequence[str] = DEFAULT_SCOPES,
        di_check_graph_divergence: Literal["warn", "raise", False] = "warn",
        di_check_graph_divergence_ignore: Collection[DependencyKey] = (),
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        cors_config: "CORSConfig | None" = None,
        compression_config: "CompressionConfig | None" = None,
        proxy_headers_config: "ProxyHeadersConfig | None" = None,
        allowed_hosts_config: "AllowedHostsConfig | None" = None,
        request_logging_config: "RequestLoggingConfig | None" = None,
        exception_handlers: Mapping[int | type[Exception], Callable[..., Any]] | None = None,
        after_exception: Sequence[Callable[..., Any]] = (),
        before_send: Sequence[Callable[..., Any]] = (),
        on_startup: Sequence[LifecycleHook] = (),
        on_shutdown: Sequence[LifecycleHook] = (),
        plugins: Sequence[Any] = (),
        state: Mapping[str, Any] | None = None,
        stores: Mapping[str, Any] | None = None,
        openapi_config: Any = None,
        type_encoders: TypeEncodersInput = None,
        opt: Mapping[str, Any] | None = None,
        auth: "AuthenticationPolicy | None" = None,
        parameters: ParametersInput = None,
        tags: Sequence[str] = (),
        on_app_init: Sequence[Callable[[AppConfig], AppConfig]] = (),
        discovery_documents: Sequence[Any] = (),
        on_app_ready: Sequence[Callable[[Any], None]] = (),
        static_mounts: "Sequence[StaticMountOffloadSpec]" = (),
        debug: bool = False,
        cross_origin_isolation: CrossOriginIsolationMode | CrossOriginIsolationPolicy = "off",
    ) -> None:
        """Initialize a Vertebra application via the mutable AppConfig and plugin pipeline."""
        initial_parameters = list(coerce_layer_parameters(parameters))
        initial_opt = _merge_layer_auth_opt(opt, auth, layer="Vertebra")
        app_config = AppConfig(
            route_handlers=list(route_handlers),
            dependencies=coerce_dependencies(dependencies),
            dependency_scopes=tuple(dependency_scopes),
            di_check_graph_divergence=di_check_graph_divergence,
            di_check_graph_divergence_ignore=list(di_check_graph_divergence_ignore),
            guards=list(guards) if guards else [],
            middleware=list(middleware) if middleware else [],
            cors_config=cors_config,
            compression_config=compression_config,
            proxy_headers_config=proxy_headers_config,
            allowed_hosts_config=allowed_hosts_config,
            request_logging_config=request_logging_config,
            exception_handlers=dict(exception_handlers) if exception_handlers else {},
            after_exception=list(after_exception),
            before_send=list(before_send),
            on_startup=list(on_startup),
            on_shutdown=list(on_shutdown),
            plugins=list(plugins),
            state=dict(state) if state else {},
            stores=dict(stores) if stores else {},
            openapi_config=openapi_config,
            type_encoders=dict(type_encoders) if type_encoders else {},
            opt=initial_opt,
            parameters=initial_parameters,
            debug=bool(debug),
            cross_origin_isolation=cross_origin_isolation,
            tags=list(tags),
            on_app_init=list(on_app_init),
            discovery_documents=list(discovery_documents),
            on_app_ready=list(on_app_ready),
            static_mounts=list(static_mounts),
        )

        if not any(isinstance(plugin, MsgspecDIPlugin) for plugin in app_config.plugins):
            app_config.plugins.append(MsgspecDIPlugin())

        openapi_plugin_cls: Any = None
        if app_config.openapi_config is not None:
            openapi_mod = import_module("vertebra.framework.openapi")
            openapi_plugin_cls = openapi_mod.OpenAPIPlugin
            if not any(isinstance(plugin, openapi_plugin_cls) for plugin in app_config.plugins):
                app_config.plugins.append(openapi_plugin_cls(app_config.openapi_config))

        for hook in list(app_config.on_app_init):
            updated: Any = hook(app_config)
            if isinstance(updated, AppConfig):
                app_config = updated

        app_config = self._run_dynamic_plugin_init(app_config, seen=set())

        self._debug: bool = bool(app_config.debug)
        self._cross_origin_isolation = (
            app_config.cross_origin_isolation
            if isinstance(app_config.cross_origin_isolation, CrossOriginIsolationPolicy)
            else CrossOriginIsolationPolicy(mode=app_config.cross_origin_isolation)
        )
        self._welcome_route_active: bool = False
        self._routers: list[Router] = []
        self._controllers: list[type[Controller] | Controller] = []
        self._routes: list[Route] = []
        self._websocket_routes: list[Route] = []
        self._websocket_handlers: dict[int, Callable[..., Any]] = {}
        self._routes_by_name: dict[str, Route] = {}
        self._databases: list[Any] = []
        self._plugins: PluginRegistry = PluginRegistry(app_config.plugins)
        self._startup_hooks: list[LifecycleHook] = list(app_config.on_startup)
        self._shutdown_hooks: list[LifecycleHook] = list(app_config.on_shutdown)
        self._state: State = State(app_config.state)
        self._stores: dict[str, Any] = dict(app_config.stores)
        self._handler_index: dict[int, HandlerInfo] = {}
        self._handlers: dict[int, Callable[..., Any]] = {}
        self._route_layers: dict[int, _RouteLayers] = {}
        self._mounts: list[tuple[str, Any, str]] = []
        self._discovery_documents: dict[str, DiscoveryDocument] = {}
        self._discovery_lock = threading.Lock()
        self._discovery_revision = 0
        self._mount_paths: tuple[tuple[str, tuple[Vertebra, ...]], ...] = ()
        self._openapi_config: Any = app_config.openapi_config
        self._openapi_builder: Any = None
        self._dependencies: dict[DependencyKey, Provider] = coerce_dependencies(app_config.dependencies)
        self._di_check_graph_divergence: Literal["warn", "raise", False] = app_config.di_check_graph_divergence
        self._di_check_graph_divergence_ignore: frozenset[DependencyKey] = frozenset(
            app_config.di_check_graph_divergence_ignore
        )
        resolved_scopes = tuple(app_config.dependency_scopes) if app_config.dependency_scopes else DEFAULT_SCOPES
        self._dependency_registry: DIRegistry = self._build_app_registry(
            self._dependencies,
            scopes=resolved_scopes,
            di_plugins=self._plugins.di,
        )
        self._dependency_scopes: tuple[str, ...] = self._dependency_registry.scopes
        self._route_di_registries: list[DIRegistry] = []
        self._dependency_context: DIContext | None = None
        if "app" in self._dependency_scopes:
            active_app_seeds: dict[DependencyKey, Any] = {}
            if (
                Vertebra in self._dependency_registry.providers
                and self._dependency_registry.providers[Vertebra].is_seed
            ):
                active_app_seeds[Vertebra] = self
            if State in self._dependency_registry.providers and self._dependency_registry.providers[State].is_seed:
                active_app_seeds[State] = self._state
            self._dependency_context = DIContext(
                self._dependency_registry,
                "app",
                seeds=active_app_seeds,
                allow_lazy_seeds=True,
            ).__enter__()

        self._guards: tuple[Callable[..., Any], ...] = tuple(app_config.guards)
        self._middleware: tuple[MiddlewareCallable, ...] = tuple(app_config.middleware)
        self._cors_config: CORSConfig | None = app_config.cors_config
        self._compression_config: CompressionConfig | None = app_config.compression_config
        self._proxy_headers_config: ProxyHeadersConfig | None = app_config.proxy_headers_config
        self._allowed_hosts_config: AllowedHostsConfig | None = app_config.allowed_hosts_config
        self._request_logging_config: RequestLoggingConfig | None = app_config.request_logging_config
        self._exception_handlers: dict[int | type[Exception], Callable[..., Any]] = dict(app_config.exception_handlers)
        self._after_exception: tuple[Callable[..., Any], ...] = tuple(app_config.after_exception)
        self._before_send: tuple[Callable[..., Any], ...] = tuple(app_config.before_send)
        self._type_encoders: dict[Any, Callable[[Any], Any]] = dict(app_config.type_encoders)
        self._opt: dict[str, Any] = dict(app_config.opt)
        self._parameters: LayerParameters = coerce_layer_parameters(app_config.parameters)
        self._tags: tuple[str, ...] = tuple(app_config.tags)
        self._static_mounts: tuple[StaticMountOffloadSpec, ...] = tuple(app_config.static_mounts)

        self._procedure_router = ProcedureRouter(
            guards=self._guards,
            opt=self._opt,
            di_registry=self._dependency_registry,
            app_di_context=self._dependency_context,
        )

        for doc in app_config.discovery_documents:
            self.publish_discovery_document(doc)

        for item in app_config.route_handlers:
            self.register(item)

        for callback in app_config.on_app_ready:
            callback(self)

        if app_config.openapi_config is not None:
            if openapi_plugin_cls is None:
                openapi_mod = import_module("vertebra.framework.openapi")
                openapi_plugin_cls = openapi_mod.OpenAPIPlugin
            has_openapi_plugin = any(isinstance(plugin, openapi_plugin_cls) for plugin in self._plugins)
            if not has_openapi_plugin:
                self.enable_docs(app_config.openapi_config)

    @property
    def cross_origin_isolation(self) -> CrossOriginIsolationPolicy:
        """Cross-origin isolation policy for the frontend serving boundary."""
        return self._cross_origin_isolation

    @property
    def routes(self) -> tuple[Route, ...]:
        """Registered HTTP route definitions in registration order."""
        return tuple(self._routes)

    @property
    def websocket_routes(self) -> tuple[Route, ...]:
        """Registered ``WEBSOCKET`` route definitions in registration order."""
        return tuple(self._websocket_routes)

    @property
    def state(self) -> State:
        """Mutable application state shared across plugins, lifespan hooks, and worker runners."""
        return self._state

    @property
    def routers(self) -> tuple[Router, ...]:
        """Registered routers in registration order."""
        return tuple(self._routers)

    @property
    def controllers(self) -> tuple[type[Controller] | Controller, ...]:
        """Registered Controller classes and instances in registration order."""
        return tuple(self._controllers)

    @property
    def procedures(self) -> dict[str, Procedure]:
        """Registered RPC procedures keyed by name."""
        return self._procedure_router.procedures

    @property
    def procedure_router(self) -> ProcedureRouter:
        """Primary ProcedureRouter for the application."""
        return self._procedure_router

    @property
    def dependency_registry(self) -> DIRegistry:
        """Frozen root DIRegistry for the application."""
        return self._dependency_registry

    @property
    def dependency_context(self) -> DIContext | None:
        """Root app-scoped DIContext, or None when the 'app' scope is omitted."""
        return self._dependency_context

    @property
    def di_check_graph_divergence(self) -> Literal["warn", "raise", False]:
        """Shared-scope DI graph divergence policy ('warn', 'raise', or False)."""
        return self._di_check_graph_divergence

    @property
    def di_check_graph_divergence_ignore(self) -> frozenset[DependencyKey]:
        """Dependency keys excluded from shared-scope DI graph divergence checks."""
        return self._di_check_graph_divergence_ignore

    @property
    def opt(self) -> dict[str, Any]:
        """Shallow copy of application-level custom metadata."""
        return dict(self._opt)

    @property
    def parameters(self) -> LayerParameters:
        """Application-level sequence-only layer parameter declarations."""
        return self._parameters

    @property
    def dependencies(self) -> dict[DependencyKey, Provider]:
        """Shallow copy of application-level dependency providers."""
        return dict(self._dependencies)

    @property
    def dependency_scopes(self) -> tuple[str, ...]:
        """Ordered dependency resolution scope names."""
        return self._dependency_scopes

    @property
    def guards(self) -> tuple[Callable[..., Any], ...]:
        """Application-level guard callables in execution order."""
        return self._guards

    @property
    def middleware(self) -> "tuple[MiddlewareCallable, ...]":
        """Application-level middleware callables in outer-to-inner execution order."""
        return self._middleware

    @property
    def cors_config(self) -> "CORSConfig | None":
        """Configured native CORS policy, or None when disabled."""
        return self._cors_config

    @property
    def compression_config(self) -> "CompressionConfig | None":
        """Configured native response compression policy, or None when disabled."""
        return self._compression_config

    @property
    def proxy_headers_config(self) -> "ProxyHeadersConfig | None":
        """Configured reverse-proxy header forwarding policy, or None when disabled."""
        return self._proxy_headers_config

    @property
    def allowed_hosts_config(self) -> "AllowedHostsConfig | None":
        """Configured allowed Host header validation policy, or None when disabled."""
        return self._allowed_hosts_config

    @property
    def request_logging_config(self) -> "RequestLoggingConfig | None":
        """Configured structured HTTP request/response logging policy, or None when disabled."""
        return self._request_logging_config

    @property
    def exception_handlers(self) -> dict[int | type[Exception], Callable[..., Any]]:
        """Shallow copy of registered exception handlers keyed by status code or exception type."""
        return dict(self._exception_handlers)

    @property
    def after_exception(self) -> tuple[Callable[..., Any], ...]:
        """Registered post-exception hook callables in execution order."""
        return self._after_exception

    @property
    def before_send(self) -> tuple[Callable[..., Any], ...]:
        """Registered before-send hook callables in execution order."""
        return self._before_send

    @property
    def stores(self) -> dict[str, Any]:
        """Shallow copy of registered application stores keyed by name."""
        return dict(self._stores)

    @property
    def type_encoders(self) -> dict[Any, Callable[[Any], Any]]:
        """Shallow copy of registered custom type encoders."""
        return dict(self._type_encoders)

    @property
    def tags(self) -> tuple[str, ...]:
        """Application-level OpenAPI tags."""
        return self._tags

    @property
    def openapi_config(self) -> Any:
        """Configured OpenAPI configuration object, or None when disabled."""
        return self._openapi_config

    @property
    def handler_index(self) -> dict[int, HandlerInfo]:
        """Mapping from stable uint64 handler_id to HandlerInfo."""
        return dict(self._handler_index)

    @property
    def mounts(self) -> tuple[tuple[str, Any, str], ...]:
        """All mounted sub-applications as (prefix, app, protocol) tuples."""
        return tuple(self._mounts)

    def ingress_route_table(
        self,
    ) -> tuple[list[tuple[str, str, int]], list[tuple[str, int]], dict[int, FlattenedMountRoute]]:
        """Build flattened ingress routes, fallback mounts, and flattened route metadata.

        Only isolated mounts with static or string prefixes contribute native routes.
        Other converters require the mount matcher to validate captured segments.
        If a parent HTTP or WebSocket route reaches a mount prefix, or a sibling mount
        overlaps it, the dispatcher handles that mount so parent routes keep their
        precedence. An isolated mount can still need a fallback for discovery, static
        files, WebSockets, custom 404s, or nested mounts.

        Returns:
            Tuple of ``(routes, mounts, flattened)`` where ``routes`` holds
            ``(method, path, handler_id)`` entries, ``mounts`` holds ``(prefix, mount_idx)``
            fallback entries, and ``flattened`` maps flattened handler IDs to
            ``FlattenedMountRoute`` records.

        Raises:
            ValueError: If a cyclic ``Vertebra`` mount graph is detected or the flattened handler
                ID space is exhausted.
        """
        self._check_mount_cycles(frozenset())
        routes: list[tuple[str, str, int]] = [
            (info.method, info.path, handler_id) for handler_id, info in self._handler_index.items()
        ]
        used_ids: set[int] = {handler_id for _, _, handler_id in routes}
        next_id = 1
        mounts: list[tuple[str, int]] = []
        flattened: dict[int, FlattenedMountRoute] = {}

        def _allocate_flat_id() -> int:
            nonlocal next_id
            while next_id in used_ids:
                next_id += 1
            if next_id >= _RESERVED_HANDLER_ID_BASE:
                msg = "Flattened handler ID space exhausted below reserved handler ID range"
                raise ValueError(msg)
            flat_id = next_id
            used_ids.add(flat_id)
            next_id += 1
            return flat_id

        def _flatten_vertebra(
            child_app: "Vertebra",
            joined_prefix: str,
            ancestors: tuple[MountAncestor, ...],
        ) -> bool:
            needs_fallback = (
                404 in child_app._exception_handlers
                or NotFoundException in child_app._exception_handlers
                or bool(child_app._static_mounts)
                or bool(child_app._discovery_documents)
                or bool(child_app._websocket_routes)
            )

            for child_hid, info in child_app._handler_index.items():
                full_path = _join_route_path(joined_prefix, info.path)
                flat_id = _allocate_flat_id()
                routes.append((info.method, full_path, flat_id))
                flattened[flat_id] = FlattenedMountRoute(
                    handler_id=flat_id,
                    method=info.method,
                    full_path=full_path,
                    ancestors=ancestors,
                    child_handler_id=child_hid,
                    child_handler=info,
                    child_callable=child_app._handlers[child_hid],
                )

            for index, (prefix, target, _) in enumerate(child_app._mounts):
                if not isinstance(target, Vertebra) or not Vertebra._mount_is_isolated(child_app, index, prefix):
                    needs_fallback = True
                    continue
                nested_prefix = _join_mount_prefix(joined_prefix, prefix)
                nested_ancestors = (*ancestors, MountAncestor(app=target, relative_prefix=prefix))
                if _flatten_vertebra(target, nested_prefix, nested_ancestors):
                    needs_fallback = True

            return needs_fallback

        for index, (prefix, target, _) in enumerate(self._mounts):
            if isinstance(target, Vertebra) and Vertebra._mount_is_isolated(self, index, prefix):
                ancestors = (MountAncestor(app=target, relative_prefix=prefix),)
                if not _flatten_vertebra(target, prefix, ancestors):
                    continue
            mounts.append((prefix, index))

        return routes, mounts, flattened

    @property
    def static_mounts(self) -> "tuple[StaticMountOffloadSpec, ...]":
        """All configured static file mounts emitted to Rust offload."""
        return self._static_mounts

    @property
    def discovery_documents(self) -> "tuple[DiscoveryDocument, ...]":
        """Published discovery documents in first-publication order, one per path."""
        return tuple(self._discovery_documents.values())

    @property
    def databases(self) -> tuple[Any, ...]:
        """Registered database configurations in registration order."""
        return tuple(self._databases)

    @property
    def plugins(self) -> PluginRegistry:
        """Immutable bucketed registry of application plugins."""
        return self._plugins

    @property
    def debug(self) -> bool:
        """Whether debug/development mode is enabled on this application."""
        return self._debug

    @property
    def _vertebra_offload_config_json(self) -> str | None:
        """Serialized JSON offload plan consumed by ``vertebra-http`` via ``VERTEBRA_OFFLOAD_CONFIG``."""
        plan = self.build_offload_plan()
        return plan.to_server_config_json() if plan is not None else None

    def build_offload_plan(self) -> "OffloadPlan | None":
        """Build a framework-neutral Rust ``OffloadPlan`` from configured native offload policies."""
        cors_spec = self._cors_config.to_offload_spec() if self._cors_config is not None else None
        compression_spec = self._compression_config.to_offload_spec() if self._compression_config is not None else None
        proxy_spec = self._proxy_headers_config.to_offload_spec() if self._proxy_headers_config is not None else None
        hosts_spec = self._allowed_hosts_config.to_offload_spec() if self._allowed_hosts_config is not None else None
        logging_spec = (
            self._request_logging_config.to_offload_spec()
            if self._request_logging_config is not None and self._request_logging_config.can_offload_to_rust
            else None
        )
        if (
            cors_spec is None
            and compression_spec is None
            and proxy_spec is None
            and hosts_spec is None
            and logging_spec is None
            and not self._static_mounts
        ):
            return None
        offload_mod = import_module("vertebra.server._offload")
        return cast(
            "OffloadPlan",
            offload_mod.OffloadPlan(
                compression=compression_spec,
                cors=cors_spec,
                static_mounts=self._static_mounts,
                openapi=None,
                proxy_headers=proxy_spec,
                allowed_hosts=hosts_spec,
                request_logging=logging_spec,
            ),
        )

    def publish_discovery_document(self, document: "DiscoveryDocument") -> bool:
        """Store a discovery document and hand it to the ingress under every path the app is served at.

        A later document at the same normalized path replaces the earlier one. Until the worker
        activates the app at its mount paths the document stays local. A path where an enclosing
        app already holds a document keeps that document.

        Args:
            document: The document to publish.

        Returns:
            Whether the ingress holds the document at every path it was sent to. ``False`` when it
            was sent nowhere.

        Raises:
            ValueError: The document path joined with a mount path exceeds the ingress limit.
        """
        normalized_path = normalize_request_path(document.path)
        with self._discovery_lock:
            self._discovery_documents[normalized_path] = document
            self._discovery_revision += 1
            mount_paths = self._mount_paths
        held = {
            mount_path: self._send_discovery_document(document, mount_path)
            for mount_path, ancestors in mount_paths
            if not self._is_shadowed(f"{mount_path}{normalized_path}", ancestors)
        }
        return bool(held) and all(held.values())

    def withdraw_discovery_document(self, path: str, *, keep_worker_fallback: bool = True) -> bool:
        """Withdraw a discovery document from the ingress cache.

        Args:
            path: Absolute document path to withdraw.
            keep_worker_fallback: When ``True`` (default), keep the document in
                ``self._discovery_documents`` so worker ``DISCOVERY_HANDLER_ID`` fallback still
                serves it dynamically. When ``False``, also remove it locally.

        Returns:
            ``True`` when the document existed locally or the withdrawal reached the ingress.

        Raises:
            ValueError: If ``path`` is not a valid discovery path.
        """
        normalized_path = normalize_request_path(path)
        with self._discovery_lock:
            existed = normalized_path in self._discovery_documents
            if not keep_worker_fallback and existed:
                del self._discovery_documents[normalized_path]
                self._discovery_revision += 1
            mount_paths = self._mount_paths
        withdrawn = False
        for mount_path, ancestors in mount_paths or (("", ()),):
            joined = f"{mount_path}{normalized_path}"
            if not self._is_shadowed(joined, ancestors):
                withdrawn |= discovery_withdraw(joined, "")
        return existed or withdrawn

    def extend_dependencies(self, dependencies: DependencyInput) -> DIRegistry:
        """Merge additional dependencies into the application's frozen DIRegistry after init."""
        coerced = coerce_dependencies(dependencies)
        if not coerced:
            return self._dependency_registry
        new_registry = self._dependency_registry.merge(coerced, di_plugins=self._plugins.di, name="app").freeze()
        if "app" in self._dependency_scopes:
            for route_reg in self._route_di_registries:
                self._check_app_divergence(new_registry, route_reg)
        if self._dependency_context is not None:
            self._dependency_context.rebind_registry(new_registry)
        self._dependency_registry = new_registry
        self._dependencies.update(coerced)
        self._procedure_router._di_registry = new_registry
        return new_registry

    def add_route(self, route: Route) -> None:
        """Append a single Route definition, bind its DI registry, index its handler, and notify plugins.

        Raises:
            RouteNameCollisionError: If the route name is already registered.
            ImproperConfigurationError: If the HTTP method and path, or the WebSocket path, is already registered.
        """
        self._check_route_collisions((route,))
        is_websocket = route.method == WEBSOCKET_METHOD
        if is_websocket and "request" not in self._dependency_scopes:
            msg = (
                f"WebSocket route {route.path!r} requires the 'request' dependency scope; "
                f"the app uses {self._dependency_scopes!r}"
            )
            raise ImproperConfigurationError(msg)
        if is_websocket and route.websocket is not None and is_servable_websocket_handler(route.handler):
            validate_websocket_options(route.websocket)
        route_layers = _RouteLayers(
            exception_handlers=dict(route.exception_handlers),
            guards=route.guards,
            opt=dict(route.opt),
            parameters=route.parameters,
            type_encoders=dict(route.type_encoders),
        )
        has_app_layer = bool(
            self._dependencies
            or self._guards
            or self._exception_handlers
            or self._opt
            or self._parameters
            or self._type_encoders
        )
        effective_route = (
            route.with_context(
                dependencies=self._dependencies,
                guards=self._guards,
                exception_handlers=self._exception_handlers,
                opt=self._opt,
                parameters=self._parameters,
                type_encoders=self._type_encoders,
            )
            if has_app_layer
            else route
        )
        route_dependencies: Mapping[DependencyKey, Provider] = (
            {**self._websocket_security_fallbacks(), **effective_route.dependencies}
            if is_websocket
            else effective_route.dependencies
        )
        route_registry = self._dependency_registry.merge(
            route_dependencies,
            name=f"{effective_route.method} {effective_route.path}",
        ).freeze()
        if "app" in self._dependency_scopes:
            self._check_app_divergence(route_registry, self._dependency_registry)
            for existing_registry in self._route_di_registries:
                self._check_app_divergence(route_registry, existing_registry)

        req_scope_index: int | None = None
        if "request" in self._dependency_scopes:
            active_req_seeds = tuple(
                key
                for key in (Request, Route, SecurityContext, Principal, AuthorizationSnapshot)
                if key in route_registry.providers and route_registry.providers[key].is_seed
            )
            req_scope_index = route_registry.validate_scope(
                "request",
                parent_scope="app" if self._dependency_context is not None else None,
                seed_keys=active_req_seeds,
            )

        handler_scope_index: int | None = None
        if "handler" in self._dependency_scopes:
            handler_parent: str | None = (
                "request"
                if "request" in self._dependency_scopes
                else ("app" if self._dependency_context is not None else None)
            )
            handler_scope_index = route_registry.validate_scope(
                "handler",
                parent_scope=handler_parent,
            )

        method_upper = effective_route.method.upper()
        if (
            not is_websocket
            and effective_route.path == "/"
            and method_upper in {"GET", "ANY"}
            and self._welcome_route_active
        ):
            welcome_id = _make_handler_id("GET", "/")
            self._handler_index.pop(welcome_id, None)
            self._handlers.pop(welcome_id, None)
            self._route_layers.pop(welcome_id, None)
            self._welcome_route_active = False
        self._route_di_registries.append(route_registry)
        if is_websocket:
            self._websocket_routes.append(effective_route)
        else:
            self._routes.append(effective_route)
        if effective_route.name is not None:
            self._routes_by_name[effective_route.name] = effective_route
        handler_id = _make_handler_id(effective_route.method, effective_route.path)
        if not is_websocket:
            self._handler_index[handler_id] = HandlerInfo(
                handler_id=handler_id,
                method=method_upper,
                path=effective_route.path,
                handler_name=getattr(effective_route.handler, "__qualname__", repr(effective_route.handler)),
                sync_to_thread=effective_route.sync_to_thread,
            )
        handler_fn = self._wrap_registered_handler(effective_route.handler)
        wrapped = cast("Any", handler_fn)
        wrapped.__vertebra_bound_route__ = effective_route
        wrapped.__vertebra_app_hooks__ = (
            self._after_exception,
            self._before_send,
            self._debug,
            dict(effective_route.type_encoders),
        )
        wrapped.__vertebra_di_registry__ = route_registry
        wrapped.__vertebra_app_di_context__ = self._dependency_context
        wrapped.__vertebra_request_scope_index__ = req_scope_index
        wrapped.__vertebra_handler_scope_index__ = handler_scope_index
        if is_websocket:
            self._websocket_handlers[handler_id] = handler_fn
        else:
            self._handlers[handler_id] = handler_fn
        self._route_layers[handler_id] = route_layers
        for plugin in self._plugins.receive_route:
            plugin.receive_route(effective_route)

    def register(self, target: Any) -> Any:
        """Register a Router, Controller, ProcedureRouter, Procedure, Route, plugin, or decorated callable."""
        if isinstance(target, Route):
            self.add_route(target)
            return target

        if isinstance(target, Router):
            self._check_route_collisions(target.routes)
            self._routers.append(target)
            for route in target.routes:
                self.add_route(route)
            for proc in target.procedures:
                self._register_procedure_and_mount(proc, prefix=self._procedure_router.prefix)
            return target

        if isinstance(target, ProcedureRouter):
            for proc in target.procedures.values():
                self._register_procedure_and_mount(proc, prefix=target.prefix)
            return target

        if isinstance(target, Procedure):
            self._register_procedure_and_mount(target, prefix=self._procedure_router.prefix)
            return target

        if isinstance(target, Controller):
            ctrl_cls = type(target)
            ctrl_routes = ctrl_cls.get_routes(target)
            self._check_route_collisions(ctrl_routes)
            self._controllers.append(target)
            for route in ctrl_routes:
                self.add_route(route)
            for proc in ctrl_cls.get_procedures(target):
                self._register_procedure_and_mount(proc, prefix=self._procedure_router.prefix)
            return target

        if isinstance(target, type) and issubclass(target, Controller):
            ctrl_type: type[Controller] = target
            ctrl_routes = ctrl_type.get_routes(None)
            self._check_route_collisions(ctrl_routes)
            self._controllers.append(target)
            for route in ctrl_routes:
                self.add_route(route)
            for proc in ctrl_type.get_procedures(None):
                self._register_procedure_and_mount(proc, prefix=self._procedure_router.prefix)
            return target

        if callable(target):
            routes = getattr(target, "__vertebra_routes__", None)
            if routes:
                self._check_route_collisions(routes)
                for route in routes:
                    self.add_route(route)
                return target

        provide_session = getattr(target, "provide_session", None)
        provide_connection = getattr(target, "provide_connection", None)
        if provide_session is not None or provide_connection is not None:
            self._databases.append(target)
            bind_key = getattr(target, "bind_key", None)
            session_key = f"{bind_key}_session" if bind_key and bind_key != "default" else "db_session"
            conn_key = f"{bind_key}_connection" if bind_key and bind_key != "default" else "db_connection"
            added_db_deps: dict[DependencyKey, Provider | Callable[..., Any]] = {}
            if session_key not in self._dependencies and provide_session is not None:
                added_db_deps[session_key] = provide_session
            if conn_key not in self._dependencies and provide_connection is not None:
                added_db_deps[conn_key] = provide_connection
            if added_db_deps:
                self.extend_dependencies(added_db_deps)
            return target

        if self._is_plugin(target):
            self._register_plugin(target)
            return target

        msg = "register expects a Router, Controller, ProcedureRouter, Procedure, Route, plugin, or decorated handler"
        raise TypeError(msg)

    @contextlib.contextmanager
    def lifespan(self) -> Generator[None]:
        """Enter server_lifespan context managers for all registered CLI/server plugins."""
        with contextlib.ExitStack() as stack:
            for plugin in self._plugins:
                lifespan_fn = getattr(plugin, "server_lifespan", None)
                if callable(lifespan_fn):
                    cm = lifespan_fn(self)
                    if hasattr(cm, "__enter__"):
                        stack.enter_context(cast("contextlib.AbstractContextManager[Any]", cm))
            yield

    async def call_procedure(self, name: str, payload: Any = None, *, request: Request | None = None) -> Any:
        """Invoke a registered RPC Procedure by name using the application's DI registry and app context."""
        return await self._procedure_router.call(
            name,
            payload,
            request=request,
            di_registry=self._dependency_registry,
            app_di_context=self._dependency_context,
        )

    def route_reverse(self, name: str, **path_params: Any) -> str:
        """Build a URL path for a named route by validating and formatting path parameters."""
        target = self._routes_by_name.get(name)
        if target is None:
            msg = f"No route registered with name {name!r}"
            raise NoRouteMatchFoundException(msg)
        return target.reverse(**path_params)

    def route(
        self,
        path: str,
        *,
        http_method: str | Sequence[str],
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a handler for one or more HTTP methods."""
        methods = (http_method,) if isinstance(http_method, str) else tuple(http_method)
        if not methods:
            msg = "route() requires at least one HTTP method"
            raise ValueError(msg)
        if name is not None:
            if not name.strip():
                msg = "Route name must be a non-empty string when provided"
                raise ValueError(msg)
            if len(methods) > 1:
                msg = f"Route name {name!r} cannot be assigned to multiple HTTP methods {list(methods)!r}"
                raise RouteNameCollisionError(msg)
        normalized = _normalize_path(path)
        coerced_params = coerce_layer_parameters(parameters)
        merged_opt = _merge_layer_auth_opt(opt, auth, layer="Vertebra.route")
        resolved_media_type: str | None = getattr(media_type, "value", media_type)

        def decorator(handler: Callable[..., Any]) -> Callable[..., Any]:
            segments = _compile_path_template(normalized)
            routes = [
                Route(
                    method=method.upper(),
                    path=normalized,
                    handler=handler,
                    segments=segments,
                    sync_to_thread=sync_to_thread,
                    dependencies=coerce_dependencies(dependencies),
                    guards=tuple(guards) if guards else (),
                    middleware=tuple(middleware) if middleware else (),
                    tags=tuple(tags),
                    status_code=status_code,
                    media_type=resolved_media_type,
                    exception_handlers=dict(exception_handlers) if exception_handlers else {},
                    opt=dict(merged_opt),
                    parameters=coerced_params,
                    type_encoders=dict(type_encoders) if type_encoders else {},
                    name=name,
                    include_in_schema=include_in_schema,
                )
                for method in methods
            ]
            self._check_route_collisions(routes)
            for route in routes:
                self.add_route(route)
            return handler

        return decorator

    def get(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a GET handler."""
        return self._route(
            "GET",
            path,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def post(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a POST handler."""
        return self._route(
            "POST",
            path,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def put(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a PUT handler."""
        return self._route(
            "PUT",
            path,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def delete(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a DELETE handler."""
        return self._route(
            "DELETE",
            path,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def patch(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a PATCH handler."""
        return self._route(
            "PATCH",
            path,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def head(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register a HEAD handler."""
        return self._route(
            "HEAD",
            path,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def options(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Register an OPTIONS handler."""
        return self._route(
            "OPTIONS",
            path,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def websocket(
        self,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        tags: Sequence[str] = (),
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
        subprotocols: Sequence[str] = (),
        allowed_origins: Sequence[str] | None = None,
        ws_security: WebSocketSecurityConfig | None = None,
        receives: Any = None,
        sends: Any = None,
    ) -> Callable[[Callable[..., Awaitable[None]]], Callable[..., Awaitable[None]]]:
        """Register an async WebSocket handler at ``path``.

        The handler must be a coroutine function with a parameter annotated as
        ``WebSocket``. Path parameters, dependencies, and guards work as on HTTP routes;
        HTTP middleware, exception handlers, and response hooks do not apply.

        Args:
            path: URL path template.
            name: Unique route name for reverse URL resolution.
            include_in_schema: Whether codegen and AsyncAPI list the route.
            dependencies: Route-scoped dependency providers.
            guards: Guards run before the handler.
            tags: Documentation tags.
            opt: Arbitrary route metadata.
            parameters: Layer parameter declarations.
            type_encoders: Custom JSON encoders used by ``WebSocket.send_json``.
            auth: Route authentication policy.
            subprotocols: Server-ordered subprotocols that ``WebSocket.accept()`` selects from.
            allowed_origins: Exact ``Origin`` values allowed instead of the same-host check.
            ws_security: Connect-token and origin security checked before the handler runs.
            receives: Type of client messages, for codegen and AsyncAPI.
            sends: Type of server messages, for codegen and AsyncAPI.

        Returns:
            Decorator that registers the handler and returns it unchanged.
        """
        build = _websocket_route_builder(
            path,
            name=name,
            include_in_schema=include_in_schema,
            dependencies=dependencies,
            guards=guards,
            tags=tags,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
            subprotocols=subprotocols,
            allowed_origins=allowed_origins,
            ws_security=ws_security,
            receives=receives,
            sends=sends,
        )

        def decorator(handler: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
            self.add_route(build(handler))
            return handler

        return decorator

    def mount(
        self,
        prefix: str,
        sub_app: Any,
        *,
        protocol: str = "auto",
        lazy: bool = True,
    ) -> None:
        """Mount a Vertebra, WSGI, ASGI, or RSGI sub-application under a path prefix.

        Args:
            prefix: URL path prefix where the sub-application is mounted.
            sub_app: Live sub-application object or a ``module:attr`` / ``module:factory()``
                import specification string.
            protocol: Gateway protocol (``"auto"``, ``"asgi"``, ``"wsgi"``, or ``"rsgi"``).
            lazy: When ``True`` (default) and ``sub_app`` is an import string, defer
                importing until worker startup. When ``False``, resolve immediately.
        """
        norm_prefix = _normalize_mount_prefix(prefix)
        resolved_sub_app = sub_app
        if isinstance(sub_app, str):
            mounts_mod = import_module("vertebra.server._mounts")
            validated = mounts_mod.validate_mount_target_spec(sub_app, prefix=norm_prefix or "/")
            resolved_sub_app = (
                validated if lazy else mounts_mod.resolve_mount_target(validated, prefix=norm_prefix or "/")
            )
        if norm_prefix in {"", "/"} and self._welcome_route_active:
            welcome_id = _make_handler_id("GET", "/")
            self._handler_index.pop(welcome_id, None)
            self._handlers.pop(welcome_id, None)
            self._route_layers.pop(welcome_id, None)
            self._welcome_route_active = False
        self._mounts.append((norm_prefix, resolved_sub_app, protocol))

    def ensure_dev_welcome_route(self, *, force_dev: bool = False) -> bool:
        """Register the development welcome route on unclaimed ``GET /`` when debug or ``VERTEBRA_DEV`` is active."""
        dev_env = os.environ.get("VERTEBRA_DEV", "").strip().lower() in {"1", "true", "yes", "on"}
        is_dev = bool(force_dev or self._debug or dev_env)
        has_user_get_root = any(route.path == "/" and route.method.upper() in {"GET", "ANY"} for route in self._routes)
        has_root_mount = any(prefix in {"", "/"} for prefix, _, _ in self._mounts)
        has_root_static_mount = any(mount.path_prefix == "/" for mount in self._static_mounts)
        has_frontend_root = (
            self._cross_origin_isolation.mode != "off"
            and self._cross_origin_isolation.frontend_prefix == "/"
            and bool(os.environ.get("VERTEBRA_VITE_PROXY") or os.environ.get("VERTEBRA_STATIC_DIR"))
        )
        welcome_id = _make_handler_id("GET", "/")

        if not is_dev or has_user_get_root or has_root_mount or has_root_static_mount or has_frontend_root:
            if self._welcome_route_active:
                if not any(route.path == "/" and route.method.upper() == "GET" for route in self._routes):
                    self._handler_index.pop(welcome_id, None)
                    self._handlers.pop(welcome_id, None)
                self._welcome_route_active = False
            return False

        if self._welcome_route_active and welcome_id in self._handlers:
            return True

        welcome_mod = import_module("vertebra.framework._welcome")
        welcome_handler = welcome_mod.WelcomePageRenderer.make_handler(self)
        self._handler_index[welcome_id] = HandlerInfo(
            handler_id=welcome_id,
            method="GET",
            path="/",
            handler_name="WelcomePageRenderer.handle_welcome",
            sync_to_thread=False,
        )
        self._handlers[welcome_id] = welcome_handler
        self._welcome_route_active = True
        return True

    def enable_docs(self, config: Any = None) -> Any:
        """Enable OpenAPI schema and configured interactive documentation portals."""
        openapi_mod = import_module("vertebra.framework.openapi")
        cfg = config or openapi_mod.OpenAPIConfig()
        builder = openapi_mod.OpenAPISpecBuilder.from_app(self, config=cfg)
        self._openapi_config = cfg
        self._openapi_builder = builder

        @self.get(cfg.schema_path, include_in_schema=False)
        def _openapi_schema() -> dict[str, Any]:
            return cast("dict[str, Any]", builder.build())

        _openapi_schema.__name__ = "openapi_schema"
        _openapi_schema.__qualname__ = "Vertebra.openapi_schema"
        schema_id = _make_handler_id("GET", cfg.schema_path)
        if schema_id in self._handler_index:
            prev = self._handler_index[schema_id]
            self._handler_index[schema_id] = HandlerInfo(
                handler_id=prev.handler_id,
                method=prev.method,
                path=prev.path,
                handler_name="Vertebra.openapi_schema",
                sync_to_thread=prev.sync_to_thread,
            )

        for docs_path, docs_html in cfg.render_docs_routes().items():

            def _make_docs_handler(html_payload: str, route_label: str) -> Callable[[], Response]:
                html_bytes = html_payload.encode("utf-8")

                def _docs_handler() -> Response:
                    return Response(200, html_bytes, [("content-type", "text/html; charset=utf-8")])

                slug = route_label.strip("/").replace("/", "_") or "docs"
                _docs_handler.__name__ = f"docs_{slug}"
                _docs_handler.__qualname__ = f"Vertebra.docs_{slug}"
                return _docs_handler

            self.get(docs_path, include_in_schema=False)(_make_docs_handler(docs_html, docs_path))

        return builder

    def on_startup(self, fn: LifecycleHook | None = None) -> Any:
        """Register a startup lifecycle hook directly or as a decorator."""
        if fn is None:

            def decorator(func: LifecycleHook) -> LifecycleHook:
                self._startup_hooks.append(func)
                return func

            return decorator
        self._startup_hooks.append(fn)
        return fn

    def on_shutdown(self, fn: LifecycleHook | None = None) -> Any:
        """Register a shutdown lifecycle hook directly or as a decorator."""
        if fn is None:

            def decorator(func: LifecycleHook) -> LifecycleHook:
                self._shutdown_hooks.append(func)
                return func

            return decorator
        self._shutdown_hooks.append(fn)
        return fn

    async def startup(self) -> None:
        """Reopen app-scoped DI after a previous shutdown, initialize database pools, and run startup hooks."""
        if self._dependency_context is not None:
            self._dependency_context.reopen()
        for db in self._databases:
            create_pool_fn = getattr(db, "_create_pool", None) or getattr(db, "create_pool", None)
            if callable(create_pool_fn):
                res = create_pool_fn()
                if inspect.isawaitable(res):
                    await res
        await self._run_hooks(self._startup_hooks)

    async def shutdown(self) -> None:
        """Execute all registered shutdown hooks sequentially and close databases, stores, and DI resources."""
        try:
            await self._run_hooks(self._shutdown_hooks)
            for db in self._databases:
                close_pool_fn = (
                    getattr(db, "_close_pool", None) or getattr(db, "close_pool", None) or getattr(db, "close", None)
                )
                if callable(close_pool_fn):
                    res = close_pool_fn()
                    if inspect.isawaitable(res):
                        await res
            for store in self._stores.values():
                close_store_fn = getattr(store, "aclose", None) or getattr(store, "close", None)
                if callable(close_store_fn):
                    res = close_store_fn()
                    if inspect.isawaitable(res):
                        await res
        finally:
            if self._dependency_context is not None:
                await self._dependency_context.aclose()

    @staticmethod
    def _path_segments(path: str) -> tuple[str, ...]:
        return tuple(filter(None, path.split("/")))

    @staticmethod
    def _route_reaches_mount(route_path: str, mount_prefix: str) -> bool:
        """Keep overlapping routes and shared parameter nodes out of the same native tree."""
        route = Vertebra._path_segments(route_path)
        prefix = Vertebra._path_segments(mount_prefix)
        shared_parameter = False
        for segment, mounted in zip(route, prefix, strict=False):
            if segment.startswith("{"):
                if segment[1:-1].partition(":")[2].strip() == "path":
                    return True
                if mounted.startswith("{"):
                    shared_parameter = True
            elif segment != mounted and not mounted.startswith("{"):
                return False
        return len(route) >= len(prefix) or shared_parameter

    @staticmethod
    def _mount_prefixes_overlap(first: str, second: str) -> bool:
        """Two prefixes overlap unless their common length contains incompatible literals."""
        return all(
            left == right or left.startswith("{") or right.startswith("{")
            for left, right in zip(Vertebra._path_segments(first), Vertebra._path_segments(second), strict=False)
        )

    @staticmethod
    def _mount_is_isolated(owner: "Vertebra", mount_index: int, prefix: str) -> bool:
        """Check whether a mount can share the parent's native route table.

        Native routes discard converter names. Keep constrained prefixes in the mount
        matcher so an invalid parameter cannot select a child handler.
        """
        if "/:" in prefix or "/*" in prefix:
            return False
        if ":" in prefix and any(
            segment[1:-1].partition(":")[2].strip() not in {"", "str", "string"}
            for segment in Vertebra._path_segments(prefix)
            if segment.startswith("{")
        ):
            return False
        if any(Vertebra._route_reaches_mount(info.path, prefix) for info in owner._handler_index.values()):
            return False
        if any(Vertebra._route_reaches_mount(route.path, prefix) for route in owner._websocket_routes):
            return False
        return not any(
            index != mount_index and Vertebra._mount_prefixes_overlap(prefix, other)
            for index, (other, _, _) in enumerate(owner._mounts)
        )

    def _check_mount_cycles(self, seen: frozenset[int]) -> None:
        """Validate every branch, including mounts that never contribute native routes."""
        ancestors = seen | {id(self)}
        for _, target, _ in self._mounts:
            if isinstance(target, Vertebra):
                if id(target) in ancestors:
                    msg = "cyclic Vertebra mount detected"
                    raise ValueError(msg)
                target._check_mount_cycles(ancestors)

    def _check_route_collisions(self, routes: Sequence[Route]) -> None:
        """Reject routes that repeat a registered or sibling route name, HTTP method and path, or WebSocket path.

        Paths compare after normalization, so ``/items``, ``items``, and ``/items/`` are the same path
        unless a route keeps its trailing slash.

        Raises:
            RouteNameCollisionError: If a route name is already taken.
            ImproperConfigurationError: If an HTTP method and path, or a WebSocket path, is already taken.
        """
        seen_names: set[str] = set()
        seen_ids: set[int] = set()
        welcome_id = _make_handler_id("GET", "/") if self._welcome_route_active else None
        for route in routes:
            if route.name is not None:
                if route.name in self._routes_by_name or route.name in seen_names:
                    msg = f"Duplicate route name {route.name!r}"
                    raise RouteNameCollisionError(msg)
                seen_names.add(route.name)
            route_id = _make_handler_id(route.method, route.path)
            if route.method == WEBSOCKET_METHOD:
                if route_id in self._websocket_handlers or route_id in seen_ids:
                    msg = f"Duplicate WebSocket route path {route.path!r}"
                    raise ImproperConfigurationError(msg)
            elif (route_id in self._handlers and route_id != welcome_id) or route_id in seen_ids:
                msg = f"Handler already registered for path {route.path!r} and http method {route.method}"
                raise ImproperConfigurationError(msg)
            seen_ids.add(route_id)

    def _check_app_divergence(self, left: DIRegistry, right: DIRegistry) -> None:
        """Check two frozen registries for app-scope divergence according to the configured policy."""
        if self._di_check_graph_divergence is False:
            return
        check_divergence(
            (left, right),
            shared_scopes=("app",),
            on_divergence=self._di_check_graph_divergence,
            ignore=self._di_check_graph_divergence_ignore,
        )

    def _register_plugin(self, target: Any) -> None:
        """Imperatively register a plugin after init, expanding children and replaying hooks."""
        existing_plugin_ids = {id(plugin) for plugin in self._plugins}
        live_config = AppConfig(
            route_handlers=[],
            dependencies=dict(self._dependencies),
            dependency_scopes=self._dependency_scopes,
            di_check_graph_divergence=self._di_check_graph_divergence,
            di_check_graph_divergence_ignore=list(self._di_check_graph_divergence_ignore),
            guards=list(self._guards),
            middleware=list(self._middleware),
            cors_config=self._cors_config,
            compression_config=self._compression_config,
            proxy_headers_config=self._proxy_headers_config,
            allowed_hosts_config=self._allowed_hosts_config,
            request_logging_config=self._request_logging_config,
            exception_handlers=dict(self._exception_handlers),
            after_exception=list(self._after_exception),
            before_send=list(self._before_send),
            on_startup=list(self._startup_hooks),
            on_shutdown=list(self._shutdown_hooks),
            plugins=[*self._plugins.plugins, target],
            state=dict(self._state),
            stores=dict(self._stores),
            openapi_config=self._openapi_config,
            type_encoders=dict(self._type_encoders),
            opt=dict(self._opt),
            parameters=list(self._parameters),
            debug=self._debug,
            cross_origin_isolation=self._cross_origin_isolation,
            tags=list(self._tags),
            on_app_init=[],
            discovery_documents=[],
            on_app_ready=[],
        )

        live_config = self._run_dynamic_plugin_init(live_config, seen=set(existing_plugin_ids))

        new_plugins = PluginRegistry(live_config.plugins)
        added_deps: dict[DependencyKey, Provider | Callable[..., Any]] = {
            key: prov
            for key, prov in live_config.dependencies.items()
            if key not in self._dependencies or self._dependencies[key] is not prov
        }
        prev_plugins = self._plugins
        self._plugins = new_plugins
        try:
            if added_deps:
                self.extend_dependencies(added_deps)
            elif len(new_plugins.di) != len(prev_plugins.di):
                new_registry = self._dependency_registry.merge(di_plugins=new_plugins.di, name="app").freeze()
                if "app" in self._dependency_scopes:
                    for route_reg in self._route_di_registries:
                        self._check_app_divergence(new_registry, route_reg)
                if self._dependency_context is not None:
                    self._dependency_context.rebind_registry(new_registry)
                self._dependency_registry = new_registry
                self._procedure_router._di_registry = new_registry
        except Exception:
            self._plugins = prev_plugins
            raise

        prev_guards = self._guards
        prev_exception_handlers = dict(self._exception_handlers)
        prev_after_exception = self._after_exception
        prev_before_send = self._before_send
        prev_type_encoders = dict(self._type_encoders)
        prev_opt = dict(self._opt)
        prev_parameters = self._parameters
        prev_debug = self._debug

        self._state.update(live_config.state)
        self._dependency_scopes = self._dependency_registry.scopes
        self._di_check_graph_divergence = live_config.di_check_graph_divergence
        self._di_check_graph_divergence_ignore = frozenset(live_config.di_check_graph_divergence_ignore)
        self._guards = tuple(live_config.guards)
        self._middleware = tuple(live_config.middleware)
        self._cors_config = live_config.cors_config
        self._compression_config = live_config.compression_config
        self._proxy_headers_config = live_config.proxy_headers_config
        self._allowed_hosts_config = live_config.allowed_hosts_config
        self._request_logging_config = live_config.request_logging_config
        self._exception_handlers = dict(live_config.exception_handlers)
        self._after_exception = tuple(live_config.after_exception)
        self._before_send = tuple(live_config.before_send)
        self._startup_hooks = list(live_config.on_startup)
        self._shutdown_hooks = list(live_config.on_shutdown)
        self._stores.update(live_config.stores)
        self._type_encoders = dict(live_config.type_encoders)
        self._opt = dict(live_config.opt)
        self._parameters = coerce_layer_parameters(live_config.parameters)
        self._tags = tuple(live_config.tags)
        self._openapi_config = live_config.openapi_config
        self._debug = bool(live_config.debug)
        self._cross_origin_isolation = (
            live_config.cross_origin_isolation
            if isinstance(live_config.cross_origin_isolation, CrossOriginIsolationPolicy)
            else CrossOriginIsolationPolicy(mode=live_config.cross_origin_isolation)
        )

        if self._guards != prev_guards:
            self._procedure_router.rebind_guards(self._guards)

        if (
            self._guards != prev_guards
            or self._exception_handlers != prev_exception_handlers
            or self._after_exception != prev_after_exception
            or self._before_send != prev_before_send
            or self._type_encoders != prev_type_encoders
            or self._opt != prev_opt
            or self._parameters != prev_parameters
            or self._debug != prev_debug
        ):
            self._refresh_bound_route_metadata()

        newly_added_receive_route = [
            plugin for plugin in self._plugins.receive_route if id(plugin) not in existing_plugin_ids
        ]
        if newly_added_receive_route:
            for existing_route in (*self._routes, *self._websocket_routes):
                for plugin in newly_added_receive_route:
                    plugin.receive_route(existing_route)

        for doc in live_config.discovery_documents:
            self.publish_discovery_document(doc)

        for item in live_config.route_handlers:
            self.register(item)

        for callback in live_config.on_app_ready:
            callback(self)

    def _activate_discovery(
        self, mount_path: str, *, ancestors: "tuple[Vertebra, ...]" = (), preloaded: bool = False
    ) -> None:
        """Serve this app's discovery documents under ``mount_path`` and send the stored ones there.

        A document the ingress rejects at the joined path is logged and skipped.

        Args:
            mount_path: Joined prefix the app is served at, ``""`` for the root.
            ancestors: Enclosing ``Vertebra`` apps, outermost first, whose documents take precedence.
            preloaded: Unused compatibility flag retained for callers.
        """
        _ = preloaded
        with self._discovery_lock:
            if any(path == mount_path for path, _ancestors in self._mount_paths):
                return
            self._mount_paths = (*self._mount_paths, (mount_path, ancestors))
            documents = tuple(self._discovery_documents.items())
        for doc_path, document in documents:
            if self._is_shadowed(f"{mount_path}{doc_path}", ancestors):
                continue
            try:
                self._send_discovery_document(document, mount_path)
            except ValueError as exc:
                logger.warning("Skipped discovery document %s%s of %r: %s", mount_path, doc_path, self, exc)

    @staticmethod
    def _send_discovery_document(document: "DiscoveryDocument", mount_path: str) -> bool:
        """Hand ``document`` to the ingress at ``mount_path`` joined with its normalized path."""
        doc_path = normalize_request_path(document.path)
        return discovery_publish(
            f"{mount_path}{doc_path}",
            document.body,
            document.content_type,
            document.etag,
            document.headers,
            document.preflight_headers,
        )

    @staticmethod
    def _is_shadowed(full_path: str, ancestors: "tuple[Vertebra, ...]") -> bool:
        """Return whether an enclosing app holds a document served at ``full_path``."""
        for ancestor in ancestors:
            with ancestor._discovery_lock:
                if any(
                    full_path.startswith(path) and full_path[len(path) :] in ancestor._discovery_documents
                    for path, _ancestors in ancestor._mount_paths
                ):
                    return True
        return False

    def _refresh_bound_route_metadata(self) -> None:
        """Rebind app guards, exception handlers, opt, parameters, and type_encoders around route-own values."""
        updated_routes_by_old_id: dict[int, Route] = {}
        for handler_id, layers in self._route_layers.items():
            handler_fn = self._handlers.get(handler_id) or self._websocket_handlers.get(handler_id)
            if handler_fn is None:
                continue
            wrapped = cast("Any", handler_fn)
            bound_route: Route = wrapped.__vertebra_bound_route__
            merged_exc: dict[int | type[Exception], ExceptionHandler] = {
                **self._exception_handlers,
                **layers.exception_handlers,
            }
            merged_guards = (*self._guards, *layers.guards)
            merged_opt: dict[str, Any] = {**self._opt, **layers.opt}
            if RUNTIME_PLAN_OPT_KEY in bound_route.opt:
                merged_opt[RUNTIME_PLAN_OPT_KEY] = bound_route.opt[RUNTIME_PLAN_OPT_KEY]
            merged_params = layers.parameters.over(self._parameters)
            merged_encoders: dict[Any, Callable[[Any], Any]] = {**self._type_encoders, **layers.type_encoders}
            updated_route = msgspec.structs.replace(
                bound_route,
                guards=merged_guards,
                exception_handlers=merged_exc,
                opt=merged_opt,
                parameters=merged_params,
                type_encoders=merged_encoders,
                auth=None,
            )
            wrapped.__vertebra_bound_route__ = updated_route
            wrapped.__vertebra_app_hooks__ = (
                self._after_exception,
                self._before_send,
                self._debug,
                dict(merged_encoders),
            )
            updated_routes_by_old_id[id(bound_route)] = updated_route

        if updated_routes_by_old_id:
            for route_list in (self._routes, self._websocket_routes):
                for idx, existing_route in enumerate(route_list):
                    replacement = updated_routes_by_old_id.get(id(existing_route))
                    if replacement is not None:
                        route_list[idx] = replacement
                        if replacement.name is not None:
                            self._routes_by_name[replacement.name] = replacement

    def _register_procedure_and_mount(self, proc: Procedure, *, prefix: str) -> None:
        """Register a Procedure in the app's ProcedureRouter and mount its HTTP and gRPC endpoints."""
        bound = self._procedure_router.register(proc)
        norm_prefix = normalize_prefix(prefix) or "/_rpc"
        rpc_path = f"{norm_prefix}/{bound.name}"
        grpc_path = f"/vertebra.rpc.ProcedureService/{bound.name}"
        proc_name = bound.name

        async def _rpc_http_handler(request: Request) -> Any:
            result = await self._procedure_router.call(
                proc_name,
                None,
                request=request,
                di_registry=self._dependency_registry,
                app_di_context=self._dependency_context,
            )
            req_ct = request.headers.get("content-type")
            if req_ct and req_ct.startswith("application/grpc"):
                frame_mv = encode_grpc_frame_into(result, format=req_ct)
                return Response.from_buffer(
                    200,
                    frame_mv,
                    [("content-type", req_ct), ("grpc-status", "0")],
                    request.request_id,
                )
            return result

        _rpc_http_handler.__name__ = f"rpc_{proc_name}"
        _rpc_http_handler.__qualname__ = f"Vertebra.rpc_{proc_name}"
        self.add_route(Route(method="POST", path=rpc_path, handler=_rpc_http_handler, tags=("rpc",)))
        self.add_route(Route(method="POST", path=grpc_path, handler=_rpc_http_handler, tags=("rpc", "grpc")))
        if bound.kind == "query":
            self.add_route(Route(method="GET", path=rpc_path, handler=_rpc_http_handler, tags=("rpc",)))

    def _route(
        self,
        method: str,
        path: str,
        *,
        name: str | None = None,
        include_in_schema: bool = True,
        sync_to_thread: bool = False,
        dependencies: DependencyInput = None,
        guards: Sequence[Callable[..., Any]] | None = None,
        middleware: "MiddlewareInput" = None,
        tags: Sequence[str] = (),
        status_code: int = 200,
        media_type: str | None = None,
        exception_handlers: Mapping[int | type[Exception], ExceptionHandler] | None = None,
        opt: Mapping[str, Any] | None = None,
        parameters: ParametersInput = None,
        type_encoders: TypeEncodersInput = None,
        auth: "AuthenticationPolicy | None" = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Create and register a Route on this Vertebra instance."""
        return self.route(
            path,
            http_method=method,
            name=name,
            include_in_schema=include_in_schema,
            sync_to_thread=sync_to_thread,
            dependencies=dependencies,
            guards=guards,
            middleware=middleware,
            tags=tags,
            status_code=status_code,
            media_type=media_type,
            exception_handlers=exception_handlers,
            opt=opt,
            parameters=parameters,
            type_encoders=type_encoders,
            auth=auth,
        )

    def _websocket_security_fallbacks(self) -> dict[DependencyKey, Provider]:
        """Return connect-token-aware security providers for keys the app registry only seeds."""
        app_providers = self._dependency_registry.providers
        return {
            key: provider
            for key, provider in _WEBSOCKET_SECURITY_FALLBACKS.items()
            if key in app_providers and app_providers[key].is_seed
        }

    @staticmethod
    async def _run_hooks(hooks: list[LifecycleHook]) -> None:
        """Execute sync or async lifecycle hooks in order."""
        for hook in hooks:
            result = hook()
            if inspect.isawaitable(result):
                await result

    @staticmethod
    def _build_app_registry(
        dependencies: Mapping[DependencyKey, Provider],
        *,
        scopes: Sequence[str],
        di_plugins: Sequence[Any],
    ) -> DIRegistry:
        """Build and freeze the root application DIRegistry with framework seeds and user overrides."""
        registry = DIRegistry(scopes=scopes, di_plugins=di_plugins, name="app")
        if "app" in registry.scopes:
            registry.register_seed(Vertebra, scope="app")
            registry.register_seed(State, scope="app")
        if "request" in registry.scopes:
            registry.register_seed(Request, scope="request")
            registry.register_seed(Route, scope="request")
            registry.register_seed(SecurityContext, scope="request")
            registry.register_seed(Principal, scope="request")
            registry.register_seed(AuthorizationSnapshot, scope="request")
            registry.register(Provider(_websocket_from_state, key=WebSocket, scope="request"))
            registry.register(
                Provider(_connect_authorization_from_state, key=WebSocketConnectAuthorization, scope="request")
            )
        if dependencies:
            registry.register_many(dependencies)
        return registry.freeze()

    @staticmethod
    def _is_plugin(target: Any) -> bool:
        """Return True when ``target`` implements a Vertebra plugin protocol or lifespan hook."""
        return isinstance(
            target,
            (
                InitPluginProtocol,
                CLIPluginProtocol,
                ReceiveRoutePlugin,
                SerializationPlugin,
                DIPlugin,
                OpenAPISchemaPlugin,
            ),
        ) or callable(getattr(target, "server_lifespan", None))

    @staticmethod
    def _run_dynamic_plugin_init(app_config: AppConfig, *, seen: set[int]) -> AppConfig:
        """Run ``on_app_init`` on every uninitialized ``InitPluginProtocol`` including appended children."""
        while True:
            initialized_any = False
            for plugin in list(app_config.plugins):
                plugin_id = id(plugin)
                if plugin_id in seen:
                    continue
                seen.add(plugin_id)
                if isinstance(plugin, InitPluginProtocol):
                    updated: Any = plugin.on_app_init(app_config)
                    if isinstance(updated, AppConfig):
                        app_config = updated
                    initialized_any = True
            if not initialized_any:
                break
        return app_config

    @staticmethod
    def _wrap_registered_handler(handler_fn: Callable[..., Any]) -> Callable[..., Any]:
        """Keep registration metadata separate from the original callable's attributes."""
        if inspect.iscoroutinefunction(handler_fn):

            @functools.wraps(handler_fn, updated=())
            async def _async_wrapper(*args: Any, **kwargs: Any) -> Any:
                return await handler_fn(*args, **kwargs)

            return _async_wrapper

        @functools.wraps(handler_fn, updated=())
        def _sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            return handler_fn(*args, **kwargs)

        return _sync_wrapper


class _RouteLayers(msgspec.Struct, frozen=True):
    """Route-own layer overrides captured before merging application-level layers."""

    exception_handlers: dict[int | type[Exception], ExceptionHandler]
    guards: tuple[Callable[..., Any], ...]
    opt: dict[str, Any]
    parameters: LayerParameters
    type_encoders: dict[Any, Callable[[Any], Any]]


def _websocket_from_state(request: Request) -> WebSocket:
    """Return the connection a native WebSocket route stored on its handshake request."""
    socket = request.state.get(WEBSOCKET_STATE_KEY)
    if socket is None:
        msg = "WebSocket is available only on WebSocket routes"
        raise ImproperConfigurationError(msg)
    return cast("WebSocket", socket)


def _connect_authorization_from_state(request: Request) -> WebSocketConnectAuthorization | None:
    """Return the consumed connect-token authorization of a WebSocket handshake, if any."""
    return cast("WebSocketConnectAuthorization | None", request.state.get(WEBSOCKET_AUTHORIZATION_STATE_KEY))


def _websocket_security_context(request: Request) -> SecurityContext:
    """Return the handshake's cached SecurityContext, or an anonymous one."""
    cached: SecurityContext | None = request.state.get(_SECURITY_CONTEXT_STATE_KEY)
    return cached if cached is not None else SecurityContext()


def _websocket_principal(request: Request) -> Principal[Any]:
    """Return the handshake's cached Principal, or an anonymous one."""
    principal = _websocket_security_context(request).principal
    return principal if principal is not None else Principal.anonymous()


def _websocket_authorization(request: Request) -> AuthorizationSnapshot:
    """Return the effective authorization of the handshake's cached SecurityContext."""
    return _websocket_security_context(request).effective_authorization


_WEBSOCKET_SECURITY_FALLBACKS: dict[DependencyKey, Provider] = {
    SecurityContext: Provider(_websocket_security_context, key=SecurityContext, scope="request"),
    Principal: Provider(_websocket_principal, key=Principal, scope="request"),
    AuthorizationSnapshot: Provider(_websocket_authorization, key=AuthorizationSnapshot, scope="request"),
}
