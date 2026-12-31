"""Pre-freeze application configuration and cross-origin isolation policies.

Provides ``AppConfig`` passed through ``InitPluginProtocol.on_app_init`` hooks before
``Vertebra`` freezes its routes, dependencies, and runtime registries, alongside the
immutable ``CrossOriginIsolationPolicy`` value object.
"""

import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra.typing import LifecycleHook

if TYPE_CHECKING:
    from vertebra.framework.middleware.config import (
        AllowedHostsConfig,
        CompressionConfig,
        CORSConfig,
        ProxyHeadersConfig,
    )
    from vertebra.framework.middleware.pipeline import MiddlewareCallable
    from vertebra.framework.routing.response_cache import ResponseCacheConfig
    from vertebra.framework.security.policy import AuthenticationPolicy
    from vertebra.server.offload import JwksOffloadSpec, StaticMountOffloadSpec
    from vertebra.telemetry.logger import RequestLoggingConfig

__all__ = ("AppConfig", "CrossOriginIsolationMode", "CrossOriginIsolationPolicy")

type CrossOriginIsolationMode = Literal["off", "require-corp", "credentialless"]


class CrossOriginIsolationPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Opt one frontend into isolation and identify any shared asset subtrees."""

    mode: CrossOriginIsolationMode = "off"
    frontend_prefix: str = "/"
    worker_paths: tuple[str, ...] = ()
    shared_asset_prefixes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate canonical paths and confine exemptions and workers to the frontend."""
        mode: object = self.mode
        if mode not in ("off", "require-corp", "credentialless"):
            msg = f"Unsupported cross-origin isolation mode {self.mode!r}"
            raise ValueError(msg)
        prefix = _isolation_path(self.frontend_prefix)
        workers = tuple(_isolation_path(path) for path in self.worker_paths)
        shared = tuple(_isolation_path(path) for path in self.shared_asset_prefixes)
        for path in shared:
            if path == prefix or not _path_in_scope(path, prefix):
                msg = f"Shared asset prefix {path!r} must be below the frontend prefix {prefix!r}"
                raise ValueError(msg)
        for path in workers:
            if path == "/" or not _path_in_scope(path, prefix) or any(_path_in_scope(path, scope) for scope in shared):
                msg = f"Worker path {path!r} must be inside the private frontend scope"
                raise ValueError(msg)
        msgspec.structs.force_setattr(self, "frontend_prefix", prefix)
        msgspec.structs.force_setattr(self, "worker_paths", workers)
        msgspec.structs.force_setattr(self, "shared_asset_prefixes", shared)


class AppConfig(msgspec.Struct, kw_only=True):
    """Mutable pre-freeze configuration threaded through ``on_app_init`` hooks."""

    route_handlers: list[Any] = msgspec.field(default_factory=list)
    dependencies: dict[Any, Any] = msgspec.field(default_factory=dict)
    dependency_scopes: tuple[str, ...] = ("app", "request", "handler")
    di_check_graph_divergence: Literal["warn", "raise", False] = "warn"
    """Policy for shared-scope dependency graph divergence across routes (``'warn'``, ``'raise'``, or ``False``)."""
    di_check_graph_divergence_ignore: list[Any] = msgspec.field(default_factory=list)
    """Dependency keys excluded from shared-scope graph divergence checks."""
    guards: list[Callable[..., Any]] = msgspec.field(default_factory=list)
    auth: "AuthenticationPolicy | None" = None
    middleware: "list[MiddlewareCallable]" = msgspec.field(default_factory=list)
    websocket_middleware: list[Any] = msgspec.field(default_factory=list)
    cors_config: "CORSConfig | None" = None
    compression_config: "CompressionConfig | None" = None
    proxy_headers_config: "ProxyHeadersConfig | None" = None
    allowed_hosts_config: "AllowedHostsConfig | None" = None
    request_logging_config: "RequestLoggingConfig | None" = None
    jwks_config: "JwksOffloadSpec | None" = None
    response_cache_config: "ResponseCacheConfig | None" = None
    exception_handlers: dict[int | type[Exception], Callable[..., Any]] = msgspec.field(default_factory=dict)
    after_exception: list[Callable[..., Any]] = msgspec.field(default_factory=list)
    before_send: list[Callable[..., Any]] = msgspec.field(default_factory=list)
    on_startup: list[LifecycleHook] = msgspec.field(default_factory=list)
    on_shutdown: list[LifecycleHook] = msgspec.field(default_factory=list)
    plugins: list[Any] = msgspec.field(default_factory=list)
    state: dict[str, Any] = msgspec.field(default_factory=dict)
    stores: dict[str, Any] = msgspec.field(default_factory=dict)
    openapi_config: Any = None
    type_encoders: dict[Any, Callable[[Any], Any]] = msgspec.field(default_factory=dict)
    opt: dict[str, Any] = msgspec.field(default_factory=dict)
    """Application-level custom metadata merged outer-to-inner onto routes and procedures."""
    parameters: list[Any] = msgspec.field(default_factory=list)
    """Sequence-only application-level ``ParameterKwarg`` definitions merged onto all routes."""
    debug: bool = False
    cross_origin_isolation: CrossOriginIsolationMode | CrossOriginIsolationPolicy = "off"
    tags: list[str] = msgspec.field(default_factory=list)
    on_app_init: "list[Callable[[AppConfig], AppConfig]]" = msgspec.field(default_factory=list)
    discovery_documents: list[Any] = msgspec.field(default_factory=list)
    on_app_ready: list[Callable[[Any], None]] = msgspec.field(default_factory=list)
    static_mounts: "list[StaticMountOffloadSpec]" = msgspec.field(default_factory=list)


_ISOLATION_PATH = re.compile(r"/[A-Za-z0-9._~!$&'()*+,;=:@/-]*")


def _isolation_path(path: object) -> str:
    """Validate and normalize an absolute unescaped cross-origin isolation path."""
    if (
        not isinstance(path, str)
        or not _ISOLATION_PATH.fullmatch(path)
        or "//" in path
        or any(segment in (".", "..") for segment in path.split("/"))
    ):
        msg = f"Cross-origin isolation requires an absolute, unescaped path, got {path!r}"
        raise ValueError(msg)
    return path.rstrip("/") or "/"


def _path_in_scope(path: str, prefix: str) -> bool:
    """Return True when ``path`` equals ``prefix`` or sits below it."""
    return prefix in ("/", path) or path.startswith(f"{prefix}/")
