"""Advanced Alchemy integration factories, configuration helpers, and broker wiring."""

from typing import TYPE_CHECKING, Any, Literal, Protocol, cast, overload
from urllib.parse import unquote

from vertebra.cache import SyncCacheStore
from vertebra.extensions.alchemy.cache import (
    CacheConfig,
    CacheManager,
    SyncCacheRegion,
    create_cache_config,
    msgspec_model_deserializer,
    msgspec_model_serializer,
)
from vertebra.extensions.alchemy.config import (
    AsyncAlchemyConfig,
    SyncAlchemyConfig,
    guard_and_attach_broker,
    normalize_alchemy_url,
    normalize_routing_config,
    register_config_storage,
)
from vertebra.extensions.alchemy.storage import AlchemyObjectStoreBackend
from vertebra.storage import AsyncObjectStore, SyncObjectStore
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module, import_optional

try:
    from advanced_alchemy.config import EngineConfig as BaseEngineConfig
    from advanced_alchemy.utils.dataclass import Empty
except ImportError as exc:
    raise MissingDependencyError("advanced-alchemy", install_package="advanced-alchemy") from exc

if TYPE_CHECKING:
    from collections.abc import Callable

    from advanced_alchemy.config import RoutingConfig
    from advanced_alchemy.extensions.fastapi import AdvancedAlchemy as FastAPIAdvancedAlchemy
    from advanced_alchemy.extensions.fastapi import SQLAlchemyAsyncConfig as FastAPISQLAlchemyAsyncConfig
    from advanced_alchemy.extensions.fastapi import SQLAlchemySyncConfig as FastAPISQLAlchemySyncConfig
    from advanced_alchemy.extensions.flask import AdvancedAlchemy as FlaskAdvancedAlchemy
    from advanced_alchemy.extensions.flask import SQLAlchemyAsyncConfig as FlaskSQLAlchemyAsyncConfig
    from advanced_alchemy.extensions.flask import SQLAlchemySyncConfig as FlaskSQLAlchemySyncConfig
    from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig, SQLAlchemyPlugin, SQLAlchemySyncConfig
    from advanced_alchemy.extensions.starlette import AdvancedAlchemy as StarletteAdvancedAlchemy
    from advanced_alchemy.extensions.starlette import SQLAlchemyAsyncConfig as StarletteSQLAlchemyAsyncConfig
    from advanced_alchemy.extensions.starlette import SQLAlchemySyncConfig as StarletteSQLAlchemySyncConfig
    from fastapi import FastAPI
    from flask import Flask
    from sqlalchemy import Engine
    from sqlalchemy.ext.asyncio import AsyncEngine
    from starlette.applications import Starlette

    from vertebra.extensions.alchemy.broker import AsyncSessionBroker, SyncSessionBroker
    from vertebra.extensions.alchemy.native import AlchemyPlugin
    from vertebra.extensions.broker.transport import (
        AsyncBrokerLeaseSource,
        AsyncBrokerTransport,
        SyncBrokerLeaseSource,
        SyncBrokerTransport,
    )

    class _FrameworkExtensionModule(Protocol):
        EngineConfig: type[BaseEngineConfig]
        SQLAlchemyAsyncConfig: "type[AnyAsyncAlchemyConfig]"
        SQLAlchemySyncConfig: "type[AnySyncAlchemyConfig]"
        AdvancedAlchemy: Callable[..., object]
        SQLAlchemyPlugin: Callable[..., object]


type FrameworkHost = Literal["vertebra", "litestar", "fastapi", "starlette", "flask"]
type AnyAsyncAlchemyConfig = (
    AsyncAlchemyConfig
    | SQLAlchemyAsyncConfig
    | FastAPISQLAlchemyAsyncConfig
    | StarletteSQLAlchemyAsyncConfig
    | FlaskSQLAlchemyAsyncConfig
)
type AnySyncAlchemyConfig = (
    SyncAlchemyConfig
    | SQLAlchemySyncConfig
    | FastAPISQLAlchemySyncConfig
    | StarletteSQLAlchemySyncConfig
    | FlaskSQLAlchemySyncConfig
)
type BrokerTransportInput = (
    SyncSessionBroker
    | AsyncSessionBroker
    | SyncBrokerLeaseSource
    | AsyncBrokerLeaseSource
    | SyncBrokerTransport
    | AsyncBrokerTransport
)
type _StorageArg = AlchemyObjectStoreBackend | SyncObjectStore | AsyncObjectStore | str | None
type _CacheArg = CacheConfig | SyncCacheRegion | SyncCacheStore | str | None

__all__ = (
    "create_alchemy_plugin",
    "create_async_alchemy_config",
    "create_fastapi_alchemy",
    "create_flask_alchemy",
    "create_starlette_alchemy",
    "create_sync_alchemy_config",
    "normalize_alchemy_url",
)

_SUPPORTED_FRAMEWORKS: tuple[FrameworkHost, ...] = ("vertebra", "litestar", "fastapi", "starlette", "flask")


@overload
def create_async_alchemy_config[ConfigT](
    connection_string: str | None = None,
    *,
    framework: FrameworkHost = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: type[ConfigT],
    **kwargs: object,
) -> ConfigT: ...
@overload
def create_async_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["vertebra"] = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> AsyncAlchemyConfig: ...
@overload
def create_async_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["litestar"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "SQLAlchemyAsyncConfig": ...
@overload
def create_async_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["fastapi"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "FastAPISQLAlchemyAsyncConfig": ...
@overload
def create_async_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["starlette"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "StarletteSQLAlchemyAsyncConfig": ...
@overload
def create_async_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["flask"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "FlaskSQLAlchemyAsyncConfig": ...
@overload
def create_async_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: FrameworkHost = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> AnyAsyncAlchemyConfig: ...


def create_async_alchemy_config[ConfigT](
    connection_string: str | None = None,
    *,
    framework: FrameworkHost = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "AsyncEngine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: type[ConfigT] | None = None,
    **kwargs: object,
) -> ConfigT | AnyAsyncAlchemyConfig:
    """Create an Advanced Alchemy async config with optional broker, storage, and cache."""
    return cast(
        "ConfigT | AnyAsyncAlchemyConfig",
        _build_alchemy_config(
            fn_name="create_async_alchemy_config",
            is_async=True,
            connection_string=connection_string,
            framework=framework,
            routing_config=routing_config,
            engine_instance=engine_instance,
            broker=broker,
            storage_backend=storage_backend,
            storage_key=storage_key,
            cache_config=cache_config,
            config_cls=config_cls,
            kwargs=dict(kwargs),
        ),
    )


@overload
def create_sync_alchemy_config[ConfigT](
    connection_string: str | None = None,
    *,
    framework: FrameworkHost = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: type[ConfigT],
    **kwargs: object,
) -> ConfigT: ...
@overload
def create_sync_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["vertebra"] = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> SyncAlchemyConfig: ...
@overload
def create_sync_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["litestar"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "SQLAlchemySyncConfig": ...
@overload
def create_sync_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["fastapi"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "FastAPISQLAlchemySyncConfig": ...
@overload
def create_sync_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["starlette"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "StarletteSQLAlchemySyncConfig": ...
@overload
def create_sync_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: Literal["flask"],
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> "FlaskSQLAlchemySyncConfig": ...
@overload
def create_sync_alchemy_config(
    connection_string: str | None = None,
    *,
    framework: FrameworkHost = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: None = None,
    **kwargs: object,
) -> AnySyncAlchemyConfig: ...


def create_sync_alchemy_config[ConfigT](
    connection_string: str | None = None,
    *,
    framework: FrameworkHost = "vertebra",
    routing_config: "RoutingConfig | None" = None,
    engine_instance: "Engine | None" = None,
    broker: BrokerTransportInput | None = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    cache_config: _CacheArg = None,
    config_cls: type[ConfigT] | None = None,
    **kwargs: object,
) -> ConfigT | AnySyncAlchemyConfig:
    """Create an Advanced Alchemy sync config with optional broker, storage, and cache."""
    return cast(
        "ConfigT | AnySyncAlchemyConfig",
        _build_alchemy_config(
            fn_name="create_sync_alchemy_config",
            is_async=False,
            connection_string=connection_string,
            framework=framework,
            routing_config=routing_config,
            engine_instance=engine_instance,
            broker=broker,
            storage_backend=storage_backend,
            storage_key=storage_key,
            cache_config=cache_config,
            config_cls=config_cls,
            kwargs=dict(kwargs),
        ),
    )


@overload
def create_alchemy_plugin(
    *configs: "AsyncAlchemyConfig | SyncAlchemyConfig | SQLAlchemyAsyncConfig | SQLAlchemySyncConfig",
    framework: Literal["vertebra"] = "vertebra",
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    **kwargs: object,
) -> "AlchemyPlugin": ...
@overload
def create_alchemy_plugin(
    *configs: "SQLAlchemyAsyncConfig | SQLAlchemySyncConfig",
    framework: Literal["litestar"],
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    **kwargs: object,
) -> "SQLAlchemyPlugin": ...
@overload
def create_alchemy_plugin(
    *configs: "AsyncAlchemyConfig | SyncAlchemyConfig | SQLAlchemyAsyncConfig | SQLAlchemySyncConfig",
    framework: Literal["vertebra", "litestar"] = "vertebra",
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    **kwargs: object,
) -> "AlchemyPlugin | SQLAlchemyPlugin": ...


def create_alchemy_plugin(
    *configs: "AsyncAlchemyConfig | SyncAlchemyConfig | SQLAlchemyAsyncConfig | SQLAlchemySyncConfig",
    framework: Literal["vertebra", "litestar"] = "vertebra",
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    **kwargs: object,
) -> "AlchemyPlugin | SQLAlchemyPlugin":
    """Create a native Vertebra AlchemyPlugin or a Litestar SQLAlchemyPlugin from engine configurations."""
    framework_host: str = framework
    if framework_host not in ("vertebra", "litestar"):
        msg = f"Unsupported framework host: {framework_host!r}. Expected 'vertebra' or 'litestar'"
        raise ValueError(msg)
    if framework_host == "vertebra":
        if not configs:
            msg = "create_alchemy_plugin requires at least one configuration instance"
            raise ValueError(msg)
        if storage_backend is not None:
            register_config_storage(storage_backend, storage_key)
        native_cls = ensure_module(
            "vertebra.extensions.alchemy.native", package="vertebra-server", extra="server"
        ).AlchemyPlugin
        cfg_arg: Any = configs[0] if len(configs) == 1 else list(configs)
        return cast("AlchemyPlugin", native_cls(cfg_arg, **kwargs))
    return cast(
        "SQLAlchemyPlugin",
        _create_framework_extension(
            "create_alchemy_plugin", "litestar", "SQLAlchemyPlugin", configs, storage_backend, storage_key, kwargs
        ),
    )


def create_fastapi_alchemy(
    *configs: "FastAPISQLAlchemyAsyncConfig | FastAPISQLAlchemySyncConfig",
    app: "FastAPI | None" = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
) -> "FastAPIAdvancedAlchemy":
    """Create an Advanced Alchemy FastAPI extension instance with lazy framework import."""
    return cast(
        "FastAPIAdvancedAlchemy",
        _create_framework_extension(
            "create_fastapi_alchemy", "fastapi", "AdvancedAlchemy", configs, storage_backend, storage_key, {"app": app}
        ),
    )


def create_starlette_alchemy(
    *configs: "StarletteSQLAlchemyAsyncConfig | StarletteSQLAlchemySyncConfig",
    app: "Starlette | None" = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
) -> "StarletteAdvancedAlchemy":
    """Create an Advanced Alchemy Starlette extension instance with lazy framework import."""
    return cast(
        "StarletteAdvancedAlchemy",
        _create_framework_extension(
            "create_starlette_alchemy",
            "starlette",
            "AdvancedAlchemy",
            configs,
            storage_backend,
            storage_key,
            {"app": app},
        ),
    )


def create_flask_alchemy(
    *configs: "FlaskSQLAlchemyAsyncConfig | FlaskSQLAlchemySyncConfig",
    app: "Flask | None" = None,
    storage_backend: _StorageArg = None,
    storage_key: str = "default",
    **kwargs: object,
) -> "FlaskAdvancedAlchemy":
    """Create an Advanced Alchemy Flask extension instance with lazy framework import."""
    return cast(
        "FlaskAdvancedAlchemy",
        _create_framework_extension(
            "create_flask_alchemy",
            "flask",
            "AdvancedAlchemy",
            configs,
            storage_backend,
            storage_key,
            {"app": app, **kwargs},
        ),
    )


def _create_framework_extension(
    fn_name: str,
    framework: FrameworkHost,
    attr: str,
    configs: tuple[Any, ...],
    storage_backend: _StorageArg,
    storage_key: str,
    kwargs: dict[str, object],
) -> object:
    """Validate configs, register optional storage, and instantiate a host framework Alchemy extension."""
    if not configs:
        msg = f"{fn_name} requires at least one configuration instance"
        raise ValueError(msg)
    mod = _import_framework_extension(framework)
    if storage_backend is not None:
        register_config_storage(storage_backend, storage_key)
    cfg_arg: Any = configs[0] if len(configs) == 1 else list(configs)
    return cast("Callable[..., object]", getattr(mod, attr))(config=cfg_arg, **kwargs)


def _import_framework_extension(framework: FrameworkHost) -> "_FrameworkExtensionModule":
    """Import the Advanced Alchemy extension module for an optional web framework host."""
    if import_optional(framework) is None:
        raise MissingDependencyError(framework, install_package=framework)
    if (mod := import_optional(f"advanced_alchemy.extensions.{framework}")) is None:
        raise MissingDependencyError(framework, install_package=framework)
    return cast("_FrameworkExtensionModule", mod)


def _resolve_framework_types(
    framework: FrameworkHost,
    *,
    is_async: bool,
) -> tuple[type[AnyAsyncAlchemyConfig] | type[AnySyncAlchemyConfig], type[BaseEngineConfig]]:
    """Resolve the framework-specific SQLAlchemy config and EngineConfig classes."""
    if framework not in _SUPPORTED_FRAMEWORKS:
        msg = f"Unsupported framework host: {framework!r}. Expected one of {_SUPPORTED_FRAMEWORKS}"
        raise ValueError(msg)
    if framework == "vertebra":
        return (AsyncAlchemyConfig if is_async else SyncAlchemyConfig), BaseEngineConfig
    mod = _import_framework_extension(framework)
    return (mod.SQLAlchemyAsyncConfig if is_async else mod.SQLAlchemySyncConfig), mod.EngineConfig


def _probe_external_config_source(target_cls: Any) -> tuple[str | None, Any]:
    """Probe Advanced Alchemy's ``from_pyproject`` / ``from_env`` loaders for an external connection string."""
    loader = getattr(target_cls, "from_pyproject", None) or getattr(target_cls, "from_env", None)
    if not callable(loader):
        return None, None
    probed_conn = getattr(loader(), "connection_string", None)
    if isinstance(probed_conn, str) and probed_conn.strip():
        return probed_conn.strip(), loader
    return None, None


def _resolve_probe_url(
    connection_string: str | None,
    routing_config: "RoutingConfig | None",
    engine_instance: "Engine | AsyncEngine | None",
) -> str:
    """Resolve a representative URL string for memory and dialect detection."""
    if connection_string is not None:
        return connection_string
    if routing_config is not None:
        if routing_config.primary_connection_string:
            return routing_config.primary_connection_string
        default_configs = routing_config.get_engine_configs(routing_config.default_group)
        return (default_configs[0].connection_string or "") if default_configs else ""
    return str(engine_instance.url) if engine_instance is not None else ""


def _build_alchemy_config[ConfigT](
    *,
    fn_name: str,
    is_async: bool,
    connection_string: str | None,
    framework: FrameworkHost,
    routing_config: "RoutingConfig | None",
    engine_instance: "Engine | AsyncEngine | None",
    broker: BrokerTransportInput | None,
    storage_backend: _StorageArg,
    storage_key: str,
    cache_config: _CacheArg,
    config_cls: type[ConfigT] | None,
    kwargs: dict[str, object],
) -> ConfigT | AnyAsyncAlchemyConfig | AnySyncAlchemyConfig:
    """Validate source cardinality, resolve host config types, and construct an Alchemy config."""
    explicit_empty_conn = connection_string is not None and not connection_string.strip()
    normalized_conn = connection_string if connection_string is not None and connection_string.strip() else None
    source_count = sum(source is not None for source in (normalized_conn, routing_config, engine_instance))
    if source_count > 1:
        msg = f"{fn_name} accepts only one of connection_string, routing_config, or engine_instance"
        raise ValueError(msg)

    resolved_host_cfg_cls, engine_config_cls = _resolve_framework_types(framework, is_async=is_async)
    target_cls: Any = config_cls if config_cls is not None else resolved_host_cfg_cls

    external_loader: Any = None
    if source_count == 0:
        if explicit_empty_conn:
            msg = f"{fn_name} requires one of connection_string, routing_config, or engine_instance"
            raise ValueError(msg)
        external_conn, external_loader = _probe_external_config_source(target_cls)
        if external_conn is None:
            msg = f"{fn_name} requires one of connection_string, routing_config, or engine_instance"
            raise ValueError(msg)
        normalized_conn = external_conn

    resolved_url = normalize_alchemy_url(normalized_conn, is_async=is_async) if normalized_conn is not None else None
    resolved_routing = (
        normalize_routing_config(routing_config, is_async=is_async) if routing_config is not None else None
    )
    probe_url = _resolve_probe_url(resolved_url, resolved_routing, engine_instance)
    _prepare_engine_config(
        probe_url,
        resolved_url,
        resolved_routing,
        engine_instance,
        broker,
        kwargs,
        engine_config_cls=engine_config_cls,
        is_async=is_async,
    )
    if storage_backend is not None:
        register_config_storage(storage_backend, storage_key)
    _prepare_cache_config(cache_config, kwargs)

    if resolved_url is not None:
        kwargs["connection_string"] = resolved_url
    if resolved_routing is not None:
        kwargs["routing_config"] = resolved_routing
    if engine_instance is not None:
        kwargs["engine_instance"] = engine_instance

    builder = external_loader if external_loader is not None else target_cls
    return cast("ConfigT | AnyAsyncAlchemyConfig | AnySyncAlchemyConfig", builder(**kwargs))


def _prepare_engine_config(
    probe_url: str,
    connection_string: str | None,
    routing_config: "RoutingConfig | None",
    engine_instance: "Engine | AsyncEngine | None",
    broker: BrokerTransportInput | None,
    kwargs: dict[str, object],
    engine_config_cls: type[BaseEngineConfig] = BaseEngineConfig,
    *,
    is_async: bool = False,
) -> None:
    """Configure EngineConfig defaults, broker leasing connection args, and SyncBrokerPool/AsyncBrokerPool."""
    existing = kwargs.get("engine_config")
    engine_ctor = cast("Callable[..., BaseEngineConfig]", engine_config_cls)
    if engine_instance is not None:
        if isinstance(existing, dict):
            kwargs["engine_config"] = engine_ctor(**existing)
        return

    decoded_conn = unquote(probe_url)
    is_memory = ":memory:" in decoded_conn or "mode=memory" in decoded_conn or "memory://" in decoded_conn
    if isinstance(existing, BaseEngineConfig):
        cfg = existing
    elif isinstance(existing, dict):
        cfg_dict: dict[str, object] = dict(existing)
        if not is_memory:
            cfg_dict.setdefault("pool_pre_ping", True)
            cfg_dict.setdefault("pool_recycle", 1800)
        cfg = engine_ctor(**cfg_dict)
    else:
        cfg = engine_ctor(pool_pre_ping=True, pool_recycle=1800) if not is_memory else engine_config_cls()

    if not is_memory:
        if cfg.pool_pre_ping is Empty:
            cfg.pool_pre_ping = True
        if cfg.pool_recycle is Empty:
            cfg.pool_recycle = 1800

    guard_and_attach_broker(
        connection_string=connection_string,
        routing_config=routing_config,
        engine_instance=engine_instance,
        engine_config=cfg,
        broker=broker,
        is_async=is_async,
    )
    kwargs["engine_config"] = cfg


def _prepare_cache_config(cache_config: _CacheArg, kwargs: dict[str, object]) -> None:
    """Normalize `cache_config` into a `CacheConfig` and attach upstream `CacheManager`."""
    if cache_config is None:
        return
    if isinstance(cache_config, (SyncCacheStore, SyncCacheRegion)):
        region = SyncCacheRegion(cache_config) if isinstance(cache_config, SyncCacheStore) else cache_config
        resolved_cfg = CacheConfig(
            serializer=msgspec_model_serializer,
            deserializer=msgspec_model_deserializer,
            region_factory=lambda _cfg: region,
        )
    elif isinstance(cache_config, str):
        resolved_cfg = create_cache_config(url=cache_config)
    else:
        resolved_cfg = cache_config
    existing_mgr = kwargs.get("cache_manager")
    kwargs["cache_config"] = resolved_cfg
    kwargs.setdefault(
        "cache_manager", existing_mgr if isinstance(existing_mgr, CacheManager) else CacheManager(resolved_cfg)
    )
