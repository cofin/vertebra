"""Shared adapter lifecycle mixin, lazy store descriptors, and sync/async adapter configs."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import threading
import weakref
from collections.abc import Awaitable, Callable, Collection, Mapping
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from copy import copy, deepcopy
from functools import lru_cache
from typing import TYPE_CHECKING, Any, ClassVar, Final, NamedTuple, Self, cast

import msgspec
from msgspec.inspect import is_struct

from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.sqlspec._driver.contexts import (
    _AdapterAsyncConnectionContext,
    _AdapterAsyncSessionContext,
    _AdapterSyncConnectionContext,
    _AdapterSyncSessionContext,
)
from vertebra.typing import ImproperConfigurationError as VertebraImproperConfigurationError
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module, import_optional_attr
from vertebra.utils.serializers import decode_json, encode_json

try:
    from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig
    from sqlspec.core import ParameterStyle, ParameterStyleConfig, StatementConfig, build_statement_config_from_profile
    from sqlspec.core.cache import get_cache_config
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    from uuid import UUID

    from sqlspec.core import DriverParameterProfile
    from sqlspec.driver import AsyncRoutingSession, SyncRoutingSession

__all__ = (
    "AsyncAdapterConfig",
    "LazyStoreAttr",
    "SyncAdapterConfig",
    "_build_companion_index",
    "build_cached_statement_config",
    "native_statement_config",
)


_STATEMENT_CONFIG_LOCK: Final = threading.RLock()


class _StatementTemplate(NamedTuple):
    """Reuse parameter planning while each driver owns its mutable SQLSpec state."""

    dialect: str
    caching: bool
    parameters: ParameterStyleConfig
    options: dict[str, Any] | None = None

    def build(self) -> StatementConfig:
        """SQLSpec's copy protocol rebuilds the parameter style and its coercion map."""
        parameters = copy(self.parameters)
        if self.options:
            return StatementConfig(parameter_config=parameters, **deepcopy(self.options))
        return StatementConfig(parameter_config=parameters, dialect=self.dialect, enable_caching=self.caching)


@lru_cache(maxsize=128)
def _profile_template(
    dialect: str, profile: DriverParameterProfile | Callable[[], DriverParameterProfile], caching: bool
) -> _StatementTemplate:
    resolved = profile() if callable(profile) else profile
    config = build_statement_config_from_profile(
        resolved,
        statement_overrides={"dialect": dialect, "enable_caching": caching},
        json_serializer=encode_json,
        json_deserializer=decode_json,
    )
    options = None
    if resolved.statement_kwargs:
        options = {k: v for k, v in resolved.statement_kwargs.items() if v is not None}
        options.update(dialect=dialect, enable_caching=caching)
    return _StatementTemplate(dialect, caching, config.parameter_config, options)


def build_cached_statement_config(
    dialect: str,
    profile: DriverParameterProfile | Callable[[], DriverParameterProfile],
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
    custom_type_coercions: Mapping[type[Any], Callable[[Any], Any]] | None = None,
    output_transformer: Callable[[str, Any], tuple[str, Any]] | None = None,
    **extra_overrides: Any,
) -> StatementConfig:
    """Build an isolated SQLSpec configuration from a profile or a zero-argument profile factory."""
    caching = bool(get_cache_config().compiled_cache_enabled)
    if (
        json_serializer is None
        and json_deserializer is None
        and custom_type_coercions is None
        and output_transformer is None
        and not extra_overrides
        and _can_cache_key(profile)
    ):
        with _STATEMENT_CONFIG_LOCK:
            template = _profile_template(dialect, profile, caching)
        return template.build()

    parameters: dict[str, Any] = {}
    if custom_type_coercions is not None:
        parameters["type_coercion_map"] = custom_type_coercions
    if output_transformer is not None:
        parameters["output_transformer"] = output_transformer
    return build_statement_config_from_profile(
        profile() if callable(profile) else profile,
        parameter_overrides=parameters,
        statement_overrides={"dialect": dialect, "enable_caching": caching, **extra_overrides},
        json_serializer=encode_json if json_serializer is None else json_serializer,
        json_deserializer=decode_json if json_deserializer is None else json_deserializer,
    )


def _can_cache_key(key: object) -> bool:
    try:
        hash(key)
    except TypeError:
        return False
    return True


@lru_cache(maxsize=128)
def _native_template(
    dialect: str,
    execution_style: ParameterStyle | None,
    default_style: ParameterStyle,
    inputs: frozenset[ParameterStyle],
    outputs: frozenset[ParameterStyle],
    preserve: bool,
    mixed: bool,
    coercions: tuple[tuple[type[Any], Callable[[Any], Any]], ...],
    caching: bool,
) -> _StatementTemplate:
    return _StatementTemplate(
        dialect,
        caching,
        ParameterStyleConfig(
            default_parameter_style=default_style,
            supported_parameter_styles=inputs,
            default_execution_parameter_style=execution_style,
            supported_execution_parameter_styles=outputs,
            preserve_parameter_format=preserve,
            allow_mixed_parameter_styles=mixed,
            type_coercion_map=dict(coercions),
            json_serializer=encode_json,
            json_deserializer=decode_json,
        ),
    )


def native_statement_config(
    dialect: str,
    parameter_style: ParameterStyle | None,
    *,
    default_style: ParameterStyle = ParameterStyle.QMARK,
    supported_styles: Collection[ParameterStyle] | None = None,
    supported_execution_styles: Collection[ParameterStyle] | None = None,
    preserve_parameter_format: bool = True,
    allow_mixed_parameter_styles: bool = False,
    type_coercion_map: Mapping[type[Any], Callable[[Any], Any]] | None = None,
    enable_caching: bool | None = None,
    **overrides: Any,
) -> StatementConfig:
    """Build an isolated configuration for a native adapter's bind syntax."""
    caching = bool(get_cache_config().compiled_cache_enabled if enable_caching is None else enable_caching)
    if supported_styles is None:
        if parameter_style is None:
            supported_styles = tuple(ParameterStyle)
        elif parameter_style == ParameterStyle.NAMED_COLON:
            supported_styles = (ParameterStyle.QMARK, ParameterStyle.NAMED_COLON)
        else:
            supported_styles = (default_style, parameter_style)
    if supported_execution_styles is None:
        supported_execution_styles = tuple(ParameterStyle) if parameter_style is None else (parameter_style,)

    coercions = tuple(type_coercion_map.items()) if type_coercion_map else ()
    if not overrides and _can_cache_key(coercions):
        with _STATEMENT_CONFIG_LOCK:
            template = _native_template(
                dialect,
                parameter_style,
                default_style,
                frozenset(supported_styles),
                frozenset(supported_execution_styles),
                preserve_parameter_format,
                allow_mixed_parameter_styles,
                coercions,
                caching,
            )
        return template.build()
    if "parameter_config" not in overrides:
        overrides["parameter_config"] = ParameterStyleConfig(
            default_parameter_style=default_style,
            supported_parameter_styles=supported_styles,
            default_execution_parameter_style=parameter_style,
            supported_execution_parameter_styles=supported_execution_styles,
            preserve_parameter_format=preserve_parameter_format,
            allow_mixed_parameter_styles=allow_mixed_parameter_styles,
            type_coercion_map=type_coercion_map,
            json_serializer=overrides.pop("json_serializer", encode_json),
            json_deserializer=overrides.pop("json_deserializer", decode_json),
        )
    return StatementConfig(dialect=dialect, enable_caching=caching, **overrides)


class LazyStoreAttr:
    """Descriptor lazily resolving adapter store classes on attribute access without eager imports."""

    __slots__ = ("_attr", "_extra", "_module", "_package")

    def __init__(
        self,
        module: str,
        attr: str,
        *,
        package: str | None = None,
        extra: str | None = None,
    ) -> None:
        self._module = module
        self._attr = attr
        self._package = package
        self._extra = extra

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> type[Any]:
        return cast(
            "type[Any]",
            getattr(ensure_module(self._module, package=self._package, extra=self._extra), self._attr),
        )


class _AdapterLifecycleMixin:
    """Shared internal config resolution, pool derivation, and refcounted shared-pool lifecycle helpers."""

    __slots__ = ()

    _SHARED_POOL_LOCK: ClassVar[threading.Lock] = threading.Lock()
    _SHARED_POOL_REFS: ClassVar[dict[int, tuple[Any, int]]] = {}
    _PENDING_FINALIZER_CLOSES: ClassVar[set[asyncio.Task[None]]] = set()
    _ADAPTER_META_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "bind_key",
            "broker",
            "share_pool",
            "arrow_threshold_rows",
            "statement_config",
            "migration_config",
            "driver_features",
            "driver_features_overrides",
            "extension_config",
            "observability_config",
            "connection_config",
            "connection_config_overrides",
            "connection_instance",
            "replicas",
            "is_replica",
        }
    )
    _DERIVE_META_KEYS: ClassVar[frozenset[str]] = _ADAPTER_META_KEYS | frozenset({"reset_session_on_release"})
    _URL_ALIAS_KEYS: ClassVar[tuple[str, ...]] = ("url", "dsn", "conninfo", "connection_string")
    _RETRY_FEATURE_KEYS: ClassVar[tuple[str, ...]] = (
        "connector_retry_count",
        "connector_retry_delay",
        "connector_retry_max_delay",
    )

    if TYPE_CHECKING:
        connection_type: ClassVar[type[Any]]
        _config_cls: ClassVar[type[Any]]
        driver_type: ClassVar[type[Any]]
        _connection_context_class: ClassVar[type[Any]]
        _session_context_class: ClassVar[type[Any]]
        connection_config: dict[str, Any]
        driver_features: dict[str, Any]

    def _on_pool_close(self) -> None:
        """Clear adapter-specific per-pool tracking state before releasing or closing the pool."""
        initialized = getattr(self, "_initialized_conns", None)
        if initialized is not None:
            initialized.clear()

    def _update_signature_namespace(
        self,
        namespace: dict[str, Any],
        engine_types: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Register shared engine types and mode-specific driver/context classes into `namespace`."""
        namespace.update(engine_types)
        for cls_attr in (
            self._config_cls,
            self.connection_type,
            self.driver_type,
            self._connection_context_class,
            self._session_context_class,
        ):
            namespace[cls_attr.__name__] = cls_attr
        return namespace

    @staticmethod
    def _resolve_adapter_broker(config: Any, *, broker: Any, share_pool: bool) -> Any:
        """Resolve the effective pool broker from explicit argument, config, or default registry."""
        config_broker = getattr(config, "broker", None) if config is not None else None
        if broker is not None:
            return broker
        if config_broker is not None:
            return config_broker
        if share_pool:
            return DatabaseRegistry.default_broker()
        return None

    @staticmethod
    def _resolve_share_pool(share_pool: bool | None, raw_conn: Mapping[str, Any]) -> bool:
        """Normalize `share_pool` from explicit argument, connection mapping, or default `True`."""
        if share_pool is not None:
            return bool(share_pool)
        if "share_pool" in raw_conn:
            return bool(raw_conn["share_pool"])
        return True

    @classmethod
    def _resolve_engine_config[ConfigT](
        cls,
        config: ConfigT | None,
        *,
        build_fn: Callable[..., ConfigT],
        share_pool: bool,
        broker: Any,
        connection_config: Mapping[str, Any] | None,
        driver_features: Mapping[str, Any] | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[ConfigT, Any]:
        """Resolve an explicit engine config or build one via `build_fn` with resolved broker."""
        resolved_broker = cls._resolve_adapter_broker(config, broker=broker, share_pool=share_pool)
        if config is not None:
            return config, resolved_broker
        built = build_fn(
            connection_config=connection_config,
            driver_features=driver_features,
            broker=resolved_broker,
            overrides=kwargs,
        )
        return built, resolved_broker

    @classmethod
    def _resolve_retry_engine_config[ConfigT](
        cls,
        config: ConfigT | None,
        *,
        config_cls: type[ConfigT],
        default_dsn: str,
        build_fn: Callable[..., ConfigT],
        share_pool: bool,
        broker: Any,
        connection_config: Mapping[str, Any] | None,
        driver_features: Mapping[str, Any] | None,
        kwargs: Mapping[str, Any],
        retry_features_override_connection: bool = False,
    ) -> tuple[ConfigT, Any]:
        """Resolve an engine config, rebuilding when connection overrides or connector retry features apply."""
        resolved_broker = cls._resolve_adapter_broker(config, broker=broker, share_pool=share_pool)
        if config is not None:
            has_retry_features = isinstance(driver_features, Mapping) and any(
                key in driver_features for key in cls._RETRY_FEATURE_KEYS
            )
            if not connection_config and not kwargs and not has_retry_features:
                return config, resolved_broker
            struct_fields: tuple[str, ...] = getattr(config_cls, "__struct_fields__", ())
            seed_conn: dict[str, Any] = {f: getattr(config, f) for f in struct_fields if f != "dsn"}
            config_dsn = getattr(config, "dsn", None)
            if config_dsn != default_dsn:
                seed_conn["url"] = config_dsn
            if retry_features_override_connection:
                if isinstance(connection_config, Mapping):
                    seed_conn.update(connection_config)
                if isinstance(driver_features, Mapping):
                    for retry_key in cls._RETRY_FEATURE_KEYS:
                        if retry_key in driver_features:
                            seed_conn[retry_key] = driver_features[retry_key]
            else:
                if has_retry_features and isinstance(driver_features, Mapping):
                    for retry_key in cls._RETRY_FEATURE_KEYS:
                        if retry_key in driver_features:
                            seed_conn[retry_key] = driver_features[retry_key]
                if isinstance(connection_config, Mapping):
                    seed_conn.update(connection_config)
            rebuilt = build_fn(
                connection_config=seed_conn,
                driver_features=driver_features,
                broker=resolved_broker,
                overrides=kwargs,
            )
            return rebuilt, resolved_broker
        built = build_fn(
            connection_config=connection_config,
            driver_features=driver_features,
            broker=resolved_broker,
            overrides=kwargs,
        )
        return built, resolved_broker

    @classmethod
    def _build_mapping_replica_overrides(cls, spec_input: Mapping[str, Any]) -> dict[str, Any]:
        """Split a flat replica override mapping into metadata keys and `connection_config_overrides`."""
        data = dict(spec_input)
        if "connection_config_overrides" in data or "driver_features_overrides" in data:
            return data
        meta: dict[str, Any] = {}
        conn_overrides: dict[str, Any] = {}
        for key, value in data.items():
            if key in cls._DERIVE_META_KEYS:
                meta[key] = value
            else:
                conn_overrides[key] = value
        if conn_overrides:
            meta["connection_config_overrides"] = conn_overrides
        return meta

    def _build_endpoint_replica_overrides(
        self,
        spec_input: str | bool | Mapping[str, Any],
        parse_endpoint: Callable[[str], dict[str, Any]],
    ) -> dict[str, Any]:
        """Build replica `derive_pool` overrides from explicit string endpoints or override mappings."""
        if isinstance(spec_input, bool):
            msg = f"{type(self).__name__} requires explicit replica endpoints or overrides"
            raise VertebraImproperConfigurationError(msg)
        if isinstance(spec_input, str):
            return parse_endpoint(spec_input)
        return self._build_mapping_replica_overrides(spec_input)

    @staticmethod
    def _merge_derived_features(adapter: Any, overrides: Mapping[str, Any]) -> dict[str, Any]:
        """Merge base `driver_features`, user connection hook, feature overrides, and reset flag."""
        merged_features = dict(overrides.get("driver_features", adapter.driver_features))
        merged_features.pop("_statement_cache_holder", None)
        user_hook = getattr(adapter, "_user_connection_hook", None)
        if user_hook is not None and "on_connection_create" not in merged_features:
            merged_features["on_connection_create"] = user_hook
        feature_overrides = overrides.get("driver_features_overrides")
        if isinstance(feature_overrides, Mapping):
            merged_features.update(feature_overrides)
        if "reset_session_on_release" in overrides and overrides["reset_session_on_release"] is not None:
            merged_features["reset_session_on_release"] = bool(overrides["reset_session_on_release"])
        return merged_features

    @classmethod
    def _reconcile_derived_retry_keys(
        cls,
        adapter: Any,
        merged_conn: dict[str, Any],
        *,
        explicit_conn: Mapping[str, Any],
        merged_features: Mapping[str, Any],
        feature_overrides: Any,
    ) -> None:
        """Preserve connector retry overrides and inherit parent retry settings when unspecified."""
        if isinstance(feature_overrides, Mapping):
            for retry_key in cls._RETRY_FEATURE_KEYS:
                if retry_key in feature_overrides and retry_key not in explicit_conn:
                    merged_conn.pop(retry_key, None)
        for retry_key in cls._RETRY_FEATURE_KEYS:
            if retry_key not in explicit_conn and retry_key not in merged_features and retry_key not in merged_conn:
                merged_conn[retry_key] = getattr(adapter.driver_config, retry_key)

    @staticmethod
    def _clone_derived_adapter(
        adapter: Any,
        overrides: Mapping[str, Any],
        *,
        connection_config: dict[str, Any],
        driver_features: dict[str, Any],
        is_replica: bool | None = None,
    ) -> Any:
        """Instantiate a derived copy of `adapter` preserving metadata fields unless overridden."""
        return type(adapter)(
            None,
            bind_key=str(overrides.get("bind_key", adapter.bind_key)),
            broker=overrides.get("broker", adapter.broker),
            share_pool=bool(overrides.get("share_pool", adapter.share_pool)),
            arrow_threshold_rows=int(overrides.get("arrow_threshold_rows", adapter.arrow_threshold_rows)),
            statement_config=overrides.get("statement_config", adapter.statement_config),
            connection_config=connection_config,
            migration_config=(
                dict(overrides["migration_config"])
                if isinstance(overrides.get("migration_config"), Mapping)
                else dict(adapter.migration_config)
                if isinstance(adapter.migration_config, Mapping)
                else adapter.migration_config
            ),
            driver_features=driver_features,
            extension_config=dict(overrides.get("extension_config", adapter.extension_config)),
            observability_config=overrides.get("observability_config", adapter.observability_config),
            replicas=None,
            is_replica=bool(overrides.get("is_replica", False)) if is_replica is None else is_replica,
        )

    @classmethod
    def _retain_shared_native_driver(cls, native_driver: Any) -> int:
        """Increment and return the active reference count for a shared native driver."""
        if native_driver is None:
            return 0
        key = id(native_driver)
        with cls._SHARED_POOL_LOCK:
            entry = cls._SHARED_POOL_REFS.get(key)
            next_count = (entry[1] if entry is not None else 0) + 1
            cls._SHARED_POOL_REFS[key] = (native_driver, next_count)
            return next_count

    @classmethod
    def _shared_native_refcount(cls, native_driver: Any) -> int:
        """Return the active shared-pool reference count for `native_driver`."""
        if native_driver is None:
            return 0
        with cls._SHARED_POOL_LOCK:
            entry = cls._SHARED_POOL_REFS.get(id(native_driver))
            return entry[1] if entry is not None else 0

    @classmethod
    def _decrement_shared_native_refcount(cls, native_driver: Any) -> bool:
        """Decrement a shared driver's reference count and report whether its underlying pool should close."""
        if native_driver is None:
            return False
        key = id(native_driver)
        with cls._SHARED_POOL_LOCK:
            entry = cls._SHARED_POOL_REFS.get(key)
            if entry is None:
                return True
            next_count = entry[1] - 1
            if next_count > 0:
                cls._SHARED_POOL_REFS[key] = (native_driver, next_count)
                return False
            cls._SHARED_POOL_REFS.pop(key, None)
            return True

    @staticmethod
    def _evict_closed_from_default_registry(native_driver: Any) -> None:
        """Remove a closed shared driver entry from the default `DatabaseRegistry` caches."""
        reg = DatabaseRegistry.default()
        with reg._lock:
            for cache in (reg._shared_sync_drivers, reg._shared_async_drivers):
                stale_keys = [cache_key for cache_key, cached in cache.items() if cached is native_driver]
                for cache_key in stale_keys:
                    cache.pop(cache_key, None)

    @classmethod
    def _acquire_shared_native_driver(
        cls,
        driver_config: Any,
        driver_cls: type[Any],
        *,
        share_pool: bool,
        broker: Any,
        is_async: bool,
    ) -> tuple[Any, bool]:
        """Acquire a shared native driver from `DatabaseRegistry` or build an owned instance."""
        if share_pool and broker is DatabaseRegistry.default_broker():
            reg = DatabaseRegistry.default()
            native = reg.get_shared_driver(driver_config) if is_async else reg.get_shared_sync_driver(driver_config)
            cls._retain_shared_native_driver(native)
            return native, True
        return driver_cls(driver_config, broker=broker), False

    @classmethod
    def _release_shared_native_driver(cls, native_driver: Any, *, close_when_unshared: bool = True) -> bool:
        """Release one reference to a synchronous native driver, closing it when the last reference exits."""
        should_close = cls._decrement_shared_native_refcount(native_driver)
        if not should_close or not close_when_unshared or native_driver is None:
            return False
        close_fn = getattr(native_driver, "close", None)
        if callable(close_fn):
            close_fn()
        cls._evict_closed_from_default_registry(native_driver)
        return True

    @classmethod
    async def _release_shared_native_driver_async(cls, native_driver: Any, *, close_when_unshared: bool = True) -> bool:
        """Release one reference to an asynchronous native driver, closing it when the last reference exits."""
        should_close = cls._decrement_shared_native_refcount(native_driver)
        if not should_close or not close_when_unshared or native_driver is None:
            return False
        close_fn = getattr(native_driver, "close", None)
        if callable(close_fn):
            result = close_fn()
            if isinstance(result, Awaitable):
                await result
        cls._evict_closed_from_default_registry(native_driver)
        return True

    @staticmethod
    def _build_standalone_driver_config(driver_config: Any) -> Any:
        """Return `driver_config` with any shared `broker` cleared for standalone connection creation."""
        if (
            is_struct(driver_config)
            and "broker" in driver_config.__struct_fields__
            and getattr(driver_config, "broker", None) is not None
        ):
            return msgspec.structs.replace(driver_config, broker=None)
        return driver_config

    @staticmethod
    async def _await_and_suppress(awaitable: Awaitable[Any]) -> None:
        """Await a deferred cleanup coroutine while suppressing teardown errors."""
        with contextlib.suppress(Exception):
            await awaitable

    @classmethod
    def _finalize_shared_sync_driver(cls, native_driver: Any) -> None:
        """GC finalizer decrementing a shared sync driver's refcount and closing it when unreferenced."""
        with contextlib.suppress(Exception):
            cls._release_shared_native_driver(native_driver, close_when_unshared=True)

    @classmethod
    def _finalize_shared_async_driver(cls, native_driver: Any) -> None:
        """GC finalizer decrementing a shared async driver's refcount and closing it when unreferenced.

        The finalizer never starts an event loop. On a thread with a running loop the close is
        scheduled there and kept alive until it completes. Otherwise the driver is evicted from the
        registry and its native connections are released when the last reference to it drops.
        """
        with contextlib.suppress(Exception):
            should_close = cls._decrement_shared_native_refcount(native_driver)
            if not should_close or native_driver is None:
                return
            cls._evict_closed_from_default_registry(native_driver)
            close_fn = getattr(native_driver, "close", None)
            if not callable(close_fn):
                return
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            if loop.is_closed():
                return
            result = close_fn()
            if isinstance(result, Awaitable):
                task = loop.create_task(cls._await_and_suppress(result))
                cls._PENDING_FINALIZER_CLOSES.add(task)
                task.add_done_callback(cls._PENDING_FINALIZER_CLOSES.discard)

    @classmethod
    def _resolve_adapter_driver_config(
        cls,
        adapter: Any,
        config: Any,
        connection_config: Mapping[str, Any] | None,
        kwargs: Mapping[str, Any],
        *,
        broker: Any,
    ) -> Any:
        """Resolve `driver_config` invoking subclass `build_connection_config` when defined."""
        if config is not None and not isinstance(config, (str, Mapping)):
            return config

        merged_kwargs: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            merged_kwargs.update(config)
        merged_kwargs.update(kwargs)

        build_fn = getattr(adapter, "build_connection_config", None)
        config_cls = getattr(adapter, "_config_cls", None)
        struct_fields = set(getattr(config_cls, "__struct_fields__", ())) if config_cls is not None else set()

        if callable(build_fn):
            raw_url: str | None = config if isinstance(config, str) and config.strip() else None
            if raw_url is None:
                for source in (kwargs, connection_config or {}):
                    for alias in cls._URL_ALIAS_KEYS:
                        candidate = source.get(alias)
                        if isinstance(candidate, str) and candidate.strip():
                            raw_url = candidate
                            break
                    if raw_url is not None:
                        break

            if raw_url is not None:
                extra_fields = {k: v for k, v in merged_kwargs.items() if k not in cls._URL_ALIAS_KEYS}
                base_cfg = build_fn(raw_url, None, {})
                if broker is not None and "broker" not in extra_fields and hasattr(base_cfg, "broker"):
                    extra_fields["broker"] = broker
                if extra_fields:
                    if is_struct(base_cfg):
                        return msgspec.structs.replace(base_cfg, **extra_fields)
                    return build_fn(raw_url, None, extra_fields)
                return base_cfg

            if (
                broker is not None
                and "broker" not in merged_kwargs
                and (not struct_fields or "broker" in struct_fields)
            ):
                merged_kwargs["broker"] = broker
            return build_fn(None, None, merged_kwargs)

        if isinstance(config, str) and config.strip():
            merged_kwargs.setdefault("dsn" if "dsn" in struct_fields else "url", config)

        if struct_fields and "url" in merged_kwargs and "url" not in struct_fields:
            url_val = merged_kwargs.pop("url")
            if isinstance(url_val, str) and url_val.strip():
                from_url_fn = getattr(config_cls, "from_url", None)
                if callable(from_url_fn) and "dsn" not in merged_kwargs:
                    base_from_url = from_url_fn(url_val)
                    if broker is not None and "broker" not in merged_kwargs and "broker" in struct_fields:
                        merged_kwargs["broker"] = broker
                    if merged_kwargs and is_struct(base_from_url):
                        return msgspec.structs.replace(base_from_url, **merged_kwargs)
                    return base_from_url
                if "dsn" in struct_fields and "dsn" not in merged_kwargs:
                    merged_kwargs["dsn"] = url_val

        if broker is not None and "broker" not in merged_kwargs and (not struct_fields or "broker" in struct_fields):
            merged_kwargs["broker"] = broker
        if config_cls is None:
            msg = f"{type(adapter).__name__} must define _config_cls or build_connection_config"
            raise TypeError(msg)
        return config_cls(**merged_kwargs)

    @classmethod
    def _derive_adapter_pool(cls, adapter: Any, overrides: Mapping[str, Any]) -> Any:
        """Clone `SyncAdapterConfig` or `AsyncAdapterConfig` with non-mutating field overrides."""
        merged_features = dict(overrides.get("driver_features", adapter.driver_features))
        merged_features.pop("_statement_cache_holder", None)
        feature_overrides = overrides.get("driver_features_overrides")
        if isinstance(feature_overrides, Mapping):
            merged_features.update(feature_overrides)

        adapter_kwargs: dict[str, Any] = {
            "bind_key": str(overrides.get("bind_key", adapter.bind_key)),
            "broker": overrides.get("broker", adapter.broker),
            "share_pool": bool(overrides.get("share_pool", adapter.share_pool)),
            "arrow_threshold_rows": int(overrides.get("arrow_threshold_rows", adapter.arrow_threshold_rows)),
            "statement_config": overrides.get("statement_config", adapter.statement_config),
            "migration_config": (
                dict(overrides["migration_config"])
                if isinstance(overrides.get("migration_config"), Mapping)
                else dict(adapter.migration_config)
                if isinstance(adapter.migration_config, Mapping)
                else adapter.migration_config
            ),
            "driver_features": merged_features,
            "extension_config": dict(overrides.get("extension_config", adapter.extension_config)),
            "observability_config": overrides.get("observability_config", adapter.observability_config),
        }

        init_params = _adapter_init_param_names(type(adapter))
        if "is_replica" in init_params:
            adapter_kwargs["is_replica"] = bool(overrides.get("is_replica", False))
        if "replicas" in init_params:
            adapter_kwargs["replicas"] = None

        override_conn = overrides.get("connection_config")
        cfg_overrides: dict[str, Any] = dict(override_conn) if isinstance(override_conn, Mapping) else {}
        conn_overrides = overrides.get("connection_config_overrides")
        if isinstance(conn_overrides, Mapping):
            cfg_overrides.update(conn_overrides)
        cfg_overrides.update({k: v for k, v in overrides.items() if k not in cls._ADAPTER_META_KEYS})

        has_url_override = any(alias in cfg_overrides for alias in cls._URL_ALIAS_KEYS)
        if not has_url_override and is_struct(adapter.driver_config):
            struct_fields = set(adapter.driver_config.__struct_fields__)
            struct_updates = {k: v for k, v in cfg_overrides.items() if k in struct_fields}
            extra_kwargs = {k: v for k, v in cfg_overrides.items() if k not in struct_fields}
            if "broker" in overrides and "broker" in struct_fields:
                struct_updates["broker"] = overrides["broker"]
            derived_cfg = (
                msgspec.structs.replace(adapter.driver_config, **struct_updates)
                if struct_updates
                else adapter.driver_config
            )
            merged_conn = dict(adapter.connection_config)
            merged_conn.update(cfg_overrides)
            return type(adapter)(
                derived_cfg,
                connection_config=merged_conn,
                **adapter_kwargs,
                **extra_kwargs,
            )

        merged_connection = dict(adapter.connection_config)
        if has_url_override:
            for alias in cls._URL_ALIAS_KEYS:
                merged_connection.pop(alias, None)
        elif not any(alias in merged_connection for alias in cls._URL_ALIAS_KEYS):
            driver_struct_fields: set[str] = set(getattr(adapter.driver_config, "__struct_fields__", ()))
            if "dsn" in driver_struct_fields and getattr(adapter.driver_config, "dsn", None):
                merged_connection["dsn"] = adapter.driver_config.dsn
            elif "url" in driver_struct_fields and getattr(adapter.driver_config, "url", None):
                merged_connection["url"] = adapter.driver_config.url
        merged_connection.update(cfg_overrides)
        return type(adapter)(
            **adapter_kwargs,
            **{k: v for k, v in merged_connection.items() if k not in cls._ADAPTER_META_KEYS},
        )


class SyncAdapterConfig[ConfigT, ConnectionT, PoolT, DriverT: SyncDriverAdapterBase](
    SyncDatabaseConfig[ConnectionT, PoolT, DriverT],
    _AdapterLifecycleMixin,
):
    """Synchronous SQLSpec database configuration backed by a Vertebra native driver."""

    __slots__ = (
        "__weakref__",
        "_pool_finalizer",
        "_pool_is_shared",
        "arrow_threshold_rows",
        "broker",
        "driver_config",
        "share_pool",
    )

    adapter_name: ClassVar[str | None] = None
    dialect: ClassVar[str] = "generic"
    is_async: ClassVar[bool] = False
    connection_type: ClassVar[type[Any]]
    _config_cls: ClassVar[type[Any]]
    _driver_cls: ClassVar[type[Any]]
    driver_type: ClassVar[type[Any]]
    _connection_context_class: ClassVar[type[Any]] = _AdapterSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = _AdapterSyncSessionContext

    def __init__(
        self,
        config: ConfigT | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool = True,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        **kwargs: Any,
    ) -> None:
        """Initialize synchronous adapter configuration without mutating caller-supplied configs."""
        self.share_pool: bool = bool(share_pool)
        self.broker = self._resolve_adapter_broker(config, broker=broker, share_pool=self.share_pool)
        self.arrow_threshold_rows = arrow_threshold_rows
        self._pool_is_shared: bool = False
        self._pool_finalizer: weakref.finalize[Any, Any] | None = None

        self.driver_config: ConfigT = cast(
            "ConfigT",
            self._resolve_adapter_driver_config(
                self,
                config,
                connection_config,
                kwargs,
                broker=self.broker,
            ),
        )
        resolved_stmt_config = (
            statement_config if statement_config is not None else self.driver_type._default_statement_config()
        )
        super().__init__(
            bind_key=bind_key,
            connection_config=dict(connection_config) if isinstance(connection_config, Mapping) else {},
            connection_instance=connection_instance,
            migration_config=cast("Any", migration_config),
            statement_config=resolved_stmt_config,
            driver_features=driver_features,
            extension_config=cast("Any", extension_config),
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def create_driver(self) -> DriverT:
        """Construct a fresh synchronous adapter driver over the active pool."""
        native = self.provide_pool()
        return self._prepare_driver(self._build_adapter_driver(native, shared_pool=self._pool_is_shared))

    def create_connection(self) -> Any:
        """Construct and return a fresh standalone native synchronous Vertebra driver."""
        standalone_cfg = self._build_standalone_driver_config(self.driver_config)
        return self._driver_cls(standalone_cfg, broker=None)

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractContextManager[DriverT]:
        """Yield a fresh synchronous SQLSpec adapter session, forwarding arguments to `_session_context_class`."""
        if bypass_tenant or tenant is not None:
            return super().provide_session(
                *args,
                statement_config=statement_config,
                tenant=tenant,
                bypass_tenant=bypass_tenant,
                **kwargs,
            )
        return cast(
            "AbstractContextManager[DriverT]",
            self._provide_session_impl(*args, statement_config=statement_config, **kwargs),
        )

    def provide_connection(self, *args: Any, **kwargs: Any) -> AbstractContextManager[ConnectionT]:
        """Yield a synchronous connection context, forwarding arguments to `_connection_context_class`."""
        return cast("AbstractContextManager[ConnectionT]", self._provide_connection_impl(*args, **kwargs))

    def provide_replica_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractContextManager[DriverT]:
        """Provide a synchronous replica session with primary fallback support."""
        return super().provide_replica_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_routing_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> SyncRoutingSession[DriverT]:
        """Construct a lazy synchronous session routing reads to replicas and writes to primary."""
        return super().provide_routing_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_replica_connection(
        self,
        *args: Any,
        replica_group: str | None = None,
        **kwargs: Any,
    ) -> AbstractContextManager[Any]:
        """Provide a synchronous replica connection with primary fallback support."""
        return super().provide_replica_connection(*args, replica_group=replica_group, **kwargs)

    def close(self) -> None:
        """Close the primary pool and every configured replica pool."""
        self.close_pool()

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this synchronous adapter config with non-mutating field overrides."""
        return cast("Self", self._derive_adapter_pool(self, overrides))

    def _build_adapter_driver(self, native: Any, *, shared_pool: bool) -> DriverT:
        """Instantiate `driver_type` wrapping `native`."""
        return cast(
            "DriverT",
            self.driver_type(
                native,
                statement_config=self.statement_config,
                driver_features=dict(self.driver_features),
                shared_pool=shared_pool,
            ),
        )

    def _provide_session_impl(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> Any:
        """Build the synchronous session context manager forwarding `*args` and `**kwargs`."""
        factory_cls = getattr(self, "_session_factory_class", None)
        if factory_cls is not None:
            handler = factory_cls(self)
            return self._session_context_class(
                *args,
                acquire_connection=handler.acquire_connection,
                release_connection=handler.release_connection,
                statement_config=statement_config or self.statement_config,
                driver_features=self.driver_features,
                prepare_driver=self._prepare_driver,
                **kwargs,
            )
        if statement_config is not None:
            kwargs["statement_config"] = statement_config
        return self._session_context_class(self, *args, **kwargs)

    def _provide_connection_impl(self, *args: Any, **kwargs: Any) -> Any:
        """Build the synchronous connection context manager forwarding `*args` and `**kwargs`."""
        return self._connection_context_class(self, *args, **kwargs)

    def _create_pool(self) -> Any:
        """Acquire or instantiate the synchronous native pool."""
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        native, is_shared = self._acquire_shared_native_driver(
            self.driver_config,
            self._driver_cls,
            share_pool=self.share_pool,
            broker=self.broker,
            is_async=False,
        )
        self._pool_is_shared = is_shared
        if is_shared:
            self._pool_finalizer = weakref.finalize(self, _AdapterLifecycleMixin._finalize_shared_sync_driver, native)
        return native

    def _close_pool(self) -> None:
        """Release the synchronous pool reference and close owned or unreferenced native drivers."""
        self._on_pool_close()
        fin = self._pool_finalizer
        self._pool_finalizer = None
        if fin is not None:
            fin.detach()
        native = self.connection_instance
        is_shared = self._pool_is_shared
        self.connection_instance = None
        self._pool_is_shared = False
        if native is None:
            return
        if is_shared or self._shared_native_refcount(native) > 0:
            self._release_shared_native_driver(native, close_when_unshared=True)
            return
        close_fn = getattr(native, "close", None)
        if callable(close_fn):
            close_fn()


class AsyncAdapterConfig[ConfigT, ConnectionT, PoolT, DriverT: AsyncDriverAdapterBase](
    AsyncDatabaseConfig[ConnectionT, PoolT, DriverT],
    _AdapterLifecycleMixin,
):
    """Asynchronous SQLSpec database configuration backed by a Vertebra native driver."""

    __slots__ = (
        "__weakref__",
        "_pool_finalizer",
        "_pool_is_shared",
        "arrow_threshold_rows",
        "broker",
        "driver_config",
        "share_pool",
    )

    adapter_name: ClassVar[str | None] = None
    dialect: ClassVar[str] = "generic"
    is_async: ClassVar[bool] = True
    connection_type: ClassVar[type[Any]]
    _config_cls: ClassVar[type[Any]]
    _driver_cls: ClassVar[type[Any]]
    driver_type: ClassVar[type[Any]]
    _connection_context_class: ClassVar[type[Any]] = _AdapterAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = _AdapterAsyncSessionContext

    def __init__(
        self,
        config: ConfigT | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool = True,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        **kwargs: Any,
    ) -> None:
        """Initialize asynchronous adapter configuration without mutating caller-supplied configs."""
        self.share_pool: bool = bool(share_pool)
        self.broker = self._resolve_adapter_broker(config, broker=broker, share_pool=self.share_pool)
        self.arrow_threshold_rows = arrow_threshold_rows
        self._pool_is_shared: bool = False
        self._pool_finalizer: weakref.finalize[Any, Any] | None = None

        self.driver_config: ConfigT = cast(
            "ConfigT",
            self._resolve_adapter_driver_config(
                self,
                config,
                connection_config,
                kwargs,
                broker=self.broker,
            ),
        )
        resolved_stmt_config = (
            statement_config if statement_config is not None else self.driver_type._default_statement_config()
        )
        super().__init__(
            bind_key=bind_key,
            connection_config=dict(connection_config) if isinstance(connection_config, Mapping) else {},
            connection_instance=connection_instance,
            migration_config=cast("Any", migration_config),
            statement_config=resolved_stmt_config,
            driver_features=driver_features,
            extension_config=cast("Any", extension_config),
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def create_driver(self) -> DriverT:
        """Construct a fresh asynchronous adapter driver over the active pool."""
        native = self._acquire_pool_sync()
        return self._prepare_driver(self._build_adapter_driver(native, shared_pool=self._pool_is_shared))

    async def create_connection(self) -> Any:
        """Construct and return a fresh standalone native asynchronous Vertebra driver."""
        standalone_cfg = self._build_standalone_driver_config(self.driver_config)
        return self._driver_cls(standalone_cfg, broker=None)

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[DriverT]:
        """Yield a fresh asynchronous SQLSpec adapter session, forwarding arguments to `_session_context_class`."""
        if bypass_tenant or tenant is not None:
            return super().provide_session(
                *args,
                statement_config=statement_config,
                tenant=tenant,
                bypass_tenant=bypass_tenant,
                **kwargs,
            )
        return cast(
            "AbstractAsyncContextManager[DriverT]",
            self._provide_session_impl(*args, statement_config=statement_config, **kwargs),
        )

    def provide_connection(self, *args: Any, **kwargs: Any) -> AbstractAsyncContextManager[ConnectionT]:
        """Yield an asynchronous connection context, forwarding arguments to `_connection_context_class`."""
        return cast("AbstractAsyncContextManager[ConnectionT]", self._provide_connection_impl(*args, **kwargs))

    def provide_replica_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[DriverT]:
        """Provide an asynchronous replica session with primary fallback support."""
        return super().provide_replica_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_routing_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AsyncRoutingSession[DriverT]:
        """Construct a lazy asynchronous session routing reads to replicas and writes to primary."""
        return super().provide_routing_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_replica_connection(
        self,
        *args: Any,
        replica_group: str | None = None,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[Any]:
        """Provide an asynchronous replica connection with primary fallback support."""
        return super().provide_replica_connection(*args, replica_group=replica_group, **kwargs)

    async def close(self) -> None:
        """Close the primary async pool and every configured replica pool."""
        await self.close_pool()

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this asynchronous adapter config with non-mutating field overrides."""
        return cast("Self", self._derive_adapter_pool(self, overrides))

    def _build_adapter_driver(self, native: Any, *, shared_pool: bool) -> DriverT:
        """Instantiate `driver_type` wrapping `native`."""
        return cast(
            "DriverT",
            self.driver_type(
                native,
                statement_config=self.statement_config,
                driver_features=dict(self.driver_features),
                shared_pool=shared_pool,
            ),
        )

    def _acquire_pool_sync(self) -> Any:
        """Acquire and cache the underlying native async driver pool synchronously."""
        if self.connection_instance is not None:
            return self.connection_instance
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        native, is_shared = self._acquire_shared_native_driver(
            self.driver_config,
            self._driver_cls,
            share_pool=self.share_pool,
            broker=self.broker,
            is_async=True,
        )
        self._pool_is_shared = is_shared
        if is_shared:
            self._pool_finalizer = weakref.finalize(self, _AdapterLifecycleMixin._finalize_shared_async_driver, native)
        self.connection_instance = native
        return native

    def _provide_session_impl(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> Any:
        """Build the asynchronous session context manager forwarding `*args` and `**kwargs`."""
        factory_cls = getattr(self, "_session_factory_class", None)
        if factory_cls is not None:
            handler = factory_cls(self)
            return self._session_context_class(
                *args,
                acquire_connection=handler.acquire_connection,
                release_connection=handler.release_connection,
                statement_config=statement_config or self.statement_config,
                driver_features=self.driver_features,
                prepare_driver=self._prepare_driver,
                **kwargs,
            )
        if statement_config is not None:
            kwargs["statement_config"] = statement_config
        return self._session_context_class(self, *args, **kwargs)

    def _provide_connection_impl(self, *args: Any, **kwargs: Any) -> Any:
        """Build the asynchronous connection context manager forwarding `*args` and `**kwargs`."""
        return self._connection_context_class(self, *args, **kwargs)

    async def _create_pool(self) -> Any:
        """Acquire or instantiate the asynchronous native pool."""
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        native, is_shared = self._acquire_shared_native_driver(
            self.driver_config,
            self._driver_cls,
            share_pool=self.share_pool,
            broker=self.broker,
            is_async=True,
        )
        self._pool_is_shared = is_shared
        if is_shared:
            self._pool_finalizer = weakref.finalize(self, _AdapterLifecycleMixin._finalize_shared_async_driver, native)
        return native

    async def _close_pool(self) -> None:
        """Release the async pool reference and close owned or unreferenced native drivers."""
        self._on_pool_close()
        fin = self._pool_finalizer
        self._pool_finalizer = None
        if fin is not None:
            fin.detach()
        native = self.connection_instance
        is_shared = self._pool_is_shared
        self.connection_instance = None
        self._pool_is_shared = False
        if native is None:
            return
        if is_shared or self._shared_native_refcount(native) > 0:
            await self._release_shared_native_driver_async(native, close_when_unshared=True)
            return
        close_fn = getattr(native, "close", None)
        if callable(close_fn):
            res = close_fn()
            if isinstance(res, Awaitable):
                await res


class _FallbackCompanionIndex(NamedTuple):
    """Fallback companion index descriptor when ``sqlspec.extensions.litestar`` is unavailable."""

    name: str
    table: str
    schema: str | None
    ddl: str


def _build_companion_index(*, name: str, table: str, schema: str | None, ddl: str) -> Any:
    """Create a ``CompanionIndex`` descriptor without requiring ``litestar`` at import time."""
    companion_cls = import_optional_attr("sqlspec.extensions.litestar.store", "CompanionIndex")
    if companion_cls is not None:
        return companion_cls(name=name, table=table, schema=schema, ddl=ddl)
    return _FallbackCompanionIndex(name=name, table=table, schema=schema, ddl=ddl)


_ADAPTER_INIT_PARAMS_LOCK: Final[threading.Lock] = threading.Lock()
_MAX_ADAPTER_INIT_CACHE: Final[int] = 512
_ADAPTER_INIT_PARAMS_CACHE: dict[type[Any], frozenset[str]] = {}


def _adapter_init_param_names(adapter_cls: type[Any]) -> frozenset[str]:
    """Return cached ``__init__`` parameter names for an adapter class."""
    global _ADAPTER_INIT_PARAMS_CACHE
    try:
        cached = _ADAPTER_INIT_PARAMS_CACHE.get(adapter_cls)
    except TypeError:
        try:
            return frozenset(inspect.signature(adapter_cls.__init__).parameters)
        except (TypeError, ValueError):
            return frozenset()
    if cached is not None:
        return cached
    try:
        params = frozenset(inspect.signature(adapter_cls.__init__).parameters)
    except (TypeError, ValueError):
        params = frozenset()
    with _ADAPTER_INIT_PARAMS_LOCK:
        current = _ADAPTER_INIT_PARAMS_CACHE
        existing = current.get(adapter_cls)
        if existing is not None:
            return existing
        updated = dict(current)
        while len(updated) >= _MAX_ADAPTER_INIT_CACHE:
            del updated[next(iter(updated))]
        updated[adapter_cls] = params
        _ADAPTER_INIT_PARAMS_CACHE = updated
    return params
