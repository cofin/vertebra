"""Shared adapter lifecycle mixin, lazy store descriptors, and sync/async adapter configs."""

import asyncio
import contextlib
import inspect
import sys
import threading
import weakref
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, Final, NamedTuple, Self, cast
from urllib.parse import parse_qs, urlsplit

import msgspec
from msgspec.inspect import is_struct

from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.sqlspec.driver._helpers import URL_ALIAS_KEYS, extract_url_alias
from vertebra.extensions.sqlspec.driver.contexts import (
    InitializedConnections,
    _AdapterAsyncConnectionContext,
    _AdapterAsyncSessionContext,
    _AdapterSyncConnectionContext,
    _AdapterSyncSessionContext,
)
from vertebra.typing import ImproperConfigurationError as VertebraImproperConfigurationError
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module

try:
    from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig
    from sqlspec.core import StatementConfig
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    from uuid import UUID

__all__ = (
    "AsyncAdapterConfig",
    "LazyStoreAttr",
    "SyncAdapterConfig",
    "_build_companion_index",
)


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


_MISSING_HOOK: Final[Any] = object()


class _AdapterLifecycleMixin:
    """Shared internal config resolution, pool derivation, and refcounted shared-pool lifecycle helpers."""

    __slots__ = ()

    _SHARED_POOL_LOCK: ClassVar[contextlib.AbstractContextManager[Any]] = threading.RLock()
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
    _URL_ALIAS_KEYS: ClassVar[tuple[str, ...]] = URL_ALIAS_KEYS
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset()
    _RAW_CONN_POOL_KEYS: ClassVar[frozenset[str]] = frozenset()
    _EXTRA_FEATURE_KEYS: ClassVar[frozenset[str]] = frozenset()
    _STRIP_SETUP_KEYS: ClassVar[tuple[str, ...]] = ()
    _POOL_KEY_ALIASES: ClassVar[tuple[tuple[str, str], ...]] = ()
    _EXTRA_DEFAULT_FEATURES: ClassVar[Mapping[str, Any]] = {}
    _DEFAULT_DSN: ClassVar[str] = ""
    _RETRY_FEATURES_OVERRIDE_CONNECTION: ClassVar[bool] = False
    _ODBC_ENABLED: ClassVar[bool] = False
    _URL_ALIAS_FIELDS: ClassVar[tuple[str, ...]] = ()
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset()
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = ()
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = ()
    _URL_QUERY_INHERITED_KEYS: ClassVar[tuple[str, ...]] = ()
    _INHERITED_ALIAS_GUARDS: ClassVar[Mapping[str, tuple[str, ...]]] = {}
    _DERIVE_FEATURE_KEYS: ClassVar[frozenset[str]] = frozenset()
    _RETRY_FEATURE_KEYS: ClassVar[tuple[str, ...]] = (
        "connector_retry_count",
        "connector_retry_delay",
        "connector_retry_max_delay",
    )
    _POOL_MODE_UNKNOWN: ClassVar[int] = 0
    _POOL_MODE_GET_CONNECTION: ClassVar[int] = 1
    _POOL_MODE_LEASE: ClassVar[int] = 2
    _POOL_MODE_ACQUIRE_RELEASE: ClassVar[int] = 3
    _POOL_MODE_DIRECT: ClassVar[int] = 4

    if TYPE_CHECKING:
        is_async: ClassVar[bool]
        connection_type: ClassVar[type[Any]]
        _config_cls: ClassVar[type[Any]]
        driver_type: ClassVar[type[Any]]
        _connection_context_class: ClassVar[type[Any]]
        _session_context_class: ClassVar[type[Any]]
        connection_config: dict[str, Any]
        driver_features: dict[str, Any]
        _cached_pool_ref: Any
        _cached_pool_mode: int

    def _init_adapter_mixin(
        self,
        resolved_cfg: Any,
        *,
        bind_key: str,
        broker: Any,
        share_pool: bool,
        arrow_threshold_rows: int,
        statement_config: StatementConfig | None,
        connection_config: dict[str, Any],
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        user_hook: Any = _MISSING_HOOK,
        track_connections: bool = True,
    ) -> None:
        """Initialize connection tracking, `on_connection_create` reattachment, and base adapter config."""
        adapter: Any = self
        resolved_hook: Any = None
        if track_connections:
            adapter._initialized_conns = InitializedConnections()
            if user_hook is _MISSING_HOOK:
                resolved_hook = (
                    driver_features.pop("on_connection_create", None) if driver_features is not None else None
                )
            else:
                resolved_hook = user_hook
            adapter._user_connection_hook = resolved_hook
        base_init = AsyncAdapterConfig.__init__ if self.is_async else SyncAdapterConfig.__init__
        base_init(
            adapter,
            resolved_cfg,
            bind_key=bind_key,
            broker=broker,
            share_pool=share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config,
            connection_config=connection_config,
            connection_instance=connection_instance,
            migration_config=migration_config,
            driver_features=driver_features,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )
        if resolved_hook is not None:
            self.driver_features["on_connection_create"] = resolved_hook

    @staticmethod
    def _is_odbc_connection_string(value: str) -> bool:
        """Return whether `value` looks like a semicolon-delimited ODBC connection string."""
        stripped = value.strip()
        return ";" in stripped and "=" in stripped and "://" not in stripped

    @classmethod
    def _normalize_odbc_url_aliases(cls, source: dict[str, Any]) -> None:
        """Normalize `conninfo` and URL-formatted `connection_string` onto `url` while preserving ODBC strings."""
        conninfo_val = source.pop("conninfo", None)
        if isinstance(conninfo_val, str) and conninfo_val.strip() and "url" not in source and "dsn" not in source:
            if cls._is_odbc_connection_string(conninfo_val):
                source.setdefault("connection_string", conninfo_val.strip())
            else:
                source["url"] = conninfo_val.strip()
        conn_str = source.get("connection_string")
        if (
            isinstance(conn_str, str)
            and conn_str.strip()
            and not cls._is_odbc_connection_string(conn_str)
            and "://" in conn_str
            and "url" not in source
            and "dsn" not in source
        ):
            source["url"] = source.pop("connection_string").strip()

    @classmethod
    def _prepare_adapter_setup[ConfigT](
        cls,
        config: ConfigT | Mapping[str, Any] | str | None,
        *,
        build_fn: Callable[..., ConfigT],
        share_pool: bool | None,
        broker: Any,
        connection_config: Mapping[str, Any] | None,
        driver_features: Mapping[str, Any] | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
        use_retry_resolver: bool = False,
        force_unpooled: bool = False,
        allow_str_path: bool = False,
        extra_build_exclude: frozenset[str] = frozenset(),
    ) -> tuple[ConfigT, Any, bool, dict[str, Any], dict[str, Any], dict[str, Any]]:
        """Normalize connection params, pool options, features, and native config via class constants."""
        raw_conn: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            raw_conn.update(config)
        elif isinstance(config, str) and config.strip():
            stripped = config.strip()
            if cls._ODBC_ENABLED and cls._is_odbc_connection_string(stripped):
                raw_conn.setdefault("connection_string", stripped)
            elif allow_str_path and "://" not in stripped:
                raw_conn.setdefault("database", stripped)
            else:
                raw_conn.setdefault("url", stripped)

        features: dict[str, Any] = dict(driver_features) if isinstance(driver_features, Mapping) else {}
        for feat_key, feat_default in cls._EXTRA_DEFAULT_FEATURES.items():
            features.setdefault(feat_key, feat_default)
        if reset_session_on_release is not None:
            features["reset_session_on_release"] = bool(reset_session_on_release)

        filtered_kwargs: dict[str, Any] = {}
        for key, value in kwargs.items():
            if key == "reset_session_on_release":
                features.setdefault("reset_session_on_release", bool(value))
            elif key in cls._EXTRA_FEATURE_KEYS:
                features.setdefault(key, value)
            elif key in cls._POOL_ONLY_KEYS or key in cls._RAW_CONN_POOL_KEYS:
                raw_conn[key] = value
            else:
                filtered_kwargs[key] = value
                raw_conn[key] = value

        resolved_share_pool = False if force_unpooled else cls._resolve_share_pool(share_pool, raw_conn)
        excluded = cls._POOL_ONLY_KEYS | extra_build_exclude
        build_conn = {k: v for k, v in raw_conn.items() if k not in excluded}
        build_overrides = {k: v for k, v in filtered_kwargs.items() if k not in excluded}
        for alias_key, target_key in cls._POOL_KEY_ALIASES:
            if alias_key in raw_conn and target_key not in build_conn:
                build_conn[target_key] = int(raw_conn[alias_key])
        for strip_key in cls._STRIP_SETUP_KEYS:
            build_conn.pop(strip_key, None)
            build_overrides.pop(strip_key, None)
        if cls._ODBC_ENABLED:
            cls._normalize_odbc_url_aliases(build_conn)
            cls._normalize_odbc_url_aliases(build_overrides)
        elif cls._URL_ALIAS_FIELDS:
            for source in (build_conn, build_overrides):
                for alias in cls._URL_ALIAS_FIELDS:
                    alias_val = source.pop(alias, None)
                    if isinstance(alias_val, str) and alias_val.strip() and "url" not in source and "dsn" not in source:
                        source["url"] = alias_val

        explicit_cfg = cast("ConfigT | None", config if isinstance(config, cls._config_cls) else None)
        target_broker = None if force_unpooled else broker
        if use_retry_resolver:
            resolved_cfg, resolved_broker = cls._resolve_retry_engine_config(
                explicit_cfg,
                config_cls=cls._config_cls,
                default_dsn=cls._DEFAULT_DSN,
                build_fn=build_fn,
                share_pool=resolved_share_pool,
                broker=target_broker,
                connection_config=build_conn,
                driver_features=features,
                kwargs=build_overrides,
                retry_features_override_connection=cls._RETRY_FEATURES_OVERRIDE_CONNECTION,
            )
        else:
            resolved_cfg, resolved_broker = cls._resolve_engine_config(
                explicit_cfg,
                build_fn=build_fn,
                share_pool=resolved_share_pool,
                broker=target_broker,
                connection_config=build_conn,
                driver_features=features,
                kwargs=build_overrides,
            )
        return resolved_cfg, resolved_broker, resolved_share_pool, raw_conn, features, filtered_kwargs

    def _url_supplied_fields(self, url: str) -> set[str]:
        """Return config field names explicitly supplied by a replica or override URL."""
        _ = url
        return set()

    def _should_inherit_url_field(self, field_key: str, base_val: Any, override_url: str) -> bool:
        """Return whether `field_key` with value `base_val` should be inherited across `override_url`."""
        _ = (field_key, base_val, override_url)
        return True

    def _apply_inherited_endpoint_fields(
        self,
        merged_conn: dict[str, Any],
        extra_conn_updates: Mapping[str, Any],
        base_cfg: Any,
        fallback_endpoint_fields: tuple[str, ...] | None,
    ) -> None:
        """Populate unset endpoint, auth, and TLS fields in `merged_conn` from `base_cfg`."""
        inherit_fields = (
            fallback_endpoint_fields if fallback_endpoint_fields is not None else self._INHERITED_ENDPOINT_FIELDS
        )
        for field_key in inherit_fields:
            alias_guards = self._INHERITED_ALIAS_GUARDS.get(field_key, ())
            if (
                field_key not in merged_conn
                and field_key not in extra_conn_updates
                and not any(alias in merged_conn or alias in extra_conn_updates for alias in alias_guards)
            ):
                base_val = getattr(base_cfg, field_key, None)
                if base_val is not None:
                    merged_conn[field_key] = base_val

    def _derive_url_pool(
        self,
        overrides: Mapping[str, Any],
        *,
        always_inherit_endpoint: bool = True,
        reconcile_retry: bool = False,
        fallback_endpoint_fields: tuple[str, ...] | None = None,
    ) -> Any:
        """Clone an endpoint/URL-backed adapter preserving unset auth, TLS, and retry fields."""
        adapter: Any = self
        merged_features = self._merge_derived_features(adapter, overrides)
        merged_conn: dict[str, Any] = dict(adapter.connection_config)
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            merged_conn.update(override_conn)

        conn_overrides = overrides.get("connection_config_overrides")
        extra_conn_updates: dict[str, Any] = dict(conn_overrides) if isinstance(conn_overrides, Mapping) else {}
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in adapter.driver_features or key in self._DERIVE_FEATURE_KEYS:
                merged_features[key] = value
            else:
                extra_conn_updates[key] = value

        explicit_conn_keys: set[str] = set(extra_conn_updates)
        if isinstance(override_conn, Mapping):
            explicit_conn_keys.update(override_conn)
        url_override_val = extract_url_alias(extra_conn_updates, self._URL_ALIAS_KEYS)
        base_cfg = adapter.driver_config
        if url_override_val is not None:
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for endpoint_key in self._ENDPOINT_KEYS:
                if endpoint_key not in extra_conn_updates:
                    merged_conn.pop(endpoint_key, None)
            url_supplied = self._url_supplied_fields(url_override_val)
            for supplied_key in url_supplied:
                if supplied_key not in explicit_conn_keys:
                    merged_conn.pop(supplied_key, None)
            for field_key in self._URL_INHERITED_FIELDS:
                alias_guards = self._INHERITED_ALIAS_GUARDS.get(field_key, ())
                if (
                    field_key not in merged_conn
                    and field_key not in extra_conn_updates
                    and field_key not in url_supplied
                    and not any(alias in merged_conn or alias in extra_conn_updates for alias in alias_guards)
                ):
                    base_val = getattr(base_cfg, field_key, None)
                    if base_val is not None and self._should_inherit_url_field(field_key, base_val, url_override_val):
                        merged_conn[field_key] = base_val
        elif any(k in self._ENDPOINT_KEYS for k in extra_conn_updates) or (
            always_inherit_endpoint and not any(k in merged_conn for k in self._ENDPOINT_KEYS)
        ):
            if any(k in self._ENDPOINT_KEYS for k in extra_conn_updates):
                for alias in self._URL_ALIAS_KEYS:
                    merged_conn.pop(alias, None)
            self._apply_inherited_endpoint_fields(
                merged_conn,
                extra_conn_updates,
                base_cfg,
                fallback_endpoint_fields,
            )
        for field_key, alias_guards in self._INHERITED_ALIAS_GUARDS.items():
            if field_key not in extra_conn_updates and any(alias in extra_conn_updates for alias in alias_guards):
                merged_conn.pop(field_key, None)
        merged_conn.update(extra_conn_updates)
        if reconcile_retry:
            self._reconcile_derived_retry_keys(
                adapter,
                merged_conn,
                explicit_conn=extra_conn_updates,
                merged_features=merged_features,
                feature_overrides=overrides.get("driver_features_overrides"),
            )
        return self._clone_derived_adapter(
            adapter,
            overrides,
            connection_config=merged_conn,
            driver_features=merged_features,
        )

    def register_pool_destroy_hook(self, hook: Callable[[], Any]) -> None:
        """Register a callback invoked before closing the underlying database pool."""
        hooks: list[Callable[[], Any]] | None = getattr(self, "_pool_destroy_hooks", None)
        if hooks is not None and hook not in hooks:
            hooks.append(hook)

    def _run_pool_destroy_hooks_sync(self) -> None:
        """Invoke and clear registered synchronous pool teardown hooks."""
        hooks: list[Callable[[], Any]] | None = getattr(self, "_pool_destroy_hooks", None)
        if not hooks:
            return
        pending = list(hooks)
        hooks.clear()
        for hook in pending:
            with contextlib.suppress(Exception):
                hook()

    async def _run_pool_destroy_hooks_async(self) -> None:
        """Invoke and clear registered asynchronous or synchronous pool teardown hooks."""
        hooks: list[Callable[[], Any]] | None = getattr(self, "_pool_destroy_hooks", None)
        if not hooks:
            return
        pending = list(hooks)
        hooks.clear()
        for hook in pending:
            with contextlib.suppress(Exception):
                res = hook()
                if isinstance(res, Awaitable):
                    await res

    def _on_pool_close(self) -> None:
        """Clear adapter-specific per-pool tracking state before releasing or closing the pool."""
        initialized = getattr(self, "_initialized_conns", None)
        if initialized is not None:
            initialized.clear()
        adapter: Any = self
        adapter._cached_pool_ref = None
        adapter._cached_pool_mode = 0

    def _resolve_pool_dispatch_mode(self, pool: Any) -> int:
        """Return and cache the connection acquisition dispatch mode for ``pool``."""
        adapter: Any = self
        if pool is adapter._cached_pool_ref and adapter._cached_pool_mode:
            return int(adapter._cached_pool_mode)
        if callable(getattr(pool, "get_connection", None)):
            mode = self._POOL_MODE_GET_CONNECTION
        elif callable(getattr(pool, "lease", None)):
            mode = self._POOL_MODE_LEASE
        elif callable(getattr(pool, "acquire", None)) and callable(getattr(pool, "release", None)):
            mode = self._POOL_MODE_ACQUIRE_RELEASE
        else:
            mode = self._POOL_MODE_DIRECT
        adapter._cached_pool_ref = pool
        adapter._cached_pool_mode = mode
        return mode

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
    def _is_memory_connection_target(raw_conn: Mapping[str, Any]) -> bool:
        """Return whether `raw_conn` targets an in-memory database such as `:memory:`, `file::memory:`, or `mode=memory`."""
        for key in ("database", "path", *URL_ALIAS_KEYS):
            candidate = raw_conn.get(key)
            if not isinstance(candidate, str):
                continue
            normalized = candidate.strip().lower()
            if (
                normalized == ":memory:"
                or normalized.startswith("file::memory:")
                or normalized.endswith(":memory:")
                or "/:memory:" in normalized
            ):
                return True
            if "?" in normalized and "memory" in parse_qs(urlsplit(normalized).query).get("mode", ()):
                return True
        return False

    @classmethod
    def _resolve_share_pool(cls, share_pool: bool | None, raw_conn: Mapping[str, Any]) -> bool:
        """Normalize `share_pool`, defaulting `:memory:` targets to `False` unless explicitly enabled."""
        if share_pool is not None:
            return bool(share_pool)
        if "share_pool" in raw_conn:
            return bool(raw_conn["share_pool"])
        return not cls._is_memory_connection_target(raw_conn)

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

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a string replica endpoint into ``derive_pool`` override kwargs."""
        _ = endpoint
        msg = f"{type(self).__name__} requires explicit replica overrides"
        raise VertebraImproperConfigurationError(msg)

    def _build_replica_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build replica ``derive_pool`` overrides from explicit string endpoints or override mappings."""
        if isinstance(spec_input, bool):
            msg = f"{type(self).__name__} requires explicit replica endpoints or overrides"
            raise VertebraImproperConfigurationError(msg)
        if isinstance(spec_input, str):
            return self._parse_replica_endpoint(spec_input)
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
            caches: list[dict[Any, Any]] = [
                reg._shared_sync_drivers,
                reg._shared_async_drivers_no_loop,
                *reg._shared_async_drivers.values(),
            ]
            for cache in caches:
                stale_keys = [cache_key for cache_key, cached in cache.items() if cached is native_driver]
                for cache_key in stale_keys:
                    cache.pop(cache_key, None)

    @classmethod
    def _claim_driver_close(cls, driver: Any) -> tuple[bool, bool]:
        """Atomically mark `driver` closed, detach any finalizer, and decrement its shared refcount."""
        with cls._SHARED_POOL_LOCK:
            if driver._driver_closed:
                return False, False
            driver._driver_closed = True
            fin = getattr(driver, "_driver_finalizer", None)
            if fin is not None:
                driver._driver_finalizer = None
                fin.detach()
            native = driver.connection
            if native is None:
                return False, False
            key = id(native)
            entry = cls._SHARED_POOL_REFS.get(key)
            if entry is not None:
                next_count = entry[1] - 1
                if next_count > 0:
                    cls._SHARED_POOL_REFS[key] = (native, next_count)
                    return False, True
                cls._SHARED_POOL_REFS.pop(key, None)
                return True, True
            return True, bool(driver._shared_pool)

    @classmethod
    def _attach_driver_finalizer(cls, driver: Any, native: Any, *, is_async: bool) -> None:
        """Attach a GC finalizer to release a shared driver refcount if `close()` is skipped."""
        if not hasattr(driver, "_driver_finalizer"):
            return
        callback = cls._finalize_shared_async_driver if is_async else cls._finalize_shared_sync_driver
        with contextlib.suppress(TypeError):
            driver._driver_finalizer = weakref.finalize(driver, callback, native)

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
        "_cached_pool_mode",
        "_cached_pool_ref",
        "_pool_destroy_hooks",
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
        self._pool_destroy_hooks: list[Callable[[], Any]] = []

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
        self._cached_pool_ref: Any = None
        self._cached_pool_mode: int = 0

    def create_driver(self) -> DriverT:
        """Construct a fresh synchronous adapter driver over the active pool."""
        native = self.provide_pool()
        shared_pool = self._pool_is_shared
        if shared_pool:
            self._retain_shared_native_driver(native)
        try:
            driver = self._prepare_driver(self._build_adapter_driver(native, shared_pool=shared_pool))
        except BaseException:
            if shared_pool:
                self._release_shared_native_driver(native, close_when_unshared=True)
            raise
        if shared_pool:
            self._attach_driver_finalizer(driver, native, is_async=False)
        return driver

    def create_connection(self) -> Any:
        """Construct and return a fresh standalone native synchronous Vertebra driver."""
        standalone_cfg = self._build_standalone_driver_config(self.driver_config)
        return self._driver_cls(standalone_cfg, broker=None)

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: "str | UUID | Any | None" = None,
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
        self._run_pool_destroy_hooks_sync()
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
        "_cached_pool_mode",
        "_cached_pool_ref",
        "_pool_destroy_hooks",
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
        self._pool_destroy_hooks: list[Callable[[], Any]] = []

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
        self._cached_pool_ref: Any = None
        self._cached_pool_mode: int = 0

    def create_driver(self) -> DriverT:
        """Construct a fresh asynchronous adapter driver over the active pool."""
        native = self._acquire_pool_sync()
        shared_pool = self._pool_is_shared
        if shared_pool:
            self._retain_shared_native_driver(native)
        try:
            driver = self._prepare_driver(self._build_adapter_driver(native, shared_pool=shared_pool))
        except BaseException:
            if shared_pool:
                self._finalize_shared_async_driver(native)
            raise
        if shared_pool:
            self._attach_driver_finalizer(driver, native, is_async=True)
        return driver

    async def create_connection(self) -> Any:
        """Construct and return a fresh standalone native asynchronous Vertebra driver."""
        standalone_cfg = self._build_standalone_driver_config(self.driver_config)
        return self._driver_cls(standalone_cfg, broker=None)

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: "str | UUID | Any | None" = None,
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
        await self._run_pool_destroy_hooks_async()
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
    """Create a ``CompanionIndex`` descriptor without eagerly importing ``litestar``."""
    store_mod = sys.modules.get("sqlspec.extensions.litestar.store")
    companion_cls = getattr(store_mod, "CompanionIndex", None) if store_mod is not None else None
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
