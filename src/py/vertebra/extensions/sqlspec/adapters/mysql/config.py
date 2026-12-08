"""MySQL and MariaDB synchronous and asynchronous SQLSpec adapter configurations."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast
from urllib.parse import parse_qs, urlsplit

from sqlspec.core import StatementConfig

from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec._driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)
from vertebra.extensions.sqlspec.adapters.mysql._typing import (
    MySQLAsyncConnectionContext,
    MySQLAsyncSessionContext,
    MySQLConnectionParams,
    MySQLDriverFeatures,
    MySQLPoolParams,
    MySQLSyncConnectionContext,
    MySQLSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mysql.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.db.driver._cloud_auth import DatabaseTokenProvider

__all__ = ("MySQLAsyncConfig", "MySQLSyncConfig")

_UNSET: Any = object()


class _MySQLConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O MySQL configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mysql"
    dialect: ClassVar[str] = "mysql"
    _config_cls: ClassVar[type[MySQLConfig]] = MySQLConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.events",
        "MySQLEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.litestar",
        "MySQLLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "MySQLConnectionParams": MySQLConnectionParams,
        "MySQLDriverFeatures": MySQLDriverFeatures,
        "MySQLPoolParams": MySQLPoolParams,
    }
    _DEFAULT_DSN: ClassVar[str] = "mysql://localhost:3306/vertebra"
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"pool_recycle", "share_pool"})
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {"host", "port", "user", "password", "database", "unix_socket", "charset", "ssl_mode"}
    )

    if TYPE_CHECKING:
        driver_config: MySQLConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: MySQLConfig | MySQLConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: MySQLConnectionParams | MySQLPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: MySQLDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        token_provider: DatabaseTokenProvider | None = _UNSET,
        ssl_ca: str | None = _UNSET,
        **kwargs: Any,
    ) -> None:
        """Initialize MySQL SQLSpec configuration supporting URLs, replicas, and session reset."""
        if token_provider is not _UNSET:
            kwargs["token_provider"] = token_provider
        if ssl_ca is not _UNSET:
            kwargs["ssl_ca"] = ssl_ca
        resolved_cfg, resolved_broker, resolved_share_pool, normalized_conn, features = self._prepare_setup(
            config,
            share_pool=share_pool,
            broker=broker,
            connection_config=connection_config,
            driver_features=driver_features,
            reset_session_on_release=reset_session_on_release,
            kwargs=kwargs,
        )
        self._initialized_conns = InitializedConnections()
        self._user_connection_hook = features.pop("on_connection_create", None)
        cast("Any", super()).__init__(
            resolved_cfg,
            bind_key=bind_key,
            broker=resolved_broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config,
            connection_config=normalized_conn,
            connection_instance=connection_instance,
            migration_config=migration_config,
            driver_features=features,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )
        if self._user_connection_hook is not None:
            self.driver_features["on_connection_create"] = self._user_connection_hook

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this MySQL configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        feature_overrides = overrides.get("driver_features_overrides")

        merged_conn: dict[str, Any] = dict(self.connection_config)
        override_conn = overrides.get("connection_config")
        conn_overrides = overrides.get("connection_config_overrides")
        extra_conn_updates: dict[str, Any] = {}
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self.driver_features or key == "use_pure_python_driver":
                merged_features[key] = value
            else:
                extra_conn_updates[key] = value

        explicit_conn: dict[str, Any] = {}
        if isinstance(override_conn, Mapping):
            explicit_conn.update(override_conn)
        if isinstance(conn_overrides, Mapping):
            explicit_conn.update(conn_overrides)
        explicit_conn.update(extra_conn_updates)

        override_url: str | None = None
        for alias in self._URL_ALIAS_KEYS:
            candidate = explicit_conn.get(alias)
            if isinstance(candidate, str) and candidate.strip():
                override_url = candidate.strip()
                break
        if override_url is not None:
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for endpoint_key in self._ENDPOINT_KEYS:
                if endpoint_key not in explicit_conn:
                    merged_conn.pop(endpoint_key, None)
            override_query = parse_qs(urlsplit(override_url).query)
            url_sets_ssl_ca = any(ca_key in override_query for ca_key in ("ssl_ca", "ssl-ca", "sslca"))
            if "ssl_ca" not in explicit_conn:
                if url_sets_ssl_ca:
                    merged_conn.pop("ssl_ca", None)
                elif self.driver_config.ssl_ca is not None:
                    merged_conn["ssl_ca"] = self.driver_config.ssl_ca
            if "token_provider" not in explicit_conn and self.driver_config.token_provider is not None:
                merged_conn["token_provider"] = self.driver_config.token_provider
        elif any(k in self._ENDPOINT_KEYS for k in explicit_conn):
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            base_fields = self._inherited_endpoint_fields(self.driver_config)
            for field_key, field_value in base_fields.items():
                if field_key not in merged_conn and field_key not in explicit_conn:
                    merged_conn[field_key] = field_value
            if "ssl_ca" not in explicit_conn and self.driver_config.ssl_ca is not None:
                merged_conn["ssl_ca"] = self.driver_config.ssl_ca
            if "token_provider" not in explicit_conn and self.driver_config.token_provider is not None:
                merged_conn["token_provider"] = self.driver_config.token_provider
        else:
            if not any(k in merged_conn for k in self._URL_ALIAS_KEYS) and not any(
                k in merged_conn for k in self._ENDPOINT_KEYS
            ):
                if self.driver_config.dsn != self._DEFAULT_DSN:
                    merged_conn["dsn"] = self.driver_config.dsn
                else:
                    for field_key, field_value in self._inherited_endpoint_fields(self.driver_config).items():
                        if field_key not in merged_conn:
                            merged_conn[field_key] = field_value
            if "ssl_ca" not in explicit_conn and self.driver_config.ssl_ca is not None:
                merged_conn["ssl_ca"] = self.driver_config.ssl_ca
            if "token_provider" not in explicit_conn and self.driver_config.token_provider is not None:
                merged_conn["token_provider"] = self.driver_config.token_provider
        merged_conn.update(explicit_conn)
        self._reconcile_derived_retry_keys(
            self,
            merged_conn,
            explicit_conn=explicit_conn,
            merged_features=merged_features,
            feature_overrides=feature_overrides,
        )

        return cast(
            "Self",
            self._clone_derived_adapter(
                self,
                overrides,
                connection_config=merged_conn,
                driver_features=merged_features,
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return MySQL adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build MySQL replica overrides from endpoint URLs, host shorthand, or explicit dictionaries."""
        return self._build_endpoint_replica_overrides(spec_input, self._parse_replica_endpoint)

    @staticmethod
    def _parse_replica_endpoint(spec_input: str) -> dict[str, Any]:
        """Parse a MySQL/MariaDB replica endpoint URL or host shorthand into override parameters."""
        endpoint = spec_input.strip()
        if not endpoint:
            msg = "MySQL replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if "://" not in endpoint:
            endpoint = f"mysql://{endpoint}"
        if not endpoint.startswith(("mysql://", "mariadb://")):
            msg = "MySQL replica endpoint must use mysql:// or mariadb://"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": endpoint}}

    @classmethod
    def _prepare_setup(
        cls,
        config: MySQLConfig | MySQLConnectionParams | str | None,
        *,
        share_pool: bool | None,
        broker: Any,
        connection_config: MySQLConnectionParams | MySQLPoolParams | Mapping[str, Any] | None,
        driver_features: MySQLDriverFeatures | Mapping[str, Any] | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[MySQLConfig, Any, bool, dict[str, Any], dict[str, Any]]:
        """Normalize MySQL connection parameters, pool options, and driver feature flags."""
        raw_conn: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            raw_conn.update(config)
        elif isinstance(config, str) and config.strip():
            raw_conn.setdefault("url", config.strip())

        resolved_share_pool = cls._resolve_share_pool(share_pool, raw_conn)

        features: dict[str, Any] = dict(driver_features) if isinstance(driver_features, Mapping) else {}
        if reset_session_on_release is not None:
            features["reset_session_on_release"] = bool(reset_session_on_release)

        filtered_kwargs: dict[str, Any] = {}
        for key, value in kwargs.items():
            if key == "reset_session_on_release":
                features.setdefault("reset_session_on_release", bool(value))
            elif key == "use_pure_python_driver":
                features.setdefault("use_pure_python_driver", bool(value))
            elif key in cls._POOL_ONLY_KEYS or key in {"min_size", "max_size"}:
                raw_conn[key] = value
            else:
                filtered_kwargs[key] = value
                raw_conn[key] = value

        build_conn = {k: v for k, v in raw_conn.items() if k not in cls._POOL_ONLY_KEYS}
        build_overrides = {k: v for k, v in filtered_kwargs.items() if k not in cls._POOL_ONLY_KEYS}
        cls._normalize_url_aliases(build_conn)
        cls._normalize_url_aliases(build_overrides)

        explicit_cfg = config if isinstance(config, MySQLConfig) else None
        resolved_cfg, resolved_broker = cls._resolve_retry_engine_config(
            explicit_cfg,
            config_cls=MySQLConfig,
            default_dsn=cls._DEFAULT_DSN,
            build_fn=build_connection_config,
            share_pool=resolved_share_pool,
            broker=broker,
            connection_config=build_conn,
            driver_features=features,
            kwargs=build_overrides,
        )
        return resolved_cfg, resolved_broker, resolved_share_pool, raw_conn, features

    @staticmethod
    def _normalize_url_aliases(source: dict[str, Any]) -> None:
        """Normalize `connection_string` / `conninfo` aliases onto `url` for `build_connection_config`."""
        for alias in ("connection_string", "conninfo"):
            alias_val = source.pop(alias, None)
            if isinstance(alias_val, str) and alias_val.strip() and "url" not in source and "dsn" not in source:
                source["url"] = alias_val

    @staticmethod
    def _inherited_endpoint_fields(driver_config: MySQLConfig) -> dict[str, Any]:
        """Return the endpoint fields a derived pool inherits from its parent `MySQLConfig`.

        Only an SSL mode the caller set explicitly is inherited. An unset mode is left out so the derived
        `MySQLConfig` resolves its own default for the new target and token provider.
        """
        parsed = driver_config._parse_dsn_fields()
        inherited = {
            field_key: parsed[field_key]
            for field_key in ("host", "port", "user", "password", "database", "charset", "unix_socket")
            if parsed.get(field_key) is not None
        }
        explicit_ssl_mode = driver_config.explicit_ssl_mode
        if explicit_ssl_mode is not None:
            inherited["ssl_mode"] = explicit_ssl_mode
        return inherited


class MySQLSyncConfig(
    _MySQLConfigMixin,
    SyncAdapterConfig[MySQLConfig, SyncMySQLDriver, SyncMySQLDriver, MySQLSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncMySQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncMySQLDriver
    _driver_cls: ClassVar[type[SyncMySQLDriver]] = SyncMySQLDriver
    driver_type: ClassVar[type[MySQLSyncDriver]] = MySQLSyncDriver
    _connection_context_class: ClassVar[type[Any]] = MySQLSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MySQLSyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.adk",
        "MySQLSyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.adk",
        "MySQLSyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.adk",
        "MySQLSyncADKArtifactStore",
        package="google-adk",
    )


class MySQLAsyncConfig(
    _MySQLConfigMixin,
    AsyncAdapterConfig[MySQLConfig, AsyncMySQLDriver, AsyncMySQLDriver, MySQLAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncMySQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncMySQLDriver
    _driver_cls: ClassVar[type[AsyncMySQLDriver]] = AsyncMySQLDriver
    driver_type: ClassVar[type[MySQLAsyncDriver]] = MySQLAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = MySQLAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MySQLAsyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.adk",
        "MySQLAsyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.adk",
        "MySQLAsyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.adk",
        "MySQLAsyncADKArtifactStore",
        package="google-adk",
    )
