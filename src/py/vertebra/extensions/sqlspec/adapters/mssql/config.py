"""SQL Server (MSSQL) synchronous and asynchronous SQLSpec adapter configurations."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast

from sqlspec.core import StatementConfig

from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec._driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)
from vertebra.extensions.sqlspec.adapters.mssql._typing import (
    MSSQLAsyncConnectionContext,
    MSSQLAsyncSessionContext,
    MSSQLConnectionParams,
    MSSQLDriverFeatures,
    MSSQLPoolParams,
    MSSQLSyncConnectionContext,
    MSSQLSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mssql.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
from vertebra.typing import ImproperConfigurationError

__all__ = ("MSSQLAsyncConfig", "MSSQLSyncConfig")


class _MSSQLConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O SQL Server configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mssql"
    dialect: ClassVar[str] = "tsql"
    _config_cls: ClassVar[type[MSSQLConfig]] = MSSQLConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.events",
        "MSSQLEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.litestar",
        "MSSQLLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "MSSQLConnectionParams": MSSQLConnectionParams,
        "MSSQLDriverFeatures": MSSQLDriverFeatures,
        "MSSQLPoolParams": MSSQLPoolParams,
    }
    _DEFAULT_DSN: ClassVar[str] = "mssql://127.0.0.1:1433/master"
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "addr",
            "address",
            "application_intent",
            "application_name",
            "applicationintent",
            "appname",
            "database",
            "db",
            "encrypt",
            "encryption",
            "host",
            "hostname_in_certificate",
            "hostnameincertificate",
            "password",
            "port",
            "pwd",
            "read_only_intent",
            "server",
            "server_name",
            "trust",
            "trust_server_certificate",
            "uid",
            "user",
            "username",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "host",
        "port",
        "user",
        "password",
        "database",
        "encryption",
        "trust_server_certificate",
        "tls_profile",
        "server_name",
        "read_only_intent",
        "application_name",
        "connect_timeout_ms",
        "query_timeout_ms",
        "cloud_sql_instance",
        "cloudsql_ip_type",
        "cloudsql_auth_type",
        "cloudsql_proxy_addr",
        "connector_retry_count",
        "connector_retry_delay",
        "connector_retry_max_delay",
        "token_provider",
    )

    if TYPE_CHECKING:
        driver_config: MSSQLConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: MSSQLConfig | MSSQLConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: MSSQLConnectionParams | MSSQLPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: MSSQLDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize SQL Server SQLSpec configuration supporting URLs, ODBC strings, and replicas."""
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
        """Clone this SQL Server configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        feature_overrides = overrides.get("driver_features_overrides")

        merged_conn: dict[str, Any] = dict(self.connection_config)
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            merged_conn.update(override_conn)

        conn_overrides = overrides.get("connection_config_overrides")
        extra_conn_updates: dict[str, Any] = dict(conn_overrides) if isinstance(conn_overrides, Mapping) else {}
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self.driver_features:
                merged_features[key] = value
            else:
                extra_conn_updates[key] = value

        has_url_override = any(
            isinstance(extra_conn_updates.get(alias), str) and extra_conn_updates[alias].strip()
            for alias in self._URL_ALIAS_KEYS
        )
        if has_url_override:
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for endpoint_key in self._ENDPOINT_KEYS:
                if endpoint_key not in extra_conn_updates:
                    merged_conn.pop(endpoint_key, None)
        elif any(k in self._ENDPOINT_KEYS for k in extra_conn_updates):
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            base_cfg = self.driver_config
            for field_key in self._INHERITED_ENDPOINT_FIELDS:
                if field_key not in merged_conn and field_key not in extra_conn_updates:
                    base_val = getattr(base_cfg, field_key, None)
                    if base_val is not None:
                        merged_conn[field_key] = base_val
        merged_conn.update(extra_conn_updates)
        self._reconcile_derived_retry_keys(
            self,
            merged_conn,
            explicit_conn=extra_conn_updates,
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
        """Return SQL Server adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build SQL Server replica overrides from endpoint URLs, ODBC strings, or explicit dictionaries."""
        return self._build_endpoint_replica_overrides(spec_input, self._parse_replica_endpoint)

    @classmethod
    def _parse_replica_endpoint(cls, spec_input: str) -> dict[str, Any]:
        """Parse an MSSQL replica URL, host shorthand, or ODBC string into override parameters."""
        endpoint = spec_input.strip()
        if not endpoint:
            msg = "MSSQL replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if cls._is_odbc_connection_string(endpoint):
            return {"connection_config_overrides": {"connection_string": endpoint}}
        if "://" not in endpoint:
            endpoint = f"mssql://{endpoint}"
        if not endpoint.startswith(("mssql://", "sqlserver://")):
            msg = "MSSQL replica endpoint must use mssql://, sqlserver://, or an ODBC connection string"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": endpoint}}

    @classmethod
    def _prepare_setup(
        cls,
        config: MSSQLConfig | MSSQLConnectionParams | str | None,
        *,
        share_pool: bool | None,
        broker: Any,
        connection_config: MSSQLConnectionParams | MSSQLPoolParams | Mapping[str, Any] | None,
        driver_features: MSSQLDriverFeatures | Mapping[str, Any] | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[MSSQLConfig, Any, bool, dict[str, Any], dict[str, Any]]:
        """Normalize SQL Server connection parameters, pool options, and driver feature flags."""
        raw_conn: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            raw_conn.update(config)
        elif isinstance(config, str) and config.strip():
            stripped = config.strip()
            if cls._is_odbc_connection_string(stripped):
                raw_conn.setdefault("connection_string", stripped)
            else:
                raw_conn.setdefault("url", stripped)

        resolved_share_pool = cls._resolve_share_pool(share_pool, raw_conn)

        features: dict[str, Any] = dict(driver_features) if isinstance(driver_features, Mapping) else {}
        if reset_session_on_release is not None:
            features["reset_session_on_release"] = bool(reset_session_on_release)

        filtered_kwargs: dict[str, Any] = {}
        for key, value in kwargs.items():
            if key == "reset_session_on_release":
                features.setdefault("reset_session_on_release", bool(value))
            elif key in cls._POOL_ONLY_KEYS:
                raw_conn[key] = value
            else:
                filtered_kwargs[key] = value
                raw_conn[key] = value

        build_conn = {k: v for k, v in raw_conn.items() if k not in cls._POOL_ONLY_KEYS}
        build_overrides = {k: v for k, v in filtered_kwargs.items() if k not in cls._POOL_ONLY_KEYS}
        if "min_size" in raw_conn and "pool_min_size" not in build_conn:
            build_conn["pool_min_size"] = int(raw_conn["min_size"])
        if "max_size" in raw_conn and "pool_max_size" not in build_conn:
            build_conn["pool_max_size"] = int(raw_conn["max_size"])
        build_conn.pop("driver", None)
        build_overrides.pop("driver", None)
        cls._normalize_url_aliases(build_conn)
        cls._normalize_url_aliases(build_overrides)

        explicit_cfg = config if isinstance(config, MSSQLConfig) else None
        resolved_cfg, resolved_broker = cls._resolve_retry_engine_config(
            explicit_cfg,
            config_cls=MSSQLConfig,
            default_dsn=cls._DEFAULT_DSN,
            build_fn=build_connection_config,
            share_pool=resolved_share_pool,
            broker=broker,
            connection_config=build_conn,
            driver_features=features,
            kwargs=build_overrides,
            retry_features_override_connection=True,
        )
        return resolved_cfg, resolved_broker, resolved_share_pool, raw_conn, features

    @staticmethod
    def _is_odbc_connection_string(value: str) -> bool:
        """Return whether `value` looks like a semicolon-delimited ODBC connection string."""
        stripped = value.strip()
        return ";" in stripped and "=" in stripped and "://" not in stripped

    @classmethod
    def _normalize_url_aliases(cls, source: dict[str, Any]) -> None:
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


class MSSQLSyncConfig(
    _MSSQLConfigMixin,
    SyncAdapterConfig[MSSQLConfig, SyncMSSQLDriver, SyncMSSQLDriver, MSSQLSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncMSSQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncMSSQLDriver
    _driver_cls: ClassVar[type[SyncMSSQLDriver]] = SyncMSSQLDriver
    driver_type: ClassVar[type[MSSQLSyncDriver]] = MSSQLSyncDriver
    _connection_context_class: ClassVar[type[Any]] = MSSQLSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MSSQLSyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.adk",
        "MSSQLSyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.adk",
        "MSSQLSyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.adk",
        "MSSQLSyncADKArtifactStore",
        package="google-adk",
    )


class MSSQLAsyncConfig(
    _MSSQLConfigMixin,
    AsyncAdapterConfig[MSSQLConfig, AsyncMSSQLDriver, AsyncMSSQLDriver, MSSQLAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncMSSQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncMSSQLDriver
    _driver_cls: ClassVar[type[AsyncMSSQLDriver]] = AsyncMSSQLDriver
    driver_type: ClassVar[type[MSSQLAsyncDriver]] = MSSQLAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = MSSQLAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MSSQLAsyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.adk",
        "MSSQLAsyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.adk",
        "MSSQLAsyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.adk",
        "MSSQLAsyncADKArtifactStore",
        package="google-adk",
    )
