"""IBM Db2 LUW synchronous and asynchronous SQLSpec adapter configurations."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast

from sqlspec.core import StatementConfig

from vertebra.db.adapters.db2 import AsyncDB2Driver, DB2Config, SyncDB2Driver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.db2._typing import (
    DB2AsyncConnectionContext,
    DB2AsyncSessionContext,
    DB2ConnectionParams,
    DB2DriverFeatures,
    DB2PoolParams,
    DB2SyncConnectionContext,
    DB2SyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.db2.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.db2.driver import DB2AsyncDriver, DB2SyncDriver
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)
from vertebra.typing import ImproperConfigurationError

__all__ = ("DB2AsyncConfig", "DB2SyncConfig")


class _DB2ConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O IBM Db2 configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_db2"
    dialect: ClassVar[str] = "db2"
    _config_cls: ClassVar[type[DB2Config]] = DB2Config
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.events",
        "DB2EventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.litestar",
        "DB2LitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "DB2ConnectionParams": DB2ConnectionParams,
        "DB2DriverFeatures": DB2DriverFeatures,
        "DB2PoolParams": DB2PoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "connection_string",
            "conninfo",
            "database",
            "dsn",
            "host",
            "hostname",
            "port",
            "url",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "user",
        "password",
        "application_name",
        "current_schema",
        "security",
        "secmec",
        "tls_enabled",
        "tls_profile",
        "trust_server_certificate",
        "ca_pem",
        "server_name",
        "krb_token",
        "krb_principal",
        "token_provider",
    )
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = (
        "application_name",
        "current_schema",
        "security",
        "secmec",
        "tls_profile",
        "ca_pem",
        "krb_token",
        "krb_principal",
        "token_provider",
    )

    if TYPE_CHECKING:
        driver_config: DB2Config
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: DB2Config | DB2ConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: DB2ConnectionParams | DB2PoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: DB2DriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize IBM Db2 SQLSpec configuration supporting URLs, ODBC strings, and replicas."""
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
        """Clone this IBM Db2 configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)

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

        url_override_val = next(
            (
                extra_conn_updates[alias].strip()
                for alias in self._URL_ALIAS_KEYS
                if isinstance(extra_conn_updates.get(alias), str) and extra_conn_updates[alias].strip()
            ),
            None,
        )
        base_cfg = self.driver_config
        if url_override_val is not None:
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for endpoint_key in self._ENDPOINT_KEYS:
                if endpoint_key not in extra_conn_updates:
                    merged_conn.pop(endpoint_key, None)
            override_is_db2s = url_override_val.lower().startswith("db2s://")
            for field_key in self._URL_INHERITED_FIELDS:
                if field_key not in merged_conn and field_key not in extra_conn_updates:
                    base_val = getattr(base_cfg, field_key, None)
                    if base_val is not None:
                        if field_key == "security" and override_is_db2s and str(base_val).strip().lower() == "none":
                            continue
                        merged_conn[field_key] = base_val
        elif any(k in self._ENDPOINT_KEYS for k in extra_conn_updates):
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for field_key in ("host", "port", "database", *self._INHERITED_ENDPOINT_FIELDS):
                if field_key not in merged_conn and field_key not in extra_conn_updates:
                    base_val = getattr(base_cfg, field_key, None)
                    if base_val is not None:
                        merged_conn[field_key] = base_val
        elif not any(k in merged_conn for k in self._ENDPOINT_KEYS):
            for field_key in ("host", "port", "database", *self._INHERITED_ENDPOINT_FIELDS):
                if field_key not in merged_conn and field_key not in extra_conn_updates:
                    base_val = getattr(base_cfg, field_key, None)
                    if base_val is not None:
                        merged_conn[field_key] = base_val
        merged_conn.update(extra_conn_updates)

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
        """Return IBM Db2 adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build IBM Db2 replica overrides from endpoint URLs, ODBC strings, or explicit dictionaries."""
        return self._build_endpoint_replica_overrides(spec_input, self._parse_replica_endpoint)

    @classmethod
    def _parse_replica_endpoint(cls, spec_input: str) -> dict[str, Any]:
        """Parse a Db2 replica URL, host shorthand, or ODBC string into override parameters."""
        endpoint = spec_input.strip()
        if not endpoint:
            msg = "DB2 replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if cls._is_odbc_connection_string(endpoint):
            return {"connection_config_overrides": {"connection_string": endpoint}}
        if "://" not in endpoint:
            endpoint = f"db2://{endpoint}"
        if not endpoint.lower().startswith(("db2://", "db2s://")):
            msg = "DB2 replica endpoint must use db2://, db2s://, or an ODBC connection string"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": endpoint}}

    @classmethod
    def _prepare_setup(
        cls,
        config: DB2Config | DB2ConnectionParams | str | None,
        *,
        share_pool: bool | None,
        broker: Any,
        connection_config: DB2ConnectionParams | DB2PoolParams | Mapping[str, Any] | None,
        driver_features: DB2DriverFeatures | Mapping[str, Any] | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[DB2Config, Any, bool, dict[str, Any], dict[str, Any]]:
        """Normalize IBM Db2 connection parameters, pool options, and driver feature flags."""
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

        explicit_cfg = config if isinstance(config, DB2Config) else None
        resolved_cfg, resolved_broker = cls._resolve_engine_config(
            explicit_cfg,
            build_fn=build_connection_config,
            share_pool=resolved_share_pool,
            broker=broker,
            connection_config=build_conn,
            driver_features=features,
            kwargs=build_overrides,
        )
        return resolved_cfg, resolved_broker, resolved_share_pool, raw_conn, features

    @staticmethod
    def _is_odbc_connection_string(value: str) -> bool:
        """Return whether ``value`` looks like a semicolon-delimited ODBC connection string."""
        stripped = value.strip()
        return ";" in stripped and "=" in stripped and "://" not in stripped

    @classmethod
    def _normalize_url_aliases(cls, source: dict[str, Any]) -> None:
        """Normalize ``conninfo`` and URL-formatted ``connection_string`` onto ``url`` while preserving ODBC strings."""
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


class DB2SyncConfig(
    _DB2ConfigMixin,
    SyncAdapterConfig[DB2Config, SyncDB2Driver, SyncDB2Driver, DB2SyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra ``SyncDB2Driver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncDB2Driver
    _driver_cls: ClassVar[type[SyncDB2Driver]] = SyncDB2Driver
    driver_type: ClassVar[type[DB2SyncDriver]] = DB2SyncDriver
    _connection_context_class: ClassVar[type[Any]] = DB2SyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DB2SyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.adk",
        "DB2SyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.adk",
        "DB2SyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.adk",
        "DB2SyncADKArtifactStore",
        package="google-adk",
    )


class DB2AsyncConfig(
    _DB2ConfigMixin,
    AsyncAdapterConfig[DB2Config, AsyncDB2Driver, AsyncDB2Driver, DB2AsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra ``AsyncDB2Driver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncDB2Driver
    _driver_cls: ClassVar[type[AsyncDB2Driver]] = AsyncDB2Driver
    driver_type: ClassVar[type[DB2AsyncDriver]] = DB2AsyncDriver
    _connection_context_class: ClassVar[type[Any]] = DB2AsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DB2AsyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.adk",
        "DB2AsyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.adk",
        "DB2AsyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.adk",
        "DB2AsyncADKArtifactStore",
        package="google-adk",
    )
