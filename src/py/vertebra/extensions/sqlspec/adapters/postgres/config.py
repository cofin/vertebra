"""PostgreSQL synchronous and asynchronous SQLSpec adapter configuration classes."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast
from urllib.parse import quote

import msgspec
from sqlspec.config import ReplicaGroup
from sqlspec.core.routing import ReplicaSpec

from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.options import parse_postgres_dsn
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.db.cloud import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    validate_connector_retry_config,
)
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.sqlspec.adapters.postgres._typing import (
    PostgresAsyncConnectionContext,
    PostgresAsyncSessionContext,
    PostgresConnectionParams,
    PostgresDriverFeatures,
    PostgresPoolParams,
    PostgresSyncConnectionContext,
    PostgresSyncSessionContext,
    _normalize_session_reset_statement,
)
from vertebra.extensions.sqlspec.adapters.postgres.driver import PostgresAsyncDriver, PostgresSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres.events import (
    PostgresAsyncEventsBackend,
    PostgresEventQueueStore,
    PostgresSyncEventsBackend,
)
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)

if TYPE_CHECKING:
    from sqlspec.core import StatementConfig

    from vertebra.db.cloud import DatabaseTokenProvider

__all__ = ("PostgresAsyncConfig", "PostgresSyncConfig")

_UNSET: Any = object()


class _PostgresConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O PostgreSQL configuration, DSN normalization, and pool derivation helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_postgres"
    dialect: ClassVar[str] = "postgres"
    supports_transactional_ddl: ClassVar[bool] = True
    _config_cls: ClassVar[type[PostgreSQLConfig]] = PostgreSQLConfig
    events_store_class: ClassVar[type[Any] | None] = PostgresEventQueueStore
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.postgres.litestar",
        "PostgresLitestarStore",
        package="litestar",
    )
    _PG_ENDPOINT_KEYS: ClassVar[tuple[str, ...]] = ("host", "port", "user", "password", "database", "ssl")
    _PG_POOL_ONLY_KEYS: ClassVar[tuple[str, ...]] = (
        "init",
        "max_inactive_connection_lifetime",
        "max_queries",
        "reset",
        "setup",
    )

    if TYPE_CHECKING:
        driver_config: PostgreSQLConfig
        pool_config: dict[str, Any]

    def __init__(
        self,
        config: PostgresConnectionParams | PostgreSQLConfig | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool = True,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: "StatementConfig | None" = None,
        connection_config: PostgresPoolParams | PostgresConnectionParams | dict[str, Any] | None = None,
        pool_config: PostgresPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: PostgresDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        token_provider: "DatabaseTokenProvider | None" = _UNSET,
        ca_pem: str | None = _UNSET,
        **kwargs: Any,
    ) -> None:
        """Initialize PostgreSQL SQLSpec adapter configuration."""
        if token_provider is not _UNSET:
            kwargs["token_provider"] = token_provider
        if ca_pem is not _UNSET:
            kwargs["ca_pem"] = ca_pem
        resolved_cfg, merged_conn, pool_cfg, features_dict = self._resolve_init_inputs(
            config,
            connection_config,
            pool_config,
            driver_features,
            broker,
            share_pool,
            kwargs,
        )
        self.pool_config = pool_cfg
        cast("Any", super()).__init__(
            resolved_cfg,
            bind_key=bind_key,
            broker=broker,
            share_pool=share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config,
            connection_config=merged_conn,
            connection_instance=connection_instance,
            migration_config=migration_config,
            driver_features=features_dict,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def build_connection_config(
        self,
        config: PostgresConnectionParams | PostgreSQLConfig | str | None,
        connection_config: PostgresPoolParams | dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> PostgreSQLConfig:
        """Build `PostgreSQLConfig` supporting `url`/`dsn`/`conninfo`/`connection_string` and typed params."""
        return self._build_connection_config(config, connection_config, kwargs)

    def derive_direct_config(self) -> Self:
        """Return a direct-session PostgreSQL configuration bypassing transaction poolers."""
        adapter: Any = self
        direct_pg = self.driver_config.derive_direct_config()
        features = dict(self.driver_features)
        features.pop("_statement_cache_holder", None)
        return cast(
            "Self",
            cast("Any", type(self))(
                direct_pg,
                bind_key=adapter.bind_key or "default",
                broker=adapter.broker,
                share_pool=False,
                arrow_threshold_rows=adapter.arrow_threshold_rows,
                statement_config=adapter.statement_config,
                connection_config=self._direct_connection_metadata(direct_pg),
                pool_config=dict(self.pool_config) if self.pool_config else None,
                migration_config=dict(adapter.migration_config)
                if isinstance(adapter.migration_config, Mapping)
                else adapter.migration_config,
                driver_features=features,
                extension_config=dict(adapter.extension_config),
                observability_config=adapter.observability_config,
                replicas=self._derive_direct_replicas(),
                is_replica=adapter.is_replica,
            ),
        )

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this PostgreSQL configuration preserving cloud auth and Root CA settings."""
        adapter: Any = self
        explicit_conn = self._collect_explicit_conn_overrides(overrides)
        has_url_override = any(
            isinstance(explicit_conn.get(alias), str) and explicit_conn[alias].strip() for alias in self._URL_ALIAS_KEYS
        )
        if not has_url_override:
            return cast("Self", self._derive_adapter_pool(self, overrides))

        merged_connection = self._merge_url_override_connection(explicit_conn)
        merged_features = dict(overrides.get("driver_features", self.driver_features))
        merged_features.pop("_statement_cache_holder", None)
        feature_overrides = overrides.get("driver_features_overrides")
        if isinstance(feature_overrides, Mapping):
            merged_features.update(feature_overrides)
        self._reconcile_derived_retry_keys(
            self,
            merged_connection,
            explicit_conn=explicit_conn,
            merged_features=merged_features,
            feature_overrides=feature_overrides,
        )
        resolved_pool_cfg = self._resolve_derived_pool_config(explicit_conn, overrides)
        return cast(
            "Self",
            cast("Any", type(self))(
                None,
                bind_key=str(overrides.get("bind_key", adapter.bind_key or "default")),
                broker=overrides.get("broker", adapter.broker),
                share_pool=bool(overrides.get("share_pool", adapter.share_pool)),
                arrow_threshold_rows=int(overrides.get("arrow_threshold_rows", adapter.arrow_threshold_rows)),
                statement_config=overrides.get("statement_config", adapter.statement_config),
                connection_config={k: v for k, v in merged_connection.items() if k not in self._ADAPTER_META_KEYS},
                pool_config=resolved_pool_cfg,
                migration_config=(
                    dict(overrides["migration_config"])
                    if isinstance(overrides.get("migration_config"), Mapping)
                    else dict(adapter.migration_config)
                    if isinstance(adapter.migration_config, Mapping)
                    else adapter.migration_config
                ),
                driver_features=merged_features,
                extension_config=dict(overrides.get("extension_config", adapter.extension_config)),
                observability_config=overrides.get("observability_config", adapter.observability_config),
                replicas=None,
                is_replica=bool(overrides.get("is_replica", False)),
            ),
        )

    def _collect_explicit_conn_overrides(self, overrides: Mapping[str, Any]) -> dict[str, Any]:
        """Extract explicit connection overrides from `derive_pool` keyword arguments."""
        explicit_conn: dict[str, Any] = {}
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            explicit_conn.update(override_conn)
        conn_overrides = overrides.get("connection_config_overrides")
        if isinstance(conn_overrides, Mapping):
            explicit_conn.update(conn_overrides)
        for key, value in overrides.items():
            if key not in self._ADAPTER_META_KEYS and key != "pool_config":
                explicit_conn[key] = value
        return explicit_conn

    def _merge_url_override_connection(self, explicit_conn: Mapping[str, Any]) -> dict[str, Any]:
        """Merge connection metadata for a URL override while preserving cloud auth and TLS settings."""
        merged_connection = dict(self.connection_config)
        for alias in self._URL_ALIAS_KEYS:
            merged_connection.pop(alias, None)
        for endpoint_key in self._PG_ENDPOINT_KEYS:
            if endpoint_key not in explicit_conn:
                merged_connection.pop(endpoint_key, None)
        if "token_provider" not in explicit_conn and self.driver_config.token_provider is not None:
            merged_connection["token_provider"] = self.driver_config.token_provider
        if "ca_pem" not in explicit_conn and self.driver_config.ca_pem is not None:
            merged_connection["ca_pem"] = self.driver_config.ca_pem
        if "tls_profile" not in explicit_conn and self.driver_config.tls_profile == "strict":
            merged_connection["tls_profile"] = self.driver_config.tls_profile
        merged_connection.update(explicit_conn)
        return merged_connection

    def _resolve_derived_pool_config(
        self,
        explicit_conn: Mapping[str, Any],
        overrides: Mapping[str, Any],
    ) -> dict[str, Any] | None:
        """Build `pool_config` for a URL-overridden derived pool without stale endpoint keys."""
        pool_cfg_override = overrides.get("pool_config")
        resolved_pool_cfg = (
            dict(pool_cfg_override)
            if isinstance(pool_cfg_override, Mapping)
            else (dict(self.pool_config) if self.pool_config else None)
        )
        if resolved_pool_cfg is not None:
            for alias in self._URL_ALIAS_KEYS:
                resolved_pool_cfg.pop(alias, None)
            for endpoint_key in self._PG_ENDPOINT_KEYS:
                if endpoint_key not in explicit_conn:
                    resolved_pool_cfg.pop(endpoint_key, None)
        return resolved_pool_cfg

    def _derive_direct_replicas(self) -> dict[str, ReplicaGroup[Any]] | None:
        """Derive direct-mode replica groups preserving group structure, weights, and staleness bounds."""
        adapter: Any = self
        if adapter.is_replica or not adapter.replica_groups:
            return None
        derived: dict[str, ReplicaGroup[Any]] = {}
        for group_name, group in adapter.replica_groups.items():
            specs: list[ReplicaSpec] = []
            for spec in group.specs:
                replica_cfg = spec.config
                direct_replica = (
                    replica_cfg.derive_direct_config() if hasattr(replica_cfg, "derive_direct_config") else replica_cfg
                )
                specs.append(
                    ReplicaSpec(
                        direct_replica,
                        weight=spec.weight,
                        name=spec.name,
                        max_staleness_seconds=spec.max_staleness_seconds,
                    )
                )
            derived[group_name] = ReplicaGroup(
                specs,
                fallback_to_primary=group.fallback_to_primary,
                name=group.name,
            )
        return derived

    def _direct_connection_metadata(self, direct_pg: PostgreSQLConfig) -> dict[str, Any]:
        """Copy connection metadata updating DSN to the derived direct endpoint."""
        metadata = dict(self.connection_config)
        for alias in ("url", "conninfo", "connection_string", "direct_dsn"):
            metadata.pop(alias, None)
        metadata["dsn"] = direct_pg.dsn
        return metadata

    @classmethod
    def _extract_url(cls, connection_config: Mapping[str, Any], kwargs: Mapping[str, Any]) -> str | None:
        """Resolve URL/DSN aliases cleanly from `connection_config` or keyword arguments."""
        for source in (kwargs, connection_config):
            for key in cls._URL_ALIAS_KEYS:
                val = source.get(key)
                if isinstance(val, str) and val.strip():
                    return val
        return None

    @staticmethod
    def _build_dsn_from_parts(parts: Mapping[str, Any], base_dsn: str | None = None) -> str:
        """Construct a PostgreSQL URI from structured endpoint fields and an optional base DSN."""
        parsed = parse_postgres_dsn(base_dsn) if base_dsn else None
        scheme = parsed.scheme if parsed and parsed.scheme else "postgresql"
        raw_host = parts.get("host")
        raw_port = parts.get("port")
        user = parts.get("user", parsed.user if parsed else None)
        password = parts.get("password", parsed.password if parsed else None)
        database = parts.get("database", parsed.database if parsed else None)

        if raw_host is None:
            hosts = list(parsed.hosts) if parsed and parsed.hosts else ["localhost"]
        elif isinstance(raw_host, Sequence) and not isinstance(raw_host, (str, bytes)):
            hosts = [str(item) for item in raw_host] or ["localhost"]
        else:
            hosts = [str(raw_host)]

        if raw_port is None:
            ports: list[int | None] = list(parsed.ports) if parsed and parsed.ports else []
        elif isinstance(raw_port, Sequence) and not isinstance(raw_port, (str, bytes)):
            ports = [int(item) for item in raw_port]
        else:
            ports = [int(raw_port)]

        auth = ""
        if user is not None:
            auth = quote(str(user), safe="")
            if password is not None:
                auth = f"{auth}:{quote(str(password), safe='')}"
            auth = f"{auth}@"

        host_entries: list[str] = []
        for idx, host_item in enumerate(hosts):
            port_item = ports[idx] if idx < len(ports) else (ports[0] if len(ports) == 1 else None)
            host_entries.append(f"{host_item}:{int(port_item)}" if port_item is not None else host_item)
        authority = ",".join(host_entries)
        db_suffix = f"/{quote(str(database), safe='')}" if database else ""

        query_params = dict(parsed.params) if parsed else {}
        ssl_val = parts.get("ssl")
        if isinstance(ssl_val, str) and ssl_val.strip() and "sslmode" not in query_params:
            query_params["sslmode"] = ssl_val.strip()
        query_suffix = (
            "?" + "&".join(f"{quote(str(k), safe='')}={quote(str(v), safe='')}" for k, v in query_params.items())
            if query_params
            else ""
        )
        return f"{scheme}://{auth}{authority}{db_suffix}{query_suffix}"

    @classmethod
    def _normalize_params(
        cls,
        merged: dict[str, Any],
        *,
        explicit_url: str | None = None,
        base_dsn: str | None = None,
    ) -> tuple[str | None, dict[str, Any]]:
        """Translate `PostgresConnectionParams` and `PostgresPoolParams` into `PostgreSQLConfig` kwargs."""
        url = explicit_url if explicit_url is not None else cls._extract_url(merged, {})
        for alias in cls._URL_ALIAS_KEYS:
            merged.pop(alias, None)
        for pool_only_key in cls._PG_POOL_ONLY_KEYS:
            merged.pop(pool_only_key, None)

        direct_dsn_val = merged.get("direct_dsn")
        if isinstance(direct_dsn_val, Mapping):
            merged["direct_dsn"] = cls._build_dsn_from_parts(direct_dsn_val)

        endpoint_parts: dict[str, Any] = {}
        for key in ("host", "port", "user", "password", "database"):
            if key in merged:
                val = merged.pop(key)
                if val is not None:
                    endpoint_parts[key] = val

        ssl_val = merged.pop("ssl", None)
        if ssl_val is not None:
            endpoint_parts["ssl"] = ssl_val

        merged.pop("timeout", None)
        command_timeout = merged.pop("command_timeout", None)
        if command_timeout is not None and "statement_timeout_ms" not in merged:
            merged["statement_timeout_ms"] = int(float(command_timeout) * 1000)

        server_settings = merged.pop("server_settings", None)
        if isinstance(server_settings, Mapping):
            existing_gucs = dict(merged.get("session_gucs") or {})
            merged_gucs = {str(k): str(v) for k, v in server_settings.items()}
            merged_gucs.update(existing_gucs)
            merged["session_gucs"] = merged_gucs

        statement_cache_size = merged.pop("statement_cache_size", None)
        if statement_cache_size is not None and "max_prepared_statements" not in merged:
            merged["max_prepared_statements"] = int(statement_cache_size)

        if endpoint_parts:
            seed_dsn = url if url is not None else base_dsn
            url = cls._build_dsn_from_parts(endpoint_parts, base_dsn=seed_dsn)

        return url, merged

    @classmethod
    def _build_connection_config(
        cls,
        config: PostgresConnectionParams | PostgreSQLConfig | str | None,
        connection_config: PostgresPoolParams | dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> PostgreSQLConfig:
        """Build a native `PostgreSQLConfig` from explicit config, URL/DSN, or typed param mappings."""
        if isinstance(config, PostgreSQLConfig):
            if not connection_config and not kwargs:
                return config
            override_map: dict[str, Any] = dict(connection_config or {})
            override_map.update(kwargs)
            url, updates = cls._normalize_params(override_map, base_dsn=config.dsn)
            if url is not None:
                updates["dsn"] = url
            return msgspec.structs.replace(config, **updates) if updates else config

        merged: dict[str, Any] = dict(connection_config or {})
        if isinstance(config, Mapping):
            merged.update(config)
        merged.update(kwargs)
        explicit_url = config if isinstance(config, str) else None
        url, normalized = cls._normalize_params(merged, explicit_url=explicit_url)
        if url is not None:
            base = PostgreSQLConfig.from_url(url)
            return msgspec.structs.replace(base, **normalized) if normalized else base
        return PostgreSQLConfig(**normalized) if normalized else PostgreSQLConfig()

    @classmethod
    def _apply_retry_features(
        cls,
        target: dict[str, Any],
        features_dict: Mapping[str, Any],
        *,
        base_config: PostgreSQLConfig | None = None,
    ) -> None:
        """Forward and validate connector retry overrides supplied in `driver_features`."""
        for retry_key in cls._RETRY_FEATURE_KEYS:
            if retry_key in features_dict and retry_key not in target:
                target[retry_key] = features_dict[retry_key]
        if not any(key in features_dict for key in cls._RETRY_FEATURE_KEYS):
            return
        if base_config is not None:
            validate_connector_retry_config(
                target.get("connector_retry_count", base_config.connector_retry_count),
                target.get("connector_retry_delay", base_config.connector_retry_delay),
                target.get("connector_retry_max_delay", base_config.connector_retry_max_delay),
            )
            return
        validate_connector_retry_config(
            features_dict.get(
                "connector_retry_count",
                target.get("connector_retry_count", DEFAULT_CONNECTOR_RETRY_COUNT),
            ),
            features_dict.get(
                "connector_retry_delay",
                target.get("connector_retry_delay", DEFAULT_CONNECTOR_RETRY_DELAY),
            ),
            features_dict.get(
                "connector_retry_max_delay",
                target.get("connector_retry_max_delay", DEFAULT_CONNECTOR_RETRY_MAX_DELAY),
            ),
        )

    @classmethod
    def _resolve_init_inputs(
        cls,
        config: PostgresConnectionParams | PostgreSQLConfig | str | None,
        connection_config: PostgresPoolParams | PostgresConnectionParams | dict[str, Any] | None,
        pool_config: PostgresPoolParams | dict[str, Any] | None,
        driver_features: PostgresDriverFeatures | dict[str, Any] | None,
        broker: Any,
        share_pool: bool,
        kwargs: dict[str, Any],
    ) -> tuple[PostgreSQLConfig, dict[str, Any], dict[str, Any], dict[str, Any] | None]:
        """Normalize config, pool options, broker resolution, and driver features for adapter initialization."""
        pool_cfg = dict(pool_config) if pool_config is not None else {}
        merged_conn: dict[str, Any] = {}
        if isinstance(connection_config, Mapping):
            merged_conn.update(connection_config)
        if pool_cfg:
            merged_conn.update(pool_cfg)
        if isinstance(config, Mapping):
            merged_conn.update(config)
        merged_conn.update(kwargs)

        features_dict = dict(driver_features) if driver_features is not None else None
        if features_dict is not None:
            if "session_reset_statement" in features_dict:
                features_dict["session_reset_statement"] = _normalize_session_reset_statement(
                    features_dict["session_reset_statement"]
                )
            elif features_dict.get("reset_session_on_release"):
                features_dict["session_reset_statement"] = "RESET ALL"
        if isinstance(config, PostgreSQLConfig):
            cfg_updates = dict(kwargs)
            if features_dict is not None:
                cls._apply_retry_features(cfg_updates, features_dict, base_config=config)
            resolved_cfg = cls._build_connection_config(config, None, cfg_updates) if cfg_updates else config
            return resolved_cfg, merged_conn, pool_cfg, features_dict

        if broker is not None:
            resolved_broker = broker
        elif share_pool:
            resolved_broker = DatabaseRegistry.default_broker()
        else:
            resolved_broker = None

        build_kwargs = dict(merged_conn)
        if resolved_broker is not None and "broker" not in build_kwargs:
            build_kwargs["broker"] = resolved_broker
        if features_dict is not None:
            if (
                "pooler_mode" in features_dict
                and features_dict["pooler_mode"] is not None
                and "pooler_mode" not in build_kwargs
            ):
                build_kwargs["pooler_mode"] = features_dict["pooler_mode"]
            cls._apply_retry_features(build_kwargs, features_dict)
        resolved_cfg = cls._build_connection_config(config if isinstance(config, str) else None, None, build_kwargs)
        return resolved_cfg, merged_conn, pool_cfg, features_dict


class PostgresSyncConfig(
    _PostgresConfigMixin,
    SyncAdapterConfig[PostgreSQLConfig, SyncPostgreSQLDriver, SyncPostgreSQLDriver, PostgresSyncDriver],
):
    """Synchronous PostgreSQL SQLSpec adapter configuration over `SyncPostgreSQLDriver`."""

    __slots__ = ("pool_config",)

    _driver_cls: ClassVar[type[SyncPostgreSQLDriver]] = SyncPostgreSQLDriver
    connection_type: ClassVar[type[SyncPostgreSQLDriver]] = SyncPostgreSQLDriver
    driver_type: ClassVar[type[PostgresSyncDriver]] = PostgresSyncDriver
    _connection_context_class: ClassVar[type[PostgresSyncConnectionContext]] = PostgresSyncConnectionContext
    _session_context_class: ClassVar[type[PostgresSyncSessionContext]] = PostgresSyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.postgres.adk",
        "PostgresSyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.postgres.adk",
        "PostgresSyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.postgres.adk",
        "PostgresSyncADKArtifactStore",
        package="google-adk",
    )
    events_backend_class: ClassVar[type[PostgresSyncEventsBackend]] = PostgresSyncEventsBackend


class PostgresAsyncConfig(
    _PostgresConfigMixin,
    AsyncAdapterConfig[PostgreSQLConfig, AsyncPostgreSQLDriver, AsyncPostgreSQLDriver, PostgresAsyncDriver],
):
    """Asynchronous PostgreSQL SQLSpec adapter configuration over `AsyncPostgreSQLDriver`."""

    __slots__ = ("pool_config",)

    _driver_cls: ClassVar[type[AsyncPostgreSQLDriver]] = AsyncPostgreSQLDriver
    connection_type: ClassVar[type[AsyncPostgreSQLDriver]] = AsyncPostgreSQLDriver
    driver_type: ClassVar[type[PostgresAsyncDriver]] = PostgresAsyncDriver
    _connection_context_class: ClassVar[type[PostgresAsyncConnectionContext]] = PostgresAsyncConnectionContext
    _session_context_class: ClassVar[type[PostgresAsyncSessionContext]] = PostgresAsyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.postgres.adk",
        "PostgresAsyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.postgres.adk",
        "PostgresAsyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.postgres.adk",
        "PostgresAsyncADKArtifactStore",
        package="google-adk",
    )
    events_backend_class: ClassVar[type[PostgresAsyncEventsBackend]] = PostgresAsyncEventsBackend
