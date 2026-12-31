"""PostgreSQL synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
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
from vertebra.extensions.sqlspec.adapters.postgres.driver import PostgresAsyncDriver, PostgresSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres.events import (
    PostgresAsyncEventsBackend,
    PostgresEventQueueStore,
    PostgresSyncEventsBackend,
)
from vertebra.extensions.sqlspec.driver import AsyncAdapterConfig, LazyStoreAttr, SyncAdapterConfig
from vertebra.extensions.sqlspec.driver.config import AdapterLifecycleMixin
from vertebra.extensions.sqlspec.driver.contexts import (
    AdapterAsyncConnectionContext,
    AdapterAsyncSessionContext,
    AdapterSyncConnectionContext,
    AdapterSyncSessionContext,
    reset_connection_async,
    reset_connection_sync,
)
from vertebra.extensions.sqlspec.driver.helpers import extract_url_alias
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from sqlspec.core import StatementConfig

    from vertebra.db.cloud import DatabaseTokenProvider

    _SyncConnectionBase = AdapterSyncConnectionContext[SyncPostgreSQLDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncPostgreSQLDriver]
    _SyncSessionBase = AdapterSyncSessionContext[PostgresSyncDriver]
    _AsyncSessionBase = AdapterAsyncSessionContext[PostgresAsyncDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "PostgresAsyncConfig",
    "PostgresAsyncConnectionContext",
    "PostgresAsyncSessionContext",
    "PostgresConnectionParams",
    "PostgresDriverFeatures",
    "PostgresPoolParams",
    "PostgresSyncConfig",
    "PostgresSyncConnectionContext",
    "PostgresSyncSessionContext",
)

_UNSET: Any = object()


class PostgresConnectionParams(TypedDict):
    """Typed connection parameters accepted by PostgreSQL SQLSpec adapter configurations."""

    dsn: NotRequired[str]
    """Postgres connection DSN string."""
    host: NotRequired[str | Sequence[str]]
    """Database server hostname or address sequence."""
    port: NotRequired[int | Sequence[int]]
    """Database server TCP port or port sequence."""
    user: NotRequired[str]
    """Authenticating database username."""
    password: NotRequired[str]
    """Password credential for database authentication."""
    database: NotRequired[str]
    """Target database name, catalog, or file path."""
    ssl: NotRequired[Any]
    """TLS/SSL configuration mapping or flag."""
    timeout: NotRequired[float]
    """Connection or lock acquisition timeout in seconds."""
    command_timeout: NotRequired[float]
    """Default statement execution timeout in seconds."""
    server_settings: NotRequired[dict[str, str]]
    """PostgreSQL GUC runtime parameters sent at startup."""
    statement_cache_size: NotRequired[int]
    """Maximum cached prepared statements per connection."""
    direct_dsn: NotRequired[str | Mapping[str, Any] | None]
    """Direct database DSN bypassing pooler endpoints when needed."""
    token_provider: "NotRequired[DatabaseTokenProvider | None]"
    """Cloud database token provider supplying dynamic IAM passwords."""
    ca_pem: NotRequired[str | None]
    """Inline Root CA PEM bundle used for PostgreSQL TLS verification."""
    tls_profile: NotRequired[str]
    """TLS profile (`compatible` or `strict`) applied to database connections."""


class PostgresPoolParams(PostgresConnectionParams):
    """Typed connection and pool parameters accepted by PostgreSQL SQLSpec adapter configurations."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    max_queries: NotRequired[int]
    """Maximum queries executed before rotating an async pool connection."""
    max_inactive_connection_lifetime: NotRequired[float]
    """Idle lifetime in seconds before closing a pooled connection."""
    setup: NotRequired[Callable[[Any], Any]]
    """Callable executed after acquiring each connection."""
    init: NotRequired[Callable[[Any], Any]]
    """Callable executed once per newly opened connection."""
    reset: NotRequired[Callable[[Any], Any]]
    """Callable invoked when resetting a connection before release."""


class PostgresDriverFeatures(TypedDict):
    """Typed feature flags supported by PostgreSQL SQLSpec adapter configurations and drivers."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    enable_pgvector: NotRequired[bool]
    """Enable PostgreSQL pgvector binary/text codec registration."""
    enable_json_bson: NotRequired[bool]
    """Enable BSON/JSONB codec acceleration helpers."""
    enable_cloud_sql: NotRequired[bool]
    """Enable Cloud SQL Dialer transport."""
    enable_alloydb: NotRequired[bool]
    """Enable AlloyDB Dialer transport."""
    connector_retry_count: NotRequired[int]
    """Maximum retry attempts on transient Cloud SQL or AlloyDB dialer errors (defaults to ``3``; ``0`` disables retries)."""
    connector_retry_delay: NotRequired[float]
    """Initial backoff delay in seconds before jittered exponential dialer retries (defaults to ``0.5``)."""
    connector_retry_max_delay: NotRequired[float]
    """Upper bound in seconds on exponential backoff between dialer retry attempts (defaults to ``5.0``)."""
    pooler_mode: NotRequired[Literal["direct", "session", "transaction", "statement", "auto"] | None]
    """PgBouncer or connection pooler multiplexing mode."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    session_reset_statement: NotRequired[Literal["RESET ALL", "DISCARD ALL"] | None]
    """SQL statement executed when resetting session state on release (``"RESET ALL"``, ``"DISCARD ALL"``, or ``None`` to skip)."""
    tenant_strategy: NotRequired[Any]
    """Multi-tenant schema or row isolation strategy."""
    stack_native_disabled: NotRequired[bool]
    """Disable native Rust transport optimizations for compatibility fallback."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""


def _normalize_session_reset_statement(value: Any) -> Literal["RESET ALL", "DISCARD ALL"] | None:
    """Validate and normalize PostgreSQL ``session_reset_statement`` values case-insensitively."""
    if value is None:
        return None
    if isinstance(value, str):
        normalized = value.strip().upper()
        if normalized == "RESET ALL":
            return "RESET ALL"
        if normalized == "DISCARD ALL":
            return "DISCARD ALL"
    msg = f"Invalid session_reset_statement {value!r}; expected 'RESET ALL', 'DISCARD ALL', or None."
    raise ImproperConfigurationError(msg)


class PostgresSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring and releasing PostgreSQL leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "PostgreSQL"
    _run_on_connection_create: ClassVar[bool] = False
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"

    def _reset_conn(self, conn: Any) -> None:
        statement = _normalize_session_reset_statement(
            self._config.driver_features.get("session_reset_statement", "RESET ALL")
        )
        if statement is not None:
            reset_connection_sync(conn, statement)


class PostgresAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring and releasing PostgreSQL leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "PostgreSQL"
    _run_on_connection_create: ClassVar[bool] = False
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"

    async def _reset_conn(self, conn: Any) -> None:
        statement = _normalize_session_reset_statement(
            self._config.driver_features.get("session_reset_statement", "RESET ALL")
        )
        if statement is not None:
            await reset_connection_async(conn, statement)


class PostgresSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager yielding a fresh `PostgresSyncDriver` per entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = PostgresSyncConnectionContext
    _engine_label: ClassVar[str] = "PostgreSQL"


class PostgresAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager yielding a fresh `PostgresAsyncDriver` per entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = PostgresAsyncConnectionContext
    _engine_label: ClassVar[str] = "PostgreSQL"


class _PostgresConfigMixin(AdapterLifecycleMixin):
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
        self._init_adapter_mixin(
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
            track_connections=False,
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
        if extract_url_alias(explicit_conn, self._URL_ALIAS_KEYS) is None:
            return cast("Self", self._derive_adapter_pool(self, overrides))

        merged_connection = self._merge_url_override_connection(explicit_conn)
        merged_features = self._merge_derived_features(self, overrides)
        self._reconcile_derived_retry_keys(
            self,
            merged_connection,
            explicit_conn=explicit_conn,
            merged_features=merged_features,
            feature_overrides=overrides.get("driver_features_overrides"),
        )
        resolved_pool_cfg = self._resolve_derived_pool_config(explicit_conn, overrides)
        mig_cfg = overrides.get("migration_config", adapter.migration_config)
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
                migration_config=dict(mig_cfg) if isinstance(mig_cfg, Mapping) else mig_cfg,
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
        explicit_conn.update(
            {
                key: value
                for key, value in overrides.items()
                if key not in self._ADAPTER_META_KEYS and key != "pool_config"
            }
        )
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
        return extract_url_alias(kwargs, cls._URL_ALIAS_KEYS) or extract_url_alias(
            connection_config, cls._URL_ALIAS_KEYS
        )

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

        resolved_broker = cls._resolve_adapter_broker(None, broker=broker, share_pool=share_pool)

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
    events_backend_class: ClassVar[type[PostgresAsyncEventsBackend]] = PostgresAsyncEventsBackend
