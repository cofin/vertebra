"""DuckDB synchronous and asynchronous SQLSpec adapter configurations."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast
from urllib.parse import urlparse

from sqlspec.core import StatementConfig

from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec._driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)
from vertebra.extensions.sqlspec.adapters.duckdb._typing import (
    DuckDBAsyncConnectionContext,
    DuckDBAsyncSessionContext,
    DuckDBConnectionParams,
    DuckDBDriverFeatures,
    DuckDBPoolParams,
    DuckDBSyncConnectionContext,
    DuckDBSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.duckdb.core import build_connection_config, build_statement_config
from vertebra.extensions.sqlspec.adapters.duckdb.driver import DuckDBAsyncDriver, DuckDBSyncDriver
from vertebra.typing import ImproperConfigurationError

__all__ = ("DuckDBAsyncConfig", "DuckDBSyncConfig")


class _DuckDBConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O DuckDB configuration, replica validation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_duckdb"
    dialect: ClassVar[str] = "duckdb"
    _config_cls: ClassVar[type[DuckDBConfig]] = DuckDBConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.events",
        "DuckDBEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.litestar",
        "DuckDBLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "DuckDBConnectionParams": DuckDBConnectionParams,
        "DuckDBDriverFeatures": DuckDBDriverFeatures,
        "DuckDBPoolParams": DuckDBPoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"min_size", "max_size", "pool_recycle", "share_pool"})
    _DUCKDB_URL_KEYS: ClassVar[tuple[str, ...]] = ("url", "dsn")
    _REMOTE_PREFIXES: ClassVar[tuple[str, ...]] = ("md:", "motherduck:", "s3://", "gcs://", "http://", "https://")

    if TYPE_CHECKING:
        driver_config: DuckDBConfig
        _baseline_databases: dict[int, tuple[frozenset[str], str]]
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: DuckDBConfig | DuckDBConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: DuckDBConnectionParams | DuckDBPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: DuckDBDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize DuckDB SQLSpec configuration preserving isolated `:memory:<name>` DBs."""
        resolved_cfg, resolved_broker, resolved_share_pool, normalized_conn, features, resolved_stmt_cfg = (
            self._prepare_setup(
                config,
                share_pool=share_pool,
                broker=broker,
                connection_config=connection_config,
                driver_features=driver_features,
                statement_config=statement_config,
                reset_session_on_release=reset_session_on_release,
                kwargs=kwargs,
            )
        )
        self._baseline_databases = {}
        self._initialized_conns = InitializedConnections()
        self._user_connection_hook = features.pop("on_connection_create", None)
        cast("Any", super()).__init__(
            resolved_cfg,
            bind_key=bind_key,
            broker=resolved_broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=resolved_stmt_cfg,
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
        """Clone this DuckDB configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        driver_cfg = self.driver_config
        merged_conn: dict[str, Any] = {
            "database": driver_cfg.resolved_path(),
            "path": str(driver_cfg.path if driver_cfg.path != ":memory:" else driver_cfg.resolved_path()),
            "read_only": bool(driver_cfg.read_only),
            "memory_limit_mb": int(driver_cfg.memory_limit_mb),
            "threads": int(driver_cfg.threads),
            "parquet_metadata_cache": bool(driver_cfg.parquet_metadata_cache),
            "httpfs_connection_caching": bool(driver_cfg.httpfs_connection_caching),
            "enable_http_metadata_cache": bool(driver_cfg.enable_http_metadata_cache),
            "pool_min_size": int(driver_cfg.pool_min_size),
            "pool_max_size": int(driver_cfg.pool_max_size),
            "statement_cache_size": int(driver_cfg.statement_cache_size),
        }
        if driver_cfg.temp_directory is not None:
            merged_conn["temp_directory"] = driver_cfg.temp_directory
        if driver_cfg.config:
            merged_conn["config"] = dict(driver_cfg.config)
        if driver_cfg.extensions:
            merged_conn["extensions"] = driver_cfg.extensions
        if driver_cfg.secrets:
            merged_conn["secrets"] = driver_cfg.secrets
        if driver_cfg.init_statements:
            merged_conn["init_statements"] = driver_cfg.init_statements

        merged_conn.update(self.connection_config)
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            merged_conn.update(override_conn)

        conn_overrides = overrides.get("connection_config_overrides")
        extra_updates: dict[str, Any] = dict(conn_overrides) if isinstance(conn_overrides, Mapping) else {}
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self.driver_features:
                merged_features[key] = value
            else:
                extra_updates[key] = value

        if any(alias in extra_updates for alias in self._DUCKDB_URL_KEYS):
            for alias in (*self._DUCKDB_URL_KEYS, "database", "path", "db", "file", "memory_id"):
                merged_conn.pop(alias, None)
        elif any(key in extra_updates for key in ("database", "path", "db", "file", "memory_id")):
            for alias in self._DUCKDB_URL_KEYS:
                merged_conn.pop(alias, None)
            if "database" in extra_updates and "path" not in extra_updates:
                merged_conn["path"] = str(extra_updates["database"])
            elif "path" in extra_updates and "database" not in extra_updates:
                merged_conn["database"] = str(extra_updates["path"])

        merged_conn.update(extra_updates)
        is_replica = bool(overrides.get("is_replica", False))
        if is_replica:
            self._validate_replica_config(self.connection_config, merged_conn, primary_driver_cfg=driver_cfg)

        return cast(
            "Self",
            self._clone_derived_adapter(
                self,
                overrides,
                connection_config=merged_conn,
                driver_features=merged_features,
                is_replica=is_replica,
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return DuckDB adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _on_pool_close(self) -> None:
        """Clear tracked DuckDB connection initialization and baseline database state."""
        self._initialized_conns.clear()
        self._baseline_databases.clear()

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build DuckDB replica overrides rejecting invalid `:memory:` loops and preserving read-only access."""
        if isinstance(spec_input, bool):
            msg = "DuckDB replicas require a separate snapshot path or remote database"
            raise ImproperConfigurationError(msg)

        primary_cfg = getattr(self, "driver_config", None)
        if isinstance(spec_input, str):
            endpoint = spec_input.strip()
            if not endpoint:
                msg = "DuckDB replicas require a persistent snapshot or remote database"
                raise ImproperConfigurationError(msg)
            connection: dict[str, Any] = (
                {"url": endpoint, "read_only": True}
                if "://" in endpoint
                else {"database": endpoint, "path": endpoint, "read_only": True}
            )
            self._validate_replica_config(self.connection_config, connection, primary_driver_cfg=primary_cfg)
            return {"connection_config_overrides": connection}

        raw = dict(spec_input)
        if "connection_config_overrides" in raw or "driver_features_overrides" in raw:
            conn_overrides = dict(raw.get("connection_config_overrides", {}))
            merged_check = {**self.connection_config, **conn_overrides}
            if "read_only" not in conn_overrides and "read_only" not in raw:
                conn_overrides["read_only"] = True
                merged_check["read_only"] = True
                raw["connection_config_overrides"] = conn_overrides
            elif "read_only" in raw and "read_only" not in conn_overrides:
                conn_overrides["read_only"] = bool(raw["read_only"])
                merged_check["read_only"] = bool(raw["read_only"])
                raw["connection_config_overrides"] = conn_overrides
            self._validate_replica_config(self.connection_config, merged_check, primary_driver_cfg=primary_cfg)
            return raw

        meta: dict[str, Any] = {}
        conn_updates: dict[str, Any] = {}
        for key, value in raw.items():
            if key in self._DERIVE_META_KEYS:
                meta[key] = value
            else:
                conn_updates[key] = value
        if "read_only" not in conn_updates:
            conn_updates["read_only"] = True
        if "database" in conn_updates and "path" not in conn_updates:
            conn_updates["path"] = str(conn_updates["database"])
        elif "path" in conn_updates and "database" not in conn_updates:
            conn_updates["database"] = str(conn_updates["path"])

        merged_check = {**self.connection_config, **conn_updates}
        self._validate_replica_config(self.connection_config, merged_check, primary_driver_cfg=primary_cfg)
        meta["connection_config_overrides"] = conn_updates
        return meta

    @classmethod
    def _prepare_setup(
        cls,
        config: DuckDBConfig | DuckDBConnectionParams | str | None,
        *,
        share_pool: bool | None,
        broker: Any,
        connection_config: DuckDBConnectionParams | DuckDBPoolParams | Mapping[str, Any] | None,
        driver_features: DuckDBDriverFeatures | Mapping[str, Any] | None,
        statement_config: StatementConfig | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[DuckDBConfig, Any, bool, dict[str, Any], dict[str, Any], StatementConfig | None]:
        """Normalize DuckDB connection params, pool options, driver features, and statement config."""
        raw_conn: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            raw_conn.update(config)
        elif isinstance(config, str) and config.strip():
            stripped = config.strip()
            if "://" in stripped:
                raw_conn.setdefault("url", stripped)
            else:
                raw_conn.setdefault("database", stripped)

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
        if "pool_recycle" in raw_conn and "pool_recycle_seconds" not in build_conn:
            build_conn["pool_recycle_seconds"] = int(raw_conn["pool_recycle"])

        explicit_cfg = config if isinstance(config, DuckDBConfig) else None
        resolved_cfg, resolved_broker = cls._resolve_engine_config(
            explicit_cfg,
            build_fn=build_connection_config,
            share_pool=resolved_share_pool,
            broker=broker,
            connection_config=build_conn,
            driver_features=features,
            kwargs=build_overrides,
        )

        if (
            "database" not in raw_conn
            and "path" not in raw_conn
            and not any(k in raw_conn for k in cls._DUCKDB_URL_KEYS)
        ):
            resolved_target = resolved_cfg.resolved_path()
            raw_conn["database"] = resolved_target
            raw_conn["path"] = str(resolved_cfg.path if resolved_cfg.path != ":memory:" else resolved_target)
        elif "database" in raw_conn and "path" not in raw_conn:
            raw_conn["path"] = str(resolved_cfg.path)
        elif "path" in raw_conn and "database" not in raw_conn:
            raw_conn["database"] = str(resolved_cfg.database)

        if "read_only" not in raw_conn and resolved_cfg.read_only:
            raw_conn["read_only"] = True

        resolved_stmt_cfg = statement_config
        if resolved_stmt_cfg is None and callable(features.get("json_serializer")):
            resolved_stmt_cfg = build_statement_config(json_serializer=features["json_serializer"])

        return resolved_cfg, resolved_broker, resolved_share_pool, raw_conn, features, resolved_stmt_cfg

    @classmethod
    def _extract_target(cls, source: Mapping[str, Any]) -> str:
        """Resolve the effective DuckDB database target path or URI from a parameter mapping."""
        memory_id = source.get("memory_id")
        if isinstance(memory_id, str) and memory_id.strip():
            return f":memory:{memory_id.strip()}"
        for key in ("database", "db", "path", "file"):
            val = source.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        for alias in cls._DUCKDB_URL_KEYS:
            url_val = source.get(alias)
            if isinstance(url_val, str) and url_val.strip():
                raw = url_val.strip()
                if "://" in raw:
                    parsed = urlparse(raw)
                    if parsed.netloc == ":memory:" or (
                        not parsed.netloc and parsed.path in ("", "/", "/:memory:", ":memory:")
                    ):
                        return ":memory:"
                    if parsed.netloc:
                        return f"{parsed.netloc}{parsed.path}"
                    return parsed.path[1:] if parsed.path.startswith("//") else parsed.path.lstrip("/")
                return raw
        return ""

    @staticmethod
    def _is_in_memory_target(target: str) -> bool:
        """Return whether `target` names an in-memory DuckDB catalog."""
        cleaned = target.strip()
        return not cleaned or cleaned.startswith(":memory:") or cleaned == "memory"

    @classmethod
    def _validate_replica_config(
        cls,
        primary_config: Mapping[str, Any],
        replica_config: Mapping[str, Any],
        *,
        primary_driver_cfg: DuckDBConfig | None = None,
    ) -> None:
        """Reject in-memory replica loops and incompatible read-only access to the primary file."""
        target = cls._extract_target(replica_config)
        if cls._is_in_memory_target(target):
            msg = "DuckDB replicas require a persistent snapshot or remote database"
            raise ImproperConfigurationError(msg)

        primary_target = cls._extract_target(primary_config)
        if not primary_target and primary_driver_cfg is not None:
            primary_target = primary_driver_cfg.resolved_path()
        primary_read_only = bool(
            primary_config.get("read_only", primary_driver_cfg.read_only if primary_driver_cfg is not None else False)
        )
        if (
            target.startswith(cls._REMOTE_PREFIXES)
            or primary_target.startswith(cls._REMOTE_PREFIXES)
            or primary_read_only
        ):
            return
        if (
            not cls._is_in_memory_target(primary_target)
            and Path(target).expanduser().resolve() == Path(primary_target).expanduser().resolve()
        ):
            msg = "A DuckDB read replica cannot open the read-write primary file; use a separate snapshot"
            raise ImproperConfigurationError(msg)


class DuckDBSyncConfig(
    _DuckDBConfigMixin,
    SyncAdapterConfig[DuckDBConfig, SyncDuckDBDriver, SyncDuckDBDriver, DuckDBSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncDuckDBDriver`."""

    __slots__ = ("_baseline_databases", "_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncDuckDBDriver
    _driver_cls: ClassVar[type[SyncDuckDBDriver]] = SyncDuckDBDriver
    driver_type: ClassVar[type[DuckDBSyncDriver]] = DuckDBSyncDriver
    _connection_context_class: ClassVar[type[Any]] = DuckDBSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DuckDBSyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.adk",
        "DuckDBSyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.adk",
        "DuckDBSyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.adk",
        "DuckDBSyncADKArtifactStore",
        package="google-adk",
    )


class DuckDBAsyncConfig(
    _DuckDBConfigMixin,
    AsyncAdapterConfig[DuckDBConfig, AsyncDuckDBDriver, AsyncDuckDBDriver, DuckDBAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncDuckDBDriver`."""

    __slots__ = ("_baseline_databases", "_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncDuckDBDriver
    _driver_cls: ClassVar[type[AsyncDuckDBDriver]] = AsyncDuckDBDriver
    driver_type: ClassVar[type[DuckDBAsyncDriver]] = DuckDBAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = DuckDBAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DuckDBAsyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.adk",
        "DuckDBAsyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.adk",
        "DuckDBAsyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.adk",
        "DuckDBAsyncADKArtifactStore",
        package="google-adk",
    )
