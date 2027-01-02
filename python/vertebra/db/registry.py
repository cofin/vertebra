"""Multi-database driver registry and URL scheme resolver."""

import asyncio
import atexit
import contextlib
import inspect
import logging
import os
import secrets
import sys
import threading
import weakref
from collections.abc import Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast, overload
from urllib.parse import urlparse

from vertebra._vertebra import LeaseBroker
from vertebra.db.driver._common import BaseDatabaseConfig
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.db.adapters.bigquery.config import BigQueryConfig
    from vertebra.db.adapters.bigquery.driver import AsyncBigQueryDriver, SyncBigQueryDriver
    from vertebra.db.adapters.databricks.config import DatabricksConfig
    from vertebra.db.adapters.databricks.driver import AsyncDatabricksDriver, SyncDatabricksDriver
    from vertebra.db.adapters.datafusion.config import DataFusionConfig
    from vertebra.db.adapters.datafusion.driver import DataFusionEngine
    from vertebra.db.adapters.db2.config import DB2Config
    from vertebra.db.adapters.db2.driver import AsyncDB2Driver, SyncDB2Driver
    from vertebra.db.adapters.duckdb.config import DuckDBConfig
    from vertebra.db.adapters.duckdb.driver import AsyncDuckDBDriver, SyncDuckDBDriver
    from vertebra.db.adapters.mongodb.config import MongoDBConfig
    from vertebra.db.adapters.mongodb.driver import AsyncMongoDBDriver, SyncMongoDBDriver
    from vertebra.db.adapters.mssql.config import MSSQLConfig
    from vertebra.db.adapters.mssql.driver import AsyncMSSQLDriver, SyncMSSQLDriver
    from vertebra.db.adapters.mysql.config import MySQLConfig
    from vertebra.db.adapters.mysql.driver import AsyncMySQLDriver, SyncMySQLDriver
    from vertebra.db.adapters.oracle.config import OracleConfig
    from vertebra.db.adapters.oracle.driver import AsyncOracleDriver, SyncOracleDriver
    from vertebra.db.adapters.postgres.config import PostgreSQLConfig
    from vertebra.db.adapters.postgres.driver import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
    from vertebra.db.adapters.redis.config import RedisConfig
    from vertebra.db.adapters.redis.driver import AsyncRedisDriver, SyncRedisDriver
    from vertebra.db.adapters.snowflake.config import SnowflakeConfig
    from vertebra.db.adapters.snowflake.driver import AsyncSnowflakeDriver, SyncSnowflakeDriver
    from vertebra.db.adapters.spanner.config import SpannerConfig
    from vertebra.db.adapters.spanner.driver import AsyncSpannerDriver, SyncSpannerDriver
    from vertebra.db.adapters.sqlite.config import SQLiteConfig
    from vertebra.db.adapters.sqlite.driver import AsyncSQLiteDriver, SyncSQLiteDriver
    from vertebra.db.adapters.sybase.config import SybaseConfig
    from vertebra.db.adapters.sybase.driver import AsyncSybaseDriver, SyncSybaseDriver
    from vertebra.db.adapters.valkey.config import ValkeyConfig
    from vertebra.db.adapters.valkey.driver import AsyncValkeyDriver, SyncValkeyDriver
    from vertebra.db.cloud.gcp import (
        AlloyDBConfig,
        AsyncAlloyDBDialer,
        AsyncCloudSQLDialer,
        CloudSQLConfig,
        SyncAlloyDBDialer,
        SyncCloudSQLDialer,
    )

    REGISTERED_CONFIG_TYPES: tuple[type["AnyDatabaseConfig"], ...]

__all__ = (
    "BROKER_NAME_ENV",
    "REGISTERED_CONFIG_TYPES",
    "SCHEME_REGISTRY",
    "AnyDatabaseConfig",
    "AnyDatabaseDriver",
    "AnySyncDatabaseDriver",
    "DatabaseRegistry",
    "provide_driver",
)

type AnyDatabaseConfig = (
    PostgreSQLConfig
    | MySQLConfig
    | SQLiteConfig
    | OracleConfig
    | MSSQLConfig
    | SybaseConfig
    | DuckDBConfig
    | BigQueryConfig
    | DatabricksConfig
    | SnowflakeConfig
    | MongoDBConfig
    | DB2Config
    | SpannerConfig
    | RedisConfig
    | ValkeyConfig
    | DataFusionConfig
    | CloudSQLConfig
    | AlloyDBConfig
)

type AnyDatabaseDriver = (
    AsyncPostgreSQLDriver
    | AsyncMySQLDriver
    | AsyncSQLiteDriver
    | AsyncOracleDriver
    | AsyncMSSQLDriver
    | AsyncSybaseDriver
    | AsyncDuckDBDriver
    | AsyncBigQueryDriver
    | AsyncDatabricksDriver
    | AsyncSnowflakeDriver
    | AsyncMongoDBDriver
    | AsyncDB2Driver
    | AsyncSpannerDriver
    | AsyncRedisDriver
    | AsyncValkeyDriver
    | DataFusionEngine
    | AsyncCloudSQLDialer
    | AsyncAlloyDBDialer
)

type AnySyncDatabaseDriver = (
    SyncPostgreSQLDriver
    | SyncMySQLDriver
    | SyncSQLiteDriver
    | SyncOracleDriver
    | SyncMSSQLDriver
    | SyncSybaseDriver
    | SyncDuckDBDriver
    | SyncBigQueryDriver
    | SyncDatabricksDriver
    | SyncSnowflakeDriver
    | SyncMongoDBDriver
    | SyncDB2Driver
    | SyncSpannerDriver
    | SyncRedisDriver
    | SyncValkeyDriver
    | DataFusionEngine
    | SyncCloudSQLDialer
    | SyncAlloyDBDialer
)

_CONFIG_TARGETS: Final[tuple[tuple[str, str], ...]] = (
    ("vertebra.db.adapters.postgres.config", "PostgreSQLConfig"),
    ("vertebra.db.adapters.mysql.config", "MySQLConfig"),
    ("vertebra.db.adapters.sqlite.config", "SQLiteConfig"),
    ("vertebra.db.adapters.oracle.config", "OracleConfig"),
    ("vertebra.db.adapters.mssql.config", "MSSQLConfig"),
    ("vertebra.db.adapters.sybase.config", "SybaseConfig"),
    ("vertebra.db.adapters.duckdb.config", "DuckDBConfig"),
    ("vertebra.db.adapters.bigquery.config", "BigQueryConfig"),
    ("vertebra.db.adapters.databricks.config", "DatabricksConfig"),
    ("vertebra.db.adapters.snowflake.config", "SnowflakeConfig"),
    ("vertebra.db.adapters.mongodb.config", "MongoDBConfig"),
    ("vertebra.db.adapters.db2.config", "DB2Config"),
    ("vertebra.db.adapters.spanner.config", "SpannerConfig"),
    ("vertebra.db.adapters.redis.config", "RedisConfig"),
    ("vertebra.db.adapters.valkey.config", "ValkeyConfig"),
    ("vertebra.db.adapters.datafusion.config", "DataFusionConfig"),
    ("vertebra.db.cloud.gcp", "CloudSQLConfig"),
    ("vertebra.db.cloud.gcp", "AlloyDBConfig"),
)

_SCHEME_TARGETS: Final[dict[str, tuple[str, str]]] = {
    "alloydb": ("vertebra.db.cloud.gcp", "AlloyDBConfig"),
    "bigquery": ("vertebra.db.adapters.bigquery.config", "BigQueryConfig"),
    "bq": ("vertebra.db.adapters.bigquery.config", "BigQueryConfig"),
    "cloudsql": ("vertebra.db.cloud.gcp", "CloudSQLConfig"),
    "databricks": ("vertebra.db.adapters.databricks.config", "DatabricksConfig"),
    "datafusion": ("vertebra.db.adapters.datafusion.config", "DataFusionConfig"),
    "db2": ("vertebra.db.adapters.db2.config", "DB2Config"),
    "db2s": ("vertebra.db.adapters.db2.config", "DB2Config"),
    "duckdb": ("vertebra.db.adapters.duckdb.config", "DuckDBConfig"),
    "mariadb": ("vertebra.db.adapters.mysql.config", "MySQLConfig"),
    "mongodb": ("vertebra.db.adapters.mongodb.config", "MongoDBConfig"),
    "mongodb+srv": ("vertebra.db.adapters.mongodb.config", "MongoDBConfig"),
    "mssql": ("vertebra.db.adapters.mssql.config", "MSSQLConfig"),
    "mysql": ("vertebra.db.adapters.mysql.config", "MySQLConfig"),
    "mysql+pymysql": ("vertebra.db.adapters.mysql.config", "MySQLConfig"),
    "mysql+vertebra": ("vertebra.db.adapters.mysql.config", "MySQLConfig"),
    "mysql+vertebra_async": ("vertebra.db.adapters.mysql.config", "MySQLConfig"),
    "oracle": ("vertebra.db.adapters.oracle.config", "OracleConfig"),
    "postgres": ("vertebra.db.adapters.postgres.config", "PostgreSQLConfig"),
    "postgresql": ("vertebra.db.adapters.postgres.config", "PostgreSQLConfig"),
    "redis": ("vertebra.db.adapters.redis.config", "RedisConfig"),
    "rediss": ("vertebra.db.adapters.redis.config", "RedisConfig"),
    "snowflake": ("vertebra.db.adapters.snowflake.config", "SnowflakeConfig"),
    "spangres": ("vertebra.db.adapters.spanner.config", "SpannerConfig"),
    "spanner": ("vertebra.db.adapters.spanner.config", "SpannerConfig"),
    "spanner+googlesql": ("vertebra.db.adapters.spanner.config", "SpannerConfig"),
    "spanner+spangres": ("vertebra.db.adapters.spanner.config", "SpannerConfig"),
    "sqlite": ("vertebra.db.adapters.sqlite.config", "SQLiteConfig"),
    "sqlserver": ("vertebra.db.adapters.mssql.config", "MSSQLConfig"),
    "sybase": ("vertebra.db.adapters.sybase.config", "SybaseConfig"),
    "sybases": ("vertebra.db.adapters.sybase.config", "SybaseConfig"),
    "valkey": ("vertebra.db.adapters.valkey.config", "ValkeyConfig"),
    "valkeys": ("vertebra.db.adapters.valkey.config", "ValkeyConfig"),
}


class _LazySchemeRegistry(Mapping[str, type["AnyDatabaseConfig"]]):
    """Mapping resolving database URL schemes to adapter config classes on demand."""

    __slots__ = ("_cache", "_targets")

    def __init__(self, targets: Mapping[str, tuple[str, str]]) -> None:
        self._targets = targets
        self._cache: dict[str, type[AnyDatabaseConfig]] = {}

    def __getitem__(self, key: str) -> type["AnyDatabaseConfig"]:
        cached = self._cache.get(key)
        if cached is not None:
            return cached
        target = self._targets[key]
        cfg_cls = cast("type[AnyDatabaseConfig]", getattr(ensure_module(target[0]), target[1]))
        self._cache[key] = cfg_cls
        return cfg_cls

    def __iter__(self) -> Iterator[str]:
        return iter(self._targets)

    def __len__(self) -> int:
        return len(self._targets)

    def __contains__(self, key: object) -> bool:
        return key in self._targets


SCHEME_REGISTRY: Mapping[str, type[AnyDatabaseConfig]] = _LazySchemeRegistry(_SCHEME_TARGETS)
_REGISTERED_CONFIG_TYPES_CACHE: tuple[type[AnyDatabaseConfig], ...] | None = None
_REGISTRY_EXPORT_LOCK = threading.Lock()


BROKER_NAME_ENV: Final = "VERTEBRA_BROKER_SHM_NAME"
"""Environment variable naming the shared-memory broker segment a process tree shares."""


class _RegistryPoolRoute:
    """Primary and read-replica routing state for a registered database pool."""

    __slots__ = ("cursor", "primary_alias", "primary_config", "replica_aliases", "replica_configs", "replica_order")

    def __init__(
        self,
        primary_alias: str,
        primary_config: AnyDatabaseConfig | BaseDatabaseConfig,
        replica_aliases: dict[str, str],
        replica_configs: dict[str, AnyDatabaseConfig | BaseDatabaseConfig],
        replica_order: tuple[str, ...],
    ) -> None:
        self.primary_alias = primary_alias
        self.primary_config = primary_config
        self.replica_aliases = replica_aliases
        self.replica_configs = replica_configs
        self.replica_order = replica_order
        self.cursor = 0


class DatabaseRegistry:
    """Named registry of configured database, cache, analytics, and cloud dialer instances."""

    __slots__ = (
        "_broker",
        "_broker_host",
        "_configs",
        "_drivers",
        "_key_locks",
        "_lock",
        "_loop_key_locks",
        "_pool_routes",
        "_shared_async_drivers",
        "_shared_async_drivers_no_loop",
        "_shared_dialers",
        "_shared_sync_drivers",
        "_sync_drivers",
    )

    _DEFAULT_REGISTRY: "ClassVar[DatabaseRegistry | None]" = None
    _DEFAULT_BROKER: ClassVar[Any] = None
    _CLASS_LOCK: ClassVar[threading.RLock] = threading.RLock()

    def __init__(self, *, broker: Any = None, broker_host: Any = None) -> None:
        resolved_host = broker_host
        resolved_broker = broker
        if (
            resolved_broker is not None
            and resolved_host is None
            and hasattr(resolved_broker, "open_multi_url_pool")
            and hasattr(resolved_broker, "transport")
        ):
            resolved_host = resolved_broker
            resolved_broker = resolved_broker.transport
        elif resolved_broker is None and resolved_host is not None and hasattr(resolved_host, "transport"):
            resolved_broker = resolved_host.transport
        self._configs: dict[str, AnyDatabaseConfig | BaseDatabaseConfig] = {}
        self._drivers: dict[str, AnyDatabaseDriver] = {}
        self._sync_drivers: dict[str, AnySyncDatabaseDriver] = {}
        self._pool_routes: dict[str, _RegistryPoolRoute] = {}
        self._shared_sync_drivers: dict[tuple[Any, ...], AnySyncDatabaseDriver] = {}
        self._shared_async_drivers: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop,
            dict[tuple[Any, ...], AnyDatabaseDriver],
        ] = weakref.WeakKeyDictionary()
        self._shared_async_drivers_no_loop: dict[tuple[Any, ...], AnyDatabaseDriver] = {}
        self._shared_dialers: dict[
            tuple[Any, ...],
            SyncCloudSQLDialer | AsyncCloudSQLDialer | SyncAlloyDBDialer | AsyncAlloyDBDialer,
        ] = {}
        self._key_locks: dict[tuple[Any, ...], threading.Lock] = {}
        self._loop_key_locks: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop,
            dict[tuple[Any, ...], threading.Lock],
        ] = weakref.WeakKeyDictionary()
        self._broker = resolved_broker
        self._broker_host = resolved_host
        self._lock = threading.RLock()

    @property
    def broker(self) -> Any:
        """Return the broker transport or native LeaseBroker attached to this registry."""
        return self._broker

    @property
    def broker_host(self) -> Any:
        """Return the optional BrokerHost attached to this registry."""
        return self._broker_host

    @property
    def names(self) -> tuple[str, ...]:
        """Return registered database aliases."""
        with self._lock:
            return tuple(self._configs.keys())

    @classmethod
    def default_broker(cls, *, pool_size: int = 32, max_overflow: int = 16) -> Any:
        """Return the process-wide shared-memory LeaseBroker.

        Processes started by ``vtb run``, and processes that share ``VERTEBRA_BROKER_SHM_NAME``
        (which a standalone script exports to the processes it starts), draw on one connection
        budget. ``_resolve_default_broker`` documents the order.
        """
        broker = cls._DEFAULT_BROKER
        if broker is None:
            with cls._CLASS_LOCK:
                if cls._DEFAULT_BROKER is None:
                    cls._DEFAULT_BROKER = cls._resolve_default_broker(pool_size, max_overflow)
                broker = cls._DEFAULT_BROKER
        return broker

    @classmethod
    def default(cls) -> "DatabaseRegistry":
        """Return the process-wide default DatabaseRegistry sharing pools across frameworks."""
        reg = cls._DEFAULT_REGISTRY
        if reg is None:
            with cls._CLASS_LOCK:
                if cls._DEFAULT_REGISTRY is None:
                    cls._DEFAULT_REGISTRY = cls(broker=cls.default_broker())
                reg = cls._DEFAULT_REGISTRY
        return reg

    @classmethod
    def pool_fingerprint(cls, config_or_url: AnyDatabaseConfig | BaseDatabaseConfig | str) -> tuple[Any, ...] | None:
        """Compute a canonical endpoint fingerprint for cross-framework native pool sharing."""
        config = cls.parse_url(config_or_url) if isinstance(config_or_url, str) else config_or_url
        return config.pool_key()

    @classmethod
    def parse_url(cls, url: str, **overrides: Any) -> AnyDatabaseConfig:
        """Parse a database, cache, analytics, or dialer URL into its typed configuration struct."""
        raw_scheme, sep, rest = url.partition("://")
        scheme = (raw_scheme if sep else urlparse(url).scheme).lower()
        base_scheme = scheme
        if "+" in scheme:
            prefix, _, driver_tag = scheme.rpartition("+")
            if driver_tag == "vertebra":
                base_scheme = prefix
            elif driver_tag == "vertebra_async":
                base_scheme = prefix
                if sep:
                    url = f"{prefix}+vertebra://{rest}"
        config_cls = (
            SCHEME_REGISTRY.get(scheme)
            or SCHEME_REGISTRY.get(base_scheme)
            or SCHEME_REGISTRY.get(base_scheme.split("+", 1)[0])
        )
        if config_cls is None:
            msg = f"Unsupported database URL scheme: {scheme!r}"
            raise ValueError(msg)
        return config_cls.from_url(url, **overrides)

    def register(
        self,
        name: str,
        config_or_url: AnyDatabaseConfig | BaseDatabaseConfig | str,
    ) -> AnyDatabaseConfig | BaseDatabaseConfig:
        """Register a database alias from a typed config or URL."""
        config = self.parse_url(config_or_url) if isinstance(config_or_url, str) else config_or_url
        with self._lock:
            previous_route = self._pool_routes.pop(name, None)
            if previous_route is not None:
                for alias in previous_route.replica_aliases.values():
                    self._configs.pop(alias, None)
                    self._drivers.pop(alias, None)
                    self._sync_drivers.pop(alias, None)
            self._configs[name] = config
            self._drivers.pop(name, None)
            self._sync_drivers.pop(name, None)
        return config

    def register_pool(
        self,
        name: str,
        primary: AnyDatabaseConfig | BaseDatabaseConfig | str,
        *,
        replicas: Mapping[str, AnyDatabaseConfig | BaseDatabaseConfig | str]
        | Sequence[AnyDatabaseConfig | BaseDatabaseConfig | str] = (),
    ) -> None:
        """Register a primary database pool and optional named read replicas under ``name``."""
        if not name:
            raise ValueError("Pool name must not be empty")
        primary_cfg = self.parse_url(primary) if isinstance(primary, str) else primary
        primary_url = _config_url_hint(primary, primary_cfg)

        if isinstance(replicas, Mapping):
            raw_replicas = [(str(rname), target) for rname, target in replicas.items()]
        elif isinstance(replicas, str):
            raw_replicas = [("0", replicas)]
        else:
            raw_replicas = [(str(idx), target) for idx, target in enumerate(replicas)]

        replica_aliases: dict[str, str] = {}
        replica_configs: dict[str, AnyDatabaseConfig | BaseDatabaseConfig] = {}
        replica_urls: dict[str, str] = {}
        replica_order: list[str] = []
        for replica_name, target in raw_replicas:
            if not replica_name:
                raise ValueError("Replica name must not be empty")
            if replica_name in replica_aliases:
                raise ValueError(f"Duplicate replica name {replica_name!r} for pool {name!r}")
            rcfg = self.parse_url(target) if isinstance(target, str) else target
            alias = f"{name}:replica:{replica_name}"
            replica_aliases[replica_name] = alias
            replica_configs[replica_name] = rcfg
            replica_urls[replica_name] = _config_url_hint(target, rcfg)
            replica_order.append(replica_name)

        with self._lock:
            previous_route = self._pool_routes.pop(name, None)
            if previous_route is not None:
                for old_alias in previous_route.replica_aliases.values():
                    self._configs.pop(old_alias, None)
                    self._drivers.pop(old_alias, None)
                    self._sync_drivers.pop(old_alias, None)
            self._configs[name] = primary_cfg
            self._drivers.pop(name, None)
            self._sync_drivers.pop(name, None)
            for replica_name in replica_order:
                alias = replica_aliases[replica_name]
                self._configs[alias] = replica_configs[replica_name]
                self._drivers.pop(alias, None)
                self._sync_drivers.pop(alias, None)
            self._pool_routes[name] = _RegistryPoolRoute(
                primary_alias=name,
                primary_config=primary_cfg,
                replica_aliases=replica_aliases,
                replica_configs=replica_configs,
                replica_order=tuple(replica_order),
            )
            broker = self._broker

        register_routes = getattr(broker, "register_pool_routes", None)
        if callable(register_routes):
            register_routes(name, primary_url=primary_url, replica_urls=replica_urls)

    def resolve_pool_route(
        self,
        name: str = "default",
        *,
        role: Literal["primary", "read"] = "primary",
        replica_name: str | None = None,
    ) -> str:
        """Resolve the target alias for ``name`` given ``role`` and optional ``replica_name``."""
        raw_role: object = role
        if raw_role not in ("primary", "read"):
            msg = f"Unsupported pool role: {role!r}"
            raise ValueError(msg)
        with self._lock:
            route = self._pool_routes.get(name)
            if route is None and name not in self._configs:
                msg = f"Database alias {name!r} is not registered"
                raise KeyError(msg)
            broker = self._broker
            resolve_bind_key = getattr(broker, "resolve_route_bind_key", None)
            if replica_name is not None:
                if route is None or replica_name not in route.replica_aliases:
                    msg = f"Unknown replica {replica_name!r} for pool {name!r}"
                    raise KeyError(msg)
                if callable(resolve_bind_key):
                    return str(resolve_bind_key(name, role=role, replica_name=replica_name))
                return route.replica_aliases[replica_name]
            if role == "primary":
                if callable(resolve_bind_key) and route is not None:
                    return str(resolve_bind_key(name, role="primary"))
                return name
            if route is not None and route.replica_order:
                if callable(resolve_bind_key):
                    return str(resolve_bind_key(name, role="read"))
                selected = route.replica_order[route.cursor % len(route.replica_order)]
                route.cursor += 1
                return route.replica_aliases[selected]
            if callable(resolve_bind_key) and route is not None:
                return str(resolve_bind_key(name, role="read"))
            return name

    def get_config(self, name: str = "default") -> AnyDatabaseConfig | BaseDatabaseConfig:
        """Retrieve a registered configuration by alias."""
        with self._lock:
            if name not in self._configs:
                msg = f"Database alias {name!r} is not registered"
                raise KeyError(msg)
            return self._configs[name]

    def get_driver(
        self,
        name: str = "default",
        *,
        role: Literal["primary", "read"] = "primary",
        replica_name: str | None = None,
    ) -> AnyDatabaseDriver:
        """Lazily instantiate and return the asynchronous driver for the given alias or pool route."""
        with self._lock:
            target = (
                name
                if role == "primary" and replica_name is None
                else self.resolve_pool_route(name, role=role, replica_name=replica_name)
            )
            cached = self._drivers.get(target)
            if cached is not None:
                return cached
            config = self.get_config(target)
        return self._get_or_create_shared(
            self._drivers,
            target,
            ("alias_async", target),
            lambda: self._build_async_driver(config),
        )

    def get_sync_driver(
        self,
        name: str = "default",
        *,
        role: Literal["primary", "read"] = "primary",
        replica_name: str | None = None,
    ) -> AnySyncDatabaseDriver:
        """Lazily instantiate and return the synchronous driver for the given alias or pool route."""
        with self._lock:
            target = (
                name
                if role == "primary" and replica_name is None
                else self.resolve_pool_route(name, role=role, replica_name=replica_name)
            )
            cached = self._sync_drivers.get(target)
            if cached is not None:
                return cached
            config = self.get_config(target)
        return self._get_or_create_shared(
            self._sync_drivers,
            target,
            ("alias_sync", target),
            lambda: self._build_sync_driver(config),
        )

    async def aclose(self) -> None:
        """Snapshot and clear cached alias, shared, and dialer entries plus key locks, then close outside the lock."""
        with self._lock:
            drivers: list[Any] = [
                *self._drivers.values(),
                *self._sync_drivers.values(),
                *self._shared_sync_drivers.values(),
                *self._shared_async_drivers_no_loop.values(),
                *self._shared_dialers.values(),
            ]
            for loop_cache in self._shared_async_drivers.values():
                drivers.extend(loop_cache.values())
            self._drivers.clear()
            self._sync_drivers.clear()
            self._shared_sync_drivers.clear()
            self._shared_async_drivers.clear()
            self._shared_async_drivers_no_loop.clear()
            self._shared_dialers.clear()
            self._key_locks.clear()
            self._loop_key_locks.clear()
        closed_ids: set[int] = set()
        first_error: Exception | None = None
        for driver in drivers:
            driver_id = id(driver)
            if driver_id in closed_ids:
                continue
            closed_ids.add(driver_id)
            close_fn = getattr(driver, "aclose", None) or getattr(driver, "close", None)
            if callable(close_fn):
                try:
                    result = close_fn()
                    if inspect.isawaitable(result):
                        await result
                except Exception as exc:
                    _logger.debug("Registry driver close raised exception", exc_info=True)
                    if first_error is None:
                        first_error = exc
        if first_error is not None:
            raise first_error

    @overload
    def get_dialer(
        self,
        config: "CloudSQLConfig | AlloyDBConfig",
        *,
        sync: Literal[False] = False,
    ) -> "AsyncCloudSQLDialer | AsyncAlloyDBDialer": ...

    @overload
    def get_dialer(
        self,
        config: "CloudSQLConfig | AlloyDBConfig",
        *,
        sync: Literal[True],
    ) -> "SyncCloudSQLDialer | SyncAlloyDBDialer": ...

    def get_dialer(
        self,
        config: "CloudSQLConfig | AlloyDBConfig",
        *,
        sync: bool = False,
    ) -> "SyncCloudSQLDialer | AsyncCloudSQLDialer | SyncAlloyDBDialer | AsyncAlloyDBDialer":
        """Return a cached Cloud SQL or AlloyDB dialer for `config` and `sync` mode."""
        retry_tuple = (
            config.connector_retry_count,
            float(config.connector_retry_delay),
            float(config.connector_retry_max_delay),
        )
        key: tuple[Any, ...] = (*config.pool_key(), bool(sync), retry_tuple)

        def _build() -> "SyncCloudSQLDialer | AsyncCloudSQLDialer | SyncAlloyDBDialer | AsyncAlloyDBDialer":
            gcp_mod = sys.modules.get("vertebra.db.cloud.gcp") or ensure_module("vertebra.db.cloud.gcp")
            if isinstance(config, gcp_mod.CloudSQLConfig):
                dialer = gcp_mod.SyncCloudSQLDialer(config) if sync else gcp_mod.AsyncCloudSQLDialer(config)
            else:
                dialer = gcp_mod.SyncAlloyDBDialer(config) if sync else gcp_mod.AsyncAlloyDBDialer(config)
            return cast(
                "SyncCloudSQLDialer | AsyncCloudSQLDialer | SyncAlloyDBDialer | AsyncAlloyDBDialer",
                dialer,
            )

        return self._get_or_create_shared(
            self._shared_dialers,
            key,
            ("dialer", *key),
            _build,
        )

    def get_shared_driver(self, config_or_url: AnyDatabaseConfig | BaseDatabaseConfig | str) -> AnyDatabaseDriver:
        """Return a loop-sharded shared asynchronous driver keyed by canonical endpoint fingerprint."""
        config = self.parse_url(config_or_url) if isinstance(config_or_url, str) else config_or_url
        if _is_gcp_dialer_config(config):
            return self.get_dialer(cast("CloudSQLConfig | AlloyDBConfig", config), sync=False)
        base_key = config.pool_key()
        if base_key is None:
            return self._build_async_driver(config)
        loop: asyncio.AbstractEventLoop | None = None
        with contextlib.suppress(RuntimeError):
            loop = asyncio.get_running_loop()
        if loop is None:
            return self._get_or_create_shared(
                self._shared_async_drivers_no_loop,
                base_key,
                ("async_no_loop", *base_key),
                lambda: self._build_async_driver(config),
                is_alive=self._is_driver_open,
            )
        with self._lock:
            loop_cache = self._shared_async_drivers.get(loop)
            if loop_cache is None:
                loop_cache = {}
                self._shared_async_drivers[loop] = loop_cache
            loop_locks = self._loop_key_locks.get(loop)
            if loop_locks is None:
                loop_locks = {}
                self._loop_key_locks[loop] = loop_locks
        return self._get_or_create_shared(
            loop_cache,
            base_key,
            base_key,
            lambda: self._build_async_driver(config),
            is_alive=self._is_driver_open,
            key_locks=loop_locks,
        )

    def get_shared_sync_driver(
        self,
        config_or_url: AnyDatabaseConfig | BaseDatabaseConfig | str,
    ) -> AnySyncDatabaseDriver:
        """Return a shared synchronous driver keyed by canonical endpoint fingerprint."""
        config = self.parse_url(config_or_url) if isinstance(config_or_url, str) else config_or_url
        if _is_gcp_dialer_config(config):
            return self.get_dialer(cast("CloudSQLConfig | AlloyDBConfig", config), sync=True)
        key = config.pool_key()
        if key is None:
            return self._build_sync_driver(config)
        return self._get_or_create_shared(
            self._shared_sync_drivers,
            key,
            ("sync", *key),
            lambda: self._build_sync_driver(config),
            is_alive=self._is_driver_open,
        )

    @staticmethod
    def _is_driver_open(driver: Any) -> bool:
        """Return True when a cached driver has not been marked closed."""
        return not getattr(driver, "_closed", False) and not getattr(driver, "closed", False)

    def _get_or_create_shared[K, T](
        self,
        cache: dict[K, T],
        key: K,
        lock_key: tuple[Any, ...],
        builder: "Callable[[], T]",
        *,
        is_alive: "Callable[[T], bool] | None" = None,
        key_locks: dict[tuple[Any, ...], threading.Lock] | None = None,
    ) -> T:
        """Lookup or construct a shared registry entry under a per-key lock without blocking warm reads."""
        locks = self._key_locks if key_locks is None else key_locks
        with self._lock:
            cached = cache.get(key)
            if cached is not None and (is_alive is None or is_alive(cached)):
                return cached
            key_lock = locks.setdefault(lock_key, threading.Lock())
        with key_lock:
            with self._lock:
                cached = cache.get(key)
                if cached is not None and (is_alive is None or is_alive(cached)):
                    return cached
            created = builder()
            with self._lock:
                cache[key] = created
            return created

    def _build_async_driver(self, config: object) -> AnyDatabaseDriver:
        if _is_gcp_dialer_config(config):
            return self.get_dialer(cast("CloudSQLConfig | AlloyDBConfig", config), sync=False)
        if isinstance(config, BaseDatabaseConfig):
            return cast("AnyDatabaseDriver", config.build_async_driver(self))
        msg = f"Unsupported config type: {type(config)!r}"
        raise TypeError(msg)

    def _build_sync_driver(self, config: object) -> AnySyncDatabaseDriver:
        if _is_gcp_dialer_config(config):
            return self.get_dialer(cast("CloudSQLConfig | AlloyDBConfig", config), sync=True)
        if isinstance(config, BaseDatabaseConfig):
            return cast("AnySyncDatabaseDriver", config.build_sync_driver(self))
        msg = f"Unsupported config type: {type(config)!r}"
        raise TypeError(msg)

    @staticmethod
    def _resolve_default_broker(pool_size: int, max_overflow: int) -> LeaseBroker:
        """Return the broker this process shares pools through.

        Under ``vtb run`` the supervisor's segment arrives as ``VERTEBRA_BROKER_SHM_FD``. Otherwise a
        process attaches to the segment named by ``VERTEBRA_BROKER_SHM_NAME``, creating it when absent,
        so every process that inherits or sets the name shares one connection budget. A process with
        neither creates a segment named ``/vtb-pool-<pid>-<random>``, exports its name for the
        processes it starts, and unlinks it at exit. Platforms without named shared memory keep an
        in-process broker.

        ``VERTEBRA_BROKER_POOL_SIZE`` and ``VERTEBRA_BROKER_MAX_OVERFLOW`` override the sizes, as they
        do for ``vtb run`` workers.

        Args:
            pool_size: Primary lease slots for a segment this process creates.
            max_overflow: Burst lease slots for a segment this process creates.

        Returns:
            The process-wide broker.
        """
        inherited = LeaseBroker.from_env()
        if inherited is not None:
            return inherited
        pool_size = int(os.environ.get("VERTEBRA_BROKER_POOL_SIZE", pool_size))
        max_overflow = int(os.environ.get("VERTEBRA_BROKER_MAX_OVERFLOW", max_overflow))
        name = os.environ.get(BROKER_NAME_ENV)
        if name:
            try:
                return LeaseBroker.open_named(name)
            except _BROKER_ATTACH_ERRORS:
                try:
                    broker, _ = LeaseBroker.open_or_create_named(name, pool_size, max_overflow)
                except _BROKER_ATTACH_ERRORS as exc:
                    _logger.warning("shared-memory broker %s unavailable, pools stay per process: %s", name, exc)
                    return LeaseBroker(pool_size=pool_size, max_overflow=max_overflow)
                return broker
        name = f"/vtb-pool-{os.getpid()}-{secrets.token_hex(3)}"
        try:
            broker, _ = LeaseBroker.open_or_create_named(name, pool_size, max_overflow)
        except _BROKER_ATTACH_ERRORS as exc:
            _logger.warning("shared-memory broker %s unavailable, pools stay per process: %s", name, exc)
            return LeaseBroker(pool_size=pool_size, max_overflow=max_overflow)
        os.environ[BROKER_NAME_ENV] = name
        atexit.register(DatabaseRegistry._unlink_owned_broker, broker, os.getpid())
        return broker

    @staticmethod
    def _unlink_owned_broker(broker: LeaseBroker, owner_pid: int) -> None:
        """Unlink the named broker segment at exit, only in the process that created it."""
        if os.getpid() == owner_pid:
            broker.unlink()


@overload
def provide_driver(
    name_or_config: str | BaseDatabaseConfig = "default",
    *,
    sync: Literal[False] = False,
    registry: DatabaseRegistry | None = None,
) -> Any: ...


@overload
def provide_driver(
    name_or_config: str | BaseDatabaseConfig = "default",
    *,
    sync: Literal[True],
    registry: DatabaseRegistry | None = None,
) -> Any: ...


def provide_driver(
    name_or_config: object = "default",
    *,
    sync: bool = False,
    registry: DatabaseRegistry | None = None,
) -> Any:
    """Resolve a database, cache, or analytics driver from `DatabaseRegistry` for framework DI."""
    if _is_gcp_dialer_config(name_or_config):
        msg = (
            "CloudSQLConfig and AlloyDBConfig are transport dialers, not database drivers; "
            "use DatabaseRegistry.get_dialer() or attach cloud_sql_instance/alloydb_instance_uri to a database config"
        )
        raise TypeError(msg)
    reg = registry if registry is not None else DatabaseRegistry.default()
    if isinstance(name_or_config, str):
        if "://" not in name_or_config:
            cfg = reg.get_config(name_or_config)
            if _is_gcp_dialer_config(cfg):
                msg = (
                    f"Registered alias {name_or_config!r} points to a transport dialer; "
                    "use DatabaseRegistry.get_dialer() or register a database config"
                )
                raise TypeError(msg)
            return reg.get_sync_driver(name_or_config) if sync else reg.get_driver(name_or_config)
        parsed = reg.parse_url(name_or_config)
        if _is_gcp_dialer_config(parsed):
            msg = (
                f"URL {name_or_config!r} resolves to a transport dialer; "
                "use DatabaseRegistry.get_dialer() or attach cloud_sql_instance/alloydb_instance_uri to a database config"
            )
            raise TypeError(msg)
        return reg.get_shared_sync_driver(parsed) if sync else reg.get_shared_driver(parsed)
    if isinstance(name_or_config, BaseDatabaseConfig):
        return reg.get_shared_sync_driver(name_or_config) if sync else reg.get_shared_driver(name_or_config)
    msg = f"Unsupported driver target: {type(name_or_config)!r}"
    raise TypeError(msg)


def _is_gcp_dialer_config(obj: object) -> bool:
    """Return True when ``obj`` is a loaded ``CloudSQLConfig`` or ``AlloyDBConfig`` instance."""
    gcp_mod = sys.modules.get("vertebra.db.cloud.gcp")
    if gcp_mod is None:
        return False
    return isinstance(obj, (gcp_mod.CloudSQLConfig, gcp_mod.AlloyDBConfig))


def _config_url_hint(
    raw: AnyDatabaseConfig | BaseDatabaseConfig | str,
    cfg: AnyDatabaseConfig | BaseDatabaseConfig,
) -> str:
    """Extract a stable URL or DSN hint from raw pool input or its parsed config."""
    if isinstance(raw, str):
        return raw
    url = getattr(cfg, "url", None)
    if url:
        return str(url)
    return str(getattr(cfg, "effective_direct_dsn", "") or "")


_BROKER_ATTACH_ERRORS: Final = (OSError, RuntimeError, TimeoutError, ValueError)

_logger = logging.getLogger(__name__)


def __getattr__(name: str) -> Any:
    """Lazily resolve ``REGISTERED_CONFIG_TYPES`` so importing ``db.registry`` loads zero adapter configs."""
    global _REGISTERED_CONFIG_TYPES_CACHE
    if name == "REGISTERED_CONFIG_TYPES":
        cached = _REGISTERED_CONFIG_TYPES_CACHE
        if cached is not None:
            return cached
        with _REGISTRY_EXPORT_LOCK:
            cached = _REGISTERED_CONFIG_TYPES_CACHE
            if cached is not None:
                return cached
            resolved = tuple(
                cast("type[AnyDatabaseConfig]", getattr(ensure_module(mod_name), cls_name))
                for mod_name, cls_name in _CONFIG_TARGETS
            )
            _REGISTERED_CONFIG_TYPES_CACHE = resolved
            globals()["REGISTERED_CONFIG_TYPES"] = resolved
            return resolved
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
