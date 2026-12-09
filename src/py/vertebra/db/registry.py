"""Multi-database driver registry and URL scheme resolver."""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import inspect
import logging
import os
import secrets
import sys
import threading
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast, overload
from urllib.parse import urlparse

from vertebra._vertebra import LeaseBroker
from vertebra.db.adapters.bigquery.config import BigQueryConfig
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.adapters.datafusion.config import DataFusionConfig
from vertebra.db.adapters.db2.config import DB2Config
from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.adapters.mongodb.config import MongoDBConfig
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.db.adapters.oracle.config import OracleConfig
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.redis.config import RedisConfig
from vertebra.db.adapters.spanner.config import SpannerConfig
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sybase.config import SybaseConfig
from vertebra.db.adapters.valkey.config import ValkeyConfig
from vertebra.db.dialer.alloydb import (
    AlloyDBConfig,
    AsyncAlloyDBDialer,
    SyncAlloyDBDialer,
)
from vertebra.db.dialer.cloudsql import (
    AsyncCloudSQLDialer,
    CloudSQLConfig,
    SyncCloudSQLDialer,
)
from vertebra.db.driver._common import BaseDatabaseConfig

if TYPE_CHECKING:
    from collections.abc import Callable

    from vertebra.db.adapters.bigquery.driver import AsyncBigQueryDriver, SyncBigQueryDriver
    from vertebra.db.adapters.databricks.driver import AsyncDatabricksDriver, SyncDatabricksDriver
    from vertebra.db.adapters.datafusion.driver import DataFusionEngine
    from vertebra.db.adapters.db2.driver import AsyncDB2Driver, SyncDB2Driver
    from vertebra.db.adapters.duckdb.driver import AsyncDuckDBDriver, SyncDuckDBDriver
    from vertebra.db.adapters.mongodb.driver import AsyncMongoDBDriver, SyncMongoDBDriver
    from vertebra.db.adapters.mssql.driver import AsyncMSSQLDriver, SyncMSSQLDriver
    from vertebra.db.adapters.mysql.driver import AsyncMySQLDriver, SyncMySQLDriver
    from vertebra.db.adapters.oracle.driver import AsyncOracleDriver, SyncOracleDriver
    from vertebra.db.adapters.postgres.driver import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
    from vertebra.db.adapters.redis.driver import AsyncRedisDriver, SyncRedisDriver
    from vertebra.db.adapters.spanner.driver import AsyncSpannerDriver, SyncSpannerDriver
    from vertebra.db.adapters.sqlite.driver import AsyncSQLiteDriver, SyncSQLiteDriver
    from vertebra.db.adapters.sybase.driver import AsyncSybaseDriver, SyncSybaseDriver
    from vertebra.db.adapters.valkey.driver import AsyncValkeyDriver, SyncValkeyDriver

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
    | SyncMongoDBDriver
    | SyncDB2Driver
    | SyncSpannerDriver
    | SyncRedisDriver
    | SyncValkeyDriver
    | DataFusionEngine
    | SyncCloudSQLDialer
    | SyncAlloyDBDialer
)

REGISTERED_CONFIG_TYPES: tuple[type[AnyDatabaseConfig], ...] = (
    PostgreSQLConfig,
    MySQLConfig,
    SQLiteConfig,
    OracleConfig,
    MSSQLConfig,
    SybaseConfig,
    DuckDBConfig,
    BigQueryConfig,
    DatabricksConfig,
    MongoDBConfig,
    DB2Config,
    SpannerConfig,
    RedisConfig,
    ValkeyConfig,
    DataFusionConfig,
    CloudSQLConfig,
    AlloyDBConfig,
)

SCHEME_REGISTRY: dict[str, type[AnyDatabaseConfig]] = {
    scheme: cfg_cls for cfg_cls in REGISTERED_CONFIG_TYPES for scheme in cfg_cls.url_schemes
}


BROKER_NAME_ENV: Final = "VERTEBRA_BROKER_SHM_NAME"
"""Environment variable naming the shared-memory broker segment a process tree shares."""


class DatabaseRegistry:
    """Named registry of configured database, cache, analytics, and cloud dialer instances."""

    __slots__ = (
        "_broker",
        "_configs",
        "_drivers",
        "_key_locks",
        "_lock",
        "_shared_async_drivers",
        "_shared_dialers",
        "_shared_sync_drivers",
        "_sync_drivers",
    )

    _DEFAULT_REGISTRY: ClassVar[DatabaseRegistry | None] = None
    _DEFAULT_BROKER: ClassVar[Any] = None
    _CLASS_LOCK: ClassVar[threading.RLock] = threading.RLock()

    def __init__(self, *, broker: Any = None) -> None:
        self._configs: dict[str, AnyDatabaseConfig | BaseDatabaseConfig] = {}
        self._drivers: dict[str, AnyDatabaseDriver] = {}
        self._sync_drivers: dict[str, AnySyncDatabaseDriver] = {}
        self._shared_sync_drivers: dict[tuple[Any, ...], AnySyncDatabaseDriver] = {}
        self._shared_async_drivers: dict[tuple[Any, ...], AnyDatabaseDriver] = {}
        self._shared_dialers: dict[
            tuple[Any, ...],
            SyncCloudSQLDialer | AsyncCloudSQLDialer | SyncAlloyDBDialer | AsyncAlloyDBDialer,
        ] = {}
        self._key_locks: dict[tuple[Any, ...], threading.Lock] = {}
        self._broker = broker
        self._lock = threading.RLock()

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
    def default(cls) -> DatabaseRegistry:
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
            if driver_tag in {"vtb", "vertebra"}:
                base_scheme = prefix
            elif driver_tag in {"vtb_async", "vertebra_async"}:
                base_scheme = prefix
                if sep:
                    sync_tag = driver_tag.removesuffix("_async")
                    url = f"{prefix}+{sync_tag}://{rest}"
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
            self._configs[name] = config
            self._drivers.pop(name, None)
            self._sync_drivers.pop(name, None)
        return config

    def get_config(self, name: str = "default") -> AnyDatabaseConfig | BaseDatabaseConfig:
        """Retrieve a registered configuration by alias."""
        with self._lock:
            if name not in self._configs:
                msg = f"Database alias {name!r} is not registered"
                raise KeyError(msg)
            return self._configs[name]

    def get_driver(self, name: str = "default") -> AnyDatabaseDriver:
        """Lazily instantiate and return the asynchronous driver for the given alias."""
        with self._lock:
            if name in self._drivers:
                return self._drivers[name]
            config = self.get_config(name)
            driver = self._build_async_driver(config)
            self._drivers[name] = driver
            return driver

    def get_sync_driver(self, name: str = "default") -> AnySyncDatabaseDriver:
        """Lazily instantiate and return the synchronous driver for the given alias."""
        with self._lock:
            if name in self._sync_drivers:
                return self._sync_drivers[name]
            config = self.get_config(name)
            driver = self._build_sync_driver(config)
            self._sync_drivers[name] = driver
            return driver

    async def aclose(self) -> None:
        """Snapshot and clear cached alias drivers under the lock, then close them outside the lock."""
        with self._lock:
            drivers: list[Any] = [*self._drivers.values(), *self._sync_drivers.values()]
            self._drivers.clear()
            self._sync_drivers.clear()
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
        config: CloudSQLConfig | AlloyDBConfig,
        *,
        sync: Literal[False] = False,
    ) -> AsyncCloudSQLDialer | AsyncAlloyDBDialer: ...

    @overload
    def get_dialer(
        self,
        config: CloudSQLConfig | AlloyDBConfig,
        *,
        sync: Literal[True],
    ) -> SyncCloudSQLDialer | SyncAlloyDBDialer: ...

    def get_dialer(
        self,
        config: CloudSQLConfig | AlloyDBConfig,
        *,
        sync: bool = False,
    ) -> SyncCloudSQLDialer | AsyncCloudSQLDialer | SyncAlloyDBDialer | AsyncAlloyDBDialer:
        """Return a cached Cloud SQL or AlloyDB dialer for `config` and `sync` mode."""
        retry_tuple = (
            config.connector_retry_count,
            float(config.connector_retry_delay),
            float(config.connector_retry_max_delay),
        )
        key: tuple[Any, ...] = (*config.pool_key(), bool(sync), retry_tuple)

        def _build() -> SyncCloudSQLDialer | AsyncCloudSQLDialer | SyncAlloyDBDialer | AsyncAlloyDBDialer:
            if isinstance(config, CloudSQLConfig):
                return SyncCloudSQLDialer(config) if sync else AsyncCloudSQLDialer(config)
            return SyncAlloyDBDialer(config) if sync else AsyncAlloyDBDialer(config)

        return self._get_or_create_shared(
            self._shared_dialers,
            key,
            ("dialer", *key),
            _build,
        )

    def get_shared_driver(self, config_or_url: AnyDatabaseConfig | BaseDatabaseConfig | str) -> AnyDatabaseDriver:
        """Return a loop-sharded shared asynchronous driver keyed by canonical endpoint fingerprint."""
        config = self.parse_url(config_or_url) if isinstance(config_or_url, str) else config_or_url
        if isinstance(config, (CloudSQLConfig, AlloyDBConfig)):
            return self.get_dialer(config, sync=False)
        base_key = config.pool_key()
        if base_key is None:
            return self._build_async_driver(config)
        loop_id = 0
        with contextlib.suppress(RuntimeError):
            loop_id = id(asyncio.get_running_loop())
        key = (*base_key, loop_id)
        return self._get_or_create_shared(
            self._shared_async_drivers,
            key,
            ("async", *key),
            lambda: self._build_async_driver(config),
            is_alive=self._is_driver_open,
        )

    def get_shared_sync_driver(
        self,
        config_or_url: AnyDatabaseConfig | BaseDatabaseConfig | str,
    ) -> AnySyncDatabaseDriver:
        """Return a shared synchronous driver keyed by canonical endpoint fingerprint."""
        config = self.parse_url(config_or_url) if isinstance(config_or_url, str) else config_or_url
        if isinstance(config, (CloudSQLConfig, AlloyDBConfig)):
            return self.get_dialer(config, sync=True)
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

    def _get_or_create_shared[T](
        self,
        cache: dict[tuple[Any, ...], T],
        key: tuple[Any, ...],
        lock_key: tuple[Any, ...],
        builder: Callable[[], T],
        *,
        is_alive: Callable[[T], bool] | None = None,
    ) -> T:
        """Lookup or construct a shared registry entry under a per-key lock without blocking warm reads."""
        with self._lock:
            cached = cache.get(key)
            if cached is not None and (is_alive is None or is_alive(cached)):
                return cached
            key_lock = self._key_locks.setdefault(lock_key, threading.Lock())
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
        if isinstance(config, (CloudSQLConfig, AlloyDBConfig)):
            return self.get_dialer(config, sync=False)
        if isinstance(config, BaseDatabaseConfig):
            return cast("AnyDatabaseDriver", config.build_async_driver(self))
        msg = f"Unsupported config type: {type(config)!r}"
        raise TypeError(msg)

    def _build_sync_driver(self, config: object) -> AnySyncDatabaseDriver:
        if isinstance(config, (CloudSQLConfig, AlloyDBConfig)):
            return self.get_dialer(config, sync=True)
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
        if sys.platform == "win32":
            return LeaseBroker(pool_size=pool_size, max_overflow=max_overflow)
        name = os.environ.get(BROKER_NAME_ENV)
        if name:
            try:
                return LeaseBroker.open_named(name)
            except _BROKER_ATTACH_ERRORS:
                broker, _ = LeaseBroker.open_or_create_named(name, pool_size, max_overflow)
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
    if isinstance(name_or_config, (CloudSQLConfig, AlloyDBConfig)):
        msg = (
            "CloudSQLConfig and AlloyDBConfig are transport dialers, not database drivers; "
            "use DatabaseRegistry.get_dialer() or attach cloud_sql_instance/alloydb_instance_uri to a database config"
        )
        raise TypeError(msg)
    reg = registry if registry is not None else DatabaseRegistry.default()
    if isinstance(name_or_config, str):
        if "://" not in name_or_config:
            cfg = reg.get_config(name_or_config)
            if isinstance(cfg, (CloudSQLConfig, AlloyDBConfig)):
                msg = (
                    f"Registered alias {name_or_config!r} points to a transport dialer; "
                    "use DatabaseRegistry.get_dialer() or register a database config"
                )
                raise TypeError(msg)
            return reg.get_sync_driver(name_or_config) if sync else reg.get_driver(name_or_config)
        parsed = reg.parse_url(name_or_config)
        if isinstance(parsed, (CloudSQLConfig, AlloyDBConfig)):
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


_BROKER_ATTACH_ERRORS: Final = (OSError, RuntimeError, TimeoutError, ValueError)

_logger = logging.getLogger(__name__)
