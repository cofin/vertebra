"""MySQL and MariaDB task queue backend using FOR UPDATE SKIP LOCKED over native stores."""

from vertebra.db.adapters.mysql import AsyncMySQLDriver, SyncMySQLDriver
from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.db.adapters.mysql.queue import (
    _ENTRY_SELECT_COLUMNS,
    AsyncMySQLQueueStore,
    SyncMySQLQueueStore,
    _BaseMySQLQueueStore,
)
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import (
    QueueBackendSettings,
    QueueConfig,
    make_claim_id,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "CLAIM_MYSQL_JOBS_SQL",
    "MYSQL_QUEUE_DDL",
    "MySQLQueueBackend",
)

MYSQL_QUEUE_DDL = "\n".join(
    stmt.strip() + ";"
    for stmt in _BaseMySQLQueueStore._schema_statements("vertebra_queue_jobs")
    if not stmt.lstrip().startswith("ALTER ")
)

CLAIM_MYSQL_JOBS_SQL = f"""
SELECT {_ENTRY_SELECT_COLUMNS}
FROM vertebra_queue_jobs
WHERE queue IN (?)
  AND (
      (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= ?))
      OR (status = 'claimed' AND lease_until_ms <= ? AND attempt < max_attempts)
  )
ORDER BY priority DESC, created_at_ms ASC
LIMIT ?
FOR UPDATE SKIP LOCKED
"""


class MySQLQueueBackend(_SqlQueueBackendBase):
    """MySQL and MariaDB queue backend using FOR UPDATE SKIP LOCKED over native stores."""

    __slots__ = (
        "_claim_id",
        "_config",
        "_mysql_config",
        "_owned_driver",
        "_owned_sync_driver",
        "_store",
        "_sync_store",
    )

    _async_store_label = "AsyncMySQLQueueStore"
    _sync_store_label = "SyncMySQLQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        mysql_config: MySQLConfig | None = None,
        driver: AsyncMySQLDriver | None = None,
        sync_driver: SyncMySQLDriver | None = None,
        store: AsyncMySQLQueueStore | None = None,
        sync_store: SyncMySQLQueueStore | None = None,
    ) -> None:
        """Bind the queue backend to native MySQL/MariaDB queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)
        self._config = config or QueueConfig()
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._mysql_config = mysql_config
        self._owned_driver: AsyncMySQLDriver | None = None
        self._owned_sync_driver: SyncMySQLDriver | None = None
        if store is not None or sync_store is not None:
            self._store: AsyncMySQLQueueStore | None = store
            self._sync_store: SyncMySQLQueueStore | None = sync_store
        elif driver is not None or sync_driver is not None:
            self._store = AsyncMySQLQueueStore(driver) if driver is not None else None
            self._sync_store = SyncMySQLQueueStore(sync_driver) if sync_driver is not None else None
        else:
            ensure_module("vertebra.db.adapters.mysql._native", package="vertebra-core[mysql]", extra="mysql")
            dsn = (self._mysql_config.dsn if self._mysql_config is not None else self._config.backend_url).strip()
            allowed_prefixes = (*tuple(f"{scheme}://" for scheme in MySQLConfig.url_schemes), "cloudsql://")
            lower_dsn = dsn.lower()
            if (
                not dsn
                or lower_dsn in allowed_prefixes
                or (self._mysql_config is None and not lower_dsn.startswith(allowed_prefixes))
            ):
                msg = "MySQLQueueBackend requires a configured MySQL or MariaDB DSN, driver, or store"
                raise ImproperConfigurationError(msg)
            resolved_cfg = self._mysql_config or MySQLConfig.from_url(dsn)
            async_drv = AsyncMySQLDriver(resolved_cfg)
            sync_drv = SyncMySQLDriver(resolved_cfg)
            self._owned_driver = async_drv
            self._owned_sync_driver = sync_drv
            self._store = AsyncMySQLQueueStore(async_drv)
            self._sync_store = SyncMySQLQueueStore(sync_drv)

    @property
    def mysql_config(self) -> MySQLConfig | None:
        """Optional explicit ``MySQLConfig`` bound to this backend."""
        return self._mysql_config

    @property
    def store(self) -> AsyncMySQLQueueStore | None:
        """Active asynchronous native MySQL queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncMySQLQueueStore | None:
        """Active synchronous native MySQL queue store, or ``None`` if unset."""
        return self._sync_store

    async def close(self) -> None:
        """Close MySQL/MariaDB drivers owned by this backend, leaving caller-owned resources open."""
        owned = self._owned_driver
        owned_sync = self._owned_sync_driver
        self._owned_driver = None
        self._owned_sync_driver = None
        if owned is not None:
            await owned.close()
        if owned_sync is not None:
            owned_sync.close()
