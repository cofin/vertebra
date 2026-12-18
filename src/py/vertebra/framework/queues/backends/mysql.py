"""MySQL and MariaDB task queue backend using FOR UPDATE SKIP LOCKED over native stores."""

from vertebra.db.adapters.mysql import AsyncMySQLDriver, SyncMySQLDriver
from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.db.adapters.mysql.queue import (
    AsyncMySQLQueueStore,
    SyncMySQLQueueStore,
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

MYSQL_QUEUE_DDL = """
CREATE TABLE IF NOT EXISTS vertebra_queue_jobs (
    task_id VARCHAR(64) PRIMARY KEY,
    task_name VARCHAR(256) NOT NULL,
    lane VARCHAR(32) NOT NULL,
    payload LONGTEXT NOT NULL,
    attempt INT NOT NULL DEFAULT 1,
    max_retries INT NOT NULL DEFAULT 3,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    enqueued_at DOUBLE NOT NULL,
    scheduled_at DOUBLE,
    locked_until DOUBLE,
    consumer_name VARCHAR(128),
    receipt_handle VARCHAR(64),
    idempotency_key VARCHAR(128) UNIQUE,
    traceparent VARCHAR(128),
    INDEX idx_vtb_queue_ready (lane, status, scheduled_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS vertebra_queue_dlq (
    dlq_id VARCHAR(64) PRIMARY KEY,
    task_id VARCHAR(64) NOT NULL,
    task_name VARCHAR(256) NOT NULL,
    lane VARCHAR(32) NOT NULL,
    payload LONGTEXT NOT NULL,
    error_type VARCHAR(128) NOT NULL,
    error_message TEXT NOT NULL,
    failed_at DOUBLE NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS vertebra_queue_leases (
    lease_key VARCHAR(128) PRIMARY KEY,
    owner_id VARCHAR(128) NOT NULL,
    expires_at DOUBLE NOT NULL,
    last_slot VARCHAR(64)
) ENGINE=InnoDB;
"""

CLAIM_MYSQL_JOBS_SQL = """
SELECT task_id, task_name, lane, payload, status, attempt, max_retries,
       enqueued_at, scheduled_at, idempotency_key, traceparent
FROM vertebra_queue_jobs
WHERE lane IN (?)
  AND (
      (status = 'pending' AND (scheduled_at IS NULL OR scheduled_at <= ?))
      OR (status = 'running' AND locked_until <= ?)
  )
ORDER BY COALESCE(scheduled_at, enqueued_at) ASC, enqueued_at ASC
LIMIT ?
FOR UPDATE SKIP LOCKED
"""


class MySQLQueueBackend(_SqlQueueBackendBase):
    """MySQL and MariaDB queue backend using FOR UPDATE SKIP LOCKED over native stores."""

    __slots__ = ("_claim_id", "_config", "_mysql_config", "_store", "_sync_store")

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
        if store is not None or sync_store is not None:
            self._store: AsyncMySQLQueueStore | None = store
            self._sync_store: SyncMySQLQueueStore | None = sync_store
        elif driver is not None or sync_driver is not None:
            self._store = AsyncMySQLQueueStore(driver) if driver is not None else None
            self._sync_store = SyncMySQLQueueStore(sync_driver) if sync_driver is not None else None
        else:
            ensure_module("vertebra._mysql", package="vertebra-core[mysql]", extra="mysql")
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
