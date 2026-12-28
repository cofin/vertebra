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
from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig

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


class MySQLQueueBackend(_SqlQueueBackendBase[AsyncMySQLQueueStore, SyncMySQLQueueStore]):
    """MySQL and MariaDB queue backend using FOR UPDATE SKIP LOCKED over native stores."""

    __slots__ = ("_mysql_config",)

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
        self._init_base(config)
        self._mysql_config = mysql_config
        allowed_prefixes = (*tuple(f"{scheme}://" for scheme in MySQLConfig.url_schemes), "cloudsql://")
        self._bind_remote_backend(
            store=store,
            sync_store=sync_store,
            driver=driver,
            sync_driver=sync_driver,
            make_async_store=AsyncMySQLQueueStore,
            make_sync_store=SyncMySQLQueueStore,
            native_module="vertebra.db.adapters.mysql._native",
            extra_package="vertebra-core[mysql]",
            extra="mysql",
            explicit_config=self._mysql_config,
            raw_dsn=self._mysql_config.dsn if self._mysql_config is not None else self._config.backend_url,
            empty_schemes=allowed_prefixes,
            config_factory=MySQLConfig.from_url,
            error_message="MySQLQueueBackend requires a configured MySQL or MariaDB DSN, driver, or store",
            async_driver_factory=AsyncMySQLDriver,
            sync_driver_factory=SyncMySQLDriver,
        )

    @property
    def mysql_config(self) -> MySQLConfig | None:
        """Optional explicit ``MySQLConfig`` bound to this backend."""
        return self._mysql_config
