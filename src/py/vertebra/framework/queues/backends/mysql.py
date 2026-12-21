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
from vertebra.typing import ImproperConfigurationError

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

        def _resolve_config() -> MySQLConfig:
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
            return self._mysql_config or MySQLConfig.from_url(dsn)

        self._bind_remote_stores(
            store=store,
            sync_store=sync_store,
            driver=driver,
            sync_driver=sync_driver,
            make_async_store=AsyncMySQLQueueStore,
            make_sync_store=SyncMySQLQueueStore,
            native_module="vertebra.db.adapters.mysql._native",
            extra_package="vertebra-core[mysql]",
            extra="mysql",
            resolve_config=_resolve_config,
            async_driver_factory=AsyncMySQLDriver,
            sync_driver_factory=SyncMySQLDriver,
        )

    @property
    def mysql_config(self) -> MySQLConfig | None:
        """Optional explicit ``MySQLConfig`` bound to this backend."""
        return self._mysql_config
