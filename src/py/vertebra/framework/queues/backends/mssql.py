"""SQL Server (MSSQL) task queue backend using UPDLOCK/READPAST/ROWLOCK over native stores."""

from vertebra.db.adapters.mssql import AsyncMSSQLDriver, SyncMSSQLDriver
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mssql.queue import (
    _INSERTED_ENTRY_COLUMNS,
    AsyncMSSQLQueueStore,
    SyncMSSQLQueueStore,
    _BaseMSSQLQueueStore,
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
    "CLAIM_MSSQL_JOBS_SQL",
    "MSSQL_QUEUE_DDL",
    "MSSQLQueueBackend",
)

MSSQL_QUEUE_DDL = "\n".join(stmt.strip() for stmt in _BaseMSSQLQueueStore._schema_statements("vertebra_queue_jobs"))

CLAIM_MSSQL_JOBS_SQL = f"""
WITH next_jobs AS (
    SELECT TOP (@limit_val) job_id
    FROM vertebra_queue_jobs WITH (UPDLOCK, READPAST, ROWLOCK)
    WHERE queue IN (@q0)
      AND (
          (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= @now_ms))
          OR (status = 'claimed' AND lease_until_ms <= @now_ms AND attempt < max_attempts)
      )
    ORDER BY priority DESC, created_at_ms ASC
)
UPDATE u
SET status = 'claimed',
    worker_id = @worker_id,
    lease_until_ms = @lease_until_ms,
    attempt = CASE WHEN u.status = 'claimed' THEN u.attempt + 1 ELSE u.attempt END,
    cancel_requested = 0,
    updated_at_ms = @now_ms
OUTPUT {_INSERTED_ENTRY_COLUMNS}
FROM vertebra_queue_jobs u
INNER JOIN next_jobs ON u.job_id = next_jobs.job_id;
"""


class MSSQLQueueBackend(_SqlQueueBackendBase):
    """SQL Server queue backend using UPDLOCK/READPAST/ROWLOCK over native stores."""

    __slots__ = (
        "_claim_id",
        "_config",
        "_mssql_config",
        "_owned_driver",
        "_owned_sync_driver",
        "_store",
        "_sync_store",
    )

    _async_store_label = "AsyncMSSQLQueueStore"
    _sync_store_label = "SyncMSSQLQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        mssql_config: MSSQLConfig | None = None,
        driver: AsyncMSSQLDriver | None = None,
        sync_driver: SyncMSSQLDriver | None = None,
        store: AsyncMSSQLQueueStore | None = None,
        sync_store: SyncMSSQLQueueStore | None = None,
    ) -> None:
        """Bind the queue backend to native SQL Server queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)
        self._config = config or QueueConfig()
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._mssql_config = mssql_config
        self._owned_driver: AsyncMSSQLDriver | None = None
        self._owned_sync_driver: SyncMSSQLDriver | None = None
        if store is not None or sync_store is not None:
            self._store: AsyncMSSQLQueueStore | None = store
            self._sync_store: SyncMSSQLQueueStore | None = sync_store
        elif driver is not None or sync_driver is not None:
            self._store = AsyncMSSQLQueueStore(driver) if driver is not None else None
            self._sync_store = SyncMSSQLQueueStore(sync_driver) if sync_driver is not None else None
        else:
            ensure_module("vertebra.db.adapters.mssql._native", package="vertebra-core[mssql]", extra="mssql")
            dsn = (self._mssql_config.dsn if self._mssql_config is not None else self._config.backend_url).strip()
            if (
                not dsn
                or dsn.lower() in ("mssql://", "sqlserver://")
                or (self._mssql_config is None and not dsn.lower().startswith(("mssql://", "sqlserver://")))
            ):
                msg = "MSSQLQueueBackend requires a configured SQL Server DSN, driver, or store"
                raise ImproperConfigurationError(msg)
            resolved_cfg = self._mssql_config or MSSQLConfig.from_url(dsn)
            async_drv = AsyncMSSQLDriver(resolved_cfg)
            sync_drv = SyncMSSQLDriver(resolved_cfg)
            self._owned_driver = async_drv
            self._owned_sync_driver = sync_drv
            self._store = AsyncMSSQLQueueStore(async_drv)
            self._sync_store = SyncMSSQLQueueStore(sync_drv)

    @property
    def mssql_config(self) -> MSSQLConfig | None:
        """Optional explicit ``MSSQLConfig`` bound to this backend."""
        return self._mssql_config

    @property
    def store(self) -> AsyncMSSQLQueueStore | None:
        """Active asynchronous native SQL Server queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncMSSQLQueueStore | None:
        """Active synchronous native SQL Server queue store, or ``None`` if unset."""
        return self._sync_store

    async def close(self) -> None:
        """Close SQL Server drivers owned by this backend, leaving caller-owned resources open."""
        owned = self._owned_driver
        owned_sync = self._owned_sync_driver
        self._owned_driver = None
        self._owned_sync_driver = None
        if owned is not None:
            await owned.close()
        if owned_sync is not None:
            owned_sync.close()
