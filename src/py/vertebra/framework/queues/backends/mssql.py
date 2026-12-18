"""SQL Server (MSSQL) task queue backend using UPDLOCK/READPAST/ROWLOCK over native stores."""

from vertebra.db.adapters.mssql import AsyncMSSQLDriver, SyncMSSQLDriver
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mssql.queue import (
    AsyncMSSQLQueueStore,
    SyncMSSQLQueueStore,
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

MSSQL_QUEUE_DDL = """
IF OBJECT_ID(N'vertebra_queue_jobs', N'U') IS NULL
CREATE TABLE vertebra_queue_jobs (
    task_id NVARCHAR(64) NOT NULL PRIMARY KEY,
    task_name NVARCHAR(256) NOT NULL,
    lane NVARCHAR(32) NOT NULL,
    payload NVARCHAR(MAX) NOT NULL,
    attempt INT NOT NULL DEFAULT 1,
    max_retries INT NOT NULL DEFAULT 3,
    status NVARCHAR(32) NOT NULL DEFAULT N'pending',
    enqueued_at FLOAT NOT NULL,
    scheduled_at FLOAT NULL,
    locked_until FLOAT NULL,
    consumer_name NVARCHAR(128) NULL,
    receipt_handle NVARCHAR(64) NULL,
    idempotency_key NVARCHAR(128) NULL UNIQUE,
    traceparent NVARCHAR(128) NULL
);

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'idx_vtb_queue_ready'
      AND object_id = OBJECT_ID(N'vertebra_queue_jobs', N'U')
)
CREATE INDEX idx_vtb_queue_ready ON vertebra_queue_jobs (lane, status, scheduled_at);

IF OBJECT_ID(N'vertebra_queue_dlq', N'U') IS NULL
CREATE TABLE vertebra_queue_dlq (
    dlq_id NVARCHAR(64) NOT NULL PRIMARY KEY,
    task_id NVARCHAR(64) NOT NULL,
    task_name NVARCHAR(256) NOT NULL,
    lane NVARCHAR(32) NOT NULL,
    payload NVARCHAR(MAX) NOT NULL,
    error_type NVARCHAR(128) NOT NULL,
    error_message NVARCHAR(MAX) NOT NULL,
    failed_at FLOAT NOT NULL
);

IF OBJECT_ID(N'vertebra_queue_leases', N'U') IS NULL
CREATE TABLE vertebra_queue_leases (
    lease_key NVARCHAR(128) NOT NULL PRIMARY KEY,
    owner_id NVARCHAR(128) NOT NULL,
    expires_at FLOAT NOT NULL,
    last_slot NVARCHAR(64) NULL
);
"""

CLAIM_MSSQL_JOBS_SQL = """
WITH claimed AS (
    SELECT TOP (@P3) task_id
    FROM vertebra_queue_jobs WITH (UPDLOCK, READPAST, ROWLOCK)
    WHERE lane IN (@P1)
      AND (
          (status = N'pending' AND (scheduled_at IS NULL OR scheduled_at <= @P2))
          OR (status = N'running' AND locked_until <= @P2)
      )
    ORDER BY COALESCE(scheduled_at, enqueued_at) ASC, enqueued_at ASC
)
UPDATE j
SET status = N'running',
    locked_until = @P4,
    consumer_name = @P5,
    receipt_handle = @P6
OUTPUT INSERTED.task_id, INSERTED.task_name, INSERTED.lane, INSERTED.payload,
       INSERTED.attempt, INSERTED.max_retries, INSERTED.enqueued_at,
       INSERTED.scheduled_at, INSERTED.idempotency_key, INSERTED.traceparent,
       INSERTED.receipt_handle
FROM vertebra_queue_jobs j
INNER JOIN claimed ON j.task_id = claimed.task_id;
"""


class MSSQLQueueBackend(_SqlQueueBackendBase):
    """SQL Server queue backend using UPDLOCK/READPAST/ROWLOCK over native stores."""

    __slots__ = ("_claim_id", "_config", "_mssql_config", "_store", "_sync_store")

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
        if store is not None or sync_store is not None:
            self._store: AsyncMSSQLQueueStore | None = store
            self._sync_store: SyncMSSQLQueueStore | None = sync_store
        elif driver is not None or sync_driver is not None:
            self._store = AsyncMSSQLQueueStore(driver) if driver is not None else None
            self._sync_store = SyncMSSQLQueueStore(sync_driver) if sync_driver is not None else None
        else:
            ensure_module("vertebra._mssql", package="vertebra-core[mssql]", extra="mssql")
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
