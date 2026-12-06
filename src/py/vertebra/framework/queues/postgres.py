"""PostgreSQL queue backend with SKIP LOCKED, zero-poll LISTEN/NOTIFY, and DLQ persistence."""

from __future__ import annotations

from vertebra.db.adapters.postgres._async import AsyncPostgreSQLDriver
from vertebra.db.adapters.postgres._sync import SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.notify import (
    AsyncPostgresNotificationSource,
    SyncPostgresNotificationSource,
)
from vertebra.db.adapters.postgres.queue import (
    AsyncPostgresQueueStore,
    SyncPostgresQueueStore,
)
from vertebra.framework.queues._sql import (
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
    "CLAIM_POSTGRES_JOBS_SQL",
    "POSTGRES_QUEUE_DDL",
    "PostgreSQLQueueBackend",
)

POSTGRES_QUEUE_DDL = """
CREATE TABLE IF NOT EXISTS vertebra_queue_jobs (
    task_id VARCHAR(64) PRIMARY KEY,
    task_name VARCHAR(256) NOT NULL,
    lane VARCHAR(32) NOT NULL,
    payload TEXT NOT NULL,
    attempt INT NOT NULL DEFAULT 1,
    max_retries INT NOT NULL DEFAULT 3,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    enqueued_at DOUBLE PRECISION NOT NULL,
    scheduled_at DOUBLE PRECISION,
    locked_until DOUBLE PRECISION,
    consumer_name VARCHAR(128),
    receipt_handle VARCHAR(64),
    idempotency_key VARCHAR(128) UNIQUE,
    traceparent VARCHAR(128)
);

CREATE INDEX IF NOT EXISTS idx_vtb_queue_ready ON vertebra_queue_jobs (lane, scheduled_at) WHERE status IN ('pending', 'running');

CREATE TABLE IF NOT EXISTS vertebra_queue_dlq (
    dlq_id VARCHAR(64) PRIMARY KEY,
    task_id VARCHAR(64) NOT NULL,
    task_name VARCHAR(256) NOT NULL,
    lane VARCHAR(32) NOT NULL,
    payload TEXT NOT NULL,
    error_type VARCHAR(128) NOT NULL,
    error_message TEXT NOT NULL,
    failed_at DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS vertebra_queue_leases (
    lease_key VARCHAR(128) PRIMARY KEY,
    owner_id VARCHAR(128) NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL,
    last_slot VARCHAR(64)
);
"""

CLAIM_POSTGRES_JOBS_SQL = """
WITH claimed AS (
    SELECT task_id
    FROM vertebra_queue_jobs
    WHERE lane = ANY($1)
      AND (
          (status = 'pending' AND (scheduled_at IS NULL OR scheduled_at <= $2))
          OR (status = 'running' AND locked_until <= $2)
      )
    ORDER BY COALESCE(scheduled_at, enqueued_at) ASC, enqueued_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT $3
)
UPDATE vertebra_queue_jobs AS j
SET status = 'running',
    locked_until = $4,
    consumer_name = $5,
    receipt_handle = $6
FROM claimed
WHERE j.task_id = claimed.task_id
RETURNING j.task_id, j.task_name, j.lane, j.payload, j.attempt, j.max_retries,
          j.enqueued_at, j.scheduled_at, j.idempotency_key, j.traceparent, j.receipt_handle;
"""


class PostgreSQLQueueBackend(_SqlQueueBackendBase):
    """PostgreSQL queue backend using FOR UPDATE SKIP LOCKED and LISTEN/NOTIFY over native stores."""

    __slots__ = ("_claim_id", "_config", "_direct_dsn", "_postgres_config", "_store", "_sync_store")

    _async_store_label = "AsyncPostgresQueueStore"
    _sync_store_label = "SyncPostgresQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        postgres_config: PostgreSQLConfig | None = None,
        driver: AsyncPostgreSQLDriver | None = None,
        sync_driver: SyncPostgreSQLDriver | None = None,
        store: AsyncPostgresQueueStore | None = None,
        sync_store: SyncPostgresQueueStore | None = None,
    ) -> None:
        """Bind the queue backend to native PostgreSQL queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)
        self._config = config or QueueConfig()
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._postgres_config = postgres_config
        self._direct_dsn = postgres_config.effective_direct_dsn if postgres_config else self._config.backend_url
        if store is not None or sync_store is not None:
            self._store: AsyncPostgresQueueStore | None = store
            self._sync_store: SyncPostgresQueueStore | None = sync_store
        elif driver is not None or sync_driver is not None:
            self._store = (
                AsyncPostgresQueueStore(driver, notification_source=AsyncPostgresNotificationSource(driver))
                if driver is not None
                else None
            )
            self._sync_store = (
                SyncPostgresQueueStore(sync_driver, notification_source=SyncPostgresNotificationSource(sync_driver))
                if sync_driver is not None
                else None
            )
        else:
            ensure_module("vertebra._postgres", package="vertebra-core[postgres]", extra="postgres")
            dsn = self._direct_dsn
            if not dsn or dsn in ("postgres://", "postgresql://"):
                raise ImproperConfigurationError(
                    "PostgreSQLQueueBackend requires a configured PostgreSQL DSN, driver, or store"
                )
            resolved_cfg = self._postgres_config or PostgreSQLConfig(dsn=dsn)
            async_drv = AsyncPostgreSQLDriver(resolved_cfg)
            sync_drv = SyncPostgreSQLDriver(resolved_cfg)
            self._store = AsyncPostgresQueueStore(
                async_drv, notification_source=AsyncPostgresNotificationSource(async_drv)
            )
            self._sync_store = SyncPostgresQueueStore(
                sync_drv, notification_source=SyncPostgresNotificationSource(sync_drv)
            )

    @property
    def direct_dsn(self) -> str:
        """Direct primary PostgreSQL connection DSN used for LISTEN/NOTIFY."""
        return self._direct_dsn

    @property
    def store(self) -> AsyncPostgresQueueStore | None:
        """Active asynchronous native PostgreSQL queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncPostgresQueueStore | None:
        """Active synchronous native PostgreSQL queue store, or ``None`` if unset."""
        return self._sync_store
