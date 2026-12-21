"""PostgreSQL queue backend with SKIP LOCKED, zero-poll LISTEN/NOTIFY, and DLQ persistence."""

from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.postgres.notify import (
    AsyncPostgresNotificationSource,
    SyncPostgresNotificationSource,
)
from vertebra.db.adapters.postgres.queue import (
    AsyncPostgresQueueStore,
    SyncPostgresQueueStore,
)
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import QueueBackendSettings, QueueConfig
from vertebra.typing import ImproperConfigurationError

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


class PostgreSQLQueueBackend(_SqlQueueBackendBase[AsyncPostgresQueueStore, SyncPostgresQueueStore]):
    """PostgreSQL queue backend using FOR UPDATE SKIP LOCKED and LISTEN/NOTIFY over native stores."""

    __slots__ = ("_direct_dsn", "_postgres_config")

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
        self._init_base(config)
        self._postgres_config = postgres_config
        self._direct_dsn = postgres_config.effective_direct_dsn if postgres_config else self._config.backend_url

        def _resolve_config() -> PostgreSQLConfig:
            dsn = self._direct_dsn
            if not dsn or dsn in ("postgres://", "postgresql://"):
                raise ImproperConfigurationError(
                    "PostgreSQLQueueBackend requires a configured PostgreSQL DSN, driver, or store"
                )
            return self._postgres_config or PostgreSQLConfig(dsn=dsn)

        self._bind_remote_stores(
            store=store,
            sync_store=sync_store,
            driver=driver,
            sync_driver=sync_driver,
            make_async_store=lambda drv: AsyncPostgresQueueStore(
                drv, notification_source=AsyncPostgresNotificationSource(drv)
            ),
            make_sync_store=lambda drv: SyncPostgresQueueStore(
                drv, notification_source=SyncPostgresNotificationSource(drv)
            ),
            native_module="vertebra.db.adapters.postgres._native",
            extra_package="vertebra-core[postgres]",
            extra="postgres",
            resolve_config=_resolve_config,
            async_driver_factory=AsyncPostgreSQLDriver,
            sync_driver_factory=SyncPostgreSQLDriver,
        )

    @property
    def direct_dsn(self) -> str:
        """Direct primary PostgreSQL connection DSN used for LISTEN/NOTIFY."""
        return self._direct_dsn
