"""Oracle Database task queue backend using FOR UPDATE SKIP LOCKED and DLQ persistence."""

from __future__ import annotations

from vertebra.db.adapters.oracle._async import AsyncOracleDriver
from vertebra.db.adapters.oracle._sync import SyncOracleDriver
from vertebra.db.adapters.oracle.config import OracleConfig
from vertebra.db.adapters.oracle.notify import (
    AsyncOracleNotificationSource,
    SyncOracleNotificationSource,
)
from vertebra.db.adapters.oracle.queue import (
    AsyncOracleQueueStore,
    SyncOracleQueueStore,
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
    "CLAIM_ORACLE_JOBS_SQL",
    "ORACLE_QUEUE_DDL",
    "OracleQueueBackend",
)

ORACLE_QUEUE_DDL = """
CREATE TABLE vertebra_queue_jobs (
    task_id VARCHAR2(64) PRIMARY KEY,
    task_name VARCHAR2(256) NOT NULL,
    lane VARCHAR2(32) NOT NULL,
    payload CLOB NOT NULL,
    attempt NUMBER(10) DEFAULT 1 NOT NULL,
    max_retries NUMBER(10) DEFAULT 3 NOT NULL,
    status VARCHAR2(32) DEFAULT 'pending' NOT NULL,
    enqueued_at NUMBER(19, 4) NOT NULL,
    scheduled_at NUMBER(19, 4),
    locked_until NUMBER(19, 4),
    consumer_name VARCHAR2(128),
    receipt_handle VARCHAR2(64),
    idempotency_key VARCHAR2(128) UNIQUE,
    traceparent VARCHAR2(128)
);

CREATE TABLE vertebra_queue_dlq (
    dlq_id VARCHAR2(64) PRIMARY KEY,
    task_id VARCHAR2(64) NOT NULL,
    task_name VARCHAR2(256) NOT NULL,
    lane VARCHAR2(32) NOT NULL,
    payload CLOB NOT NULL,
    error_type VARCHAR2(128) NOT NULL,
    error_message VARCHAR2(4000) NOT NULL,
    failed_at NUMBER(19, 4) NOT NULL
);

CREATE TABLE vertebra_queue_leases (
    lease_key VARCHAR2(128) PRIMARY KEY,
    owner_id VARCHAR2(128) NOT NULL,
    expires_at NUMBER(19, 4) NOT NULL,
    last_slot VARCHAR2(64)
);
"""

CLAIM_ORACLE_JOBS_SQL = """
SELECT task_id, task_name, lane, payload, status, attempt, max_retries,
       enqueued_at, scheduled_at, idempotency_key, traceparent
FROM vertebra_queue_jobs
WHERE lane IN (:1)
  AND (
      (status = 'pending' AND (scheduled_at IS NULL OR scheduled_at <= :2))
      OR (status = 'running' AND locked_until <= :2)
  )
ORDER BY COALESCE(scheduled_at, enqueued_at) ASC, enqueued_at ASC
FETCH FIRST :3 ROWS ONLY
FOR UPDATE SKIP LOCKED
"""


class OracleQueueBackend(_SqlQueueBackendBase):
    """Oracle Database queue backend using FOR UPDATE SKIP LOCKED over native stores."""

    __slots__ = ("_claim_id", "_config", "_oracle_config", "_store", "_sync_store")

    _async_store_label = "AsyncOracleQueueStore"
    _sync_store_label = "SyncOracleQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        oracle_config: OracleConfig | None = None,
        driver: AsyncOracleDriver | None = None,
        sync_driver: SyncOracleDriver | None = None,
        store: AsyncOracleQueueStore | None = None,
        sync_store: SyncOracleQueueStore | None = None,
    ) -> None:
        """Bind the queue backend to native Oracle queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)
        self._config = config or QueueConfig()
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._oracle_config = oracle_config
        if store is not None or sync_store is not None:
            self._store: AsyncOracleQueueStore | None = store
            self._sync_store: SyncOracleQueueStore | None = sync_store
        elif driver is not None or sync_driver is not None:
            self._store = (
                AsyncOracleQueueStore(driver, notification_source=AsyncOracleNotificationSource(driver))
                if driver is not None
                else None
            )
            self._sync_store = (
                SyncOracleQueueStore(sync_driver, notification_source=SyncOracleNotificationSource(sync_driver))
                if sync_driver is not None
                else None
            )
        else:
            ensure_module("vertebra._oracle", package="vertebra-core[oracle]", extra="oracle")
            dsn = self._config.backend_url
            if not dsn or dsn in ("oracle://",):
                raise ImproperConfigurationError(
                    "OracleQueueBackend requires a configured Oracle DSN, driver, or store"
                )
            resolved_ora_cfg = self._oracle_config or OracleConfig(dsn=dsn)
            async_drv = AsyncOracleDriver(resolved_ora_cfg)
            sync_drv = SyncOracleDriver(resolved_ora_cfg)
            self._store = AsyncOracleQueueStore(async_drv, notification_source=AsyncOracleNotificationSource(async_drv))
            self._sync_store = SyncOracleQueueStore(
                sync_drv, notification_source=SyncOracleNotificationSource(sync_drv)
            )

    @property
    def store(self) -> AsyncOracleQueueStore | None:
        """Active asynchronous native Oracle queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncOracleQueueStore | None:
        """Active synchronous native Oracle queue store, or ``None`` if unset."""
        return self._sync_store
