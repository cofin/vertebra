"""DuckDB task queue backend backed by native SQL queue stores with lazy schema initialization."""

import os
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Final, Self, cast

import msgspec

from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, SyncDuckDBDriver
from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.adapters.duckdb.queue import (
    AsyncDuckDBQueueStore,
    SyncDuckDBQueueStore,
)
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    envelope_to_queue_entry,
    error_type_and_message,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import (
    CronLease,
    DeadLetterEntry,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskRecord,
    TaskResultRecord,
    make_claim_id,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.framework.queues.base import TaskLane

__all__ = (
    "DUCKDB_QUEUE_DDL",
    "DuckDBQueueBackend",
)

DUCKDB_QUEUE_DDL: Final[str] = """
CREATE TABLE IF NOT EXISTS vertebra_queue_jobs (
    job_id VARCHAR PRIMARY KEY,
    queue VARCHAR NOT NULL,
    task_name VARCHAR NOT NULL,
    payload BLOB NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    status VARCHAR NOT NULL DEFAULT 'ready',
    scheduled_at_ms BIGINT,
    lease_until_ms BIGINT NOT NULL DEFAULT 0,
    worker_id VARCHAR,
    headers VARCHAR,
    metadata VARCHAR,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    last_error VARCHAR,
    priority INTEGER NOT NULL DEFAULT 0,
    expires_at_ms BIGINT,
    completed_at_ms BIGINT,
    heartbeat_at_ms BIGINT,
    result BLOB,
    error VARCHAR,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_claim ON vertebra_queue_jobs (queue, status, scheduled_at_ms, lease_until_ms);
CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_stale ON vertebra_queue_jobs (status, lease_until_ms);
CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_expires ON vertebra_queue_jobs (status, expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_vertebra_queue_jobs_terminal ON vertebra_queue_jobs (status, completed_at_ms);

CREATE TABLE IF NOT EXISTS vertebra_queue_leases (
    lease_key VARCHAR PRIMARY KEY,
    owner_id VARCHAR NOT NULL,
    expires_at_ms BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS vertebra_queue_unique_keys (
    unique_key VARCHAR PRIMARY KEY,
    expires_at_ms BIGINT,
    job_id VARCHAR,
    task_name VARCHAR,
    created_at_ms BIGINT
);
"""


class DuckDBQueueBackend(_SqlQueueBackendBase):
    """DuckDB task queue backend over ``SyncDuckDBQueueStore`` and ``AsyncDuckDBQueueStore``."""

    __slots__ = (
        "_auto_create_schema",
        "_claim_id",
        "_config",
        "_dsn",
        "_duckdb_config",
        "_owned_driver",
        "_owned_sync_driver",
        "_schema_ready",
        "_store",
        "_sync_store",
    )

    _async_store_label = "AsyncDuckDBQueueStore"
    _sync_store_label = "SyncDuckDBQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | DuckDBConfig | str | os.PathLike[str] | None = None,
        *,
        dsn: str | os.PathLike[str] | None = None,
        duckdb_config: DuckDBConfig | None = None,
        driver: AsyncDuckDBDriver | SyncDuckDBDriver | None = None,
        sync_driver: SyncDuckDBDriver | None = None,
        store: AsyncDuckDBQueueStore | SyncDuckDBQueueStore | None = None,
        sync_store: SyncDuckDBQueueStore | None = None,
        auto_create_schema: bool = True,
    ) -> None:
        """Bind the DuckDB queue backend to a DSN, DuckDBConfig, driver, or pre-built queue store."""
        queue_cfg, resolved_duckdb_cfg, resolved_dsn = _normalize_init_config(config, dsn, duckdb_config)
        unpacked_store, unpacked_sync_store, unpacked_driver, unpacked_sync_driver = unpack_queue_settings(
            queue_cfg, store, sync_store, driver, sync_driver
        )
        self._config: QueueConfig | QueueBackendSettings = queue_cfg or QueueConfig(
            backend_url=resolved_dsn or "duckdb:///:memory:"
        )
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._auto_create_schema = bool(auto_create_schema)
        self._schema_ready = not self._auto_create_schema
        self._dsn: str | None = resolved_dsn
        self._duckdb_config: DuckDBConfig | None = resolved_duckdb_cfg
        self._owned_driver: AsyncDuckDBDriver | None = None
        self._owned_sync_driver: SyncDuckDBDriver | None = None
        self._store: AsyncDuckDBQueueStore | None = None
        self._sync_store: SyncDuckDBQueueStore | None = None

        if unpacked_store is not None or unpacked_sync_store is not None:
            self._bind_stores(unpacked_store, unpacked_sync_store)
        elif unpacked_driver is not None or unpacked_sync_driver is not None:
            self._bind_drivers(unpacked_driver, unpacked_sync_driver)
        else:
            ensure_module("vertebra._duckdb", package="vertebra-core[duckdb]", extra="duckdb")
            effective_dsn = resolved_dsn
            if effective_dsn is None and resolved_duckdb_cfg is None:
                raw_url = self._config.backend_url
                if raw_url and raw_url != "memory://":
                    effective_dsn = raw_url
            final_duckdb_cfg = resolved_duckdb_cfg or _resolve_duckdb_config(effective_dsn)
            self._duckdb_config = final_duckdb_cfg
            self._dsn = effective_dsn or f"duckdb:///{final_duckdb_cfg.resolved_path()}"
            async_drv = AsyncDuckDBDriver(final_duckdb_cfg)
            sync_drv = SyncDuckDBDriver(final_duckdb_cfg, _client=async_drv._require_client().to_sync())
            self._owned_driver = async_drv
            self._owned_sync_driver = sync_drv
            self._store = AsyncDuckDBQueueStore(async_drv)
            self._sync_store = SyncDuckDBQueueStore(sync_drv)

    @classmethod
    def from_settings(
        cls,
        settings: QueueConfig | QueueBackendSettings,
        *,
        duckdb_config: DuckDBConfig | None = None,
        auto_create_schema: bool = True,
    ) -> Self:
        """Construct a ``DuckDBQueueBackend`` from ``QueueConfig`` or ``QueueBackendSettings``."""
        return cls(
            settings,
            duckdb_config=duckdb_config,
            auto_create_schema=auto_create_schema,
        )

    @property
    def dsn(self) -> str | None:
        """Resolved DuckDB DSN or path string bound to this backend."""
        return self._dsn

    @property
    def duckdb_config(self) -> DuckDBConfig | None:
        """Resolved ``DuckDBConfig`` when constructed from config, DSN, or driver."""
        return self._duckdb_config

    @property
    def store(self) -> AsyncDuckDBQueueStore | None:
        """Active asynchronous native DuckDB queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncDuckDBQueueStore | None:
        """Active synchronous native DuckDB queue store, or ``None`` if unset."""
        return self._sync_store

    @property
    def auto_create_schema(self) -> bool:
        """Whether schema tables and indexes are lazily created on first operation."""
        return self._auto_create_schema

    async def ensure_schema(self) -> None:
        """Ensure backing DuckDB queue tables and indexes exist."""
        store = self._require_store()
        ensure_fn = getattr(store, "ensure_schema", None)
        if callable(ensure_fn):
            await cast("Any", ensure_fn)()
        self._schema_ready = True

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue a task envelope synchronously via the bound ``SyncDuckDBQueueStore``."""
        sync_store = self._ensure_ready_sync()
        assigned_id = sync_store.enqueue(envelope_to_queue_entry(envelope))
        if assigned_id != envelope.task_id:
            return msgspec.structs.replace(envelope, task_id=assigned_id)
        return envelope

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Insert a task envelope into the backing DuckDB queue store."""
        store = await self._ensure_ready()
        assigned_id = await store.enqueue(envelope_to_queue_entry(envelope))
        if assigned_id != envelope.task_id:
            return msgspec.structs.replace(envelope, task_id=assigned_id)
        return envelope

    async def dequeue(
        self,
        lanes: "Sequence[TaskLane]",
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        """Atomically claim ready task envelopes across the specified lanes."""
        await self._ensure_ready()
        return await super().dequeue(lanes, batch_size=batch_size, timeout_seconds=timeout_seconds)

    async def ack(self, envelope: TaskEnvelope) -> bool:
        """Acknowledge a claimed task envelope with attempt and worker fencing."""
        await self._ensure_ready()
        return await super().ack(envelope)

    async def heartbeat(
        self,
        envelope_or_ids: TaskEnvelope | Sequence[str],
        *,
        worker_id: str | None = None,
        lease_seconds: float | None = None,
    ) -> QueueHeartbeatResult:
        """Extend visibility leases for active claimed tasks and report cancel requests."""
        await self._ensure_ready()
        return await super().heartbeat(
            envelope_or_ids,
            worker_id=worker_id,
            lease_seconds=lease_seconds,
        )

    async def release(self, envelope: TaskEnvelope, *, delay_seconds: float | None = None) -> bool:
        """Return a claimed task to ready status without incrementing attempt."""
        await self._ensure_ready()
        return await super().release(envelope, delay_seconds=delay_seconds)

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        """Route a failed task to dead-letter storage or reschedule with backoff."""
        store = await self._ensure_ready()
        err_type, err_msg = error_type_and_message(error)
        formatted_error = f"{err_type}: {err_msg}"
        if send_to_dlq or envelope.attempt >= envelope.max_retries:
            nacked = await store.nack(
                envelope.task_id,
                attempt=envelope.attempt,
                error=formatted_error,
                retry_delay_s=None,
                worker_id=self._claim_id,
            )
            if not nacked:
                return None
            return DeadLetterEntry(
                dlq_id=envelope.task_id,
                envelope=envelope,
                error_type=err_type,
                error_message=err_msg,
                failed_at=time.time(),
            )
        await store.nack(
            envelope.task_id,
            attempt=envelope.attempt,
            error=formatted_error,
            retry_delay_s=delay_seconds if delay_seconds is not None else 0.0,
            worker_id=self._claim_id,
        )
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due scheduled jobs in the backing DuckDB queue store."""
        store = await self._ensure_ready()
        now_ms = int(now * 1000) if now is not None else None
        return await store.promote_scheduled(limit=batch_size, now_ms=now_ms)

    async def reap_stale(self, *, lease_seconds: float | None = None) -> int:
        """Reap abandoned in-flight claims back to ready or dead-letter status."""
        store = await self._ensure_ready()
        effective_lease = lease_seconds if lease_seconds is not None else self._config.visibility_timeout_seconds
        return await store.reap_stale(lease_seconds=effective_lease)

    async def get_task(self, task_id: str) -> TaskRecord | dict[str, Any] | None:
        """Retrieve task metadata from the backing DuckDB queue store."""
        await self._ensure_ready()
        return await super().get_task(task_id)

    async def list_tasks(
        self,
        status: str | None = None,
        queue: str | None = None,
        lane: str | None = None,
        task_name: str | None = None,
        key: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[Any], int]:
        """List task records with filtering, pagination, and exact total count."""
        await self._ensure_ready()
        return await super().list_tasks(
            status=status,
            queue=queue,
            lane=lane,
            task_name=task_name,
            key=key,
            limit=limit,
            offset=offset,
        )

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status counts and DLQ count from the backing store."""
        await self._ensure_ready()
        return await super().get_statistics(queue=queue)

    async def request_cancel(self, task_id: str) -> bool:
        """Flag an active claimed task as cancel-requested in the backing store."""
        await self._ensure_ready()
        return await super().request_cancel(task_id)

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a queued task, or request cooperative cancellation for a running task."""
        await self._ensure_ready()
        return await super().cancel_task(task_id, include_running=include_running)

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Re-enqueue a failed or dead-lettered task in the backing DuckDB store."""
        await self._ensure_ready()
        return await super().retry_task(task_id)

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """Fetch dead-letter entries from the backing DuckDB queue store."""
        await self._ensure_ready()
        return await super().list_dlq(limit=limit)

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay a dead-letter task by re-enqueuing it with reset attempt count."""
        await self._ensure_ready()
        return await super().replay_dlq(dlq_id)

    async def purge_terminal(
        self,
        older_than_seconds: float | None = None,
        limit: int | None = None,
    ) -> int:
        """Purge terminal task records older than ``older_than_seconds`` up to ``limit``."""
        await self._ensure_ready()
        return await super().purge_terminal(older_than_seconds=older_than_seconds, limit=limit)

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Acquire or renew a cron leader lease in the backing DuckDB store."""
        await self._ensure_ready()
        return await super().acquire_lease(lease_key, owner_id, ttl_seconds, slot=slot)

    async def renew_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Renew lease matching active owner."""
        await self._ensure_ready()
        return await super().renew_lease(lease_key, owner_id, ttl_seconds, slot=slot)

    async def release_lease(self, lease_key: str, owner_id: str) -> bool:
        """Release a held cron leader lease matching ``owner_id``."""
        store = await self._ensure_ready()
        return await store.release_lease(lease_key, owner_id=owner_id)

    async def astore_result(self, record: TaskResultRecord) -> None:
        """Persist a task execution result in the backing DuckDB store when supported."""
        await self._ensure_ready()
        await super().astore_result(record)

    async def aget_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a durable ``TaskResultRecord`` from the backing store when supported."""
        await self._ensure_ready()
        return await super().aget_result(task_id)

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        task_name: str = "",
        ttl_seconds: float | None = None,
    ) -> bool:
        """Reserve the task identity unless another job owns it."""
        await self._ensure_ready()
        return await super().reserve_identity(
            key,
            task_id,
            task_name=task_name,
            ttl_seconds=ttl_seconds,
        )

    async def has_identity(self, key: str) -> bool:
        """Return whether a reservation is active in the backing store."""
        await self._ensure_ready()
        return await super().has_identity(key)

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Release a reservation only if the requested owner still holds it."""
        await self._ensure_ready()
        return await super().reset_identity(key, expected_task_id=expected_task_id)

    async def close(self) -> None:
        """Close the DuckDB driver owned by this backend, leaving caller-owned resources open."""
        owned = self._owned_driver
        owned_sync = self._owned_sync_driver
        self._owned_driver = None
        self._owned_sync_driver = None
        if owned is not None:
            await owned.close()
        if owned_sync is not None:
            owned_sync._closed = True
            owned_sync._bind_client(None)

    def _bind_stores(self, store: Any, sync_store: Any) -> None:
        if isinstance(store, SyncDuckDBQueueStore):
            self._sync_store = store
            client = getattr(store._driver, "_client", None)
            if client is not None and hasattr(client, "to_async"):
                async_drv = AsyncDuckDBDriver(store._driver.config, _client=client.to_async())
                self._store = AsyncDuckDBQueueStore(
                    async_drv,
                    table_name=store.table_name,
                    lease_table_name=store.lease_table_name,
                    unique_keys_table_name=store.unique_keys_table_name,
                )
            self._duckdb_config = store._driver.config
            return
        self._store = store
        if sync_store is not None:
            self._sync_store = sync_store
        elif isinstance(store, AsyncDuckDBQueueStore):
            client = getattr(store._driver, "_client", None)
            if client is not None and hasattr(client, "to_sync"):
                sync_drv = SyncDuckDBDriver(store._driver.config, _client=client.to_sync())
                self._sync_store = SyncDuckDBQueueStore(
                    sync_drv,
                    table_name=store.table_name,
                    lease_table_name=store.lease_table_name,
                    unique_keys_table_name=store.unique_keys_table_name,
                )
            self._duckdb_config = store._driver.config

    def _bind_drivers(self, driver: Any, sync_driver: Any) -> None:
        if isinstance(driver, SyncDuckDBDriver):
            self._sync_store = SyncDuckDBQueueStore(driver)
            client = getattr(driver, "_client", None)
            if client is not None and hasattr(client, "to_async"):
                async_drv = AsyncDuckDBDriver(driver.config, _client=client.to_async())
                self._store = AsyncDuckDBQueueStore(async_drv)
            self._duckdb_config = driver.config
            return
        if driver is not None:
            self._store = AsyncDuckDBQueueStore(driver)
            self._duckdb_config = getattr(driver, "config", self._duckdb_config)
            if sync_driver is not None:
                self._sync_store = SyncDuckDBQueueStore(sync_driver)
            else:
                client = getattr(driver, "_client", None)
                if client is not None and hasattr(client, "to_sync"):
                    sync_drv = SyncDuckDBDriver(driver.config, _client=client.to_sync())
                    self._sync_store = SyncDuckDBQueueStore(sync_drv)
            return
        if sync_driver is not None:
            self._sync_store = SyncDuckDBQueueStore(sync_driver)
            self._duckdb_config = getattr(sync_driver, "config", self._duckdb_config)
            client = getattr(sync_driver, "_client", None)
            if client is not None and hasattr(client, "to_async"):
                async_drv = AsyncDuckDBDriver(sync_driver.config, _client=client.to_async())
                self._store = AsyncDuckDBQueueStore(async_drv)

    async def _ensure_ready(self) -> AsyncDuckDBQueueStore:
        store = cast("AsyncDuckDBQueueStore", self._require_store())
        if not self._schema_ready:
            ensure_fn = getattr(store, "ensure_schema", None)
            if callable(ensure_fn):
                await cast("Any", ensure_fn)()
            self._schema_ready = True
        return store

    def _ensure_ready_sync(self) -> SyncDuckDBQueueStore:
        if self._sync_store is None:
            msg = f"Synchronous enqueue requires a configured {self._sync_store_label}"
            raise ImproperConfigurationError(msg)
        if not self._schema_ready:
            ensure_fn = getattr(self._sync_store, "ensure_schema", None)
            if callable(ensure_fn):
                ensure_fn()
            self._schema_ready = True
        return self._sync_store


def _normalize_init_config(
    config: QueueConfig | QueueBackendSettings | DuckDBConfig | str | os.PathLike[str] | None,
    dsn: str | os.PathLike[str] | None,
    duckdb_config: DuckDBConfig | None,
) -> tuple[QueueConfig | QueueBackendSettings | None, DuckDBConfig | None, str | None]:
    """Normalize positional config, DSN, and DuckDBConfig arguments into canonical components."""
    resolved_dsn = os.fspath(dsn) if dsn is not None else None
    resolved_duckdb_cfg = duckdb_config
    if isinstance(config, DuckDBConfig):
        resolved_duckdb_cfg = config
        return None, resolved_duckdb_cfg, resolved_dsn or f"duckdb:///{config.resolved_path()}"
    if isinstance(config, (str, os.PathLike)):
        return None, resolved_duckdb_cfg, resolved_dsn or os.fspath(config)
    return config, resolved_duckdb_cfg, resolved_dsn


def _resolve_duckdb_config(dsn: str | None) -> DuckDBConfig:
    """Resolve a DuckDB DSN URI, filesystem path, or None into a ``DuckDBConfig``."""
    if dsn is None:
        return DuckDBConfig(path=":memory:", database=":memory:")
    trimmed = dsn.strip()
    if trimmed in ("", ":memory:", "duckdb://", "duckdb:///", "duckdb:///:memory:"):
        return DuckDBConfig(path=":memory:", database=":memory:")
    if trimmed.startswith("duckdb:"):
        return DuckDBConfig.from_url(trimmed)
    if "://" in trimmed:
        msg = "DuckDBQueueBackend requires a configured DuckDB DSN, driver, or store"
        raise ImproperConfigurationError(msg)
    return DuckDBConfig(path=trimmed, database=trimmed)
