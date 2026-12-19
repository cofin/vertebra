"""SQLite task queue backend backed by native WAL stores with lazy schema initialization."""

import os
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Final, Self, cast

import msgspec

from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sqlite.queue import (
    AsyncSQLiteQueueStore,
    SyncSQLiteQueueStore,
)
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    decode_envelope_bytes,
    envelope_to_queue_entry,
    error_type_and_message,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    CronLease,
    DeadLetterEntry,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskResultRecord,
    make_claim_id,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vertebra.framework.queues.base import TaskLane

__all__ = ("SQLiteQueueBackend",)

_UNSET: Final[object] = object()


class SQLiteQueueBackend(_SqlQueueBackendBase):
    """SQLite queue backend using atomic BEGIN IMMEDIATE claims, WAL mode, and DLQ/event persistence."""

    __slots__ = (
        "_auto_create_schema",
        "_claim_id",
        "_config",
        "_dsn",
        "_owned_driver",
        "_schema_ready",
        "_sqlite_config",
        "_store",
        "_sync_store",
    )

    _async_store_label = "AsyncSQLiteQueueStore"
    _sync_store_label = "SyncSQLiteQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | SQLiteConfig | str | os.PathLike[str] | None = None,
        *,
        dsn: str | os.PathLike[str] | None = None,
        sqlite_config: SQLiteConfig | None = None,
        driver: AsyncSQLiteDriver | SyncSQLiteDriver | None = None,
        sync_driver: SyncSQLiteDriver | None = None,
        store: AsyncSQLiteQueueStore | SyncSQLiteQueueStore | None = None,
        sync_store: SyncSQLiteQueueStore | None = None,
        auto_create_schema: bool = True,
    ) -> None:
        """Bind the SQLite queue backend to a DSN, SQLiteConfig, driver, or pre-built queue store."""
        queue_cfg, resolved_sqlite_cfg, resolved_dsn = _normalize_init_config(config, dsn, sqlite_config)
        unpacked_store, unpacked_sync_store, unpacked_driver, unpacked_sync_driver = unpack_queue_settings(
            queue_cfg, store, sync_store, driver, sync_driver
        )
        self._config: QueueConfig | QueueBackendSettings = queue_cfg or QueueConfig(
            backend_url=resolved_dsn or "sqlite:///:memory:"
        )
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._auto_create_schema = bool(auto_create_schema)
        self._schema_ready = not self._auto_create_schema
        self._dsn: str | None = resolved_dsn
        self._sqlite_config: SQLiteConfig | None = resolved_sqlite_cfg
        self._owned_driver: AsyncSQLiteDriver | None = None
        self._store: AsyncSQLiteQueueStore | None = None
        self._sync_store: SyncSQLiteQueueStore | None = None

        if unpacked_store is not None or unpacked_sync_store is not None:
            self._bind_stores(unpacked_store, unpacked_sync_store)
        elif unpacked_driver is not None or unpacked_sync_driver is not None:
            self._bind_drivers(unpacked_driver, unpacked_sync_driver)
        else:
            ensure_module("vertebra.db.adapters.sqlite._native", package="vertebra-core[sqlite]", extra="sqlite")
            effective_dsn = resolved_dsn
            if effective_dsn is None and resolved_sqlite_cfg is None:
                raw_url = self._config.backend_url
                if raw_url and raw_url != "memory://":
                    effective_dsn = raw_url
            final_sqlite_cfg = resolved_sqlite_cfg or _resolve_sqlite_config(effective_dsn)
            self._sqlite_config = final_sqlite_cfg
            self._dsn = effective_dsn or f"sqlite:///{final_sqlite_cfg.path}"
            async_drv = AsyncSQLiteDriver(final_sqlite_cfg)
            sync_drv = async_drv._sync
            self._owned_driver = async_drv
            self._store = AsyncSQLiteQueueStore(async_drv)
            self._sync_store = SyncSQLiteQueueStore(sync_drv)

    @classmethod
    def from_settings(
        cls,
        settings: QueueConfig | QueueBackendSettings,
        *,
        sqlite_config: SQLiteConfig | None = None,
        auto_create_schema: bool = True,
    ) -> Self:
        """Construct a ``SQLiteQueueBackend`` from ``QueueConfig`` or ``QueueBackendSettings``."""
        return cls(
            settings,
            sqlite_config=sqlite_config,
            auto_create_schema=auto_create_schema,
        )

    @property
    def dsn(self) -> str | None:
        """Resolved SQLite DSN or path string bound to this backend."""
        return self._dsn

    @property
    def sqlite_config(self) -> SQLiteConfig | None:
        """Resolved ``SQLiteConfig`` when constructed from config or DSN."""
        return self._sqlite_config

    @property
    def store(self) -> AsyncSQLiteQueueStore | None:
        """Active asynchronous native SQLite queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncSQLiteQueueStore | None:
        """Active synchronous native SQLite queue store, or ``None`` if unset."""
        return self._sync_store

    @property
    def auto_create_schema(self) -> bool:
        """Whether schema tables and indexes are lazily created on first operation."""
        return self._auto_create_schema

    async def ensure_schema(self) -> None:
        """Ensure backing SQLite queue tables, indexes, and pragmas exist."""
        store = self._require_store()
        await store.ensure_schema()
        self._schema_ready = True

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue a task envelope synchronously via the bound ``SyncSQLiteQueueStore``."""
        sync_store = self._ensure_ready_sync()
        assigned_id = sync_store.enqueue(envelope_to_queue_entry(envelope))
        if assigned_id != envelope.task_id:
            return msgspec.structs.replace(envelope, task_id=assigned_id)
        return envelope

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Insert a task envelope into the backing SQLite queue store."""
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

    async def ack(self, envelope: TaskEnvelope, *, result: Any = _UNSET) -> bool:
        """Acknowledge a claimed task envelope with attempt/worker fencing and optional result persistence."""
        store = await self._ensure_ready()
        result_bytes = _serialize_result(result) if result is not _UNSET else None
        return await store.ack(
            envelope.task_id,
            attempt=envelope.attempt,
            worker_id=self._claim_id,
            result=result_bytes,
        )

    async def release(self, envelope: TaskEnvelope, *, delay_seconds: float | None = None) -> bool:
        """Return a claimed task to ready or scheduled status without incrementing attempt."""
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
                dead_letter=True,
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
            dead_letter=False,
        )
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due scheduled jobs in the backing SQLite queue store."""
        store = await self._ensure_ready()
        now_ms = int(now * 1000) if now is not None else None
        return await store.promote_scheduled(limit=batch_size, now_ms=now_ms)

    async def heartbeat(
        self,
        envelope_or_ids: TaskEnvelope | Sequence[str],
        *,
        worker_id: str | None = None,
        lease_seconds: float | None = None,
    ) -> QueueHeartbeatResult:
        """Extend visibility leases for active claimed tasks."""
        store = await self._ensure_ready()
        task_ids: Sequence[str] = (
            (envelope_or_ids.task_id,) if isinstance(envelope_or_ids, TaskEnvelope) else envelope_or_ids
        )
        return await store.renew_claims(
            task_ids,
            worker_id=worker_id or self._claim_id,
            lease_seconds=lease_seconds if lease_seconds is not None else self._config.visibility_timeout_seconds,
        )

    async def reap_stale(self, *, lease_seconds: float | None = None, now_ms: int | None = None) -> int:
        """Reap abandoned in-flight claims back to ready or dead-letter status."""
        store = await self._ensure_ready()
        effective_lease = lease_seconds if lease_seconds is not None else self._config.visibility_timeout_seconds
        return await store.reap_stale(lease_seconds=effective_lease, now_ms=now_ms)

    async def get_task(self, task_id: str) -> dict[str, Any] | None:
        """Retrieve full task metadata and status fields for task_id."""
        store = await self._ensure_ready()
        return await store.get_task(task_id)

    async def get_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a durable ``TaskResultRecord`` for task_id, or ``None`` if absent."""
        store = await self._ensure_ready()
        task = await store.get_task(task_id)
        if task is None:
            return None
        status = str(task["status"])
        raw_result = task.get("result")
        if raw_result is None and status not in TERMINAL_STATUSES:
            return None
        completed_ms = task.get("completed_at_ms")
        return TaskResultRecord(
            task_id=str(task["task_id"]),
            status=status,
            result=_deserialize_result(raw_result) if isinstance(raw_result, bytes) else raw_result,
            error=str(task["error"]) if task.get("error") is not None else None,
            completed_at=(int(completed_ms) / 1000.0) if completed_ms is not None else 0.0,
        )

    async def aget_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a durable ``TaskResultRecord`` for task_id, or ``None`` if absent."""
        return await self.get_result(task_id)

    async def store_result(self, record: TaskResultRecord) -> bool:
        """Persist the serialized result payload from ``record`` onto its task row."""
        store = await self._ensure_ready()
        result_bytes = _serialize_result(record.result)
        return await store.store_result(record.task_id, result_bytes)

    async def astore_result(self, record: TaskResultRecord) -> None:
        """Persist the serialized result payload from ``record`` onto its task row."""
        await self.store_result(record)

    async def list_tasks(
        self,
        status: str | None = None,
        queue: str | None = None,
        lane: str | None = None,
        task_name: str | None = None,
        key: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """List task records with filtering, pagination, and exact total count."""
        store = await self._ensure_ready()
        return await store.list_tasks(
            status=status,
            queue=queue,
            lane=lane,
            task_name=task_name,
            key=key,
            limit=limit,
            offset=offset,
        )

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return per-status job counts, DLQ count, and total count."""
        store = await self._ensure_ready()
        return await store.get_statistics(queue=queue)

    async def request_cancel(self, task_id: str) -> bool:
        """Flag an active claimed task as cancel-requested in the backing SQLite store."""
        await self._ensure_ready()
        return await super().request_cancel(task_id)

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a pending or scheduled task, optionally including currently running claims."""
        store = await self._ensure_ready()
        if await store.cancel_task(task_id, include_running=include_running):
            return True
        if include_running:
            return await store.request_cancel(task_id)
        return False

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Requeue a dead-lettered, cancelled, or expired task and return its decoded envelope."""
        store = await self._ensure_ready()
        payload = await store.retry_task(task_id)
        if payload is None:
            return None
        env = decode_envelope_bytes(payload)
        return msgspec.structs.replace(env, attempt=1, scheduled_at=None, receipt_handle=None)

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """List dead-letter queue entries from ``vertebra_queue_dlq`` up to limit."""
        store = await self._ensure_ready()
        rows = await store.list_dlq(limit=limit)
        entries: list[DeadLetterEntry] = []
        for row in rows:
            error_text = str(row.get("error") or "")
            if ": " in error_text:
                err_type, err_msg = error_text.split(": ", 1)
            elif error_text:
                err_type, err_msg = "DeadLetterError", error_text
            else:
                err_type, err_msg = "DeadLetterError", "Job exceeded max retries"
            entries.append(
                DeadLetterEntry(
                    dlq_id=str(row["dlq_id"]),
                    envelope=decode_envelope_bytes(row["payload"]),
                    error_type=err_type,
                    error_message=err_msg,
                    failed_at=int(row["failed_at_ms"]) / 1000.0,
                )
            )
        return entries

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Atomically replay a dead-letter task back to ready status and return its envelope."""
        store = await self._ensure_ready()
        payload = await store.replay_dlq(dlq_id)
        if payload is None:
            return None
        env = decode_envelope_bytes(payload)
        return msgspec.structs.replace(env, attempt=1, scheduled_at=None, receipt_handle=None)

    async def purge_terminal(self, older_than_seconds: float | None = None, limit: int | None = None) -> int:
        """Purge terminal tasks older than older_than_seconds while preserving forever unique keys."""
        store = await self._ensure_ready()
        return await store.purge_terminal(older_than_seconds=older_than_seconds, limit=limit)

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Acquire or renew a cron leader lease in the backing SQLite store."""
        store = await self._ensure_ready()
        if await store.acquire_lease(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds):
            return CronLease(
                lease_key=lease_key,
                owner_id=owner_id,
                expires_at=time.time() + ttl_seconds,
                last_slot=slot,
            )
        return None

    async def renew_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Extend an active cron leader lease held by owner_id."""
        store = await self._ensure_ready()
        if await store.renew_lease(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds):
            return CronLease(
                lease_key=lease_key,
                owner_id=owner_id,
                expires_at=time.time() + ttl_seconds,
                last_slot=slot,
            )
        return None

    async def release_lease(self, lease_key: str, owner_id: str) -> bool:
        """Release a held cron leader lease matching owner_id."""
        store = await self._ensure_ready()
        return await store.release_lease(lease_key, owner_id=owner_id)

    def reserve_identity_sync(
        self,
        key: str,
        task_id: str,
        *,
        task_name: str = "",
        ttl_seconds: float | None = None,
        expires_at_ms: int | None = None,
    ) -> bool:
        """Synchronously reserve an idempotency identity key, returning True if acquired."""
        sync_store = self._ensure_ready_sync()
        existing = sync_store.reserve_identity(
            key,
            job_id=task_id,
            task_name=task_name,
            ttl_seconds=ttl_seconds,
            expires_at_ms=expires_at_ms,
        )
        return existing is None

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        task_name: str = "",
        ttl_seconds: float | None = None,
        expires_at_ms: int | None = None,
    ) -> bool:
        """Atomically reserve an idempotency identity key, returning True if acquired."""
        store = await self._ensure_ready()
        existing = await store.reserve_identity(
            key,
            job_id=task_id,
            task_name=task_name,
            ttl_seconds=ttl_seconds,
            expires_at_ms=expires_at_ms,
        )
        return existing is None

    async def has_identity(self, key: str) -> bool:
        """Return True if an active identity reservation exists for key."""
        store = await self._ensure_ready()
        return await store.has_identity(key)

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by expected_task_id."""
        store = await self._ensure_ready()
        return await store.reset_identity(key, expected_job_id=expected_task_id)

    def append_event_sync(
        self,
        task_id: str,
        event_type: str,
        payload: "bytes | str | Mapping[str, Any]" = b"",
        *,
        event_id: str | None = None,
        sequence: int | None = None,
        created_at_ms: int | None = None,
    ) -> dict[str, Any]:
        """Synchronously persist a task lifecycle event in the backing SQLite store."""
        sync_store = self._ensure_ready_sync()
        return sync_store.append_event(
            task_id,
            event_type,
            payload,
            event_id=event_id,
            sequence=sequence,
            created_at_ms=created_at_ms,
        )

    async def append_event(
        self,
        task_id: str,
        event_type: str,
        payload: "bytes | str | Mapping[str, Any]" = b"",
        *,
        event_id: str | None = None,
        sequence: int | None = None,
        created_at_ms: int | None = None,
    ) -> dict[str, Any]:
        """Persist a task lifecycle event in the backing SQLite store."""
        store = await self._ensure_ready()
        return await store.append_event(
            task_id,
            event_type,
            payload,
            event_id=event_id,
            sequence=sequence,
            created_at_ms=created_at_ms,
        )

    async def list_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """List persisted task lifecycle events ordered by ascending sequence."""
        store = await self._ensure_ready()
        return await store.list_events(
            task_id,
            event_type=event_type,
            after_sequence=after_sequence,
            limit=limit,
        )

    async def close(self) -> None:
        """Close the SQLite driver owned by this backend, leaving caller-owned resources open."""
        owned = self._owned_driver
        self._owned_driver = None
        if owned is not None:
            await owned.close()

    def _bind_stores(self, store: Any, sync_store: Any) -> None:
        if isinstance(store, SyncSQLiteQueueStore):
            self._sync_store = store
            async_drv = AsyncSQLiteDriver(store._driver.config, _client=store._driver._require_client().to_async())
            self._store = AsyncSQLiteQueueStore(
                async_drv,
                table_name=store.table_name,
                dlq_table_name=store.dlq_table_name,
                lease_table_name=store.lease_table_name,
                unique_keys_table_name=store.unique_keys_table_name,
                events_table_name=store.events_table_name,
            )
            return
        self._store = store
        if sync_store is not None:
            self._sync_store = sync_store
        elif isinstance(store, AsyncSQLiteQueueStore):
            self._sync_store = SyncSQLiteQueueStore(
                store._driver._sync,
                table_name=store.table_name,
                dlq_table_name=store.dlq_table_name,
                lease_table_name=store.lease_table_name,
                unique_keys_table_name=store.unique_keys_table_name,
                events_table_name=store.events_table_name,
            )

    def _bind_drivers(self, driver: Any, sync_driver: Any) -> None:
        if isinstance(driver, SyncSQLiteDriver):
            self._sync_store = SyncSQLiteQueueStore(driver)
            async_drv = AsyncSQLiteDriver(driver.config, _client=driver._require_client().to_async())
            self._store = AsyncSQLiteQueueStore(async_drv)
            self._sqlite_config = driver.config
            return
        if driver is not None:
            self._store = AsyncSQLiteQueueStore(driver)
            self._sqlite_config = driver.config
            self._sync_store = SyncSQLiteQueueStore(sync_driver if sync_driver is not None else driver._sync)
            return
        if sync_driver is not None:
            self._sync_store = SyncSQLiteQueueStore(sync_driver)
            async_drv = AsyncSQLiteDriver(sync_driver.config, _client=sync_driver._require_client().to_async())
            self._store = AsyncSQLiteQueueStore(async_drv)
            self._sqlite_config = sync_driver.config

    async def _ensure_ready(self) -> AsyncSQLiteQueueStore:
        store = cast("AsyncSQLiteQueueStore", self._require_store())
        if not self._schema_ready:
            await store.ensure_schema()
            self._schema_ready = True
        return store

    def _ensure_ready_sync(self) -> SyncSQLiteQueueStore:
        if self._sync_store is None:
            msg = f"Synchronous enqueue requires a configured {self._sync_store_label}"
            raise ImproperConfigurationError(msg)
        if not self._schema_ready:
            self._sync_store.ensure_schema()
            self._schema_ready = True
        return self._sync_store


def _normalize_init_config(
    config: QueueConfig | QueueBackendSettings | SQLiteConfig | str | os.PathLike[str] | None,
    dsn: str | os.PathLike[str] | None,
    sqlite_config: SQLiteConfig | None,
) -> tuple[QueueConfig | QueueBackendSettings | None, SQLiteConfig | None, str | None]:
    """Normalize positional config, DSN, and SQLiteConfig arguments into canonical components."""
    resolved_dsn = os.fspath(dsn) if dsn is not None else None
    resolved_sqlite_cfg = sqlite_config
    if isinstance(config, SQLiteConfig):
        resolved_sqlite_cfg = config
        return None, resolved_sqlite_cfg, resolved_dsn or f"sqlite:///{config.path}"
    if isinstance(config, (str, os.PathLike)):
        return None, resolved_sqlite_cfg, resolved_dsn or os.fspath(config)
    return config, resolved_sqlite_cfg, resolved_dsn


def _resolve_sqlite_config(dsn: str | None) -> SQLiteConfig:
    """Resolve a SQLite DSN URI, filesystem path, or None into a ``SQLiteConfig``."""
    if dsn is None:
        return SQLiteConfig(path=":memory:")
    trimmed = dsn.strip()
    if trimmed in ("", ":memory:", "sqlite://", "sqlite:///", "sqlite:///:memory:"):
        return SQLiteConfig(path=":memory:")
    if trimmed.startswith("sqlite:"):
        return SQLiteConfig.from_url(trimmed)
    return SQLiteConfig(path=trimmed)


def _serialize_result(result: Any) -> bytes:
    """Serialize a task return value to bytes for durable SQLite storage."""
    if result is None:
        return b"null"
    if isinstance(result, bytes):
        return result
    if isinstance(result, (bytearray, memoryview)):
        return bytes(result)
    return encode_json_bytes(result)


def _deserialize_result(raw: bytes) -> Any:
    """Decode stored result bytes from JSON when valid, falling back to raw bytes."""
    try:
        return decode_json(raw)
    except msgspec.DecodeError:
        return raw
