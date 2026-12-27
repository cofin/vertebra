"""SQLite task queue backend backed by native WAL stores with lazy schema initialization."""

import os
from typing import TYPE_CHECKING, Any, Final, Self

from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sqlite.queue import (
    AsyncSQLiteQueueStore,
    SyncSQLiteQueueStore,
)
from vertebra.framework.queues.backends.sql import (
    _SqlQueueBackendBase,
    decode_queue_result,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskResultRecord,
)
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Mapping

__all__ = ("SQLiteQueueBackend",)

_UNSET: Final[object] = object()


class SQLiteQueueBackend(_SqlQueueBackendBase[AsyncSQLiteQueueStore, SyncSQLiteQueueStore]):
    """SQLite queue backend using atomic BEGIN IMMEDIATE claims, WAL mode, and DLQ/event persistence."""

    __slots__ = ("_dsn", "_sqlite_config")

    _async_store_label = "AsyncSQLiteQueueStore"
    _sync_store_label = "SyncSQLiteQueueStore"
    _default_nack_delay_seconds = 0.0
    _pass_dead_letter_to_nack = True
    _pass_now_ms_to_promote = True
    _owns_sync_store_on_lazy = False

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
        queue_cfg, resolved_sqlite_cfg, resolved_dsn = self._normalize_embedded_init_config(
            config, dsn, sqlite_config, SQLiteConfig, lambda cfg: f"sqlite:///{cfg.path}"
        )
        unpacked_store, unpacked_sync_store, unpacked_driver, unpacked_sync_driver = unpack_queue_settings(
            queue_cfg, store, sync_store, driver, sync_driver
        )
        self._init_base(
            queue_cfg,
            default_backend_url=resolved_dsn or "sqlite:///:memory:",
            auto_create_schema=auto_create_schema,
        )
        self._dsn: str | None = resolved_dsn
        self._sqlite_config: SQLiteConfig | None = resolved_sqlite_cfg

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
            self._store = AsyncSQLiteQueueStore(async_drv)
            self._owns_store = True
            self._sync_store_factory = lambda: SyncSQLiteQueueStore(async_drv._sync)

    @classmethod
    def from_settings(
        cls,
        settings: QueueConfig | QueueBackendSettings,
        *,
        sqlite_config: SQLiteConfig | None = None,
        auto_create_schema: bool = True,
    ) -> Self:
        """Construct a ``SQLiteQueueBackend`` from ``QueueConfig`` or ``QueueBackendSettings``."""
        return cls(settings, sqlite_config=sqlite_config, auto_create_schema=auto_create_schema)

    @property
    def dsn(self) -> str | None:
        """Resolved SQLite DSN or path string bound to this backend."""
        return self._dsn

    @property
    def sqlite_config(self) -> SQLiteConfig | None:
        """Resolved ``SQLiteConfig`` when constructed from config or DSN."""
        return self._sqlite_config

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
            result=decode_queue_result(raw_result),
            error=str(task["error"]) if task.get("error") is not None else None,
            completed_at=(int(completed_ms) / 1000.0) if completed_ms is not None else 0.0,
        )

    async def aget_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a durable ``TaskResultRecord`` for task_id, or ``None`` if absent."""
        return await self.get_result(task_id)

    async def store_result(self, record: TaskResultRecord) -> bool:
        """Persist the serialized result payload from ``record`` onto its task row."""
        store = await self._ensure_ready()
        if record.result is None and record.status != "completed":
            return False
        return await store.store_result(record.task_id, _serialize_result(record.result))

    async def astore_result(self, record: TaskResultRecord) -> None:
        """Persist the serialized result payload from ``record`` onto its task row."""
        await self.store_result(record)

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
