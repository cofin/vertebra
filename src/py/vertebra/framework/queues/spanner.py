"""Google Cloud Spanner distributed queue backend over SyncSpannerQueueStore and AsyncSpannerQueueStore."""

from __future__ import annotations

import asyncio
import urllib.parse
from typing import TYPE_CHECKING, Final, Literal

import msgspec

from vertebra.db.adapters.spanner._async import AsyncSpannerDriver
from vertebra.db.adapters.spanner._sync import SyncSpannerDriver
from vertebra.db.adapters.spanner.config import SpannerConfig
from vertebra.db.adapters.spanner.queue import (
    SPANNER_QUEUE_STORE_DDL_GOOGLESQL,
    SPANNER_QUEUE_STORE_DDL_SPANGRES,
    AsyncSpannerQueueStore,
    SyncSpannerQueueStore,
    compute_spanner_shard_id,
    format_spanner_receipt_handle,
    parse_spanner_receipt_handle,
)
from vertebra.framework.queues._sql import (
    _SqlQueueBackendBase,
    decode_entry_envelope,
    decode_envelope_bytes,
    error_type_and_message,
    unpack_queue_settings,
)
from vertebra.framework.queues.base import (
    CronLease,
    DeadLetterEntry,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskLane,
    make_claim_id,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra.db.driver.capabilities import QueueEntry

__all__ = (
    "CLAIM_SPANNER_JOBS_SPANGRES_SQL",
    "CLAIM_SPANNER_JOBS_SQL",
    "SPANNER_QUEUE_DDL",
    "SPANNER_QUEUE_DDL_GOOGLESQL",
    "SPANNER_QUEUE_DDL_SPANGRES",
    "UPDATE_CLAIM_SPANNER_JOBS_SPANGRES_SQL",
    "UPDATE_CLAIM_SPANNER_JOBS_SQL",
    "SpannerQueueBackend",
)

SPANNER_QUEUE_DDL_GOOGLESQL: Final[tuple[str, ...]] = SPANNER_QUEUE_STORE_DDL_GOOGLESQL
SPANNER_QUEUE_DDL_SPANGRES: Final[tuple[str, ...]] = SPANNER_QUEUE_STORE_DDL_SPANGRES
SPANNER_QUEUE_DDL: Final[str] = ";\n".join(s.strip() for s in SPANNER_QUEUE_DDL_GOOGLESQL)

CLAIM_SPANNER_JOBS_SQL: Final[str] = """
SELECT shard_id, task_id, task_name, lane, payload, attempt, max_retries,
       enqueued_at, scheduled_at, idempotency_key, traceparent
FROM vertebra_queue_jobs@{FORCE_INDEX=idx_vtb_spanner_queue_ready}
WHERE lane IN UNNEST(@lanes)
  AND (
      (status = 'pending' AND (scheduled_at IS NULL OR scheduled_at <= @now_ts))
      OR (status = 'running' AND locked_until <= @now_ts)
  )
ORDER BY COALESCE(scheduled_at, enqueued_at) ASC, enqueued_at ASC
LIMIT @batch_size
FOR UPDATE
"""

CLAIM_SPANNER_JOBS_SPANGRES_SQL: Final[str] = """
SELECT shard_id, task_id, task_name, lane, payload, attempt, max_retries,
       enqueued_at, scheduled_at, idempotency_key, traceparent
FROM vertebra_queue_jobs
WHERE lane = ANY($1)
  AND (
      (status = 'pending' AND (scheduled_at IS NULL OR scheduled_at <= $2))
      OR (status = 'running' AND locked_until <= $2)
  )
ORDER BY COALESCE(scheduled_at, enqueued_at) ASC, enqueued_at ASC
LIMIT $3
FOR UPDATE
"""

UPDATE_CLAIM_SPANNER_JOBS_SQL: Final[str] = """
UPDATE vertebra_queue_jobs
SET status = 'running',
    attempt = @attempt,
    locked_until = @locked_until,
    consumer_name = @consumer_name,
    receipt_handle = @receipt_handle
WHERE shard_id = @shard_id AND task_id = @task_id
THEN RETURN *
"""

UPDATE_CLAIM_SPANNER_JOBS_SPANGRES_SQL: Final[str] = """
UPDATE vertebra_queue_jobs
SET status = 'running',
    attempt = $1,
    locked_until = $2,
    consumer_name = $3,
    receipt_handle = $4
WHERE shard_id = $5 AND task_id = $6
RETURNING *
"""


class SpannerQueueBackend(_SqlQueueBackendBase):
    """Google Cloud Spanner queue backend over ``SyncSpannerQueueStore`` and ``AsyncSpannerQueueStore``."""

    __slots__ = (
        "_claim_id",
        "_cleanup_on_ack",
        "_config",
        "_dialect",
        "_shard_count",
        "_store",
        "_sync_store",
    )

    _async_store_label = "AsyncSpannerQueueStore"
    _sync_store_label = "SyncSpannerQueueStore"

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        spanner_config: SpannerConfig | None = None,
        driver: AsyncSpannerDriver | None = None,
        sync_driver: SyncSpannerDriver | None = None,
        store: AsyncSpannerQueueStore | None = None,
        sync_store: SyncSpannerQueueStore | None = None,
        dialect: Literal["googlesql", "spangres"] = "googlesql",
        shard_count: int = 16,
        cleanup_on_ack: bool = True,
    ) -> None:
        """Initialize the Spanner queue backend with native queue stores, drivers, or a DSN."""
        store, sync_store, driver, sync_driver = unpack_queue_settings(config, store, sync_store, driver, sync_driver)

        resolved_config = config or QueueConfig(backend_url="")
        raw_url = resolved_config.backend_url
        parsed = urllib.parse.urlparse(raw_url)
        scheme = parsed.scheme.lower()
        if scheme and scheme not in _SPANNER_SCHEMES:
            msg = f"SpannerQueueBackend requires a spanner:// backend_url, got {raw_url!r}"
            raise ImproperConfigurationError(msg)

        if (
            scheme in {"spangres", "spanner+spangres"}
            or spanner_config is not None
            and spanner_config.dialect == "spangres"
            or store is not None
            and getattr(store, "dialect", None) == "spangres"
            or driver is not None
            and getattr(driver, "dialect", None) == "spangres"
        ):
            dialect = "spangres"

        self._config = resolved_config
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._dialect: Literal["googlesql", "spangres"] = dialect
        self._shard_count = max(1, int(shard_count))
        self._cleanup_on_ack = cleanup_on_ack

        if store is not None or sync_store is not None:
            self._store: AsyncSpannerQueueStore | None = store
            self._sync_store: SyncSpannerQueueStore | None = sync_store
            return

        if driver is not None or sync_driver is not None:
            self._store = (
                AsyncSpannerQueueStore(
                    driver,
                    dialect=self._dialect,
                    shard_count=self._shard_count,
                    cleanup_on_ack=cleanup_on_ack,
                )
                if driver is not None
                else None
            )
            self._sync_store = (
                SyncSpannerQueueStore(
                    sync_driver,
                    dialect=self._dialect,
                    shard_count=self._shard_count,
                    cleanup_on_ack=cleanup_on_ack,
                )
                if sync_driver is not None
                else None
            )
            return

        ensure_module("vertebra._spanner", package="vertebra-core[spanner]", extra="spanner")
        if spanner_config is None:
            if not raw_url or raw_url in {"spanner://", "spangres://", "spanner+googlesql://", "spanner+spangres://"}:
                msg = "SpannerQueueBackend requires a configured spanner:// or spangres:// DSN, driver, or store"
                raise ImproperConfigurationError(msg)
            spanner_config = SpannerConfig.from_dsn(raw_url)
            if not (spanner_config.project_id or spanner_config.instance_id or spanner_config.database_id):
                msg = f"SpannerQueueBackend requires project, instance, and database in {raw_url!r}"
                raise ImproperConfigurationError(msg)

        async_drv = AsyncSpannerDriver(spanner_config)
        sync_drv = SyncSpannerDriver(spanner_config)
        self._dialect = spanner_config.dialect
        self._store = AsyncSpannerQueueStore(
            async_drv,
            dialect=self._dialect,
            shard_count=self._shard_count,
            cleanup_on_ack=cleanup_on_ack,
        )
        self._sync_store = SyncSpannerQueueStore(
            sync_drv,
            dialect=self._dialect,
            shard_count=self._shard_count,
            cleanup_on_ack=cleanup_on_ack,
        )

    @property
    def dialect(self) -> Literal["googlesql", "spangres"]:
        """Active Spanner SQL dialect (``googlesql`` or ``spangres``)."""
        return self._dialect

    @property
    def shard_count(self) -> int:
        """Number of hash shards partitioning queue primary keys."""
        return self._shard_count

    @property
    def store(self) -> AsyncSpannerQueueStore | None:
        """Bound asynchronous Spanner queue store, or ``None`` if unset."""
        return self._store

    @property
    def sync_store(self) -> SyncSpannerQueueStore | None:
        """Bound synchronous Spanner queue store, or ``None`` if unset."""
        return self._sync_store

    @staticmethod
    def compute_shard_id(task_id: str, shard_count: int = 16) -> int:
        """Compute a deterministic hash shard prefix to prevent monotonic key hotspots."""
        return compute_spanner_shard_id(task_id, shard_count)

    def ddl_statements(
        self,
        dialect: Literal["googlesql", "spangres"] | None = None,
    ) -> tuple[str, ...]:
        """Return the Spanner DDL statements for queue, index, DLQ, and lease tables."""
        target = dialect or self._dialect
        if target == "spangres":
            return SPANNER_QUEUE_DDL_SPANGRES
        return SPANNER_QUEUE_DDL_GOOGLESQL

    def claim_sql(self, dialect: Literal["googlesql", "spangres"] | None = None) -> str:
        """Return the ``SELECT ... FOR UPDATE`` SQL statement for ``dialect``."""
        target = dialect or self._dialect
        if target == "spangres":
            return CLAIM_SPANNER_JOBS_SPANGRES_SQL
        return CLAIM_SPANNER_JOBS_SQL

    def update_claim_sql(self, dialect: Literal["googlesql", "spangres"] | None = None) -> str:
        """Return the ``UPDATE ... THEN RETURN *`` / ``RETURNING *`` claim statement for ``dialect``."""
        target = dialect or self._dialect
        if target == "spangres":
            return UPDATE_CLAIM_SPANNER_JOBS_SPANGRES_SQL
        return UPDATE_CLAIM_SPANNER_JOBS_SQL

    async def dequeue(
        self,
        lanes: Sequence[TaskLane] = ("io",),
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
        visibility_timeout_s: float | None = None,
    ) -> list[TaskEnvelope]:
        """Claim up to ``batch_size`` ready jobs atomically via the native Spanner queue store."""
        store = self._require_store()
        vis_timeout = (
            visibility_timeout_s if visibility_timeout_s is not None else self._config.visibility_timeout_seconds
        )
        lane_names = [str(lane) for lane in lanes]
        entries = await store.claim(
            lane_names,
            limit=batch_size,
            worker_id=self._claim_id,
            lease_seconds=vis_timeout,
        )
        if not entries and timeout_seconds > 0:
            due_delay = await store.next_due_delay(lane_names)
            poll_sleep = min(timeout_seconds, self._config.poll_interval_seconds)
            if due_delay is not None:
                poll_sleep = min(poll_sleep, max(0.01, due_delay))
            await asyncio.sleep(poll_sleep)
            entries = await store.claim(
                lane_names,
                limit=batch_size,
                worker_id=self._claim_id,
                lease_seconds=vis_timeout,
            )
        return [self._entry_to_envelope(e, self._shard_count) for e in entries]

    async def ack(self, envelope: TaskEnvelope | str) -> bool:
        """Delete or mark acknowledged a claimed job row with attempt and worker fencing."""
        _shard_id, task_id, attempt = self._resolve_target(envelope)
        if not task_id:
            return False
        return bool(await self._require_store().ack(task_id, attempt=attempt, worker_id=self._claim_id))

    async def release(self, envelope: TaskEnvelope | str, *, delay_seconds: float | None = None) -> bool:
        """Return a claimed job to pending status without incrementing attempt on next claim."""
        _shard_id, task_id, attempt = self._resolve_target(envelope)
        if not task_id:
            return False
        return bool(
            await self._require_store().release(
                task_id,
                attempt=attempt,
                worker_id=self._claim_id,
                delay_seconds=delay_seconds,
            )
        )

    async def nack(
        self,
        envelope: TaskEnvelope | str,
        *,
        error: Exception | str = "",
        delay_seconds: float | None = None,
        retry_delay_s: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        """Route a failed job to ``vertebra_queue_dlq`` or reschedule with backoff, fenced on active owner."""
        err_type, err_msg = error_type_and_message(error)
        delay = delay_seconds if delay_seconds is not None else (retry_delay_s if retry_delay_s is not None else 1.0)
        _shard_id, task_id, attempt = self._resolve_target(envelope)
        if not task_id:
            return None
        ok, dlq_row = await self._require_store().nack_with_dlq(
            task_id,
            attempt=attempt,
            error_type=err_type,
            error_message=err_msg,
            retry_delay_s=None if send_to_dlq else delay,
            force_dlq=send_to_dlq,
            worker_id=self._claim_id,
        )
        if not ok or dlq_row is None:
            return None
        resolved_env = envelope if isinstance(envelope, TaskEnvelope) else decode_envelope_bytes(dlq_row["payload"])
        return DeadLetterEntry(
            dlq_id=str(dlq_row["dlq_id"]),
            envelope=resolved_env,
            error_type=err_type,
            error_message=err_msg,
            failed_at=float(dlq_row["failed_at"]),
        )

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """Fetch dead-letter entries from ``vertebra_queue_dlq``."""
        rows = await self._require_store().list_dlq_rows(limit=limit)
        return [
            DeadLetterEntry(
                dlq_id=str(row["dlq_id"]),
                envelope=decode_envelope_bytes(row["payload"]),
                error_type=str(row["error_type"]),
                error_message=str(row["error_message"]),
                failed_at=float(row["failed_at"]),
            )
            for row in rows
        ]

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Re-enqueue a task from the dead-letter queue and remove its DLQ entry."""
        store = self._require_store()
        row = await store.pop_dlq_row(dlq_id)
        if row is None:
            return None
        env = decode_envelope_bytes(row["payload"])
        if env.idempotency_key:
            await store.release_unique_key(env.idempotency_key)
        replayed = msgspec.structs.replace(env, attempt=1, scheduled_at=None, receipt_handle=None)
        return await self.enqueue(replayed)

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str = "",
        ttl_seconds: float = 30.0,
        *,
        slot: str | None = None,
        holder_id: str | None = None,
        ttl_s: float | None = None,
    ) -> CronLease | None:
        """Conditionally acquire or renew ``lease_key`` without stealing active foreign leases."""
        effective_owner = holder_id or owner_id
        effective_ttl = ttl_s if ttl_s is not None else ttl_seconds
        rec = await self._require_store().acquire_lease_record(
            lease_key,
            owner_id=effective_owner,
            ttl_seconds=effective_ttl,
            slot=slot,
        )
        if rec is None:
            return None
        return CronLease(
            lease_key=str(rec["lease_key"]),
            owner_id=str(rec["owner_id"]),
            expires_at=float(rec["expires_at"]),
            last_slot=rec.get("last_slot"),
        )

    async def acquire_cron_lease(
        self,
        lease_key: str,
        owner_id: str = "",
        ttl_seconds: float = 30.0,
        *,
        slot: str | None = None,
        holder_id: str | None = None,
        ttl_s: float | None = None,
    ) -> CronLease | None:
        """Acquire a distributed cron leader lease."""
        return await self.acquire_lease(
            lease_key,
            owner_id,
            ttl_seconds,
            slot=slot,
            holder_id=holder_id,
            ttl_s=ttl_s,
        )

    async def renew_lease(
        self,
        lease_key: str | CronLease,
        owner_id: str = "",
        ttl_seconds: float = 30.0,
        *,
        slot: str | None = None,
        ttl_s: float | None = None,
    ) -> CronLease | None:
        """Renew an active cron leader lease in ``vertebra_queue_leases``."""
        if isinstance(lease_key, CronLease):
            effective_ttl = ttl_s if ttl_s is not None else ttl_seconds
            return await self.acquire_lease(
                lease_key.lease_key,
                lease_key.owner_id,
                effective_ttl,
                slot=slot or lease_key.last_slot,
            )
        effective_ttl = ttl_s if ttl_s is not None else ttl_seconds
        return await self.acquire_lease(lease_key, owner_id, effective_ttl, slot=slot)

    async def renew_cron_lease(
        self,
        lease_key: str | CronLease,
        owner_id: str = "",
        ttl_seconds: float = 30.0,
        *,
        slot: str | None = None,
        ttl_s: float | None = None,
    ) -> CronLease | None:
        """Renew an active cron leader lease."""
        return await self.renew_lease(lease_key, owner_id, ttl_seconds, slot=slot, ttl_s=ttl_s)

    def _resolve_target(self, envelope_or_handle: TaskEnvelope | str) -> tuple[int, str, int]:
        if isinstance(envelope_or_handle, TaskEnvelope):
            if envelope_or_handle.receipt_handle:
                parsed = parse_spanner_receipt_handle(envelope_or_handle.receipt_handle, self._shard_count)
                if parsed is not None:
                    return parsed
            shard_id = self.compute_shard_id(envelope_or_handle.task_id, self._shard_count)
            return shard_id, envelope_or_handle.task_id, max(1, int(envelope_or_handle.attempt))
        parsed = parse_spanner_receipt_handle(envelope_or_handle, self._shard_count)
        if parsed is not None:
            return parsed
        return 0, "", 1

    @staticmethod
    def _entry_to_envelope(entry: QueueEntry, shard_count: int) -> TaskEnvelope:
        shard_id = compute_spanner_shard_id(entry.job_id, shard_count)
        handle = format_spanner_receipt_handle(shard_id, entry.job_id, entry.attempt)
        return decode_entry_envelope(entry, receipt_handle=handle)


_SPANNER_SCHEMES: Final[frozenset[str]] = frozenset({"spanner", "spanner+googlesql", "spangres", "spanner+spangres"})
