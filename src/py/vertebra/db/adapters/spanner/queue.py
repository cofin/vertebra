"""Cloud Spanner synchronous and asynchronous queue stores across GoogleSQL and Spangres."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Literal

from vertebra.db.adapters.spanner._farmhash import farm_fingerprint64
from vertebra.db.adapters.spanner._queue_schema import (
    SPANNER_QUEUE_STORE_DDL_GOOGLESQL,
    SPANNER_QUEUE_STORE_DDL_SPANGRES,
)
from vertebra.db.adapters.spanner._queue_sql import (
    _build_ack_dml as _build_ack_dml,
)
from vertebra.db.adapters.spanner._queue_sql import (
    _build_assign_worker_dml,
    _build_cancel_dml,
    _build_claim_select,
    _build_claim_update,
    _build_cleanup_expired_unique_keys,
    _build_cleanup_terminal_dml,
    _build_cleanup_terminal_select,
    _build_clear_scheduled_dml,
    _build_delete_by_pk_dml,
    _build_due_scheduled_select,
    _build_expire_by_pk_dml,
    _build_expire_overdue_dml,
    _build_get_entry_by_key,
    _build_get_job,
    _build_get_reservation,
    _build_heartbeat_dml,
    _build_idempotency_lookup,
    _build_insert_dlq,
    _build_insert_job,
    _build_insert_reservation,
    _build_interrupt_task_dml,
    _build_job_for_update,
    _build_list_jobs,
    _build_next_due_query,
    _build_null_heartbeat_dml,
    _build_overdue_select,
    _build_reap_stale_dml,
    _build_reservation_for_update,
    _build_reset_identity,
    _build_touch_heartbeat_dml,
    _build_update_reservation,
    _encode_payload,
    _normalize_status_filter,
    _render_spanner_sql,
    _row_to_entry,
)
from vertebra.db.adapters.spanner._queue_sql import (
    _build_mark_dead_letter as _build_mark_dead_letter,
)
from vertebra.db.adapters.spanner._queue_sql import (
    _build_release_dml as _build_release_dml,
)
from vertebra.db.adapters.spanner._queue_sql import (
    _build_reschedule_job as _build_reschedule_job,
)
from vertebra.db.driver._queue_rows import row_to_reservation, serialize_headers
from vertebra.db.driver.capabilities import AsyncQueueStore, QueueEntry, QueueReservation, SyncQueueStore
from vertebra.utils.text import validate_identifier
from vertebra.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Sequence

    from vertebra.db.adapters.spanner._async import AsyncSpannerDriver
    from vertebra.db.adapters.spanner._sync import SyncSpannerDriver
    from vertebra.db.adapters.spanner.transactions import (
        AsyncSpannerTransaction,
        SyncSpannerTransaction,
    )

__all__ = (
    "AsyncSpannerQueueStore",
    "SPANNER_QUEUE_STORE_DDL_GOOGLESQL",
    "SPANNER_QUEUE_STORE_DDL_SPANGRES",
    "SyncSpannerQueueStore",
    "compute_spanner_shard_id",
    "farm_fingerprint64",
    "format_spanner_receipt_handle",
    "parse_spanner_receipt_handle",
)


def compute_spanner_shard_id(task_id: str, shard_count: int = 16) -> int:
    """Compute a deterministic FarmHash shard prefix matching ``MOD(ABS(FARM_FINGERPRINT(task_id)), shard_count)``."""
    return abs(farm_fingerprint64(task_id)) % max(1, shard_count)


def format_spanner_receipt_handle(shard_id: int, task_id: str, attempt: int) -> str:
    """Encode a deterministic stateless receipt token carrying ``(shard_id, task_id, attempt)``."""
    return f"spn:{shard_id}:{task_id}:{attempt}"


def parse_spanner_receipt_handle(
    receipt_handle: str,
    shard_count: int = 16,
) -> tuple[int, str, int] | None:
    """Decode a deterministic Spanner receipt token into ``(shard_id, task_id, attempt)``."""
    if not receipt_handle.startswith("spn:"):
        return None
    rest = receipt_handle[4:]
    shard_part, sep_first, tail = rest.partition(":")
    if not sep_first:
        return None
    task_part, sep_last, attempt_part = tail.rpartition(":")
    if not sep_last or not task_part:
        return None
    try:
        parsed_shard = int(shard_part)
        parsed_attempt = int(attempt_part)
    except ValueError:
        return None
    if parsed_shard < 0:
        parsed_shard = compute_spanner_shard_id(task_part, shard_count)
    return parsed_shard, task_part, max(1, parsed_attempt)


class _BaseSpannerQueueStore:
    """Shared non-I/O query planning and row parsing for synchronous and asynchronous Spanner queue stores."""

    __slots__ = ("_cleanup_on_ack", "_dialect", "_driver", "_shard_count", "_table_name")

    _driver: Any
    _dialect: Literal["googlesql", "spangres"]
    _shard_count: int
    _cleanup_on_ack: bool
    _table_name: str

    def _init_store(
        self,
        driver: Any,
        *,
        dialect: Literal["googlesql", "spangres"] | None = None,
        shard_count: int = 16,
        cleanup_on_ack: bool = True,
        table_name: str = "vertebra_queue_jobs",
    ) -> None:
        self._driver = driver
        resolved_dialect = dialect or getattr(driver, "dialect", "googlesql")
        self._dialect = (
            "spangres" if str(resolved_dialect).lower() in {"spangres", "postgres", "postgresql", "pg"} else "googlesql"
        )
        self._shard_count = max(1, int(shard_count))
        self._cleanup_on_ack = cleanup_on_ack
        self._table_name = validate_identifier(table_name, "table_name")

    @property
    def dialect(self) -> Literal["googlesql", "spangres"]:
        """Return the active Spanner SQL dialect."""
        return self._dialect

    @property
    def shard_count(self) -> int:
        """Return the configured primary-key hash shard count."""
        return self._shard_count

    @property
    def _is_pg(self) -> bool:
        return self._dialect == "spangres"

    def _schema_ddls(self) -> list[str]:
        statements = SPANNER_QUEUE_STORE_DDL_SPANGRES if self._is_pg else SPANNER_QUEUE_STORE_DDL_GOOGLESQL
        return [ddl.replace("vertebra_queue_jobs", self._table_name) for ddl in statements]

    def _shard_for(self, job_id: str) -> int:
        return compute_spanner_shard_id(job_id, self._shard_count)

    def _prepare_insert_entry(self, entry: QueueEntry, now: float) -> tuple[str, str | None, tuple[str, Any]]:
        jid = entry.job_id or uuid4().hex
        idem_key = entry.headers.get("idempotency_key") or entry.headers.get("key")
        stmt = _build_insert_job(
            self._table_name,
            shard_id=self._shard_for(jid),
            task_id=jid,
            task_name=entry.task_name,
            lane=entry.queue,
            payload=_encode_payload(entry.payload),
            attempt=max(0, int(entry.attempt) - 1),
            max_retries=max(1, int(entry.max_attempts)),
            scheduled_at=entry.scheduled_at_ms / 1000.0 if entry.scheduled_at_ms is not None else None,
            enqueued_at=now,
            idempotency_key=idem_key,
            traceparent=entry.headers.get("traceparent"),
            headers=serialize_headers(entry.headers),
            priority=int(entry.priority),
            expires_at_ms=entry.expires_at_ms,
            completed_at_ms=entry.completed_at_ms,
            worker_id=entry.worker_id,
            heartbeat_at_ms=entry.heartbeat_at_ms,
            result=_encode_payload(entry.result) if entry.result is not None else None,
            error=entry.error,
            is_pg=self._is_pg,
        )
        return jid, idem_key, stmt

    def _plan_claim_job_update(
        self,
        row: dict[str, Any] | None,
        *,
        shard_id: int,
        job_id: str,
        worker_id: str,
        lease_seconds: float,
        expected_attempt: int | None,
    ) -> tuple[str, Any] | None:
        if row is None:
            return None
        now = time.time()
        status = str(row.get("status", ""))
        sched = row.get("scheduled_at")
        locked = row.get("locked_until")
        is_ready = status == "pending" and (sched is None or float(sched) <= now)
        is_expired = (
            status == "running"
            and locked is not None
            and float(locked) <= now
            and int(row.get("attempt", 0)) < int(row.get("max_retries", 1))
        )
        if not (is_ready or is_expired):
            return None
        next_attempt = int(row.get("attempt", 0)) + 1
        if expected_attempt is not None and next_attempt != expected_attempt:
            return None
        return _build_claim_update(
            self._table_name,
            shard_id=shard_id,
            task_id=job_id,
            locked_until=now + float(lease_seconds),
            consumer_name=worker_id,
            receipt_handle=format_spanner_receipt_handle(shard_id, job_id, next_attempt),
            is_pg=self._is_pg,
        )

    def _plan_nack(
        self,
        row: dict[str, Any] | None,
        *,
        shard_id: int,
        job_id: str,
        attempt: int,
        error_type: str,
        error_message: str,
        retry_delay_s: float | None,
        force_dlq: bool,
        worker_id: str | None = None,
    ) -> tuple[list[tuple[str, Any]], dict[str, Any] | None] | None:
        if row is None or str(row.get("status")) != "running" or int(row.get("attempt", 0)) != attempt:
            return None
        if worker_id is not None and str(row.get("consumer_name") or "") != worker_id:
            return None
        now = time.time()
        is_pg = self._is_pg
        combined_error = f"{error_type}: {error_message}" if error_type else error_message
        max_retries = int(row.get("max_retries", 1))
        if force_dlq or retry_delay_s is None or attempt >= max_retries:
            dlq_id = uuid4().hex
            task_name = str(row["task_name"])
            lane = str(row["lane"])
            payload = str(row["payload"])
            stmts = [
                _build_insert_dlq(
                    dlq_id=dlq_id,
                    shard_id=shard_id,
                    task_id=job_id,
                    task_name=task_name,
                    lane=lane,
                    payload=payload,
                    error_type=error_type,
                    error_message=error_message,
                    failed_at=now,
                    is_pg=is_pg,
                ),
                _build_mark_dead_letter(
                    self._table_name,
                    shard_id=shard_id,
                    task_id=job_id,
                    attempt=attempt,
                    last_error=combined_error,
                    completed_at_ms=int(now * 1000),
                    worker_id=worker_id,
                    is_pg=is_pg,
                ),
            ]
            return stmts, {
                "dlq_id": dlq_id,
                "shard_id": shard_id,
                "task_id": job_id,
                "task_name": task_name,
                "lane": lane,
                "payload": payload,
                "error_type": error_type,
                "error_message": error_message,
                "failed_at": now,
            }
        return [
            _build_reschedule_job(
                self._table_name,
                shard_id=shard_id,
                task_id=job_id,
                attempt=attempt,
                scheduled_at=now + max(0.0, float(retry_delay_s)),
                last_error=combined_error,
                worker_id=worker_id,
                is_pg=is_pg,
            )
        ], None

    def _plan_heartbeat_batch(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> list[tuple[str, Any]]:
        locked_until = time.time() + float(lease_seconds)
        is_pg = self._is_pg
        return [
            _build_heartbeat_dml(
                self._table_name,
                shard_id=self._shard_for(jid),
                task_id=jid,
                worker_id=worker_id,
                locked_until=locked_until,
                is_pg=is_pg,
            )
            for jid in job_ids
        ]

    def _plan_touch_heartbeat_batch(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> list[tuple[str, Any]]:
        is_pg = self._is_pg
        return [
            _build_touch_heartbeat_dml(
                self._table_name,
                shard_id=self._shard_for(jid),
                task_id=jid,
                heartbeat_at_ms=heartbeat_at_ms,
                is_pg=is_pg,
            )
            for jid in job_ids
        ]

    def _plan_null_heartbeat_batch(self, job_ids: Sequence[str]) -> list[tuple[str, Any]]:
        is_pg = self._is_pg
        return [
            _build_null_heartbeat_dml(
                self._table_name,
                shard_id=self._shard_for(jid),
                task_id=jid,
                is_pg=is_pg,
            )
            for jid in job_ids
        ]

    def _render(
        self, template: str, params: dict[str, Any], *, pg_order: tuple[str, ...] | None = None
    ) -> tuple[str, Any]:
        return _render_spanner_sql(template, params, is_pg=self._is_pg, pg_order=pg_order)

    @staticmethod
    def _reserve_unique_pg(key: str, ttl_seconds: float) -> tuple[str, tuple[Any, ...]]:
        now = time.time()
        sql = """
        INSERT INTO vertebra_queue_unique_keys (unique_key, expires_at)
        VALUES ($1, $2)
        ON CONFLICT (unique_key) DO UPDATE
        SET expires_at = EXCLUDED.expires_at
        WHERE vertebra_queue_unique_keys.expires_at <= $3
        RETURNING unique_key
        """
        return sql, (key, now + float(ttl_seconds), now)

    @staticmethod
    def _acquire_lease_pg(
        lease_key: str, *, owner_id: str, ttl_seconds: float, slot: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        now = time.time()
        sql = """
        INSERT INTO vertebra_queue_leases (lease_key, owner_id, expires_at, last_slot)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (lease_key) DO UPDATE
        SET owner_id = EXCLUDED.owner_id,
            expires_at = EXCLUDED.expires_at,
            last_slot = COALESCE(EXCLUDED.last_slot, vertebra_queue_leases.last_slot)
        WHERE vertebra_queue_leases.expires_at <= $5
           OR vertebra_queue_leases.owner_id = EXCLUDED.owner_id
        RETURNING lease_key, owner_id, expires_at, last_slot
        """
        return sql, (lease_key, owner_id, now + float(ttl_seconds), slot, now)


class SyncSpannerQueueStore(_BaseSpannerQueueStore, SyncQueueStore):
    """Synchronous Cloud Spanner queue store backed by interactive ``ReadWrite`` transactions."""

    __slots__ = ()

    _driver: SyncSpannerDriver

    def __init__(
        self,
        driver: SyncSpannerDriver,
        *,
        dialect: Literal["googlesql", "spangres"] | None = None,
        shard_count: int = 16,
        cleanup_on_ack: bool = True,
        table_name: str = "vertebra_queue_jobs",
    ) -> None:
        """Initialize the synchronous Spanner queue store."""
        self._init_store(
            driver, dialect=dialect, shard_count=shard_count, cleanup_on_ack=cleanup_on_ack, table_name=table_name
        )

    def ensure_schema(self) -> None:
        """Idempotently create queue, index, DLQ, lease, and unique-key tables."""
        for ddl in self._schema_ddls():
            self._driver.execute(ddl)

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry inside a Spanner transaction and return its ``job_id``."""
        jid, idem_key, (ins_sql, ins_params) = self._prepare_insert_entry(entry, time.time())

        def _tx_enqueue(tx: SyncSpannerTransaction) -> str:
            if idem_key:
                existing = tx.select_one_or_none(
                    *_build_idempotency_lookup(self._table_name, idem_key, is_pg=self._is_pg)
                )
                if existing is not None:
                    return str(existing["task_id"])
            tx.execute(ins_sql, ins_params)
            return jid

        return self._driver.run_in_transaction(_tx_enqueue)

    def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Bulk-enqueue job entries inside one interactive ``ReadWrite`` transaction."""
        if not entries:
            return []
        now = time.time()

        def _tx_enqueue_many(tx: SyncSpannerTransaction) -> list[str]:
            assigned: list[str] = []
            batch_statements: list[tuple[str, Any]] = []
            for entry in entries:
                jid, idem_key, stmt = self._prepare_insert_entry(entry, now)
                if idem_key:
                    existing = tx.select_one_or_none(
                        *_build_idempotency_lookup(self._table_name, idem_key, is_pg=self._is_pg)
                    )
                    if existing is not None:
                        assigned.append(str(existing["task_id"]))
                        continue
                batch_statements.append(stmt)
                assigned.append(jid)
            if batch_statements:
                tx.execute_batch_dml(batch_statements)
            return assigned

        return self._driver.run_in_transaction(_tx_enqueue_many)

    def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically lock and claim ready jobs inside an interactive ``ReadWrite`` transaction."""
        if not queues or limit <= 0:
            return []
        lane_list = [str(q) for q in queues]
        batch_limit = int(limit)

        def _tx_claim(tx: SyncSpannerTransaction) -> list[QueueEntry]:
            now = time.time()
            locked_until = now + float(lease_seconds)
            candidates = tx.select(
                *_build_claim_select(
                    self._table_name, lanes=lane_list, now_ts=now, batch_size=batch_limit, is_pg=self._is_pg
                )
            )
            claimed: list[QueueEntry] = []
            for cand in candidates:
                c_shard = int(cand["shard_id"])
                c_task_id = str(cand["task_id"])
                next_attempt = int(cand.get("attempt", 0)) + 1
                updated_rows = tx.select(
                    *_build_claim_update(
                        self._table_name,
                        shard_id=c_shard,
                        task_id=c_task_id,
                        locked_until=locked_until,
                        consumer_name=worker_id,
                        receipt_handle=format_spanner_receipt_handle(c_shard, c_task_id, next_attempt),
                        is_pg=self._is_pg,
                    )
                )
                if updated_rows:
                    claimed.append(_row_to_entry(updated_rows[0]))
            return claimed

        return self._driver.run_in_transaction(_tx_claim)

    def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically lock and claim a specific ready job by ``job_id``."""
        shard_id = self._shard_for(job_id)

        def _tx_claim_job(tx: SyncSpannerTransaction) -> QueueEntry | None:
            row = tx.select_one_or_none(
                *_build_job_for_update(self._table_name, shard_id=shard_id, task_id=job_id, is_pg=self._is_pg)
            )
            upd = self._plan_claim_job_update(
                row,
                shard_id=shard_id,
                job_id=job_id,
                worker_id=worker_id,
                lease_seconds=lease_seconds,
                expected_attempt=expected_attempt,
            )
            if upd is None:
                return None
            updated_rows = tx.select(*upd)
            return _row_to_entry(updated_rows[0]) if updated_rows else None

        return self._driver.run_in_transaction(_tx_claim_job)

    def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Acknowledge a fenced ``(job_id, attempt, worker_id)`` claim."""
        return bool(
            self._driver.execute(
                *_build_ack_dml(
                    self._table_name,
                    shard_id=self._shard_for(job_id),
                    task_id=job_id,
                    attempt=attempt,
                    cleanup=self._cleanup_on_ack,
                    completed_at_ms=int(time.time() * 1000),
                    worker_id=worker_id,
                    is_pg=self._is_pg,
                )
            )
            > 0
        )

    def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Record a failed ``(job_id, attempt, worker_id)`` execution and schedule retry or dead-lettering."""
        return self.nack_with_dlq(
            job_id,
            attempt=attempt,
            error_type="TaskExecutionError",
            error_message=error,
            retry_delay_s=retry_delay_s,
            force_dlq=retry_delay_s is None,
            worker_id=worker_id,
        )[0]

    def nack_with_dlq(
        self,
        job_id: str,
        *,
        attempt: int,
        error_type: str,
        error_message: str,
        retry_delay_s: float | None = None,
        force_dlq: bool = False,
        worker_id: str | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        """Execute attempt- and worker-fenced retry or DLQ routing inside one ``ReadWrite`` transaction."""
        shard_id = self._shard_for(job_id)

        def _tx_nack(tx: SyncSpannerTransaction) -> tuple[bool, dict[str, Any] | None]:
            row = tx.select_one_or_none(
                *_build_job_for_update(self._table_name, shard_id=shard_id, task_id=job_id, is_pg=self._is_pg)
            )
            plan = self._plan_nack(
                row,
                shard_id=shard_id,
                job_id=job_id,
                attempt=attempt,
                error_type=error_type,
                error_message=error_message,
                retry_delay_s=retry_delay_s,
                force_dlq=force_dlq,
                worker_id=worker_id,
            )
            if plan is None:
                return False, None
            stmts, dlq_record = plan
            for sql, params in stmts:
                tx.execute(sql, params)
            return True, dlq_record

        return self._driver.run_in_transaction(_tx_nack)

    def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job to pending status without incrementing attempt on next claim."""
        scheduled_at = time.time() + float(delay_seconds) if delay_seconds is not None and delay_seconds > 0 else None
        return bool(
            self._driver.execute(
                *_build_release_dml(
                    self._table_name,
                    shard_id=self._shard_for(job_id),
                    task_id=job_id,
                    attempt=attempt,
                    released_attempt=max(0, attempt - 1),
                    scheduled_at=scheduled_at,
                    worker_id=worker_id,
                    is_pg=self._is_pg,
                )
            )
            > 0
        )

    def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend visibility leases for active ``(job_ids, worker_id)`` claims."""
        if not job_ids:
            return 0
        return int(
            sum(
                self._driver.execute_batch_dml(
                    self._plan_heartbeat_batch(job_ids, worker_id=worker_id, lease_seconds=lease_seconds)
                )
            )
        )

    def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Reap expired ``running`` claims back into ``pending`` status."""
        _ = lease_seconds
        return int(
            self._driver.execute(*_build_reap_stale_dml(self._table_name, now_ts=time.time(), is_pg=self._is_pg))
        )

    def promote_scheduled(self, *, limit: int = 100) -> int:
        """Clear ``scheduled_at`` on up to ``limit`` due ``pending`` jobs."""
        max_rows = max(1, int(limit))

        def _tx_promote(tx: SyncSpannerTransaction) -> int:
            due = tx.select(
                *_build_due_scheduled_select(self._table_name, now_ts=time.time(), limit=max_rows, is_pg=self._is_pg)
            )
            if not due:
                return 0
            return sum(
                tx.execute_batch_dml(
                    [
                        _build_clear_scheduled_dml(
                            self._table_name, shard_id=int(r["shard_id"]), task_id=str(r["task_id"]), is_pg=self._is_pg
                        )
                        for r in due
                    ]
                )
            )

        return int(self._driver.run_in_transaction(_tx_promote))

    def cancel(self, job_id: str) -> bool:
        """Cancel a ``pending`` or ``running`` job."""
        return bool(
            self._driver.execute(
                *_build_cancel_dml(
                    self._table_name,
                    shard_id=self._shard_for(job_id),
                    task_id=job_id,
                    completed_at_ms=int(time.time() * 1000),
                    is_pg=self._is_pg,
                )
            )
            > 0
        )

    def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a queue entry by ``job_id``."""
        row = self._driver.select_one_or_none(
            *_build_get_job(self._table_name, shard_id=self._shard_for(job_id), task_id=job_id, is_pg=self._is_pg)
        )
        return _row_to_entry(row) if row is not None else None

    def get_entry_status(self, job_id: str) -> str | None:
        """Retrieve the current status string of ``job_id``, or ``None`` if absent."""
        row = self._driver.select_one_or_none(
            *_build_get_job(self._table_name, shard_id=self._shard_for(job_id), task_id=job_id, is_pg=self._is_pg)
        )
        return str(row["status"]) if row is not None and row.get("status") is not None else None

    def list_entries(
        self, queue: str | None = None, *, status: str | None = None, limit: int = 100
    ) -> list[QueueEntry]:
        """List queue entries matching optional ``queue`` and ``status`` up to ``limit``."""
        rows = self._driver.select(
            *_build_list_jobs(
                self._table_name, lane=queue, status=_normalize_status_filter(status), limit=limit, is_pg=self._is_pg
            )
        )
        return [_row_to_entry(r) for r in rows]

    def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete terminal queue records completed before ``before_ms`` while preserving forever reservations."""
        if limit is not None and limit <= 0:
            return 0

        def _tx_cleanup(tx: SyncSpannerTransaction) -> int:
            if limit is not None:
                rows = tx.select(
                    *_build_cleanup_terminal_select(
                        self._table_name, before_ms=before_ms, limit=limit, is_pg=self._is_pg
                    )
                )
                deleted = (
                    sum(
                        tx.execute_batch_dml(
                            [
                                _build_delete_by_pk_dml(
                                    self._table_name,
                                    shard_id=int(r["shard_id"]),
                                    task_id=str(r["task_id"]),
                                    is_pg=self._is_pg,
                                )
                                for r in rows
                            ]
                        )
                    )
                    if rows
                    else 0
                )
            else:
                deleted = tx.execute(
                    *_build_cleanup_terminal_dml(self._table_name, before_ms=before_ms, is_pg=self._is_pg)
                )
            tx.execute(*_build_cleanup_expired_unique_keys(before_ms=before_ms, is_pg=self._is_pg))
            return deleted

        return int(self._driver.run_in_transaction(_tx_cleanup))

    def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve a queue entry matching idempotency or reservation ``key`` and optional ``queue``."""
        row = self._driver.select_one_or_none(
            *_build_get_entry_by_key(self._table_name, key=key, lane=queue, is_pg=self._is_pg)
        )
        return _row_to_entry(row) if row is not None else None

    def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning ``None`` when acquired or the existing owner."""

        def _tx_reserve_identity(tx: SyncSpannerTransaction) -> QueueReservation | None:
            now_tx = time.time()
            expires_tx = (now_tx + float(ttl_seconds)) if ttl_seconds is not None else None
            existing = tx.select_one_or_none(*_build_reservation_for_update(key=key, is_pg=self._is_pg))
            if existing is not None:
                exp = existing.get("expires_at")
                if exp is None or float(exp) > now_tx:
                    return row_to_reservation(existing)
                tx.execute(
                    *_build_update_reservation(
                        key=key,
                        expires_at=expires_tx,
                        job_id=job_id,
                        task_name=task_name,
                        created_at_ms=int(now_tx * 1000),
                        is_pg=self._is_pg,
                    )
                )
            else:
                tx.execute(
                    *_build_insert_reservation(
                        key=key,
                        expires_at=expires_tx,
                        job_id=job_id,
                        task_name=task_name,
                        created_at_ms=int(now_tx * 1000),
                        is_pg=self._is_pg,
                    )
                )
            return None

        return self._driver.run_in_transaction(_tx_reserve_identity)

    def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation for ``key``, or ``None``."""
        row = self._driver.select_one_or_none(*_build_get_reservation(key=key, now_ts=time.time(), is_pg=self._is_pg))
        return row_to_reservation(row) if row is not None else None

    def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by ``expected_job_id``."""
        return bool(
            self._driver.execute(*_build_reset_identity(key=key, expected_job_id=expected_job_id, is_pg=self._is_pg))
            > 0
        )

    def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record ``worker_id`` assignment for an active fenced claim."""
        return bool(
            self._driver.execute(
                *_build_assign_worker_dml(
                    self._table_name,
                    shard_id=self._shard_for(job_id),
                    task_id=job_id,
                    worker_id=worker_id,
                    attempt=attempt,
                    is_pg=self._is_pg,
                )
            )
            > 0
        )

    def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update ``heartbeat_at_ms`` for active claimed jobs and return updated count."""
        return (
            int(
                sum(
                    self._driver.execute_batch_dml(
                        self._plan_touch_heartbeat_batch(job_ids, heartbeat_at_ms=heartbeat_at_ms)
                    )
                )
            )
            if job_ids
            else 0
        )

    def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear ``heartbeat_at_ms`` for the given ``job_ids`` and return updated count."""
        return int(sum(self._driver.execute_batch_dml(self._plan_null_heartbeat_batch(job_ids)))) if job_ids else 0

    def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a pending or running job with optional error detail."""
        return bool(
            self._driver.execute(
                *_build_interrupt_task_dml(
                    self._table_name,
                    shard_id=self._shard_for(job_id),
                    task_id=job_id,
                    error=error,
                    completed_at_ms=int(time.time() * 1000),
                    is_pg=self._is_pg,
                )
            )
            > 0
        )

    def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with ``expires_at_ms <= now_ms`` as expired up to ``limit``."""
        if limit is not None and limit <= 0:
            return 0

        def _tx_expire(tx: SyncSpannerTransaction) -> int:
            if limit is not None:
                rows = tx.select(
                    *_build_overdue_select(self._table_name, now_ms=now_ms, limit=limit, is_pg=self._is_pg)
                )
                if not rows:
                    return 0
                return sum(
                    tx.execute_batch_dml(
                        [
                            _build_expire_by_pk_dml(
                                self._table_name,
                                shard_id=int(r["shard_id"]),
                                task_id=str(r["task_id"]),
                                now_ms=now_ms,
                                is_pg=self._is_pg,
                            )
                            for r in rows
                        ]
                    )
                )
            return tx.execute(*_build_expire_overdue_dml(self._table_name, now_ms=now_ms, is_pg=self._is_pg))

        return int(self._driver.run_in_transaction(_tx_expire))

    def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return seconds until the earliest scheduled job in ``queues`` is due, or ``None``."""
        if not queues:
            return None
        now = time.time()
        row = self._driver.select_one_or_none(
            *_build_next_due_query(self._table_name, lanes=[str(q) for q in queues], now_ts=now, is_pg=self._is_pg)
        )
        if row is None or row.get("min_sched") is None:
            return None
        return max(0.0, float(row["min_sched"]) - now)

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Conditionally reserve ``key`` for ``ttl_seconds`` without overwriting unexpired keys."""
        if self._is_pg:
            return len(self._driver.select(*self._reserve_unique_pg(key, ttl_seconds))) > 0

        def _tx_reserve(tx: SyncSpannerTransaction) -> bool:
            now_tx = time.time()
            expires_tx = now_tx + float(ttl_seconds)
            existing = tx.select_one_or_none(
                "SELECT unique_key, expires_at FROM vertebra_queue_unique_keys WHERE unique_key = @key FOR UPDATE",
                {"key": key},
            )
            if existing is not None and float(existing["expires_at"]) > now_tx:
                return False
            sql = (
                "INSERT INTO vertebra_queue_unique_keys (unique_key, expires_at) VALUES (@key, @expires_at)"
                if existing is None
                else "UPDATE vertebra_queue_unique_keys SET expires_at = @expires_at WHERE unique_key = @key"
            )
            tx.execute(sql, {"key": key, "expires_at": expires_tx})
            return True

        return bool(self._driver.run_in_transaction(_tx_reserve))

    def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation."""
        sql, params = self._render("DELETE FROM vertebra_queue_unique_keys WHERE unique_key = @key", {"key": key})
        return bool(self._driver.execute(sql, params) > 0)

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Acquire or renew ``lease_key`` only when expired or already owned by ``owner_id``."""
        return self.acquire_lease_record(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds) is not None

    def acquire_lease_record(
        self,
        lease_key: str,
        *,
        owner_id: str,
        ttl_seconds: float,
        slot: str | None = None,
    ) -> dict[str, Any] | None:
        """Acquire or renew ``lease_key`` without stealing active foreign leases and return lease metadata."""
        if self._is_pg:
            rows = self._driver.select(
                *self._acquire_lease_pg(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds, slot=slot)
            )
            return dict(rows[0]) if rows else None

        def _tx_lease(tx: SyncSpannerTransaction) -> dict[str, Any] | None:
            now_tx = time.time()
            expires_tx = now_tx + float(ttl_seconds)
            existing = tx.select_one_or_none(
                "SELECT lease_key, owner_id, expires_at, last_slot "
                "FROM vertebra_queue_leases WHERE lease_key = @lease_key FOR UPDATE",
                {"lease_key": lease_key},
            )
            if (
                existing is not None
                and float(existing["expires_at"]) > now_tx
                and str(existing["owner_id"]) != owner_id
            ):
                return None
            resolved_slot = slot if slot is not None else (existing.get("last_slot") if existing else None)
            record = {
                "lease_key": lease_key,
                "owner_id": owner_id,
                "expires_at": expires_tx,
                "last_slot": resolved_slot,
            }
            sql = (
                "INSERT INTO vertebra_queue_leases (lease_key, owner_id, expires_at, last_slot) "
                "VALUES (@lease_key, @owner_id, @expires_at, @last_slot)"
                if existing is None
                else "UPDATE vertebra_queue_leases SET owner_id = @owner_id, expires_at = @expires_at, last_slot = @last_slot WHERE lease_key = @lease_key"
            )
            tx.execute(sql, record)
            return record

        return self._driver.run_in_transaction(_tx_lease)

    def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease matching ``owner_id``."""
        sql, params = self._render(
            "DELETE FROM vertebra_queue_leases WHERE lease_key = @lease_key AND owner_id = @owner_id",
            {"lease_key": lease_key, "owner_id": owner_id},
        )
        return bool(self._driver.execute(sql, params) > 0)

    def list_dlq_rows(self, *, limit: int = 100) -> list[dict[str, Any]]:
        """List dead-letter rows ordered by ``failed_at DESC``."""
        sql, params = self._render(
            "SELECT * FROM vertebra_queue_dlq ORDER BY failed_at DESC LIMIT @limit", {"limit": limit}
        )
        return self._driver.select(sql, params)

    def pop_dlq_row(self, dlq_id: str) -> dict[str, Any] | None:
        """Atomically fetch and remove a dead-letter entry by ``dlq_id``."""

        def _tx_pop(tx: SyncSpannerTransaction) -> dict[str, Any] | None:
            row = tx.select_one_or_none(
                *self._render("SELECT * FROM vertebra_queue_dlq WHERE dlq_id = @dlq_id FOR UPDATE", {"dlq_id": dlq_id})
            )
            if row is None:
                return None
            tx.execute(*self._render("DELETE FROM vertebra_queue_dlq WHERE dlq_id = @dlq_id", {"dlq_id": dlq_id}))
            tx.execute(
                *self._render(
                    f"DELETE FROM {self._table_name} WHERE shard_id = @shard_id AND task_id = @task_id AND status = 'dead_letter'",
                    {"shard_id": int(row["shard_id"]), "task_id": str(row["task_id"])},
                )
            )
            return dict(row)

        return self._driver.run_in_transaction(_tx_pop)

    def close(self) -> None:
        """Close the underlying synchronous Spanner driver."""
        self._driver.close()


class AsyncSpannerQueueStore(_BaseSpannerQueueStore, AsyncQueueStore):
    """Asynchronous Cloud Spanner queue store backed by interactive ``ReadWrite`` transactions."""

    __slots__ = ()

    _driver: AsyncSpannerDriver

    def __init__(
        self,
        driver: AsyncSpannerDriver,
        *,
        dialect: Literal["googlesql", "spangres"] | None = None,
        shard_count: int = 16,
        cleanup_on_ack: bool = True,
        table_name: str = "vertebra_queue_jobs",
    ) -> None:
        """Initialize the asynchronous Spanner queue store."""
        self._init_store(
            driver, dialect=dialect, shard_count=shard_count, cleanup_on_ack=cleanup_on_ack, table_name=table_name
        )

    async def ensure_schema(self) -> None:
        """Idempotently create queue, index, DLQ, lease, and unique-key tables."""
        for ddl in self._schema_ddls():
            await self._driver.execute(ddl)

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry inside an async Spanner transaction and return its ``job_id``."""
        jid, idem_key, (ins_sql, ins_params) = self._prepare_insert_entry(entry, time.time())

        async def _tx_enqueue(tx: AsyncSpannerTransaction) -> str:
            if idem_key:
                existing = await tx.select_one_or_none(
                    *_build_idempotency_lookup(self._table_name, idem_key, is_pg=self._is_pg)
                )
                if existing is not None:
                    return str(existing["task_id"])
            await tx.execute(ins_sql, ins_params)
            return jid

        return await self._driver.run_in_transaction(_tx_enqueue)

    async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Bulk-enqueue job entries inside one async interactive ``ReadWrite`` transaction."""
        if not entries:
            return []
        now = time.time()

        async def _tx_enqueue_many(tx: AsyncSpannerTransaction) -> list[str]:
            assigned: list[str] = []
            batch_statements: list[tuple[str, Any]] = []
            for entry in entries:
                jid, idem_key, stmt = self._prepare_insert_entry(entry, now)
                if idem_key:
                    existing = await tx.select_one_or_none(
                        *_build_idempotency_lookup(self._table_name, idem_key, is_pg=self._is_pg)
                    )
                    if existing is not None:
                        assigned.append(str(existing["task_id"]))
                        continue
                batch_statements.append(stmt)
                assigned.append(jid)
            if batch_statements:
                await tx.execute_batch_dml(batch_statements)
            return assigned

        return await self._driver.run_in_transaction(_tx_enqueue_many)

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically lock and claim ready jobs inside an async interactive ``ReadWrite`` transaction."""
        if not queues or limit <= 0:
            return []
        lane_list = [str(q) for q in queues]
        batch_limit = int(limit)

        async def _tx_claim(tx: AsyncSpannerTransaction) -> list[QueueEntry]:
            now = time.time()
            locked_until = now + float(lease_seconds)
            candidates = await tx.select(
                *_build_claim_select(
                    self._table_name, lanes=lane_list, now_ts=now, batch_size=batch_limit, is_pg=self._is_pg
                )
            )
            claimed: list[QueueEntry] = []
            for cand in candidates:
                c_shard = int(cand["shard_id"])
                c_task_id = str(cand["task_id"])
                next_attempt = int(cand.get("attempt", 0)) + 1
                updated_rows = await tx.select(
                    *_build_claim_update(
                        self._table_name,
                        shard_id=c_shard,
                        task_id=c_task_id,
                        locked_until=locked_until,
                        consumer_name=worker_id,
                        receipt_handle=format_spanner_receipt_handle(c_shard, c_task_id, next_attempt),
                        is_pg=self._is_pg,
                    )
                )
                if updated_rows:
                    claimed.append(_row_to_entry(updated_rows[0]))
            return claimed

        return await self._driver.run_in_transaction(_tx_claim)

    async def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically lock and claim a specific ready job asynchronously by ``job_id``."""
        shard_id = self._shard_for(job_id)

        async def _tx_claim_job(tx: AsyncSpannerTransaction) -> QueueEntry | None:
            row = await tx.select_one_or_none(
                *_build_job_for_update(self._table_name, shard_id=shard_id, task_id=job_id, is_pg=self._is_pg)
            )
            upd = self._plan_claim_job_update(
                row,
                shard_id=shard_id,
                job_id=job_id,
                worker_id=worker_id,
                lease_seconds=lease_seconds,
                expected_attempt=expected_attempt,
            )
            if upd is None:
                return None
            updated_rows = await tx.select(*upd)
            return _row_to_entry(updated_rows[0]) if updated_rows else None

        return await self._driver.run_in_transaction(_tx_claim_job)

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Acknowledge a fenced ``(job_id, attempt, worker_id)`` claim asynchronously."""
        return bool(
            (
                await self._driver.execute(
                    *_build_ack_dml(
                        self._table_name,
                        shard_id=self._shard_for(job_id),
                        task_id=job_id,
                        attempt=attempt,
                        cleanup=self._cleanup_on_ack,
                        completed_at_ms=int(time.time() * 1000),
                        worker_id=worker_id,
                        is_pg=self._is_pg,
                    )
                )
            )
            > 0
        )

    async def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Record a failed ``(job_id, attempt, worker_id)`` execution and schedule retry or dead-lettering."""
        outcome = await self.nack_with_dlq(
            job_id,
            attempt=attempt,
            error_type="TaskExecutionError",
            error_message=error,
            retry_delay_s=retry_delay_s,
            force_dlq=retry_delay_s is None,
            worker_id=worker_id,
        )
        return outcome[0]

    async def nack_with_dlq(
        self,
        job_id: str,
        *,
        attempt: int,
        error_type: str,
        error_message: str,
        retry_delay_s: float | None = None,
        force_dlq: bool = False,
        worker_id: str | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        """Execute attempt- and worker-fenced retry or DLQ routing inside one async ``ReadWrite`` transaction."""
        shard_id = self._shard_for(job_id)

        async def _tx_nack(tx: AsyncSpannerTransaction) -> tuple[bool, dict[str, Any] | None]:
            row = await tx.select_one_or_none(
                *_build_job_for_update(self._table_name, shard_id=shard_id, task_id=job_id, is_pg=self._is_pg)
            )
            plan = self._plan_nack(
                row,
                shard_id=shard_id,
                job_id=job_id,
                attempt=attempt,
                error_type=error_type,
                error_message=error_message,
                retry_delay_s=retry_delay_s,
                force_dlq=force_dlq,
                worker_id=worker_id,
            )
            if plan is None:
                return False, None
            stmts, dlq_record = plan
            for sql, params in stmts:
                await tx.execute(sql, params)
            return True, dlq_record

        return await self._driver.run_in_transaction(_tx_nack)

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job asynchronously to pending status without incrementing attempt on next claim."""
        scheduled_at = time.time() + float(delay_seconds) if delay_seconds is not None and delay_seconds > 0 else None
        return bool(
            (
                await self._driver.execute(
                    *_build_release_dml(
                        self._table_name,
                        shard_id=self._shard_for(job_id),
                        task_id=job_id,
                        attempt=attempt,
                        released_attempt=max(0, attempt - 1),
                        scheduled_at=scheduled_at,
                        worker_id=worker_id,
                        is_pg=self._is_pg,
                    )
                )
            )
            > 0
        )

    async def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend visibility leases asynchronously for active ``(job_ids, worker_id)`` claims."""
        if not job_ids:
            return 0
        counts = await self._driver.execute_batch_dml(
            self._plan_heartbeat_batch(job_ids, worker_id=worker_id, lease_seconds=lease_seconds)
        )
        return int(sum(counts))

    async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Reap expired ``running`` claims back into ``pending`` status asynchronously."""
        _ = lease_seconds
        return int(
            await self._driver.execute(*_build_reap_stale_dml(self._table_name, now_ts=time.time(), is_pg=self._is_pg))
        )

    async def promote_scheduled(self, *, limit: int = 100) -> int:
        """Clear ``scheduled_at`` asynchronously on up to ``limit`` due ``pending`` jobs."""
        max_rows = max(1, int(limit))

        async def _tx_promote(tx: AsyncSpannerTransaction) -> int:
            due = await tx.select(
                *_build_due_scheduled_select(self._table_name, now_ts=time.time(), limit=max_rows, is_pg=self._is_pg)
            )
            if not due:
                return 0
            return sum(
                await tx.execute_batch_dml(
                    [
                        _build_clear_scheduled_dml(
                            self._table_name, shard_id=int(r["shard_id"]), task_id=str(r["task_id"]), is_pg=self._is_pg
                        )
                        for r in due
                    ]
                )
            )

        return int(await self._driver.run_in_transaction(_tx_promote))

    async def cancel(self, job_id: str) -> bool:
        """Cancel a ``pending`` or ``running`` job asynchronously."""
        return bool(
            (
                await self._driver.execute(
                    *_build_cancel_dml(
                        self._table_name,
                        shard_id=self._shard_for(job_id),
                        task_id=job_id,
                        completed_at_ms=int(time.time() * 1000),
                        is_pg=self._is_pg,
                    )
                )
            )
            > 0
        )

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a queue entry asynchronously by ``job_id``."""
        row = await self._driver.select_one_or_none(
            *_build_get_job(self._table_name, shard_id=self._shard_for(job_id), task_id=job_id, is_pg=self._is_pg)
        )
        return _row_to_entry(row) if row is not None else None

    async def get_entry_status(self, job_id: str) -> str | None:
        """Retrieve the current status string of ``job_id`` asynchronously, or ``None`` if absent."""
        row = await self._driver.select_one_or_none(
            *_build_get_job(self._table_name, shard_id=self._shard_for(job_id), task_id=job_id, is_pg=self._is_pg)
        )
        return str(row["status"]) if row is not None and row.get("status") is not None else None

    async def list_entries(
        self, queue: str | None = None, *, status: str | None = None, limit: int = 100
    ) -> list[QueueEntry]:
        """List queue entries matching optional ``queue`` and ``status`` up to ``limit``."""
        rows = await self._driver.select(
            *_build_list_jobs(
                self._table_name, lane=queue, status=_normalize_status_filter(status), limit=limit, is_pg=self._is_pg
            )
        )
        return [_row_to_entry(r) for r in rows]

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete terminal queue records completed before ``before_ms`` while preserving forever reservations."""
        if limit is not None and limit <= 0:
            return 0

        async def _tx_cleanup(tx: AsyncSpannerTransaction) -> int:
            if limit is not None:
                rows = await tx.select(
                    *_build_cleanup_terminal_select(
                        self._table_name, before_ms=before_ms, limit=limit, is_pg=self._is_pg
                    )
                )
                deleted = (
                    sum(
                        await tx.execute_batch_dml(
                            [
                                _build_delete_by_pk_dml(
                                    self._table_name,
                                    shard_id=int(r["shard_id"]),
                                    task_id=str(r["task_id"]),
                                    is_pg=self._is_pg,
                                )
                                for r in rows
                            ]
                        )
                    )
                    if rows
                    else 0
                )
            else:
                deleted = await tx.execute(
                    *_build_cleanup_terminal_dml(self._table_name, before_ms=before_ms, is_pg=self._is_pg)
                )
            await tx.execute(*_build_cleanup_expired_unique_keys(before_ms=before_ms, is_pg=self._is_pg))
            return deleted

        return int(await self._driver.run_in_transaction(_tx_cleanup))

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve a queue entry matching idempotency or reservation ``key`` and optional ``queue``."""
        row = await self._driver.select_one_or_none(
            *_build_get_entry_by_key(self._table_name, key=key, lane=queue, is_pg=self._is_pg)
        )
        return _row_to_entry(row) if row is not None else None

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation asynchronously, returning ``None`` or the existing owner."""

        async def _tx_reserve_identity(tx: AsyncSpannerTransaction) -> QueueReservation | None:
            now_tx = time.time()
            expires_tx = (now_tx + float(ttl_seconds)) if ttl_seconds is not None else None
            existing = await tx.select_one_or_none(*_build_reservation_for_update(key=key, is_pg=self._is_pg))
            if existing is not None:
                exp = existing.get("expires_at")
                if exp is None or float(exp) > now_tx:
                    return row_to_reservation(existing)
                await tx.execute(
                    *_build_update_reservation(
                        key=key,
                        expires_at=expires_tx,
                        job_id=job_id,
                        task_name=task_name,
                        created_at_ms=int(now_tx * 1000),
                        is_pg=self._is_pg,
                    )
                )
            else:
                await tx.execute(
                    *_build_insert_reservation(
                        key=key,
                        expires_at=expires_tx,
                        job_id=job_id,
                        task_name=task_name,
                        created_at_ms=int(now_tx * 1000),
                        is_pg=self._is_pg,
                    )
                )
            return None

        return await self._driver.run_in_transaction(_tx_reserve_identity)

    async def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation asynchronously for ``key``, or ``None``."""
        row = await self._driver.select_one_or_none(
            *_build_get_reservation(key=key, now_ts=time.time(), is_pg=self._is_pg)
        )
        return row_to_reservation(row) if row is not None else None

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation asynchronously, optionally fenced by ``expected_job_id``."""
        return bool(
            (
                await self._driver.execute(
                    *_build_reset_identity(key=key, expected_job_id=expected_job_id, is_pg=self._is_pg)
                )
            )
            > 0
        )

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record ``worker_id`` assignment asynchronously for an active fenced claim."""
        return bool(
            (
                await self._driver.execute(
                    *_build_assign_worker_dml(
                        self._table_name,
                        shard_id=self._shard_for(job_id),
                        task_id=job_id,
                        worker_id=worker_id,
                        attempt=attempt,
                        is_pg=self._is_pg,
                    )
                )
            )
            > 0
        )

    async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update ``heartbeat_at_ms`` asynchronously for active claimed jobs and return updated count."""
        if not job_ids:
            return 0
        return int(
            sum(
                await self._driver.execute_batch_dml(
                    self._plan_touch_heartbeat_batch(job_ids, heartbeat_at_ms=heartbeat_at_ms)
                )
            )
        )

    async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear ``heartbeat_at_ms`` asynchronously for the given ``job_ids`` and return updated count."""
        if not job_ids:
            return 0
        return int(sum(await self._driver.execute_batch_dml(self._plan_null_heartbeat_batch(job_ids))))

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a pending or running job asynchronously with optional error detail."""
        return bool(
            (
                await self._driver.execute(
                    *_build_interrupt_task_dml(
                        self._table_name,
                        shard_id=self._shard_for(job_id),
                        task_id=job_id,
                        error=error,
                        completed_at_ms=int(time.time() * 1000),
                        is_pg=self._is_pg,
                    )
                )
            )
            > 0
        )

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with ``expires_at_ms <= now_ms`` as expired asynchronously."""
        if limit is not None and limit <= 0:
            return 0

        async def _tx_expire(tx: AsyncSpannerTransaction) -> int:
            if limit is not None:
                rows = await tx.select(
                    *_build_overdue_select(self._table_name, now_ms=now_ms, limit=limit, is_pg=self._is_pg)
                )
                if not rows:
                    return 0
                return sum(
                    await tx.execute_batch_dml(
                        [
                            _build_expire_by_pk_dml(
                                self._table_name,
                                shard_id=int(r["shard_id"]),
                                task_id=str(r["task_id"]),
                                now_ms=now_ms,
                                is_pg=self._is_pg,
                            )
                            for r in rows
                        ]
                    )
                )
            return await tx.execute(*_build_expire_overdue_dml(self._table_name, now_ms=now_ms, is_pg=self._is_pg))

        return int(await self._driver.run_in_transaction(_tx_expire))

    async def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return seconds until the earliest scheduled job in ``queues`` is due, or ``None``."""
        if not queues:
            return None
        now = time.time()
        row = await self._driver.select_one_or_none(
            *_build_next_due_query(self._table_name, lanes=[str(q) for q in queues], now_ts=now, is_pg=self._is_pg)
        )
        if row is None or row.get("min_sched") is None:
            return None
        return max(0.0, float(row["min_sched"]) - now)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Conditionally reserve ``key`` for ``ttl_seconds`` without overwriting unexpired keys."""
        if self._is_pg:
            return len(await self._driver.select(*self._reserve_unique_pg(key, ttl_seconds))) > 0

        async def _tx_reserve(tx: AsyncSpannerTransaction) -> bool:
            now_tx = time.time()
            expires_tx = now_tx + float(ttl_seconds)
            existing = await tx.select_one_or_none(
                "SELECT unique_key, expires_at FROM vertebra_queue_unique_keys WHERE unique_key = @key FOR UPDATE",
                {"key": key},
            )
            if existing is not None and float(existing["expires_at"]) > now_tx:
                return False
            sql = (
                "INSERT INTO vertebra_queue_unique_keys (unique_key, expires_at) VALUES (@key, @expires_at)"
                if existing is None
                else "UPDATE vertebra_queue_unique_keys SET expires_at = @expires_at WHERE unique_key = @key"
            )
            await tx.execute(sql, {"key": key, "expires_at": expires_tx})
            return True

        return bool(await self._driver.run_in_transaction(_tx_reserve))

    async def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation asynchronously."""
        sql, params = self._render("DELETE FROM vertebra_queue_unique_keys WHERE unique_key = @key", {"key": key})
        return bool((await self._driver.execute(sql, params)) > 0)

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Acquire or renew ``lease_key`` only when expired or already owned by ``owner_id``."""
        return (await self.acquire_lease_record(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds)) is not None

    async def acquire_lease_record(
        self,
        lease_key: str,
        *,
        owner_id: str,
        ttl_seconds: float,
        slot: str | None = None,
    ) -> dict[str, Any] | None:
        """Acquire or renew ``lease_key`` without stealing active foreign leases and return lease metadata."""
        if self._is_pg:
            rows = await self._driver.select(
                *self._acquire_lease_pg(lease_key, owner_id=owner_id, ttl_seconds=ttl_seconds, slot=slot)
            )
            return dict(rows[0]) if rows else None

        async def _tx_lease(tx: AsyncSpannerTransaction) -> dict[str, Any] | None:
            now_tx = time.time()
            expires_tx = now_tx + float(ttl_seconds)
            existing = await tx.select_one_or_none(
                "SELECT lease_key, owner_id, expires_at, last_slot "
                "FROM vertebra_queue_leases WHERE lease_key = @lease_key FOR UPDATE",
                {"lease_key": lease_key},
            )
            if (
                existing is not None
                and float(existing["expires_at"]) > now_tx
                and str(existing["owner_id"]) != owner_id
            ):
                return None
            resolved_slot = slot if slot is not None else (existing.get("last_slot") if existing else None)
            record = {
                "lease_key": lease_key,
                "owner_id": owner_id,
                "expires_at": expires_tx,
                "last_slot": resolved_slot,
            }
            sql = (
                "INSERT INTO vertebra_queue_leases (lease_key, owner_id, expires_at, last_slot) "
                "VALUES (@lease_key, @owner_id, @expires_at, @last_slot)"
                if existing is None
                else "UPDATE vertebra_queue_leases SET owner_id = @owner_id, expires_at = @expires_at, last_slot = @last_slot WHERE lease_key = @lease_key"
            )
            await tx.execute(sql, record)
            return record

        return await self._driver.run_in_transaction(_tx_lease)

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease asynchronously matching ``owner_id``."""
        sql, params = self._render(
            "DELETE FROM vertebra_queue_leases WHERE lease_key = @lease_key AND owner_id = @owner_id",
            {"lease_key": lease_key, "owner_id": owner_id},
        )
        return bool((await self._driver.execute(sql, params)) > 0)

    async def list_dlq_rows(self, *, limit: int = 100) -> list[dict[str, Any]]:
        """List dead-letter rows ordered by ``failed_at DESC``."""
        sql, params = self._render(
            "SELECT * FROM vertebra_queue_dlq ORDER BY failed_at DESC LIMIT @limit", {"limit": limit}
        )
        return await self._driver.select(sql, params)

    async def pop_dlq_row(self, dlq_id: str) -> dict[str, Any] | None:
        """Atomically fetch and remove a dead-letter entry asynchronously by ``dlq_id``."""

        async def _tx_pop(tx: AsyncSpannerTransaction) -> dict[str, Any] | None:
            row = await tx.select_one_or_none(
                *self._render("SELECT * FROM vertebra_queue_dlq WHERE dlq_id = @dlq_id FOR UPDATE", {"dlq_id": dlq_id})
            )
            if row is None:
                return None
            await tx.execute(*self._render("DELETE FROM vertebra_queue_dlq WHERE dlq_id = @dlq_id", {"dlq_id": dlq_id}))
            await tx.execute(
                *self._render(
                    f"DELETE FROM {self._table_name} WHERE shard_id = @shard_id AND task_id = @task_id AND status = 'dead_letter'",
                    {"shard_id": int(row["shard_id"]), "task_id": str(row["task_id"])},
                )
            )
            return dict(row)

        return await self._driver.run_in_transaction(_tx_pop)

    async def aclose(self) -> None:
        """Close the underlying asynchronous Spanner driver."""
        await self._driver.close()
