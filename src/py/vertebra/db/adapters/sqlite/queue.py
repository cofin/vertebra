"""SQLite-backed synchronous and asynchronous queue stores with atomic BEGIN IMMEDIATE claims."""

from __future__ import annotations

import time
import uuid
from typing import TYPE_CHECKING, Any, cast

from vertebra.db.driver._queue_rows import (
    parse_headers,
    parse_table_identifier,
    row_to_reservation,
    serialize_headers,
    to_optional_bytes,
    to_optional_int,
)
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from vertebra.db.adapters.sqlite._async import AsyncSQLiteDriver
    from vertebra.db.adapters.sqlite._sync import SyncSQLiteDriver

__all__ = (
    "AsyncSQLiteQueueStore",
    "SyncSQLiteQueueStore",
)


class _BaseSQLiteQueueStore:
    """Shared SQL builders and row normalization for synchronous and asynchronous SQLite queue stores."""

    __slots__ = (
        "_dlq_table_name",
        "_driver",
        "_events_table_name",
        "_lease_table_name",
        "_table_name",
        "_unique_keys_table_name",
    )

    _driver: Any
    _table_name: str
    _dlq_table_name: str
    _lease_table_name: str
    _unique_keys_table_name: str
    _events_table_name: str

    @property
    def table_name(self) -> str:
        """Return the resolved queue jobs table identifier."""
        return self._table_name

    @property
    def dlq_table_name(self) -> str:
        """Return the resolved dead-letter queue table identifier."""
        return self._dlq_table_name

    @property
    def lease_table_name(self) -> str:
        """Return the resolved distributed leases table identifier."""
        return self._lease_table_name

    @property
    def unique_keys_table_name(self) -> str:
        """Return the resolved unique identity keys table identifier."""
        return self._unique_keys_table_name

    @property
    def events_table_name(self) -> str:
        """Return the resolved queue events table identifier."""
        return self._events_table_name

    def _init_store(
        self,
        driver: Any,
        table_name: str,
        *,
        dlq_table_name: str | None = None,
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
        events_table_name: str | None = None,
    ) -> None:
        self._driver = driver
        schema, bare_table = parse_table_identifier(table_name, "table_name")
        self._table_name = f"{schema}.{bare_table}" if schema is not None else bare_table
        self._dlq_table_name = _resolve_companion_table(dlq_table_name, "dlq_table_name", schema, "vertebra_queue_dlq")
        self._lease_table_name = _resolve_companion_table(
            lease_table_name, "lease_table_name", schema, "vertebra_queue_leases"
        )
        self._unique_keys_table_name = _resolve_companion_table(
            unique_keys_table_name, "unique_keys_table_name", schema, "vertebra_queue_unique_keys"
        )
        self._events_table_name = _resolve_companion_table(
            events_table_name, "events_table_name", schema, "vertebra_queue_events"
        )

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    def _schema_script(self) -> str:
        busy_timeout = max(int(getattr(self._driver.config, "busy_timeout_ms", 5000)), 5000)
        wal_enabled = not bool(self._driver.is_in_memory)
        return _build_schema_ddl(
            self._table_name,
            dlq_table_name=self._dlq_table_name,
            lease_table_name=self._lease_table_name,
            unique_keys_table_name=self._unique_keys_table_name,
            events_table_name=self._events_table_name,
            wal_mode=wal_enabled,
            busy_timeout_ms=busy_timeout,
        )

    def _enqueue_ops(
        self, entry: QueueEntry, jid: str, now_ms: int
    ) -> tuple[str | None, list[tuple[str, str, tuple[Any, ...]]]]:
        lane = entry.headers.get("lane") or entry.queue
        idem_key = entry.headers.get("idempotency_key") or entry.headers.get("key")
        status = "scheduled" if entry.scheduled_at_ms is not None and entry.scheduled_at_ms > now_ms else "ready"
        headers_json = serialize_headers(entry.headers)
        row_values = (
            jid,
            lane,
            entry.queue,
            entry.task_name,
            entry.priority,
            status,
            entry.payload,
            idem_key,
            entry.attempt,
            entry.max_attempts,
            entry.scheduled_at_ms,
            entry.expires_at_ms,
            entry.lease_until_ms,
            entry.worker_id,
            entry.heartbeat_at_ms,
            entry.result,
            entry.error,
            headers_json,
            0,
            now_ms,
            now_ms,
            entry.completed_at_ms,
        )
        if idem_key is None:
            sql = f"""
            INSERT INTO {self._table_name} (
                task_id, lane, queue, task_name, priority, status, payload,
                idempotency_key, attempt, max_retries, scheduled_at_ms,
                expires_at_ms, lease_until_ms, worker_id, heartbeat_at_ms,
                result, error, headers, cancel_requested,
                created_at_ms, updated_at_ms, completed_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            return None, [("execute", sql, row_values)]
        check_res_sql = (
            f"SELECT task_id FROM {self._unique_keys_table_name} "
            "WHERE unique_key = ? AND task_id != '' AND task_id != ? "
            "AND (expires_at_ms IS NULL OR expires_at_ms > ?) LIMIT 1"
        )
        check_job_sql = (
            f"SELECT task_id FROM {self._table_name} "
            "WHERE idempotency_key = ? AND status IN ('ready', 'scheduled', 'claimed') "
            "ORDER BY created_at_ms ASC LIMIT 1"
        )
        insert_sql = f"""
        INSERT INTO {self._table_name} (
            task_id, lane, queue, task_name, priority, status, payload,
            idempotency_key, attempt, max_retries, scheduled_at_ms,
            expires_at_ms, lease_until_ms, worker_id, heartbeat_at_ms,
            result, error, headers, cancel_requested,
            created_at_ms, updated_at_ms, completed_at_ms
        )
        SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        WHERE NOT EXISTS (
            SELECT 1 FROM {self._unique_keys_table_name}
            WHERE unique_key = ? AND task_id != '' AND task_id != ?
              AND (expires_at_ms IS NULL OR expires_at_ms > ?)
        )
        AND NOT EXISTS (
            SELECT 1 FROM {self._table_name}
            WHERE idempotency_key = ? AND status IN ('ready', 'scheduled', 'claimed')
        )
        """
        insert_params = (*row_values, idem_key, jid, now_ms, idem_key)
        return idem_key, [
            ("select", check_res_sql, (idem_key, jid, now_ms)),
            ("select", check_job_sql, (idem_key,)),
            ("execute", insert_sql, insert_params),
        ]

    def _claim_ops(
        self,
        queues: Sequence[str],
        *,
        limit: int,
        worker_id: str,
        lease_seconds: float,
        now_ms: int,
    ) -> list[tuple[str, str, tuple[Any, ...]]]:
        queue_list = list(queues)
        placeholders = _placeholders(len(queue_list))
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        expire_sql = f"""
        UPDATE {self._table_name}
        SET status = 'expired',
            lease_until_ms = 0,
            worker_id = NULL,
            completed_at_ms = ?,
            updated_at_ms = ?
        WHERE status IN ('ready', 'scheduled')
          AND expires_at_ms IS NOT NULL
          AND expires_at_ms <= ?
        """
        promote_sql = f"""
        UPDATE {self._table_name}
        SET status = 'ready',
            scheduled_at_ms = NULL,
            updated_at_ms = ?
        WHERE status = 'scheduled'
          AND scheduled_at_ms IS NOT NULL
          AND scheduled_at_ms <= ?
        """
        claim_sql = f"""
        UPDATE {self._table_name}
        SET status = 'claimed',
            worker_id = ?,
            lease_until_ms = ?,
            heartbeat_at_ms = ?,
            attempt = CASE
                WHEN status = 'claimed' THEN attempt + 1
                WHEN attempt <= 0 THEN 1
                ELSE attempt
            END,
            cancel_requested = 0,
            updated_at_ms = ?
        WHERE task_id IN (
            SELECT task_id
            FROM {self._table_name}
            WHERE (queue IN ({placeholders}) OR lane IN ({placeholders}))
              AND (
                  (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= ?))
                  OR (status = 'claimed' AND lease_until_ms <= ? AND attempt < max_retries)
              )
              AND (expires_at_ms IS NULL OR expires_at_ms > ?)
            ORDER BY priority DESC, created_at_ms ASC, rowid ASC
            LIMIT ?
        )
        RETURNING rowid AS _rowid, {_ENTRY_SELECT_COLUMNS}
        """
        claim_params: tuple[Any, ...] = (
            worker_id,
            lease_until_ms,
            now_ms,
            now_ms,
            *queue_list,
            *queue_list,
            now_ms,
            now_ms,
            now_ms,
            limit,
        )
        return [
            ("execute", expire_sql, (now_ms, now_ms, now_ms)),
            ("execute", promote_sql, (now_ms, now_ms)),
            ("select", claim_sql, claim_params),
        ]

    def _ack_sql(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        result: bytes | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        if worker_id is not None:
            sql = (
                f"UPDATE {self._table_name} "
                "SET status = 'completed', lease_until_ms = 0, worker_id = NULL, "
                "cancel_requested = 0, result = COALESCE(?, result), "
                "completed_at_ms = ?, updated_at_ms = ? "
                "WHERE task_id = ? AND attempt = ? AND status = 'claimed' AND worker_id = ?"
            )
            return sql, (result, now_ms, now_ms, job_id, attempt, worker_id)
        sql = (
            f"UPDATE {self._table_name} "
            "SET status = 'completed', lease_until_ms = 0, worker_id = NULL, "
            "cancel_requested = 0, result = COALESCE(?, result), "
            "completed_at_ms = ?, updated_at_ms = ? "
            "WHERE task_id = ? AND attempt = ? AND status = 'claimed'"
        )
        return sql, (result, now_ms, now_ms, job_id, attempt)

    def _nack_ops(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None,
        worker_id: str | None,
        dead_letter: bool,
        now_ms: int,
    ) -> list[tuple[str, str, tuple[Any, ...]]]:
        worker_clause = " AND worker_id = ?" if worker_id is not None else ""
        if dead_letter or retry_delay_s is None:
            update_sql = (
                f"UPDATE {self._table_name} "
                "SET status = 'dead_letter', error = ?, lease_until_ms = 0, worker_id = NULL, "
                "cancel_requested = 0, completed_at_ms = ?, updated_at_ms = ? "
                f"WHERE task_id = ? AND attempt = ? AND status = 'claimed'{worker_clause}"
            )
            update_params: tuple[Any, ...] = (
                (error, now_ms, now_ms, job_id, attempt, worker_id)
                if worker_id is not None
                else (error, now_ms, now_ms, job_id, attempt)
            )
        else:
            retry_sched_ms = now_ms + int(retry_delay_s * 1000) if retry_delay_s > 0 else None
            retry_status = "scheduled" if retry_sched_ms is not None and retry_sched_ms > now_ms else "ready"
            update_sql = f"""
            UPDATE {self._table_name}
            SET status = CASE WHEN attempt >= max_retries THEN 'dead_letter' ELSE ? END,
                attempt = CASE WHEN attempt >= max_retries THEN attempt ELSE attempt + 1 END,
                scheduled_at_ms = CASE WHEN attempt >= max_retries THEN NULL ELSE ? END,
                error = ?,
                lease_until_ms = 0,
                worker_id = NULL,
                cancel_requested = 0,
                completed_at_ms = CASE WHEN attempt >= max_retries THEN ? ELSE completed_at_ms END,
                updated_at_ms = ?
            WHERE task_id = ? AND attempt = ? AND status = 'claimed'{worker_clause}
            """
            update_params = (
                (retry_status, retry_sched_ms, error, now_ms, now_ms, job_id, attempt, worker_id)
                if worker_id is not None
                else (retry_status, retry_sched_ms, error, now_ms, now_ms, job_id, attempt)
            )
        dlq_sql = f"""
        INSERT OR REPLACE INTO {self._dlq_table_name} (
            dlq_id, task_id, lane, queue, task_name, payload, headers, error, failed_at_ms
        )
        SELECT task_id, task_id, lane, queue, task_name, payload, headers, ?, ?
        FROM {self._table_name}
        WHERE task_id = ? AND status = 'dead_letter' AND completed_at_ms = ? AND changes() > 0
        """
        return [
            ("execute", update_sql, update_params),
            ("execute", dlq_sql, (error, now_ms, job_id, now_ms)),
        ]

    def _release_sql(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        has_delay = delay_seconds is not None and delay_seconds > 0
        sched_ms = now_ms + int(delay_seconds * 1000) if has_delay and delay_seconds is not None else None
        new_status = "scheduled" if has_delay else "ready"
        if worker_id is not None:
            sql = (
                f"UPDATE {self._table_name} "
                "SET status = ?, scheduled_at_ms = ?, lease_until_ms = 0, "
                "worker_id = NULL, cancel_requested = 0, updated_at_ms = ? "
                "WHERE task_id = ? AND attempt = ? AND status = 'claimed' AND worker_id = ?"
            )
            return sql, (new_status, sched_ms, now_ms, job_id, attempt, worker_id)
        sql = (
            f"UPDATE {self._table_name} "
            "SET status = ?, scheduled_at_ms = ?, lease_until_ms = 0, "
            "worker_id = NULL, cancel_requested = 0, updated_at_ms = ? "
            "WHERE task_id = ? AND attempt = ? AND status = 'claimed'"
        )
        return sql, (new_status, sched_ms, now_ms, job_id, attempt)

    def _heartbeat_sql(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> tuple[str, tuple[Any, ...]]:
        ids = _normalize_job_ids(job_ids)
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        placeholders = _placeholders(len(ids))
        sql = (
            f"UPDATE {self._table_name} "
            "SET lease_until_ms = ?, heartbeat_at_ms = ?, updated_at_ms = ? "
            f"WHERE task_id IN ({placeholders}) AND worker_id = ? AND status = 'claimed'"
        )
        return sql, (lease_until_ms, now_ms, now_ms, *ids, worker_id)

    def _renew_claims_sql(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> tuple[str, tuple[Any, ...]]:
        ids = _normalize_job_ids(job_ids)
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        placeholders = _placeholders(len(ids))
        sql = (
            f"UPDATE {self._table_name} "
            "SET lease_until_ms = ?, heartbeat_at_ms = ?, updated_at_ms = ? "
            f"WHERE task_id IN ({placeholders}) AND worker_id = ? AND status = 'claimed' "
            "RETURNING task_id, cancel_requested"
        )
        return sql, (lease_until_ms, now_ms, now_ms, *ids, worker_id)

    def _reap_stale_ops(
        self, *, lease_seconds: float = 300.0, now_ms: int | None = None
    ) -> list[tuple[str, str, tuple[Any, ...]]]:
        cutoff_ms = now_ms if now_ms is not None else self._now_ms()
        fallback_cutoff_ms = cutoff_ms - int(lease_seconds * 1000)
        dlq_sql = f"""
        INSERT OR REPLACE INTO {self._dlq_table_name} (
            dlq_id, task_id, lane, queue, task_name, payload, headers, error, failed_at_ms
        )
        SELECT task_id, task_id, lane, queue, task_name, payload, headers,
               COALESCE(error, 'Visibility lease expired'), ?
        FROM {self._table_name}
        WHERE status = 'claimed'
          AND attempt >= max_retries
          AND (
              (lease_until_ms > 0 AND lease_until_ms <= ?)
              OR (COALESCE(lease_until_ms, 0) = 0 AND updated_at_ms <= ?)
          )
        """
        update_sql = f"""
        UPDATE {self._table_name}
        SET status = CASE WHEN attempt >= max_retries THEN 'dead_letter' ELSE 'ready' END,
            attempt = CASE WHEN attempt >= max_retries THEN attempt ELSE attempt + 1 END,
            error = CASE
                WHEN attempt >= max_retries THEN COALESCE(error, 'Visibility lease expired')
                ELSE error
            END,
            completed_at_ms = CASE WHEN attempt >= max_retries THEN ? ELSE completed_at_ms END,
            worker_id = NULL,
            lease_until_ms = 0,
            cancel_requested = 0,
            updated_at_ms = ?
        WHERE status = 'claimed'
          AND (
              (lease_until_ms > 0 AND lease_until_ms <= ?)
              OR (COALESCE(lease_until_ms, 0) = 0 AND updated_at_ms <= ?)
          )
        """
        return [
            ("execute", dlq_sql, (cutoff_ms, cutoff_ms, fallback_cutoff_ms)),
            ("execute", update_sql, (cutoff_ms, cutoff_ms, cutoff_ms, fallback_cutoff_ms)),
        ]

    def _promote_scheduled_sql(self, *, limit: int, now_ms: int | None = None) -> tuple[str, tuple[Any, ...]]:
        _validate_positive_limit(limit)
        cutoff_ms = now_ms if now_ms is not None else self._now_ms()
        sql = f"""
        UPDATE {self._table_name}
        SET status = 'ready',
            scheduled_at_ms = NULL,
            updated_at_ms = ?
        WHERE task_id IN (
            SELECT task_id
            FROM {self._table_name}
            WHERE status IN ('scheduled', 'ready')
              AND scheduled_at_ms IS NOT NULL
              AND scheduled_at_ms <= ?
            ORDER BY scheduled_at_ms ASC, created_at_ms ASC
            LIMIT ?
        )
        """
        return sql, (cutoff_ms, cutoff_ms, limit)

    def _cancel_task_sql(self, task_id: str, *, include_running: bool) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        if include_running:
            sql = (
                f"UPDATE {self._table_name} "
                "SET status = 'cancelled', cancel_requested = 1, lease_until_ms = 0, "
                "worker_id = NULL, completed_at_ms = ?, updated_at_ms = ? "
                "WHERE task_id = ? AND status IN ('ready', 'scheduled', 'claimed')"
            )
        else:
            sql = (
                f"UPDATE {self._table_name} "
                "SET status = 'cancelled', lease_until_ms = 0, worker_id = NULL, "
                "completed_at_ms = ?, updated_at_ms = ? "
                "WHERE task_id = ? AND status IN ('ready', 'scheduled')"
            )
        return sql, (now_ms, now_ms, task_id)

    def _retry_task_ops(self, task_id: str) -> list[tuple[str, str, tuple[Any, ...]]]:
        now_ms = self._now_ms()
        update_sql = f"""
        UPDATE {self._table_name}
        SET status = 'ready',
            attempt = 1,
            scheduled_at_ms = NULL,
            lease_until_ms = 0,
            worker_id = NULL,
            heartbeat_at_ms = NULL,
            error = NULL,
            completed_at_ms = NULL,
            cancel_requested = 0,
            updated_at_ms = ?
        WHERE task_id = ? AND status IN ('dead_letter', 'cancelled', 'expired', 'failed')
        RETURNING payload
        """
        delete_dlq_sql = f"DELETE FROM {self._dlq_table_name} WHERE task_id = ? OR dlq_id = ?"
        return [
            ("select", update_sql, (now_ms, task_id)),
            ("execute", delete_dlq_sql, (task_id, task_id)),
        ]

    def _replay_dlq_ops(self, dlq_id: str) -> list[tuple[str, str, tuple[Any, ...]]]:
        now_ms = self._now_ms()
        select_sql = (
            f"SELECT dlq_id, task_id, lane, queue, task_name, payload, headers "
            f"FROM {self._dlq_table_name} WHERE dlq_id = ? OR task_id = ? LIMIT 1"
        )
        update_sql = f"""
        UPDATE {self._table_name}
        SET status = 'ready',
            attempt = 1,
            scheduled_at_ms = NULL,
            lease_until_ms = 0,
            worker_id = NULL,
            heartbeat_at_ms = NULL,
            error = NULL,
            completed_at_ms = NULL,
            cancel_requested = 0,
            updated_at_ms = ?
        WHERE task_id IN (
            SELECT task_id FROM {self._dlq_table_name} WHERE dlq_id = ? OR task_id = ?
        )
        """
        insert_missing_sql = f"""
        INSERT OR IGNORE INTO {self._table_name} (
            task_id, lane, queue, task_name, priority, status, payload,
            idempotency_key, attempt, max_retries, scheduled_at_ms,
            expires_at_ms, lease_until_ms, worker_id, heartbeat_at_ms,
            result, error, headers, cancel_requested,
            created_at_ms, updated_at_ms, completed_at_ms
        )
        SELECT task_id, lane, queue, task_name, 0, 'ready', payload,
               NULL, 1, 3, NULL, NULL, 0, NULL, NULL,
               NULL, NULL, headers, 0, ?, ?, NULL
        FROM {self._dlq_table_name}
        WHERE dlq_id = ? OR task_id = ?
        """
        delete_sql = f"DELETE FROM {self._dlq_table_name} WHERE dlq_id = ? OR task_id = ?"
        return [
            ("select", select_sql, (dlq_id, dlq_id)),
            ("execute", update_sql, (now_ms, dlq_id, dlq_id)),
            ("execute", insert_missing_sql, (now_ms, now_ms, dlq_id, dlq_id)),
            ("execute", delete_sql, (dlq_id, dlq_id)),
        ]

    def _pop_dead_letter_ops(self, job_id: str) -> list[tuple[str, str, tuple[Any, ...]]]:
        delete_job_sql = (
            f"DELETE FROM {self._table_name} WHERE task_id = ? AND status = 'dead_letter' "
            f"RETURNING {_ENTRY_SELECT_COLUMNS}"
        )
        delete_dlq_sql = f"DELETE FROM {self._dlq_table_name} WHERE dlq_id = ? OR task_id = ?"
        return [
            ("select", delete_job_sql, (job_id,)),
            ("execute", delete_dlq_sql, (job_id, job_id)),
        ]

    def _cleanup_terminal_ops(self, *, before_ms: int, limit: int | None) -> list[tuple[str, str, tuple[Any, ...]]]:
        _validate_positive_limit(limit)
        if limit is not None:
            delete_jobs_sql = f"""
            DELETE FROM {self._table_name}
            WHERE task_id IN (
                SELECT task_id
                FROM {self._table_name}
                WHERE status IN ('completed', 'cancelled', 'dead_letter', 'expired')
                  AND COALESCE(completed_at_ms, updated_at_ms) < ?
                ORDER BY COALESCE(completed_at_ms, updated_at_ms) ASC
                LIMIT ?
            )
            RETURNING task_id
            """
            delete_jobs_params: tuple[Any, ...] = (before_ms, limit)
        else:
            delete_jobs_sql = f"""
            DELETE FROM {self._table_name}
            WHERE status IN ('completed', 'cancelled', 'dead_letter', 'expired')
              AND COALESCE(completed_at_ms, updated_at_ms) < ?
            RETURNING task_id
            """
            delete_jobs_params = (before_ms,)
        delete_dlq_sql = (
            f"DELETE FROM {self._dlq_table_name} "
            f"WHERE failed_at_ms < ? AND task_id NOT IN (SELECT task_id FROM {self._table_name})"
        )
        delete_keys_sql = (
            f"DELETE FROM {self._unique_keys_table_name} WHERE expires_at_ms IS NOT NULL AND expires_at_ms <= ?"
        )
        return [
            ("select", delete_jobs_sql, delete_jobs_params),
            ("execute", delete_dlq_sql, (before_ms,)),
            ("execute", delete_keys_sql, (before_ms,)),
        ]

    def _list_tasks_ops(
        self,
        *,
        status: str | None,
        queue: str | None,
        lane: str | None,
        task_name: str | None,
        key: str | None,
        limit: int,
        offset: int,
    ) -> list[tuple[str, str, tuple[Any, ...]]]:
        _validate_positive_limit(limit)
        if offset < 0:
            msg = f"offset must be non-negative, got {offset!r}"
            raise ValueError(msg)
        conditions: list[str] = []
        params: list[Any] = []
        if status is not None:
            conditions.append("status = ?")
            params.append(status)
        if queue is not None:
            conditions.append("queue = ?")
            params.append(queue)
        if lane is not None:
            conditions.append("lane = ?")
            params.append(lane)
        if task_name is not None:
            conditions.append("task_name = ?")
            params.append(task_name)
        if key is not None:
            conditions.append(
                f"(idempotency_key = ? OR task_id IN "
                f"(SELECT task_id FROM {self._unique_keys_table_name} WHERE unique_key = ?))"
            )
            params.extend((key, key))
        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        count_sql = f"SELECT COUNT(*) AS total FROM {self._table_name} {where_clause}"
        select_sql = (
            f"SELECT {_FULL_TASK_COLUMNS} FROM {self._table_name} {where_clause} "
            "ORDER BY created_at_ms DESC, rowid DESC LIMIT ? OFFSET ?"
        )
        return [
            ("select", count_sql, tuple(params)),
            ("select", select_sql, (*params, limit, offset)),
        ]

    def _statistics_ops(self, queue: str | None) -> list[tuple[str, str, tuple[Any, ...]]]:
        if queue is not None:
            status_sql = f"SELECT status, COUNT(*) AS cnt FROM {self._table_name} WHERE queue = ? GROUP BY status"
            dlq_sql = f"SELECT COUNT(*) AS cnt FROM {self._dlq_table_name} WHERE queue = ?"
            return [
                ("select", status_sql, (queue,)),
                ("select", dlq_sql, (queue,)),
            ]
        status_sql = f"SELECT status, COUNT(*) AS cnt FROM {self._table_name} GROUP BY status"
        dlq_sql = f"SELECT COUNT(*) AS cnt FROM {self._dlq_table_name}"
        return [
            ("select", status_sql, ()),
            ("select", dlq_sql, ()),
        ]

    def _acquire_lease_sql(self, lease_key: str, owner_id: str, ttl_seconds: float) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        expires_at_ms = now_ms + int(ttl_seconds * 1000)
        sql = f"""
        INSERT INTO {self._lease_table_name} (lease_name, holder_id, expires_at_ms)
        VALUES (?, ?, ?)
        ON CONFLICT (lease_name) DO UPDATE
        SET holder_id = excluded.holder_id,
            expires_at_ms = excluded.expires_at_ms
        WHERE {self._lease_table_name}.expires_at_ms <= ?
           OR {self._lease_table_name}.holder_id = excluded.holder_id
        RETURNING lease_name
        """
        return sql, (lease_key, owner_id, expires_at_ms, now_ms)

    def _renew_lease_sql(self, lease_key: str, owner_id: str, ttl_seconds: float) -> tuple[str, tuple[Any, ...]]:
        expires_at_ms = self._now_ms() + int(ttl_seconds * 1000)
        sql = f"UPDATE {self._lease_table_name} SET expires_at_ms = ? WHERE lease_name = ? AND holder_id = ?"
        return sql, (expires_at_ms, lease_key, owner_id)

    def _reserve_identity_sql(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None,
        expires_at_ms: int | None,
    ) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        resolved_expiry = (
            expires_at_ms
            if expires_at_ms is not None
            else (now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None)
        )
        sql = f"""
        INSERT INTO {self._unique_keys_table_name} (unique_key, task_id, task_name, expires_at_ms, created_at_ms)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (unique_key) DO UPDATE
        SET task_id = excluded.task_id,
            task_name = excluded.task_name,
            expires_at_ms = excluded.expires_at_ms,
            created_at_ms = excluded.created_at_ms
        WHERE {self._unique_keys_table_name}.expires_at_ms IS NOT NULL
          AND {self._unique_keys_table_name}.expires_at_ms <= ?
        RETURNING unique_key
        """
        return sql, (key, job_id, task_name, resolved_expiry, now_ms, now_ms)

    def _reserve_unique_key_sql(self, key: str, ttl_seconds: float) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        expires_at_ms = now_ms + int(ttl_seconds * 1000)
        sql = f"""
        INSERT INTO {self._unique_keys_table_name} (unique_key, task_id, task_name, expires_at_ms, created_at_ms)
        VALUES (?, '', '', ?, ?)
        ON CONFLICT (unique_key) DO UPDATE
        SET expires_at_ms = excluded.expires_at_ms,
            created_at_ms = excluded.created_at_ms
        WHERE {self._unique_keys_table_name}.expires_at_ms IS NOT NULL
          AND {self._unique_keys_table_name}.expires_at_ms <= ?
        RETURNING unique_key
        """
        return sql, (key, expires_at_ms, now_ms, now_ms)

    def _get_reservation_sql(self, key: str) -> tuple[str, tuple[Any, ...]]:
        sql = (
            f"SELECT unique_key, task_id AS job_id, task_name, created_at_ms "
            f"FROM {self._unique_keys_table_name} "
            "WHERE unique_key = ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)"
        )
        return sql, (key, self._now_ms())

    def _append_event_sql(
        self,
        task_id: str,
        event_type: str,
        payload: bytes | str | Mapping[str, Any],
        *,
        event_id: str | None,
        sequence: int | None,
        created_at_ms: int | None,
    ) -> tuple[str, tuple[Any, ...]]:
        eid = event_id or uuid.uuid4().hex
        ts = created_at_ms if created_at_ms is not None else self._now_ms()
        payload_bytes = _coerce_event_payload(payload)
        if sequence is None:
            sql = f"""
            INSERT INTO {self._events_table_name} (
                event_id, task_id, event_type, sequence, payload, created_at_ms
            )
            VALUES (
                ?, ?, ?, COALESCE((SELECT MAX(sequence) FROM {self._events_table_name}), 0) + 1, ?, ?
            )
            RETURNING event_id, task_id, event_type, sequence, payload, created_at_ms
            """
            return sql, (eid, task_id, event_type, payload_bytes, ts)
        sql = f"""
        INSERT INTO {self._events_table_name} (
            event_id, task_id, event_type, sequence, payload, created_at_ms
        )
        VALUES (?, ?, ?, ?, ?, ?)
        RETURNING event_id, task_id, event_type, sequence, payload, created_at_ms
        """
        return sql, (eid, task_id, event_type, sequence, payload_bytes, ts)

    def _list_events_sql(
        self,
        task_id: str | None,
        *,
        event_type: str | None,
        after_sequence: int | None,
        limit: int,
    ) -> tuple[str, tuple[Any, ...]]:
        _validate_positive_limit(limit)
        conditions: list[str] = []
        params: list[Any] = []
        if task_id is not None:
            conditions.append("task_id = ?")
            params.append(task_id)
        if event_type is not None:
            conditions.append("event_type = ?")
            params.append(event_type)
        if after_sequence is not None:
            conditions.append("sequence > ?")
            params.append(after_sequence)
        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = (
            f"SELECT event_id, task_id, event_type, sequence, payload, created_at_ms "
            f"FROM {self._events_table_name} {where_clause} "
            "ORDER BY sequence ASC, created_at_ms ASC LIMIT ?"
        )
        params.append(limit)
        return sql, tuple(params)


class SyncSQLiteQueueStore(
    _BaseSQLiteQueueStore,
    SyncQueueStore,
    SyncQueueReleaseCapable,
    SyncQueueCancelRequestCapable,
):
    """Synchronous SQLite queue store using atomic BEGIN IMMEDIATE transactions."""

    __slots__ = ()

    _driver: SyncSQLiteDriver

    def __init__(
        self,
        driver: SyncSQLiteDriver,
        *,
        table_name: str = "vertebra_queue_jobs",
        dlq_table_name: str | None = None,
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
        events_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store over a synchronous SQLite driver."""
        self._init_store(
            driver,
            table_name,
            dlq_table_name=dlq_table_name,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
            events_table_name=events_table_name,
        )

    def ensure_schema(self) -> None:
        """Apply WAL and busy_timeout pragmas and idempotently create queue tables and indexes."""
        self._driver.execute_script(self._schema_script())

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry, deduplicating by idempotency key when active."""
        jid = entry.job_id or uuid.uuid4().hex
        idem_key, ops = self._enqueue_ops(entry, jid, self._now_ms())
        if idem_key is None:
            _, sql, params = ops[0]
            self._driver.execute(sql, params)
            return jid
        results = self._driver.execute_pipeline(ops)
        return _resolve_enqueue_result(jid, results)

    def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Bulk-enqueue job entries and return their assigned identifiers."""
        return [self.enqueue(entry) for entry in entries]

    def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically expire overdue jobs, promote due scheduled jobs, and claim up to limit ready jobs."""
        _validate_positive_limit(limit)
        if not queues:
            return []
        ops = self._claim_ops(
            queues,
            limit=limit,
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            now_ms=self._now_ms(),
        )
        results = self._driver.execute_pipeline(ops)
        rows = cast("list[dict[str, Any]]", results[2])
        return _sorted_claimed_entries(rows)

    def ack(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        result: bytes | None = None,
    ) -> bool:
        """Mark a fenced (job_id, attempt, worker_id) claim as completed with optional result bytes."""
        return bool(
            self._driver.execute(*self._ack_sql(job_id, attempt=attempt, worker_id=worker_id, result=result)) > 0
        )

    def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
        dead_letter: bool = False,
    ) -> bool:
        """Record a failed claim and atomically reschedule for retry or route to the dead-letter table."""
        ops = self._nack_ops(
            job_id,
            attempt=attempt,
            error=error,
            retry_delay_s=retry_delay_s,
            worker_id=worker_id,
            dead_letter=dead_letter,
            now_ms=self._now_ms(),
        )
        results = self._driver.execute_pipeline(ops)
        return int(results[0]) > 0

    def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job to ready or scheduled status without incrementing attempt."""
        return bool(
            self._driver.execute(
                *self._release_sql(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)
            )
            > 0
        )

    def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend the visibility lease for active (job_ids, worker_id) claims."""
        if not job_ids:
            return 0
        return int(
            self._driver.execute(*self._heartbeat_sql(job_ids, worker_id=worker_id, lease_seconds=lease_seconds))
        )

    def request_cancel(self, job_id: str) -> bool:
        """Flag an active claimed job as cancel-requested without clearing its worker lease."""
        sql = f"UPDATE {self._table_name} SET cancel_requested = 1, updated_at_ms = ? WHERE task_id = ? AND status = 'claimed'"
        return bool(self._driver.execute(sql, (self._now_ms(), job_id)) > 0)

    def renew_claims(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> QueueHeartbeatResult:
        """Renew leases for job_ids and report renewed, missed, and cancel-requested jobs."""
        ids = _normalize_job_ids(job_ids)
        if not ids:
            return QueueHeartbeatResult()
        rows = self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        return _build_heartbeat_result(ids, rows)

    def reap_stale(self, *, lease_seconds: float = 300.0, now_ms: int | None = None) -> int:
        """Reap expired claims back to ready status or dead-letter exhausted attempts."""
        results = self._driver.execute_pipeline(self._reap_stale_ops(lease_seconds=lease_seconds, now_ms=now_ms))
        return int(results[1])

    def promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int:
        """Promote due scheduled jobs into ready status."""
        return int(self._driver.execute(*self._promote_scheduled_sql(limit=limit, now_ms=now_ms)))

    def cancel(self, job_id: str) -> bool:
        """Cancel a ready, scheduled, or claimed job."""
        return self.cancel_task(job_id, include_running=True)

    def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a pending or scheduled task, optionally including currently running claims."""
        return bool(self._driver.execute(*self._cancel_task_sql(task_id, include_running=include_running)) > 0)

    def retry_task(self, task_id: str) -> bytes | None:
        """Requeue a dead-lettered, cancelled, or expired task and return its payload bytes."""
        results = self._driver.execute_pipeline(self._retry_task_ops(task_id))
        rows = cast("list[dict[str, Any]]", results[0])
        if not rows:
            return None
        return to_optional_bytes(rows[0].get("payload"))

    def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a specific queue entry by job_id."""
        row = self._driver.select_one_or_none(
            f"SELECT {_ENTRY_SELECT_COLUMNS} FROM {self._table_name} WHERE task_id = ?",
            (job_id,),
        )
        return _row_to_entry(row) if row is not None else None

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        """Retrieve full task metadata and status fields for task_id."""
        row = self._driver.select_one_or_none(
            f"SELECT {_FULL_TASK_COLUMNS} FROM {self._table_name} WHERE task_id = ?",
            (task_id,),
        )
        return _normalize_task_row(row) if row is not None else None

    def get_result(self, task_id: str) -> bytes | None:
        """Retrieve raw persisted result bytes for task_id, or None when unset."""
        row = self._driver.select_one_or_none(
            f"SELECT result FROM {self._table_name} WHERE task_id = ?",
            (task_id,),
        )
        if row is None:
            return None
        return to_optional_bytes(row.get("result"))

    def store_result(self, task_id: str, result: bytes) -> bool:
        """Persist raw result bytes onto an existing task record."""
        sql = f"UPDATE {self._table_name} SET result = ?, updated_at_ms = ? WHERE task_id = ?"
        return bool(self._driver.execute(sql, (result, self._now_ms(), task_id)) > 0)

    def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        """List queue entries matching optional queue and status up to limit."""
        sql, params = _build_list_entries_sql_and_params(self._table_name, queue, status, limit)
        return [_row_to_entry(row) for row in self._driver.select(sql, params)]

    def list_tasks(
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
        results = self._driver.execute_pipeline(
            self._list_tasks_ops(
                status=status,
                queue=queue,
                lane=lane,
                task_name=task_name,
                key=key,
                limit=limit,
                offset=offset,
            )
        )
        count_rows = cast("list[dict[str, Any]]", results[0])
        task_rows = cast("list[dict[str, Any]]", results[1])
        total = int(count_rows[0]["total"]) if count_rows else 0
        return [_normalize_task_row(row) for row in task_rows], total

    def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return per-status job counts, DLQ count, and total count."""
        results = self._driver.execute_pipeline(self._statistics_ops(queue))
        return _build_statistics(
            cast("list[dict[str, Any]]", results[0]),
            cast("list[dict[str, Any]]", results[1]),
        )

    def list_dlq(self, limit: int = 100) -> list[dict[str, Any]]:
        """List dead-letter queue records ordered by most recent failure first."""
        _validate_positive_limit(limit)
        sql = (
            f"SELECT dlq_id, task_id, lane, queue, task_name, payload, headers, error, failed_at_ms "
            f"FROM {self._dlq_table_name} ORDER BY failed_at_ms DESC, rowid DESC LIMIT ?"
        )
        return [_normalize_dlq_row(row) for row in self._driver.select(sql, (limit,))]

    def replay_dlq(self, dlq_id: str) -> bytes | None:
        """Atomically pop a dead-letter entry, restore the job as ready, and return its payload."""
        results = self._driver.execute_pipeline(self._replay_dlq_ops(dlq_id))
        rows = cast("list[dict[str, Any]]", results[0])
        if not rows:
            return None
        return to_optional_bytes(rows[0].get("payload"))

    def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        results = self._driver.execute_pipeline(self._pop_dead_letter_ops(job_id))
        rows = cast("list[dict[str, Any]]", results[0])
        return _row_to_entry(rows[0]) if rows else None

    def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete oldest terminal records before before_ms while preserving forever reservations."""
        results = self._driver.execute_pipeline(self._cleanup_terminal_ops(before_ms=before_ms, limit=limit))
        return len(cast("list[dict[str, Any]]", results[0]))

    def purge_terminal(self, older_than_seconds: float | None = None, limit: int | None = None) -> int:
        """Purge terminal tasks older than older_than_seconds (or all terminal tasks when None)."""
        before_ms = _compute_purge_cutoff_ms(self._now_ms(), older_than_seconds)
        return self.cleanup_terminal(before_ms=before_ms, limit=limit)

    def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve the most recent queue entry matching an idempotency key or unique reservation."""
        sql, params = _build_get_entry_by_key_sql_and_params(
            self._table_name, key, queue, unique_keys_table_name=self._unique_keys_table_name
        )
        row = self._driver.select_one_or_none(sql, params)
        return _row_to_entry(row) if row is not None else None

    def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str = "",
        ttl_seconds: float | None = None,
        expires_at_ms: int | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None on success or the existing owner."""
        for _ in range(5):
            rows = self._driver.select(
                *self._reserve_identity_sql(
                    key,
                    job_id=job_id,
                    task_name=task_name,
                    ttl_seconds=ttl_seconds,
                    expires_at_ms=expires_at_ms,
                )
            )
            if rows:
                return None
            existing = self.get_reservation(key)
            if existing is not None:
                return existing
        return self.get_reservation(key)

    def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation for key, or None."""
        row = self._driver.select_one_or_none(*self._get_reservation_sql(key))
        return row_to_reservation(row) if row is not None else None

    def has_identity(self, key: str) -> bool:
        """Return True if an active identity reservation exists for key."""
        return self.get_reservation(key) is not None

    def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by expected_job_id."""
        if expected_job_id is not None:
            sql = f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = ? AND task_id = ?"
            return bool(self._driver.execute(sql, (key, expected_job_id)) > 0)
        sql = f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = ?"
        return bool(self._driver.execute(sql, (key,)) > 0)

    def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record worker_id assignment for an active fenced claim."""
        sql = (
            f"UPDATE {self._table_name} SET worker_id = ?, updated_at_ms = ? "
            "WHERE task_id = ? AND attempt = ? AND status = 'claimed'"
        )
        return bool(self._driver.execute(sql, (worker_id, self._now_ms(), job_id, attempt)) > 0)

    def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update heartbeat_at_ms for active claimed jobs and return updated count."""
        ids = _normalize_job_ids(job_ids)
        if not ids:
            return 0
        placeholders = _placeholders(len(ids))
        sql = (
            f"UPDATE {self._table_name} SET heartbeat_at_ms = ?, updated_at_ms = ? "
            f"WHERE status = 'claimed' AND task_id IN ({placeholders})"
        )
        return int(self._driver.execute(sql, (heartbeat_at_ms, self._now_ms(), *ids)))

    def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear heartbeat_at_ms for the given job_ids and return updated count."""
        ids = _normalize_job_ids(job_ids)
        if not ids:
            return 0
        placeholders = _placeholders(len(ids))
        sql = (
            f"UPDATE {self._table_name} SET heartbeat_at_ms = NULL, updated_at_ms = ? WHERE task_id IN ({placeholders})"
        )
        return int(self._driver.execute(sql, (self._now_ms(), *ids)))

    def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a ready, scheduled, or claimed job with optional error detail."""
        sql, params = _build_interrupt_task_sql_and_params(self._table_name, job_id, error, self._now_ms())
        return bool(self._driver.execute(sql, params) > 0)

    def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with expires_at_ms <= now_ms as expired up to limit."""
        sql, params = _build_expire_overdue_sql_and_params(self._table_name, now_ms, limit)
        return int(self._driver.execute(sql, params))

    def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return the delay in seconds until the next scheduled job is due, or None."""
        if not queues:
            return None
        queue_list = list(queues)
        placeholders = _placeholders(len(queue_list))
        now_ms = self._now_ms()
        sql = (
            f"SELECT MIN(scheduled_at_ms) AS min_sched FROM {self._table_name} "
            f"WHERE (queue IN ({placeholders}) OR lane IN ({placeholders})) "
            "AND status IN ('ready', 'scheduled') AND scheduled_at_ms > ?"
        )
        row = self._driver.select_one_or_none(sql, (*queue_list, *queue_list, now_ms))
        if row is None or row.get("min_sched") is None:
            return None
        return max(0.0, (int(row["min_sched"]) - now_ms) / 1000.0)

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return len(self._driver.select(*self._reserve_unique_key_sql(key, ttl_seconds))) > 0

    def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation."""
        return bool(
            self._driver.execute(f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = ?", (key,)) > 0
        )

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return len(self._driver.select(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))) > 0

    def renew_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Extend an active distributed leader lease held by owner_id."""
        return bool(self._driver.execute(*self._renew_lease_sql(lease_key, owner_id, ttl_seconds)) > 0)

    def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease."""
        return bool(
            self._driver.execute(
                f"DELETE FROM {self._lease_table_name} WHERE lease_name = ? AND holder_id = ?",
                (lease_key, owner_id),
            )
            > 0
        )

    def append_event(
        self,
        task_id: str,
        event_type: str,
        payload: bytes | str | Mapping[str, Any] = b"",
        *,
        event_id: str | None = None,
        sequence: int | None = None,
        created_at_ms: int | None = None,
    ) -> dict[str, Any]:
        """Persist a task lifecycle event with a monotonically increasing sequence number."""
        rows = self._driver.select(
            *self._append_event_sql(
                task_id,
                event_type,
                payload,
                event_id=event_id,
                sequence=sequence,
                created_at_ms=created_at_ms,
            )
        )
        return _normalize_event_row(rows[0])

    def list_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """List persisted task lifecycle events ordered by ascending sequence."""
        rows = self._driver.select(
            *self._list_events_sql(
                task_id,
                event_type=event_type,
                after_sequence=after_sequence,
                limit=limit,
            )
        )
        return [_normalize_event_row(row) for row in rows]

    def close(self) -> None:
        """Close the backing synchronous SQLite driver."""
        self._driver.close()


class AsyncSQLiteQueueStore(
    _BaseSQLiteQueueStore,
    AsyncQueueStore,
    AsyncQueueReleaseCapable,
    AsyncQueueCancelRequestCapable,
):
    """Asynchronous SQLite queue store using atomic BEGIN IMMEDIATE transactions."""

    __slots__ = ()

    _driver: AsyncSQLiteDriver

    def __init__(
        self,
        driver: AsyncSQLiteDriver,
        *,
        table_name: str = "vertebra_queue_jobs",
        dlq_table_name: str | None = None,
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
        events_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store over an asynchronous SQLite driver."""
        self._init_store(
            driver,
            table_name,
            dlq_table_name=dlq_table_name,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
            events_table_name=events_table_name,
        )

    async def ensure_schema(self) -> None:
        """Apply WAL and busy_timeout pragmas and idempotently create queue tables and indexes."""
        await self._driver.execute_script(self._schema_script())

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry, deduplicating by idempotency key when active."""
        jid = entry.job_id or uuid.uuid4().hex
        idem_key, ops = self._enqueue_ops(entry, jid, self._now_ms())
        if idem_key is None:
            _, sql, params = ops[0]
            await self._driver.execute(sql, params)
            return jid
        results = await self._driver.execute_pipeline(ops)
        return _resolve_enqueue_result(jid, results)

    async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Bulk-enqueue job entries and return their assigned identifiers."""
        return [await self.enqueue(entry) for entry in entries]

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically expire overdue jobs, promote due scheduled jobs, and claim up to limit ready jobs."""
        _validate_positive_limit(limit)
        if not queues:
            return []
        ops = self._claim_ops(
            queues,
            limit=limit,
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            now_ms=self._now_ms(),
        )
        results = await self._driver.execute_pipeline(ops)
        rows = cast("list[dict[str, Any]]", results[2])
        return _sorted_claimed_entries(rows)

    async def ack(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        result: bytes | None = None,
    ) -> bool:
        """Mark a fenced (job_id, attempt, worker_id) claim as completed with optional result bytes."""
        return bool(
            (await self._driver.execute(*self._ack_sql(job_id, attempt=attempt, worker_id=worker_id, result=result)))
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
        dead_letter: bool = False,
    ) -> bool:
        """Record a failed claim and atomically reschedule for retry or route to the dead-letter table."""
        ops = self._nack_ops(
            job_id,
            attempt=attempt,
            error=error,
            retry_delay_s=retry_delay_s,
            worker_id=worker_id,
            dead_letter=dead_letter,
            now_ms=self._now_ms(),
        )
        results = await self._driver.execute_pipeline(ops)
        return int(results[0]) > 0

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job to ready or scheduled status without incrementing attempt."""
        return bool(
            (
                await self._driver.execute(
                    *self._release_sql(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)
                )
            )
            > 0
        )

    async def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend the visibility lease for active (job_ids, worker_id) claims."""
        if not job_ids:
            return 0
        return int(
            await self._driver.execute(*self._heartbeat_sql(job_ids, worker_id=worker_id, lease_seconds=lease_seconds))
        )

    async def request_cancel(self, job_id: str) -> bool:
        """Flag an active claimed job as cancel-requested without clearing its worker lease."""
        sql = f"UPDATE {self._table_name} SET cancel_requested = 1, updated_at_ms = ? WHERE task_id = ? AND status = 'claimed'"
        return bool((await self._driver.execute(sql, (self._now_ms(), job_id))) > 0)

    async def renew_claims(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> QueueHeartbeatResult:
        """Renew leases for job_ids and report renewed, missed, and cancel-requested jobs."""
        ids = _normalize_job_ids(job_ids)
        if not ids:
            return QueueHeartbeatResult()
        rows = await self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        return _build_heartbeat_result(ids, rows)

    async def reap_stale(self, *, lease_seconds: float = 300.0, now_ms: int | None = None) -> int:
        """Reap expired claims back to ready status or dead-letter exhausted attempts."""
        results = await self._driver.execute_pipeline(self._reap_stale_ops(lease_seconds=lease_seconds, now_ms=now_ms))
        return int(results[1])

    async def promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int:
        """Promote due scheduled jobs into ready status."""
        return int(await self._driver.execute(*self._promote_scheduled_sql(limit=limit, now_ms=now_ms)))

    async def cancel(self, job_id: str) -> bool:
        """Cancel a ready, scheduled, or claimed job."""
        return await self.cancel_task(job_id, include_running=True)

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a pending or scheduled task, optionally including currently running claims."""
        return bool((await self._driver.execute(*self._cancel_task_sql(task_id, include_running=include_running))) > 0)

    async def retry_task(self, task_id: str) -> bytes | None:
        """Requeue a dead-lettered, cancelled, or expired task and return its payload bytes."""
        results = await self._driver.execute_pipeline(self._retry_task_ops(task_id))
        rows = cast("list[dict[str, Any]]", results[0])
        if not rows:
            return None
        return to_optional_bytes(rows[0].get("payload"))

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a specific queue entry by job_id."""
        row = await self._driver.select_one_or_none(
            f"SELECT {_ENTRY_SELECT_COLUMNS} FROM {self._table_name} WHERE task_id = ?",
            (job_id,),
        )
        return _row_to_entry(row) if row is not None else None

    async def get_task(self, task_id: str) -> dict[str, Any] | None:
        """Retrieve full task metadata and status fields for task_id."""
        row = await self._driver.select_one_or_none(
            f"SELECT {_FULL_TASK_COLUMNS} FROM {self._table_name} WHERE task_id = ?",
            (task_id,),
        )
        return _normalize_task_row(row) if row is not None else None

    async def get_result(self, task_id: str) -> bytes | None:
        """Retrieve raw persisted result bytes for task_id, or None when unset."""
        row = await self._driver.select_one_or_none(
            f"SELECT result FROM {self._table_name} WHERE task_id = ?",
            (task_id,),
        )
        if row is None:
            return None
        return to_optional_bytes(row.get("result"))

    async def store_result(self, task_id: str, result: bytes) -> bool:
        """Persist raw result bytes onto an existing task record."""
        sql = f"UPDATE {self._table_name} SET result = ?, updated_at_ms = ? WHERE task_id = ?"
        return bool((await self._driver.execute(sql, (result, self._now_ms(), task_id))) > 0)

    async def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        """List queue entries matching optional queue and status up to limit."""
        sql, params = _build_list_entries_sql_and_params(self._table_name, queue, status, limit)
        rows = await self._driver.select(sql, params)
        return [_row_to_entry(row) for row in rows]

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
        results = await self._driver.execute_pipeline(
            self._list_tasks_ops(
                status=status,
                queue=queue,
                lane=lane,
                task_name=task_name,
                key=key,
                limit=limit,
                offset=offset,
            )
        )
        count_rows = cast("list[dict[str, Any]]", results[0])
        task_rows = cast("list[dict[str, Any]]", results[1])
        total = int(count_rows[0]["total"]) if count_rows else 0
        return [_normalize_task_row(row) for row in task_rows], total

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return per-status job counts, DLQ count, and total count."""
        results = await self._driver.execute_pipeline(self._statistics_ops(queue))
        return _build_statistics(
            cast("list[dict[str, Any]]", results[0]),
            cast("list[dict[str, Any]]", results[1]),
        )

    async def list_dlq(self, limit: int = 100) -> list[dict[str, Any]]:
        """List dead-letter queue records ordered by most recent failure first."""
        _validate_positive_limit(limit)
        sql = (
            f"SELECT dlq_id, task_id, lane, queue, task_name, payload, headers, error, failed_at_ms "
            f"FROM {self._dlq_table_name} ORDER BY failed_at_ms DESC, rowid DESC LIMIT ?"
        )
        rows = await self._driver.select(sql, (limit,))
        return [_normalize_dlq_row(row) for row in rows]

    async def replay_dlq(self, dlq_id: str) -> bytes | None:
        """Atomically pop a dead-letter entry, restore the job as ready, and return its payload."""
        results = await self._driver.execute_pipeline(self._replay_dlq_ops(dlq_id))
        rows = cast("list[dict[str, Any]]", results[0])
        if not rows:
            return None
        return to_optional_bytes(rows[0].get("payload"))

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        results = await self._driver.execute_pipeline(self._pop_dead_letter_ops(job_id))
        rows = cast("list[dict[str, Any]]", results[0])
        return _row_to_entry(rows[0]) if rows else None

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete oldest terminal records before before_ms while preserving forever reservations."""
        results = await self._driver.execute_pipeline(self._cleanup_terminal_ops(before_ms=before_ms, limit=limit))
        return len(cast("list[dict[str, Any]]", results[0]))

    async def purge_terminal(self, older_than_seconds: float | None = None, limit: int | None = None) -> int:
        """Purge terminal tasks older than older_than_seconds (or all terminal tasks when None)."""
        before_ms = _compute_purge_cutoff_ms(self._now_ms(), older_than_seconds)
        return await self.cleanup_terminal(before_ms=before_ms, limit=limit)

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve the most recent queue entry matching an idempotency key or unique reservation."""
        sql, params = _build_get_entry_by_key_sql_and_params(
            self._table_name, key, queue, unique_keys_table_name=self._unique_keys_table_name
        )
        row = await self._driver.select_one_or_none(sql, params)
        return _row_to_entry(row) if row is not None else None

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str = "",
        ttl_seconds: float | None = None,
        expires_at_ms: int | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None on success or the existing owner."""
        for _ in range(5):
            rows = await self._driver.select(
                *self._reserve_identity_sql(
                    key,
                    job_id=job_id,
                    task_name=task_name,
                    ttl_seconds=ttl_seconds,
                    expires_at_ms=expires_at_ms,
                )
            )
            if rows:
                return None
            existing = await self.get_reservation(key)
            if existing is not None:
                return existing
        return await self.get_reservation(key)

    async def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation for key, or None."""
        row = await self._driver.select_one_or_none(*self._get_reservation_sql(key))
        return row_to_reservation(row) if row is not None else None

    async def has_identity(self, key: str) -> bool:
        """Return True if an active identity reservation exists for key."""
        return (await self.get_reservation(key)) is not None

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by expected_job_id."""
        if expected_job_id is not None:
            sql = f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = ? AND task_id = ?"
            return bool((await self._driver.execute(sql, (key, expected_job_id))) > 0)
        sql = f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = ?"
        return bool((await self._driver.execute(sql, (key,))) > 0)

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record worker_id assignment for an active fenced claim."""
        sql = (
            f"UPDATE {self._table_name} SET worker_id = ?, updated_at_ms = ? "
            "WHERE task_id = ? AND attempt = ? AND status = 'claimed'"
        )
        return bool((await self._driver.execute(sql, (worker_id, self._now_ms(), job_id, attempt))) > 0)

    async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update heartbeat_at_ms for active claimed jobs and return updated count."""
        ids = _normalize_job_ids(job_ids)
        if not ids:
            return 0
        placeholders = _placeholders(len(ids))
        sql = (
            f"UPDATE {self._table_name} SET heartbeat_at_ms = ?, updated_at_ms = ? "
            f"WHERE status = 'claimed' AND task_id IN ({placeholders})"
        )
        return int(await self._driver.execute(sql, (heartbeat_at_ms, self._now_ms(), *ids)))

    async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear heartbeat_at_ms for the given job_ids and return updated count."""
        ids = _normalize_job_ids(job_ids)
        if not ids:
            return 0
        placeholders = _placeholders(len(ids))
        sql = (
            f"UPDATE {self._table_name} SET heartbeat_at_ms = NULL, updated_at_ms = ? WHERE task_id IN ({placeholders})"
        )
        return int(await self._driver.execute(sql, (self._now_ms(), *ids)))

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a ready, scheduled, or claimed job with optional error detail."""
        sql, params = _build_interrupt_task_sql_and_params(self._table_name, job_id, error, self._now_ms())
        return bool((await self._driver.execute(sql, params)) > 0)

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with expires_at_ms <= now_ms as expired up to limit."""
        sql, params = _build_expire_overdue_sql_and_params(self._table_name, now_ms, limit)
        return int(await self._driver.execute(sql, params))

    async def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return the delay in seconds until the next scheduled job is due, or None."""
        if not queues:
            return None
        queue_list = list(queues)
        placeholders = _placeholders(len(queue_list))
        now_ms = self._now_ms()
        sql = (
            f"SELECT MIN(scheduled_at_ms) AS min_sched FROM {self._table_name} "
            f"WHERE (queue IN ({placeholders}) OR lane IN ({placeholders})) "
            "AND status IN ('ready', 'scheduled') AND scheduled_at_ms > ?"
        )
        row = await self._driver.select_one_or_none(sql, (*queue_list, *queue_list, now_ms))
        if row is None or row.get("min_sched") is None:
            return None
        return max(0.0, (int(row["min_sched"]) - now_ms) / 1000.0)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return len(await self._driver.select(*self._reserve_unique_key_sql(key, ttl_seconds))) > 0

    async def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation."""
        return bool(
            (await self._driver.execute(f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = ?", (key,))) > 0
        )

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return len(await self._driver.select(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))) > 0

    async def renew_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Extend an active distributed leader lease held by owner_id."""
        return bool((await self._driver.execute(*self._renew_lease_sql(lease_key, owner_id, ttl_seconds))) > 0)

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease."""
        return bool(
            (
                await self._driver.execute(
                    f"DELETE FROM {self._lease_table_name} WHERE lease_name = ? AND holder_id = ?",
                    (lease_key, owner_id),
                )
            )
            > 0
        )

    async def append_event(
        self,
        task_id: str,
        event_type: str,
        payload: bytes | str | Mapping[str, Any] = b"",
        *,
        event_id: str | None = None,
        sequence: int | None = None,
        created_at_ms: int | None = None,
    ) -> dict[str, Any]:
        """Persist a task lifecycle event with a monotonically increasing sequence number."""
        rows = await self._driver.select(
            *self._append_event_sql(
                task_id,
                event_type,
                payload,
                event_id=event_id,
                sequence=sequence,
                created_at_ms=created_at_ms,
            )
        )
        return _normalize_event_row(rows[0])

    async def list_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """List persisted task lifecycle events ordered by ascending sequence."""
        rows = await self._driver.select(
            *self._list_events_sql(
                task_id,
                event_type=event_type,
                after_sequence=after_sequence,
                limit=limit,
            )
        )
        return [_normalize_event_row(row) for row in rows]

    async def aclose(self) -> None:
        """Close the backing asynchronous SQLite driver."""
        await self._driver.close()

    async def close(self) -> None:
        """Alias for ``aclose()`` closing the backing asynchronous SQLite driver."""
        await self.aclose()


_ENTRY_SELECT_COLUMNS = (
    "task_id, lane, queue, task_name, payload, attempt, max_retries, "
    "lease_until_ms, scheduled_at_ms, headers, priority, expires_at_ms, "
    "completed_at_ms, worker_id, heartbeat_at_ms, result, error, created_at_ms"
)

_JOINED_ENTRY_SELECT_COLUMNS = (
    "j.task_id, j.lane, j.queue, j.task_name, j.payload, j.attempt, j.max_retries, "
    "j.lease_until_ms, j.scheduled_at_ms, j.headers, j.priority, j.expires_at_ms, "
    "j.completed_at_ms, j.worker_id, j.heartbeat_at_ms, j.result, j.error, j.created_at_ms"
)

_FULL_TASK_COLUMNS = (
    "task_id, lane, queue, task_name, priority, status, payload, idempotency_key, "
    "attempt, max_retries, scheduled_at_ms, expires_at_ms, lease_until_ms, "
    "worker_id, heartbeat_at_ms, result, error, headers, cancel_requested, "
    "created_at_ms, updated_at_ms, completed_at_ms"
)

_STANDARD_STATUSES = ("ready", "scheduled", "claimed", "completed", "dead_letter", "cancelled", "expired")


def _resolve_companion_table(override: str | None, field_name: str, schema: str | None, default_bare: str) -> str:
    """Validate an optional companion table override or derive a schema-qualified default."""
    if override is not None:
        comp_schema, comp_bare = parse_table_identifier(override, field_name)
        return f"{comp_schema}.{comp_bare}" if comp_schema is not None else comp_bare
    return f"{schema}.{default_bare}" if schema is not None else default_bare


def _validate_positive_limit(limit: int | None) -> None:
    """Reject zero or negative limit values before issuing SQL."""
    if limit is not None and limit <= 0:
        msg = f"limit must be a positive integer, got {limit!r}"
        raise ValueError(msg)


def _placeholders(count: int) -> str:
    """Build a comma-separated sequence of positional SQLite ``?`` placeholders."""
    return ", ".join("?" for _ in range(count))


def _normalize_job_ids(job_ids: Sequence[str]) -> list[str]:
    """Normalize a single job identifier string or sequence of identifiers into a list."""
    if isinstance(job_ids, str):
        return [job_ids]
    return list(job_ids)


def _compute_purge_cutoff_ms(now_ms: int, older_than_seconds: float | None) -> int:
    """Compute the terminal purge millisecond cutoff from an optional age threshold."""
    if older_than_seconds is None:
        return now_ms + 1
    if older_than_seconds < 0:
        msg = f"older_than_seconds must be non-negative, got {older_than_seconds!r}"
        raise ValueError(msg)
    if older_than_seconds == 0:
        return now_ms + 1
    return now_ms - int(older_than_seconds * 1000)


def _coerce_event_payload(payload: bytes | str | Mapping[str, Any]) -> bytes:
    """Coerce an event payload into raw bytes."""
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, str):
        return payload.encode("utf-8")
    return encode_json_bytes(dict(payload))


def _resolve_enqueue_result(default_job_id: str, pipeline_results: list[Any]) -> str:
    """Resolve the winning job identifier after an idempotent enqueue pipeline."""
    inserted = int(pipeline_results[2])
    if inserted > 0:
        return default_job_id
    reserved_rows = cast("list[dict[str, Any]]", pipeline_results[0])
    if reserved_rows:
        return str(reserved_rows[0]["task_id"])
    existing_rows = cast("list[dict[str, Any]]", pipeline_results[1])
    if existing_rows:
        return str(existing_rows[0]["task_id"])
    return default_job_id


def _sorted_claimed_entries(rows: list[dict[str, Any]]) -> list[QueueEntry]:
    """Sort claimed RETURNING rows by priority DESC, created_at_ms ASC, and insertion rowid."""
    ordered = sorted(
        rows,
        key=lambda row: (
            -int(row.get("priority") or 0),
            int(row.get("created_at_ms") or 0),
            int(row.get("_rowid") or 0),
        ),
    )
    return [_row_to_entry(row) for row in ordered]


def _build_heartbeat_result(requested_ids: Sequence[str], rows: list[dict[str, Any]]) -> QueueHeartbeatResult:
    """Construct a ``QueueHeartbeatResult`` from renewed claim rows."""
    touched: set[str] = set()
    cancel_requested: set[str] = set()
    for row in rows:
        tid = str(row["task_id"])
        touched.add(tid)
        if bool(row.get("cancel_requested")):
            cancel_requested.add(tid)
    missed = frozenset(requested_ids) - touched
    return QueueHeartbeatResult(
        touched_job_ids=frozenset(touched),
        missed_job_ids=missed,
        cancel_requested_job_ids=frozenset(cancel_requested),
    )


def _build_statistics(status_rows: list[dict[str, Any]], dlq_rows: list[dict[str, Any]]) -> dict[str, int]:
    """Assemble normalized queue statistics from status-count and DLQ-count query results."""
    stats: dict[str, int] = dict.fromkeys(_STANDARD_STATUSES, 0)
    total = 0
    for row in status_rows:
        st = str(row["status"])
        cnt = int(row["cnt"])
        stats[st] = cnt
        total += cnt
    stats["dlq"] = int(dlq_rows[0]["cnt"]) if dlq_rows else 0
    stats["total"] = total
    return stats


def _row_to_entry(row: dict[str, Any]) -> QueueEntry:
    """Convert a SQLite queue jobs row dictionary into a ``QueueEntry``."""
    payload_bytes = to_optional_bytes(row.get("payload"))
    if payload_bytes is None:
        payload_bytes = b""
    headers = parse_headers(row.get("headers"))
    lane = row.get("lane")
    queue = str(row["queue"])
    if lane is not None and str(lane) != queue and "lane" not in headers:
        headers["lane"] = str(lane)
    error_val = row.get("error")
    return QueueEntry(
        job_id=str(row["task_id"]),
        queue=queue,
        task_name=str(row["task_name"]),
        payload=payload_bytes,
        attempt=int(row["attempt"]),
        max_attempts=int(row["max_retries"]),
        lease_until_ms=int(row.get("lease_until_ms") or 0),
        scheduled_at_ms=to_optional_int(row.get("scheduled_at_ms")),
        headers=headers,
        priority=int(row.get("priority") or 0),
        expires_at_ms=to_optional_int(row.get("expires_at_ms")),
        completed_at_ms=to_optional_int(row.get("completed_at_ms")),
        worker_id=str(row["worker_id"]) if row.get("worker_id") is not None else None,
        heartbeat_at_ms=to_optional_int(row.get("heartbeat_at_ms")),
        result=to_optional_bytes(row.get("result")),
        error=str(error_val) if error_val is not None else None,
    )


def _normalize_task_row(row: dict[str, Any]) -> dict[str, Any]:
    """Normalize a full SQLite task row dictionary with typed fields."""
    payload_bytes = to_optional_bytes(row.get("payload"))
    return {
        "task_id": str(row["task_id"]),
        "lane": str(row["lane"]),
        "queue": str(row["queue"]),
        "task_name": str(row["task_name"]),
        "priority": int(row.get("priority") or 0),
        "status": str(row["status"]),
        "payload": payload_bytes if payload_bytes is not None else b"",
        "idempotency_key": str(row["idempotency_key"]) if row.get("idempotency_key") is not None else None,
        "attempt": int(row["attempt"]),
        "max_retries": int(row["max_retries"]),
        "scheduled_at_ms": to_optional_int(row.get("scheduled_at_ms")),
        "expires_at_ms": to_optional_int(row.get("expires_at_ms")),
        "lease_until_ms": int(row.get("lease_until_ms") or 0),
        "worker_id": str(row["worker_id"]) if row.get("worker_id") is not None else None,
        "heartbeat_at_ms": to_optional_int(row.get("heartbeat_at_ms")),
        "result": to_optional_bytes(row.get("result")),
        "error": str(row["error"]) if row.get("error") is not None else None,
        "headers": parse_headers(row.get("headers")),
        "cancel_requested": bool(row.get("cancel_requested")),
        "created_at_ms": int(row["created_at_ms"]),
        "updated_at_ms": int(row["updated_at_ms"]),
        "completed_at_ms": to_optional_int(row.get("completed_at_ms")),
    }


def _normalize_dlq_row(row: dict[str, Any]) -> dict[str, Any]:
    """Normalize a dead-letter queue row dictionary."""
    payload_bytes = to_optional_bytes(row.get("payload"))
    return {
        "dlq_id": str(row["dlq_id"]),
        "task_id": str(row["task_id"]),
        "lane": str(row["lane"]),
        "queue": str(row["queue"]),
        "task_name": str(row.get("task_name") or ""),
        "payload": payload_bytes if payload_bytes is not None else b"",
        "headers": parse_headers(row.get("headers")),
        "error": str(row["error"]),
        "failed_at_ms": int(row["failed_at_ms"]),
    }


def _normalize_event_row(row: dict[str, Any]) -> dict[str, Any]:
    """Normalize a queue event log row dictionary."""
    payload_bytes = to_optional_bytes(row.get("payload"))
    return {
        "event_id": str(row["event_id"]),
        "task_id": str(row["task_id"]),
        "event_type": str(row["event_type"]),
        "sequence": int(row["sequence"]),
        "payload": payload_bytes if payload_bytes is not None else b"",
        "created_at_ms": int(row["created_at_ms"]),
    }


def _build_schema_ddl(
    table_name: str,
    *,
    dlq_table_name: str,
    lease_table_name: str,
    unique_keys_table_name: str,
    events_table_name: str,
    wal_mode: bool,
    busy_timeout_ms: int,
) -> str:
    """Build idempotent SQLite PRAGMAs, queue tables, and indexes."""
    schema_jobs, bare_jobs = parse_table_identifier(table_name, "table_name")
    schema_dlq, bare_dlq = parse_table_identifier(dlq_table_name, "dlq_table_name")
    schema_events, bare_events = parse_table_identifier(events_table_name, "events_table_name")
    idx_prefix_jobs = f"{schema_jobs}." if schema_jobs else ""
    idx_prefix_dlq = f"{schema_dlq}." if schema_dlq else ""
    idx_prefix_events = f"{schema_events}." if schema_events else ""
    pragmas = [f"PRAGMA busy_timeout = {busy_timeout_ms};"]
    if wal_mode:
        pragmas.append("PRAGMA journal_mode = WAL;")
    pragma_block = "\n".join(pragmas)
    return f"""
    {pragma_block}
    CREATE TABLE IF NOT EXISTS {table_name} (
        task_id TEXT PRIMARY KEY,
        lane TEXT NOT NULL,
        queue TEXT NOT NULL,
        task_name TEXT NOT NULL,
        priority INTEGER NOT NULL DEFAULT 0,
        status TEXT NOT NULL DEFAULT 'ready',
        payload BLOB NOT NULL,
        idempotency_key TEXT,
        attempt INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 3,
        scheduled_at_ms INTEGER,
        expires_at_ms INTEGER,
        lease_until_ms INTEGER NOT NULL DEFAULT 0,
        worker_id TEXT,
        heartbeat_at_ms INTEGER,
        result BLOB,
        error TEXT,
        headers TEXT,
        cancel_requested INTEGER NOT NULL DEFAULT 0,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        completed_at_ms INTEGER
    );
    CREATE INDEX IF NOT EXISTS {idx_prefix_jobs}idx_{bare_jobs}_lane_status_prio
        ON {bare_jobs} (lane, status, priority DESC, created_at_ms ASC);
    CREATE INDEX IF NOT EXISTS {idx_prefix_jobs}idx_{bare_jobs}_queue_status_sched
        ON {bare_jobs} (queue, status, scheduled_at_ms);
    CREATE INDEX IF NOT EXISTS {idx_prefix_jobs}idx_{bare_jobs}_idempotency_key
        ON {bare_jobs} (idempotency_key);
    CREATE INDEX IF NOT EXISTS {idx_prefix_jobs}idx_{bare_jobs}_status_lease
        ON {bare_jobs} (status, lease_until_ms);
    CREATE INDEX IF NOT EXISTS {idx_prefix_jobs}idx_{bare_jobs}_status_completed
        ON {bare_jobs} (status, completed_at_ms);
    CREATE TABLE IF NOT EXISTS {dlq_table_name} (
        dlq_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        lane TEXT NOT NULL,
        queue TEXT NOT NULL,
        task_name TEXT NOT NULL DEFAULT '',
        payload BLOB NOT NULL,
        headers TEXT,
        error TEXT NOT NULL,
        failed_at_ms INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS {idx_prefix_dlq}idx_{bare_dlq}_task_id
        ON {bare_dlq} (task_id);
    CREATE INDEX IF NOT EXISTS {idx_prefix_dlq}idx_{bare_dlq}_failed_at
        ON {bare_dlq} (failed_at_ms DESC);
    CREATE TABLE IF NOT EXISTS {lease_table_name} (
        lease_name TEXT PRIMARY KEY,
        holder_id TEXT NOT NULL,
        expires_at_ms INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS {unique_keys_table_name} (
        unique_key TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        task_name TEXT NOT NULL DEFAULT '',
        expires_at_ms INTEGER,
        created_at_ms INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS {events_table_name} (
        event_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        sequence INTEGER NOT NULL,
        payload BLOB NOT NULL,
        created_at_ms INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS {idx_prefix_events}idx_{bare_events}_task_seq
        ON {bare_events} (task_id, sequence ASC);
    CREATE INDEX IF NOT EXISTS {idx_prefix_events}idx_{bare_events}_seq
        ON {bare_events} (sequence ASC);
    """


def _build_list_entries_sql_and_params(
    table_name: str,
    queue: str | None,
    status: str | None,
    limit: int,
) -> tuple[str, tuple[Any, ...]]:
    """Build parameterized SELECT SQL for listing entries across optional queue and status."""
    _validate_positive_limit(limit)
    conditions: list[str] = []
    params: list[Any] = []
    if queue is not None:
        conditions.append("(queue = ? OR lane = ?)")
        params.extend((queue, queue))
    if status is not None:
        conditions.append("status = ?")
        params.append(status)
    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    params.append(limit)
    sql = f"""
    SELECT {_ENTRY_SELECT_COLUMNS}
    FROM {table_name}
    {where_clause}
    ORDER BY created_at_ms ASC, rowid ASC
    LIMIT ?
    """
    return sql, tuple(params)


def _build_get_entry_by_key_sql_and_params(
    table_name: str,
    key: str,
    queue: str | None,
    *,
    unique_keys_table_name: str,
) -> tuple[str, tuple[Any, ...]]:
    """Build explicit JOIN query locating a job by unique key or idempotency_key."""
    params: list[Any] = [key, key]
    queue_filter = ""
    if queue is not None:
        params.extend((queue, queue))
        queue_filter = "AND (j.queue = ? OR j.lane = ?)"
    sql = f"""
    SELECT {_JOINED_ENTRY_SELECT_COLUMNS}
    FROM {table_name} j
    LEFT JOIN {unique_keys_table_name} u ON u.task_id = j.task_id
    WHERE (u.unique_key = ? OR j.idempotency_key = ?)
    {queue_filter}
    ORDER BY j.created_at_ms DESC, j.rowid DESC
    LIMIT 1
    """
    return sql, tuple(params)


def _build_interrupt_task_sql_and_params(
    table_name: str,
    job_id: str,
    error: str | None,
    now_ms: int,
) -> tuple[str, tuple[Any, ...]]:
    """Build UPDATE SQL for interrupting a ready, scheduled, or claimed job."""
    if error is not None:
        sql = f"""
        UPDATE {table_name}
        SET status = 'cancelled',
            cancel_requested = 1,
            lease_until_ms = 0,
            worker_id = NULL,
            completed_at_ms = ?,
            updated_at_ms = ?,
            error = ?
        WHERE task_id = ? AND status IN ('ready', 'scheduled', 'claimed')
        """
        return sql, (now_ms, now_ms, error, job_id)
    sql = f"""
    UPDATE {table_name}
    SET status = 'cancelled',
        cancel_requested = 1,
        lease_until_ms = 0,
        worker_id = NULL,
        completed_at_ms = ?,
        updated_at_ms = ?
    WHERE task_id = ? AND status IN ('ready', 'scheduled', 'claimed')
    """
    return sql, (now_ms, now_ms, job_id)


def _build_expire_overdue_sql_and_params(
    table_name: str,
    now_ms: int,
    limit: int | None,
) -> tuple[str, tuple[Any, ...]]:
    """Build UPDATE SQL transitioning overdue jobs to expired status."""
    _validate_positive_limit(limit)
    if limit is not None:
        sql = f"""
        UPDATE {table_name}
        SET status = 'expired',
            lease_until_ms = 0,
            worker_id = NULL,
            completed_at_ms = ?,
            updated_at_ms = ?
        WHERE task_id IN (
            SELECT task_id
            FROM {table_name}
            WHERE status IN ('ready', 'scheduled', 'claimed')
              AND expires_at_ms IS NOT NULL
              AND expires_at_ms <= ?
            ORDER BY expires_at_ms ASC
            LIMIT ?
        )
        """
        return sql, (now_ms, now_ms, now_ms, limit)
    sql = f"""
    UPDATE {table_name}
    SET status = 'expired',
        lease_until_ms = 0,
        worker_id = NULL,
        completed_at_ms = ?,
        updated_at_ms = ?
    WHERE status IN ('ready', 'scheduled', 'claimed')
      AND expires_at_ms IS NOT NULL
      AND expires_at_ms <= ?
    """
    return sql, (now_ms, now_ms, now_ms)
