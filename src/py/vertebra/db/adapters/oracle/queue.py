"""Oracle 26ai-backed synchronous and asynchronous queue stores using FOR UPDATE SKIP LOCKED."""

import uuid
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal

from vertebra.db.driver import NotSupportedError
from vertebra.db.driver.capabilities import (
    QueueEntry,
    QueueExtraColumn,
    QueueHeartbeatResult,
    QueueReservation,
)
from vertebra.db.driver.sql_queue import (
    BaseAsyncSqlQueueStore,
    BaseSyncSqlQueueStore,
    SqlQueueDialect,
    _BaseSqlQueueStore,
    normalize_job_ids,
    parse_table_identifier,
    row_to_queue_entry,
    serialize_headers,
    serialize_metadata,
    validate_positive_limit,
)
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.oracle.driver import AsyncOracleDriver, SyncOracleDriver
    from vertebra.db.adapters.oracle.notify import (
        AsyncOracleNotificationSource,
        SyncOracleNotificationSource,
    )

__all__ = (
    "AsyncOracleQueueStore",
    "SyncOracleQueueStore",
)


class _BaseOracleQueueStore(_BaseSqlQueueStore):
    """Shared SQL and parameter builders for synchronous and asynchronous Oracle queue stores."""

    __slots__ = ("_cancel_request_column", "_entry_columns", "_extra_columns", "_joined_entry_columns")
    _sql_dialect = SqlQueueDialect("oracle", "colon", named_params=True, limit_style="fetch_next")

    _extra_columns: tuple[QueueExtraColumn, ...]
    _cancel_request_column: str | None
    _entry_columns: str
    _joined_entry_columns: str

    def _select_entry_columns(self) -> str:
        return self._entry_columns

    def _decode_entry(self, row: Mapping[str, Any]) -> QueueEntry:
        return row_to_queue_entry(row, extra_columns=self._extra_columns)

    @property
    def extra_columns(self) -> tuple[QueueExtraColumn, ...]:
        """Return the application columns written on enqueue and returned on read."""
        return self._extra_columns

    @property
    def cancel_request_column(self) -> str | None:
        """Return the cancel-request flag column, or None when cooperative cancellation is not configured."""
        return self._cancel_request_column

    def _cancel_request_column_name(self) -> str | None:
        return self._cancel_request_column

    def _init_store(
        self,
        driver: Any,
        notification_source: Any,
        table_name: str,
        *,
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
        extra_columns: Sequence[QueueExtraColumn] = (),
        cancel_request_column: str | None = "cancel_requested",
    ) -> None:
        self._init_sql_store(
            driver,
            table_name,
            notification_source=notification_source,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
        )
        self._extra_columns = self._validate_extra_columns(extra_columns)
        self._cancel_request_column = self._validate_cancel_request_column(cancel_request_column)
        extra_names = [column.name for column in self._extra_columns]
        self._entry_columns = ", ".join((_ENTRY_SELECT_COLUMNS, *extra_names))
        self._joined_entry_columns = ", ".join(f"j.{name}" for name in self._entry_columns.split(", "))

    def _validate_extra_columns(self, extra_columns: Sequence[QueueExtraColumn]) -> tuple[QueueExtraColumn, ...]:
        seen_names: set[str] = set()
        seen_keys: set[str] = set()
        for column in extra_columns:
            name = validate_identifier(column.name, "extra_columns", allow_dots=False).lower()
            if name in _INSERT_COLUMNS:
                msg = f"extra_columns may not redeclare the store-owned column {column.name!r}"
                raise ValueError(msg)
            if name in seen_names:
                msg = f"extra_columns declares {column.name!r} more than once"
                raise ValueError(msg)
            if not column.key.strip():
                msg = f"extra_columns entry {column.name!r} has an empty source key"
                raise ValueError(msg)
            if column.key in seen_keys:
                msg = f"extra_columns binds the metadata key {column.key!r} to more than one column"
                raise ValueError(msg)
            seen_names.add(name)
            seen_keys.add(column.key)
        return tuple(extra_columns)

    def _validate_cancel_request_column(self, cancel_request_column: str | None) -> str | None:
        if cancel_request_column is None:
            return None
        name = validate_identifier(cancel_request_column, "cancel_request_column", allow_dots=False)
        taken = {*_INSERT_COLUMNS, *(column.name.lower() for column in self._extra_columns)}
        if name.lower() in taken:
            msg = f"cancel_request_column {cancel_request_column!r} collides with an existing queue column"
            raise ValueError(msg)
        return name

    @staticmethod
    def _schema_statements(
        table_name: str,
        *,
        lease_table_name: str = "vertebra_queue_leases",
        unique_keys_table_name: str = "vertebra_queue_unique_keys",
        cancel_request_column: str | None = "cancel_requested",
    ) -> tuple[str, ...]:
        """Build idempotent DDL creation and migration statements for Oracle queue storage."""
        schema, bare_table = parse_table_identifier(table_name, "table_name")
        index_prefix = f"{schema}.idx_{bare_table}" if schema is not None else f"idx_{bare_table}"
        create_cancel_col = (
            f"\n                {cancel_request_column} NUMBER(1) DEFAULT 0 NOT NULL,"
            if cancel_request_column is not None
            else ""
        )
        cancel_request_ddl = (
            (f"ALTER TABLE {table_name} ADD ({cancel_request_column} NUMBER(1) DEFAULT 0 NOT NULL)",)
            if cancel_request_column is not None
            else ()
        )
        return (
            f"""
            CREATE TABLE {table_name} (
                job_id VARCHAR2(64) PRIMARY KEY,
                queue VARCHAR2(128) NOT NULL,
                task_name VARCHAR2(256) NOT NULL,
                payload BLOB NOT NULL,
                attempt NUMBER(5) DEFAULT 1 NOT NULL,
                max_attempts NUMBER(5) DEFAULT 3 NOT NULL,
                status VARCHAR2(32) DEFAULT 'ready' NOT NULL,
                scheduled_at_ms NUMBER(19),
                lease_until_ms NUMBER(19) DEFAULT 0 NOT NULL,
                worker_id VARCHAR2(128),
                headers CLOB,
                metadata CLOB,
                last_error CLOB,
                priority NUMBER(10) DEFAULT 0 NOT NULL,
                expires_at_ms NUMBER(19),
                completed_at_ms NUMBER(19),
                heartbeat_at_ms NUMBER(19),
                result BLOB,
                error CLOB,{create_cancel_col}
                created_at_ms NUMBER(19) NOT NULL,
                updated_at_ms NUMBER(19) NOT NULL
            )
            """,
            f"ALTER TABLE {table_name} ADD (priority NUMBER(10) DEFAULT 0 NOT NULL)",
            f"ALTER TABLE {table_name} ADD (expires_at_ms NUMBER(19))",
            f"ALTER TABLE {table_name} ADD (completed_at_ms NUMBER(19))",
            f"ALTER TABLE {table_name} ADD (heartbeat_at_ms NUMBER(19))",
            f"ALTER TABLE {table_name} ADD (result BLOB)",
            f"ALTER TABLE {table_name} ADD (error CLOB)",
            f"ALTER TABLE {table_name} ADD (metadata CLOB)",
            *cancel_request_ddl,
            f"CREATE INDEX {index_prefix}_claim ON {table_name} (queue, status, scheduled_at_ms, lease_until_ms)",
            f"CREATE INDEX {index_prefix}_stale ON {table_name} (status, lease_until_ms)",
            f"CREATE INDEX {index_prefix}_expires ON {table_name} (status, expires_at_ms)",
            f"CREATE INDEX {index_prefix}_terminal ON {table_name} (status, completed_at_ms)",
            f"""
            CREATE TABLE {lease_table_name} (
                lease_key VARCHAR2(256) PRIMARY KEY,
                owner_id VARCHAR2(128) NOT NULL,
                expires_at_ms NUMBER(19) NOT NULL
            )
            """,
            f"""
            CREATE TABLE {unique_keys_table_name} (
                unique_key VARCHAR2(256) PRIMARY KEY,
                expires_at_ms NUMBER(19),
                job_id VARCHAR2(64),
                task_name VARCHAR2(256),
                created_at_ms NUMBER(19)
            )
            """,
            f"ALTER TABLE {unique_keys_table_name} MODIFY (expires_at_ms NUMBER(19) NULL)",
            f"ALTER TABLE {unique_keys_table_name} ADD (job_id VARCHAR2(64))",
            f"ALTER TABLE {unique_keys_table_name} ADD (task_name VARCHAR2(256))",
            f"ALTER TABLE {unique_keys_table_name} ADD (created_at_ms NUMBER(19))",
        )

    def _ddl_statements(self) -> tuple[str, ...]:
        return self._schema_statements(
            self._table_name,
            lease_table_name=self._lease_table_name,
            unique_keys_table_name=self._unique_keys_table_name,
            cancel_request_column=self._cancel_request_column,
        )

    def _enqueue_sql(self, entry: QueueEntry, job_id: str, now_ms: int) -> tuple[str, dict[str, Any]]:
        columns: list[str] = list(_INSERT_COLUMNS)
        values: list[str] = [f":{name}" for name in _INSERT_COLUMNS]
        params: dict[str, Any] = {
            "job_id": job_id,
            "queue": entry.queue,
            "task_name": entry.task_name,
            "payload": entry.payload,
            "attempt": entry.attempt,
            "max_attempts": entry.max_attempts,
            "status": "ready",
            "scheduled_at_ms": entry.scheduled_at_ms,
            "lease_until_ms": entry.lease_until_ms,
            "headers": serialize_headers(entry.headers),
            "metadata": serialize_metadata(entry.metadata),
            "priority": entry.priority,
            "expires_at_ms": entry.expires_at_ms,
            "completed_at_ms": entry.completed_at_ms,
            "worker_id": entry.worker_id,
            "heartbeat_at_ms": entry.heartbeat_at_ms,
            "result": entry.result,
            "error": entry.error,
            "last_error": entry.error,
            "created_at_ms": now_ms,
            "updated_at_ms": now_ms,
        }
        for index, column in enumerate(self._extra_columns):
            columns.append(column.name)
            values.append(f":x{index}")
            params[f"x{index}"] = entry.metadata.get(column.key)
        if self._cancel_request_column is not None:
            columns.append(self._cancel_request_column)
            values.append("0")
        sql = f"INSERT INTO {self._table_name} ({', '.join(columns)}) VALUES ({', '.join(values)})"
        return sql, params

    def _dead_letter_select_sql(self, job_id: str) -> tuple[str, dict[str, Any]]:
        sql = (
            f"SELECT {self._entry_columns} FROM {self._table_name} "
            "WHERE job_id = :job_id AND status = 'dead_letter' FOR UPDATE"
        )
        return sql, {"job_id": job_id}

    def _get_entry_by_key_sql(self, key: str, queue: str | None) -> tuple[str, dict[str, Any]]:
        params: dict[str, Any] = {"key": key}
        queue_filter = ""
        if queue is not None:
            queue_filter = "AND j.queue = :queue"
            params["queue"] = queue
        sql = f"""
        SELECT {self._joined_entry_columns}
        FROM {self._table_name} j
        LEFT JOIN {self._unique_keys_table_name} u ON u.job_id = j.job_id
        WHERE (
            u.unique_key = :key
            OR JSON_VALUE(j.headers, '$.key') = :key
            OR JSON_VALUE(j.headers, '$.idempotency_key') = :key
        )
        {queue_filter}
        ORDER BY j.created_at_ms DESC
        FETCH FIRST 1 ROWS ONLY
        """
        return sql, params

    def _request_cancel_sql(self, job_id: str) -> tuple[str, dict[str, Any]]:
        if self._cancel_request_column is None:
            msg = "request_cancel requires the queue store to be created with cancel_request_column"
            raise NotSupportedError(msg)
        sql = (
            f"UPDATE {self._table_name} SET {self._cancel_request_column} = 1, updated_at_ms = :now_ms "
            "WHERE job_id = :job_id AND status = 'claimed'"
        )
        return sql, {"job_id": job_id, "now_ms": self._now_ms()}

    def _renew_claims_sql(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> tuple[str, dict[str, Any]]:
        sql, params = self._heartbeat_sql(job_ids, worker_id=worker_id, lease_seconds=lease_seconds)
        if self._cancel_request_column is None:
            return f"{sql} RETURNING job_id INTO :out_job_id", params
        return f"{sql} RETURNING job_id, {self._cancel_request_column} INTO :out_job_id, :out_cancel", params

    def _claim_select_sql(self, queues: Sequence[str], *, now_ms: int, limit: int) -> tuple[str, dict[str, Any]]:
        in_clause = ", ".join(f":q{i}" for i in range(len(queues)))
        params: dict[str, Any] = {f"q{i}": q for i, q in enumerate(queues)}
        params["now_ms"] = now_ms
        params["limit_val"] = limit
        sql = f"""
        SELECT {self._entry_columns}
        FROM {self._table_name}
        WHERE queue IN ({in_clause})
          AND (
              (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= :now_ms))
              OR (status = 'claimed' AND lease_until_ms <= :now_ms AND attempt < max_attempts)
          )
        ORDER BY priority DESC, created_at_ms ASC
        FETCH FIRST :limit_val ROWS ONLY
        FOR UPDATE SKIP LOCKED
        """
        return sql, params

    def _claim_update_sql(
        self, row: dict[str, Any], *, worker_id: str, lease_until_ms: int, now_ms: int
    ) -> tuple[str, dict[str, Any], dict[str, Any]]:
        lowered = {k.lower(): v for k, v in row.items()}
        next_attempt = int(lowered["attempt"]) + 1 if str(lowered["status"]) == "claimed" else int(lowered["attempt"])
        cancel_clear = f", {self._cancel_request_column} = 0" if self._cancel_request_column is not None else ""
        sql = (
            f"UPDATE {self._table_name} SET status = 'claimed', worker_id = :worker_id, "
            f"lease_until_ms = :lease_until_ms, attempt = :next_attempt{cancel_clear}, updated_at_ms = :now_ms "
            "WHERE job_id = :job_id"
        )
        params = {
            "worker_id": worker_id,
            "lease_until_ms": lease_until_ms,
            "next_attempt": next_attempt,
            "now_ms": now_ms,
            "job_id": str(lowered["job_id"]),
        }
        lowered["attempt"] = next_attempt
        lowered["lease_until_ms"] = lease_until_ms
        lowered["worker_id"] = worker_id
        return sql, params, lowered

    def _claim_job_select_sql(self, job_id: str, now_ms: int) -> tuple[str, dict[str, Any]]:
        sql = (
            f"SELECT {self._entry_columns} FROM {self._table_name} WHERE job_id = :job_id "
            "AND ((status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= :now_ms)) "
            "OR (status = 'claimed' AND lease_until_ms <= :now_ms AND attempt < max_attempts)) "
            "FOR UPDATE SKIP LOCKED"
        )
        return sql, {"job_id": job_id, "now_ms": now_ms}

    def _heartbeat_sql(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> tuple[str, dict[str, Any]]:
        now_ms = self._now_ms()
        ordered_ids = sorted(dict.fromkeys(job_ids))
        in_clause = ", ".join(f":j{i}" for i in range(len(ordered_ids)))
        params: dict[str, Any] = {f"j{i}": jid for i, jid in enumerate(ordered_ids)}
        params["lease_until_ms"] = now_ms + int(lease_seconds * 1000)
        params["now_ms"] = now_ms
        params["worker_id"] = worker_id
        sql = (
            f"UPDATE {self._table_name} SET lease_until_ms = :lease_until_ms, "
            "heartbeat_at_ms = :now_ms, updated_at_ms = :now_ms "
            f"WHERE worker_id = :worker_id AND status = 'claimed' AND job_id IN ({in_clause})"
        )
        return sql, params

    def _replace_payload_sql(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> tuple[str, dict[str, Any]]:
        status_predicate = {
            "unfinished": "status IN ('ready', 'claimed')",
            "unclaimed": "status = 'ready'",
            "claimed": "status = 'claimed'",
        }[status_scope]
        sql = (
            f"UPDATE {self._table_name} SET payload = :payload, updated_at_ms = :now_ms "
            "WHERE job_id = :job_id AND attempt = :attempt "
            "AND DBMS_LOB.COMPARE(payload, :expected) = 0 "
            f"AND {status_predicate}"
        )
        return sql, {
            "payload": payload,
            "now_ms": self._now_ms(),
            "job_id": job_id,
            "attempt": attempt,
            "expected": expected,
        }

    def _reap_stale_sql(self) -> tuple[str, dict[str, int]]:
        cancel_clear = (
            f",\n            {self._cancel_request_column} = 0" if self._cancel_request_column is not None else ""
        )
        sql = f"""
        UPDATE {self._table_name}
        SET status = CASE WHEN attempt >= max_attempts THEN 'dead_letter' ELSE 'ready' END,
            attempt = CASE WHEN attempt >= max_attempts THEN attempt ELSE attempt + 1 END,
            last_error = CASE
                WHEN attempt >= max_attempts THEN COALESCE(last_error, TO_CLOB('Visibility lease expired'))
                ELSE last_error
            END,
            error = CASE
                WHEN attempt >= max_attempts THEN COALESCE(error, last_error, TO_CLOB('Visibility lease expired'))
                ELSE error
            END,
            completed_at_ms = CASE WHEN attempt >= max_attempts THEN :now_ms ELSE completed_at_ms END,
            worker_id = NULL,
            lease_until_ms = 0{cancel_clear},
            updated_at_ms = :now_ms
        WHERE status = 'claimed' AND lease_until_ms <= :now_ms
        """
        return sql, {"now_ms": self._now_ms()}

    def _reserve_unique_key_sql(self, key: str, ttl_seconds: float) -> tuple[str, dict[str, Any]]:
        now_ms = self._now_ms()
        sql = f"""
        MERGE INTO {self._unique_keys_table_name} u
        USING (SELECT :key AS k, :expires_at_ms AS exp FROM dual) src
        ON (u.unique_key = src.k)
        WHEN MATCHED THEN
          UPDATE SET u.expires_at_ms = src.exp
          WHERE u.expires_at_ms IS NOT NULL AND u.expires_at_ms <= :now_ms
        WHEN NOT MATCHED THEN
          INSERT (unique_key, expires_at_ms) VALUES (src.k, src.exp)
        """
        return sql, {"key": key, "expires_at_ms": now_ms + int(ttl_seconds * 1000), "now_ms": now_ms}

    def _acquire_lease_sql(self, lease_key: str, owner_id: str, ttl_seconds: float) -> tuple[str, dict[str, Any]]:
        now_ms = self._now_ms()
        sql = f"""
        MERGE INTO {self._lease_table_name} l
        USING (SELECT :lease_key AS k, :owner_id AS o, :expires_at_ms AS exp FROM dual) src
        ON (l.lease_key = src.k)
        WHEN MATCHED THEN
          UPDATE SET l.owner_id = src.o, l.expires_at_ms = src.exp
          WHERE l.expires_at_ms <= :now_ms OR l.owner_id = src.o
        WHEN NOT MATCHED THEN
          INSERT (lease_key, owner_id, expires_at_ms) VALUES (src.k, src.o, src.exp)
        """
        return sql, {
            "lease_key": lease_key,
            "owner_id": owner_id,
            "expires_at_ms": now_ms + int(ttl_seconds * 1000),
            "now_ms": now_ms,
        }


class SyncOracleQueueStore(_BaseOracleQueueStore, BaseSyncSqlQueueStore):
    """Synchronous Oracle queue store backed by FOR UPDATE SKIP LOCKED and MERGE leases."""

    __slots__ = ()

    def __init__(
        self,
        driver: "SyncOracleDriver",
        *,
        notification_source: "SyncOracleNotificationSource | None" = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
        extra_columns: Sequence[QueueExtraColumn] = (),
        cancel_request_column: str | None = "cancel_requested",
    ) -> None:
        """Initialize the queue store with a synchronous Oracle driver.

        Args:
            driver: Synchronous Oracle driver executing queue statements.
            notification_source: Optional notification source used for enqueue wakeups.
            table_name: Bare or schema-qualified jobs table.
            lease_table_name: Companion leases table; defaults next to ``table_name``.
            unique_keys_table_name: Companion unique-keys table; defaults next to ``table_name``.
            extra_columns: Application-owned jobs-table columns written from ``QueueEntry.metadata`` on enqueue
                and returned in ``QueueEntry.metadata`` on read. ``ensure_schema`` does not create them.
            cancel_request_column: Flag column enabling ``request_cancel`` (defaults to ``"cancel_requested"``;
                pass ``None`` to disable); ``ensure_schema`` adds it when missing.
        """
        self._init_store(
            driver,
            notification_source,
            table_name,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
            extra_columns=extra_columns,
            cancel_request_column=cancel_request_column,
        )

    def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        for stmt in self._ddl_statements():
            try:
                self._driver.execute(stmt)
            except Exception as exc:
                if _is_ignored_ddl_error(exc):
                    continue
                raise

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional TxEventQ notification wakeup."""
        jid = entry.job_id or uuid.uuid4().hex
        self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            self._notification_source.publish(entry.queue, f"wakeup:{jid}")
        return jid

    def claim(
        self, queues: Sequence[str], *, limit: int = 1, worker_id: str, lease_seconds: float = 30.0
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease via FOR UPDATE SKIP LOCKED."""
        validate_positive_limit(limit)
        if not queues:
            return []
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        results: list[QueueEntry] = []
        with self._driver.transaction():
            for row in self._driver.select(*self._claim_select_sql(queues, now_ms=now_ms, limit=limit)):
                upd_sql, upd_params, lowered = self._claim_update_sql(
                    row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
                )
                self._driver.execute(upd_sql, upd_params)
                results.append(self._decode_entry(lowered))
        return results

    def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float = 30.0, expected_attempt: int | None = None
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        with self._driver.transaction():
            row = self._driver.select_one_or_none(*self._claim_job_select_sql(job_id, now_ms))
            if row is None:
                return None
            upd_sql, upd_params, lowered = self._claim_update_sql(
                row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
            )
            if expected_attempt is not None and lowered["attempt"] != expected_attempt:
                return None
            self._driver.execute(upd_sql, upd_params)
            return self._decode_entry(lowered)

    def request_cancel(self, job_id: str) -> bool:
        """Flag a claimed job as cancel-requested, leaving the claim with its worker until it settles the job."""
        return bool(self._driver.execute(*self._request_cancel_sql(job_id)) > 0)

    def renew_claims(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> QueueHeartbeatResult:
        """Renew leases for (job_ids, worker_id) claims and report cancel-requested jobs in the same round trip."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        rows = self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        return self._renewal_result(ids, rows)

    def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        select_sql, select_params = self._dead_letter_select_sql(job_id)
        with self._driver.transaction():
            row = self._driver.select_one_or_none(select_sql, select_params)
            if row is None:
                return None
            self._driver.execute(
                f"DELETE FROM {self._table_name} WHERE job_id = :job_id AND status = 'dead_letter'", {"job_id": job_id}
            )
            return self._decode_entry(row)

    def reserve_identity(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        affected = self._driver.execute(
            *_reserve_identity_sql_and_params(
                key,
                job_id,
                task_name,
                ttl_seconds,
                self._now_ms(),
                unique_keys_table_name=self._unique_keys_table_name,
            )
        )
        return None if affected > 0 else self.get_reservation(key)

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return bool(self._driver.execute(*self._reserve_unique_key_sql(key, ttl_seconds)) > 0)

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return bool(self._driver.execute(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds)) > 0)


class AsyncOracleQueueStore(_BaseOracleQueueStore, BaseAsyncSqlQueueStore):
    """Asynchronous Oracle queue store backed by FOR UPDATE SKIP LOCKED and MERGE leases."""

    __slots__ = ()

    def __init__(
        self,
        driver: "AsyncOracleDriver",
        *,
        notification_source: "AsyncOracleNotificationSource | None" = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
        extra_columns: Sequence[QueueExtraColumn] = (),
        cancel_request_column: str | None = "cancel_requested",
    ) -> None:
        """Initialize the queue store with an asynchronous Oracle driver.

        Args:
            driver: Asynchronous Oracle driver executing queue statements.
            notification_source: Optional notification source used for enqueue wakeups.
            table_name: Bare or schema-qualified jobs table.
            lease_table_name: Companion leases table; defaults next to ``table_name``.
            unique_keys_table_name: Companion unique-keys table; defaults next to ``table_name``.
            extra_columns: Application-owned jobs-table columns written from ``QueueEntry.metadata`` on enqueue
                and returned in ``QueueEntry.metadata`` on read. ``ensure_schema`` does not create them.
            cancel_request_column: Flag column enabling ``request_cancel`` (defaults to ``"cancel_requested"``;
                pass ``None`` to disable); ``ensure_schema`` adds it when missing.
        """
        self._init_store(
            driver,
            notification_source,
            table_name,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
            extra_columns=extra_columns,
            cancel_request_column=cancel_request_column,
        )

    async def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        for stmt in self._ddl_statements():
            try:
                await self._driver.execute(stmt)
            except Exception as exc:
                if _is_ignored_ddl_error(exc):
                    continue
                raise

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional TxEventQ notification wakeup."""
        jid = entry.job_id or uuid.uuid4().hex
        await self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            await self._notification_source.publish(entry.queue, f"wakeup:{jid}")
        return jid

    async def claim(
        self, queues: Sequence[str], *, limit: int = 1, worker_id: str, lease_seconds: float = 30.0
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease via FOR UPDATE SKIP LOCKED."""
        validate_positive_limit(limit)
        if not queues:
            return []
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        results: list[QueueEntry] = []
        async with self._driver.transaction():
            for row in await self._driver.select(*self._claim_select_sql(queues, now_ms=now_ms, limit=limit)):
                upd_sql, upd_params, lowered = self._claim_update_sql(
                    row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
                )
                await self._driver.execute(upd_sql, upd_params)
                results.append(self._decode_entry(lowered))
        return results

    async def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float = 30.0, expected_attempt: int | None = None
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        async with self._driver.transaction():
            row = await self._driver.select_one_or_none(*self._claim_job_select_sql(job_id, now_ms))
            if row is None:
                return None
            upd_sql, upd_params, lowered = self._claim_update_sql(
                row, worker_id=worker_id, lease_until_ms=lease_until_ms, now_ms=now_ms
            )
            if expected_attempt is not None and lowered["attempt"] != expected_attempt:
                return None
            await self._driver.execute(upd_sql, upd_params)
            return self._decode_entry(lowered)

    async def request_cancel(self, job_id: str) -> bool:
        """Flag a claimed job as cancel-requested, leaving the claim with its worker until it settles the job."""
        return bool((await self._driver.execute(*self._request_cancel_sql(job_id))) > 0)

    async def renew_claims(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> QueueHeartbeatResult:
        """Renew leases for (job_ids, worker_id) claims and report cancel-requested jobs in the same round trip."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        rows = await self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        return self._renewal_result(ids, rows)

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        select_sql, select_params = self._dead_letter_select_sql(job_id)
        async with self._driver.transaction():
            row = await self._driver.select_one_or_none(select_sql, select_params)
            if row is None:
                return None
            await self._driver.execute(
                f"DELETE FROM {self._table_name} WHERE job_id = :job_id AND status = 'dead_letter'", {"job_id": job_id}
            )
            return self._decode_entry(row)

    async def reserve_identity(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        affected = await self._driver.execute(
            *_reserve_identity_sql_and_params(
                key,
                job_id,
                task_name,
                ttl_seconds,
                self._now_ms(),
                unique_keys_table_name=self._unique_keys_table_name,
            )
        )
        return None if affected > 0 else await self.get_reservation(key)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return bool((await self._driver.execute(*self._reserve_unique_key_sql(key, ttl_seconds))) > 0)

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return bool((await self._driver.execute(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))) > 0)


_ENTRY_SELECT_COLUMNS = (
    "job_id, queue, task_name, payload, attempt, max_attempts, status, "
    "lease_until_ms, scheduled_at_ms, headers, metadata, priority, expires_at_ms, "
    "completed_at_ms, worker_id, heartbeat_at_ms, result, error, last_error"
)

_INSERT_COLUMNS = (
    "job_id",
    "queue",
    "task_name",
    "payload",
    "attempt",
    "max_attempts",
    "status",
    "scheduled_at_ms",
    "lease_until_ms",
    "headers",
    "metadata",
    "priority",
    "expires_at_ms",
    "completed_at_ms",
    "worker_id",
    "heartbeat_at_ms",
    "result",
    "error",
    "last_error",
    "created_at_ms",
    "updated_at_ms",
)

_IGNORED_DDL_CODES = (
    "ORA-00955",
    "00955",
    "ORA-01408",
    "01408",
    "ORA-01430",
    "01430",
    "ORA-01442",
    "01442",
    "ORA-01451",
    "01451",
)


def _is_ignored_ddl_error(exc: Exception) -> bool:
    """Return True when an Oracle DDL exception represents an already-applied schema state."""
    err_msg = str(exc)
    return any(code in err_msg for code in _IGNORED_DDL_CODES)


def _reserve_identity_sql_and_params(
    key: str,
    job_id: str,
    task_name: str,
    ttl_seconds: float | None,
    now_ms: int,
    *,
    unique_keys_table_name: str = "vertebra_queue_unique_keys",
) -> tuple[str, dict[str, Any]]:
    """Build atomic MERGE statement acquiring an identity reservation when absent or expired."""
    expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
    sql = f"""
    MERGE INTO {unique_keys_table_name} u
    USING (
        SELECT :key AS k, :job_id AS jid, :task_name AS tname,
               :expires_at_ms AS exp, :now_ms AS created_ms
        FROM dual
    ) src
    ON (u.unique_key = src.k)
    WHEN MATCHED THEN
      UPDATE SET u.job_id = src.jid,
                 u.task_name = src.tname,
                 u.expires_at_ms = src.exp,
                 u.created_at_ms = src.created_ms
      WHERE u.expires_at_ms IS NOT NULL AND u.expires_at_ms <= :now_ms
    WHEN NOT MATCHED THEN
      INSERT (unique_key, job_id, task_name, expires_at_ms, created_at_ms)
      VALUES (src.k, src.jid, src.tname, src.exp, src.created_ms)
    """
    params: dict[str, Any] = {
        "key": key,
        "job_id": job_id,
        "task_name": task_name,
        "expires_at_ms": expires_at_ms,
        "now_ms": now_ms,
    }
    return sql, params
