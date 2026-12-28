"""SQL Server (MSSQL)-backed synchronous and asynchronous queue stores using UPDLOCK/READPAST/ROWLOCK."""

import uuid
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal

from vertebra.db.driver.capabilities import (
    AsyncNotificationSource,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncNotificationSource,
)
from vertebra.db.driver.sql_queue import (
    BaseAsyncSqlQueueStore,
    BaseSyncSqlQueueStore,
    SqlQueueDialect,
    SqlStatement,
    _BaseSqlQueueStore,
    normalize_job_ids,
    parse_table_identifier,
    serialize_headers,
    serialize_metadata,
    validate_positive_limit,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.mssql.driver import AsyncMSSQLDriver, SyncMSSQLDriver

__all__ = (
    "AsyncMSSQLQueueStore",
    "SyncMSSQLQueueStore",
)

_ENTRY_COLUMNS = (
    "job_id",
    "queue",
    "task_name",
    "payload",
    "attempt",
    "max_attempts",
    "lease_until_ms",
    "scheduled_at_ms",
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
)

_ENTRY_SELECT_COLUMNS = ", ".join(_ENTRY_COLUMNS)
_INSERTED_ENTRY_COLUMNS = ", ".join(f"INSERTED.{col}" for col in _ENTRY_COLUMNS)
_DELETED_ENTRY_COLUMNS = ", ".join(f"DELETED.{col}" for col in _ENTRY_COLUMNS)
_JOINED_ENTRY_SELECT_COLUMNS = ", ".join(f"j.{col}" for col in _ENTRY_COLUMNS)
_IDENTITY_MAX_RETRIES = 16


class _BaseMSSQLQueueStore(_BaseSqlQueueStore):
    """Shared T-SQL and parameter builders for synchronous and asynchronous SQL Server queue stores."""

    __slots__ = ()

    _sql_dialect = SqlQueueDialect("mssql", "at", named_params=True, supports_returning=False)

    def _select_entry_columns(self) -> str:
        return _ENTRY_SELECT_COLUMNS

    @staticmethod
    def _schema_statements(
        table_name: str,
        *,
        lease_table_name: str = "vertebra_queue_leases",
        unique_keys_table_name: str = "vertebra_queue_unique_keys",
    ) -> tuple[str, ...]:
        """Build idempotent T-SQL DDL statements for jobs, leases, unique keys, and indexes."""
        _, bare_table = parse_table_identifier(table_name, "table_name")
        return (
            f"""
            IF OBJECT_ID(N'{table_name}', N'U') IS NULL
            CREATE TABLE {table_name} (
                job_id NVARCHAR(64) NOT NULL PRIMARY KEY,
                queue NVARCHAR(128) NOT NULL,
                task_name NVARCHAR(256) NOT NULL,
                payload VARBINARY(MAX) NOT NULL,
                attempt INT NOT NULL DEFAULT 1,
                max_attempts INT NOT NULL DEFAULT 3,
                status NVARCHAR(32) NOT NULL DEFAULT N'ready',
                scheduled_at_ms BIGINT NULL,
                lease_until_ms BIGINT NOT NULL DEFAULT 0,
                worker_id NVARCHAR(128) NULL,
                headers NVARCHAR(MAX) NULL,
                metadata NVARCHAR(MAX) NULL,
                cancel_requested BIT NOT NULL DEFAULT 0,
                last_error NVARCHAR(MAX) NULL,
                priority INT NOT NULL DEFAULT 0,
                expires_at_ms BIGINT NULL,
                completed_at_ms BIGINT NULL,
                heartbeat_at_ms BIGINT NULL,
                result VARBINARY(MAX) NULL,
                error NVARCHAR(MAX) NULL,
                created_at_ms BIGINT NOT NULL,
                updated_at_ms BIGINT NOT NULL
            );
            """,
            f"IF COL_LENGTH(N'{table_name}', N'priority') IS NULL ALTER TABLE {table_name} ADD priority INT NOT NULL DEFAULT 0;",
            f"IF COL_LENGTH(N'{table_name}', N'expires_at_ms') IS NULL ALTER TABLE {table_name} ADD expires_at_ms BIGINT NULL;",
            f"IF COL_LENGTH(N'{table_name}', N'completed_at_ms') IS NULL ALTER TABLE {table_name} ADD completed_at_ms BIGINT NULL;",
            f"IF COL_LENGTH(N'{table_name}', N'heartbeat_at_ms') IS NULL ALTER TABLE {table_name} ADD heartbeat_at_ms BIGINT NULL;",
            f"IF COL_LENGTH(N'{table_name}', N'result') IS NULL ALTER TABLE {table_name} ADD result VARBINARY(MAX) NULL;",
            f"IF COL_LENGTH(N'{table_name}', N'error') IS NULL ALTER TABLE {table_name} ADD error NVARCHAR(MAX) NULL;",
            f"IF COL_LENGTH(N'{table_name}', N'metadata') IS NULL ALTER TABLE {table_name} ADD metadata NVARCHAR(MAX) NULL;",
            f"IF COL_LENGTH(N'{table_name}', N'cancel_requested') IS NULL ALTER TABLE {table_name} ADD cancel_requested BIT NOT NULL DEFAULT 0;",
            (
                f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_{bare_table}_claim' "
                f"AND object_id = OBJECT_ID(N'{table_name}', N'U')) "
                f"CREATE INDEX idx_{bare_table}_claim ON {table_name} (queue, status, scheduled_at_ms, lease_until_ms);"
            ),
            (
                f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_{bare_table}_stale' "
                f"AND object_id = OBJECT_ID(N'{table_name}', N'U')) "
                f"CREATE INDEX idx_{bare_table}_stale ON {table_name} (status, lease_until_ms);"
            ),
            (
                f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_{bare_table}_expires' "
                f"AND object_id = OBJECT_ID(N'{table_name}', N'U')) "
                f"CREATE INDEX idx_{bare_table}_expires ON {table_name} (status, expires_at_ms);"
            ),
            (
                f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_{bare_table}_terminal' "
                f"AND object_id = OBJECT_ID(N'{table_name}', N'U')) "
                f"CREATE INDEX idx_{bare_table}_terminal ON {table_name} (status, completed_at_ms);"
            ),
            f"""
            IF OBJECT_ID(N'{lease_table_name}', N'U') IS NULL
            CREATE TABLE {lease_table_name} (
                lease_key NVARCHAR(256) NOT NULL PRIMARY KEY,
                owner_id NVARCHAR(128) NOT NULL,
                expires_at_ms BIGINT NOT NULL
            );
            """,
            f"""
            IF OBJECT_ID(N'{unique_keys_table_name}', N'U') IS NULL
            CREATE TABLE {unique_keys_table_name} (
                unique_key NVARCHAR(256) NOT NULL PRIMARY KEY,
                expires_at_ms BIGINT NULL,
                job_id NVARCHAR(64) NULL,
                task_name NVARCHAR(256) NULL,
                created_at_ms BIGINT NULL
            );
            """,
            f"IF COL_LENGTH(N'{unique_keys_table_name}', N'job_id') IS NULL ALTER TABLE {unique_keys_table_name} ADD job_id NVARCHAR(64) NULL;",
            f"IF COL_LENGTH(N'{unique_keys_table_name}', N'task_name') IS NULL ALTER TABLE {unique_keys_table_name} ADD task_name NVARCHAR(256) NULL;",
            f"IF COL_LENGTH(N'{unique_keys_table_name}', N'created_at_ms') IS NULL ALTER TABLE {unique_keys_table_name} ADD created_at_ms BIGINT NULL;",
        )

    def _ddl_statements(self) -> tuple[str, ...]:
        return self._schema_statements(
            self._table_name,
            lease_table_name=self._lease_table_name,
            unique_keys_table_name=self._unique_keys_table_name,
        )

    def _enqueue_sql(self, entry: QueueEntry, job_id: str, now_ms: int) -> tuple[str, dict[str, Any]]:
        sql = f"""
        INSERT INTO {self._table_name} (
            job_id, queue, task_name, payload, attempt, max_attempts,
            status, scheduled_at_ms, lease_until_ms, headers, metadata,
            cancel_requested, priority, expires_at_ms, completed_at_ms,
            worker_id, heartbeat_at_ms, result, error, last_error,
            created_at_ms, updated_at_ms
        ) VALUES (
            @job_id, @queue, @task_name, CAST(@payload AS VARBINARY(MAX)), @attempt, @max_attempts,
            @status, @scheduled_at_ms, @lease_until_ms, @headers, @metadata,
            0, @priority, @expires_at_ms, @completed_at_ms,
            @worker_id, @heartbeat_at_ms, CAST(@result AS VARBINARY(MAX)), @error, @last_error,
            @created_at_ms, @updated_at_ms
        )
        """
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
        return sql, params

    def _claim_sql(
        self, queues: Sequence[str], *, limit: int, worker_id: str, lease_seconds: float
    ) -> tuple[str, dict[str, Any]]:
        d = self._sql_dialect
        now_ms = self._now_ms()
        lanes, lane_pairs = d.in_clause("queue", queues, start_index=1, name_prefix="q")
        params: dict[str, Any] = dict(lane_pairs)
        params["limit_val"] = limit
        params["now_ms"] = now_ms
        params["worker_id"] = worker_id
        params["lease_until_ms"] = now_ms + int(lease_seconds * 1000)
        sql = f"""
        WITH next_jobs AS (
            SELECT TOP (@limit_val) job_id
            FROM {self._table_name} WITH (UPDLOCK, READPAST, ROWLOCK)
            WHERE {lanes}
              AND (
                  (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= @now_ms))
                  OR (status = 'claimed' AND lease_until_ms <= @now_ms AND attempt < max_attempts)
              )
            ORDER BY priority DESC, created_at_ms ASC
        )
        UPDATE u
        SET status = 'claimed',
            worker_id = @worker_id,
            lease_until_ms = @lease_until_ms,
            attempt = CASE WHEN u.status = 'claimed' THEN u.attempt + 1 ELSE u.attempt END,
            cancel_requested = 0,
            updated_at_ms = @now_ms
        OUTPUT {_INSERTED_ENTRY_COLUMNS}
        FROM {self._table_name} u
        INNER JOIN next_jobs ON u.job_id = next_jobs.job_id
        """
        return sql, params

    def _claim_job_sql(
        self, job_id: str, *, worker_id: str, lease_seconds: float, expected_attempt: int | None
    ) -> tuple[str, dict[str, Any]]:
        now_ms = self._now_ms()
        params: dict[str, Any] = {
            "job_id": job_id,
            "now_ms": now_ms,
            "worker_id": worker_id,
            "lease_until_ms": now_ms + int(lease_seconds * 1000),
        }
        attempt_filter = ""
        if expected_attempt is not None:
            attempt_filter = "\n          AND (CASE WHEN u.status = 'claimed' THEN u.attempt + 1 ELSE u.attempt END) = @expected_attempt"
            params["expected_attempt"] = expected_attempt
        sql = f"""
        UPDATE u
        SET status = 'claimed',
            worker_id = @worker_id,
            lease_until_ms = @lease_until_ms,
            attempt = CASE WHEN u.status = 'claimed' THEN u.attempt + 1 ELSE u.attempt END,
            cancel_requested = 0,
            updated_at_ms = @now_ms
        OUTPUT {_INSERTED_ENTRY_COLUMNS}
        FROM {self._table_name} u WITH (UPDLOCK, READPAST, ROWLOCK)
        WHERE u.job_id = @job_id
          AND (
              (u.status = 'ready' AND (u.scheduled_at_ms IS NULL OR u.scheduled_at_ms <= @now_ms))
              OR (u.status = 'claimed' AND u.lease_until_ms <= @now_ms AND u.attempt < u.max_attempts)
          ){attempt_filter}
        """
        return sql, params

    def _renew_claims_sql(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> SqlStatement:
        d = self._sql_dialect
        now_ms = self._now_ms()
        pairs: list[tuple[str, Any]] = [("lease_until_ms", now_ms + int(lease_seconds * 1000)), ("now_ms", now_ms)]
        ids, jobs = d.in_clause(d.id_column, sorted(job_ids), start_index=len(pairs) + 1, name_prefix="j")
        pairs.extend(jobs)
        pairs.append(("worker_id", worker_id))
        sql = (
            f"UPDATE {self._table_name} SET lease_until_ms = @lease_until_ms, "
            "heartbeat_at_ms = @now_ms, updated_at_ms = @now_ms "
            "OUTPUT INSERTED.job_id, INSERTED.cancel_requested "
            f"WHERE {ids} AND worker_id = @worker_id AND status = 'claimed'"
        )
        return sql, dict(pairs)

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
            f"UPDATE {self._table_name} "
            "SET payload = CAST(@payload AS VARBINARY(MAX)), updated_at_ms = @now_ms "
            "WHERE job_id = @job_id AND attempt = @attempt "
            "AND payload = CAST(@expected AS VARBINARY(MAX)) "
            f"AND {status_predicate}"
        )
        return sql, {
            "payload": payload,
            "now_ms": self._now_ms(),
            "job_id": job_id,
            "attempt": attempt,
            "expected": expected,
        }

    def _maintenance_sql(
        self, operation: str, predicate: str, *, order_by: str, limit: int | None, **values: int
    ) -> SqlStatement:
        """Build bounded T-SQL maintenance statements using TOP (@limit_val) and eligibility rechecks."""
        d = self._sql_dialect
        sql = f"{operation} WHERE {predicate}"
        if limit is not None:
            sql += (
                f" AND {d.id_column} IN (SELECT TOP (@limit_val) {d.id_column} "
                f"FROM {self._table_name} WHERE {predicate} ORDER BY {order_by} ASC)"
            )
            values["limit_val"] = limit
        return d.statement(sql, **values)

    def _list_entries_sql(self, queue: str | None, status: str | None, limit: int) -> tuple[str, dict[str, Any]]:
        params: dict[str, Any] = {"limit_val": limit}
        conditions: list[str] = []
        if queue is not None:
            conditions.append("queue = @queue")
            params["queue"] = queue
        if status is not None:
            conditions.append("status = @status")
            params["status"] = status
        where_clause = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = (
            f"SELECT TOP (@limit_val) {_ENTRY_SELECT_COLUMNS} "
            f"FROM {self._table_name}{where_clause} ORDER BY created_at_ms ASC"
        )
        return sql, params

    def _get_entry_by_key_sql(self, key: str, queue: str | None) -> tuple[str, dict[str, Any]]:
        params: dict[str, Any] = {"key": key}
        queue_filter = ""
        if queue is not None:
            queue_filter = "\n        AND j.queue = @queue"
            params["queue"] = queue
        sql = f"""
        SELECT TOP (1) {_JOINED_ENTRY_SELECT_COLUMNS}
        FROM {self._table_name} j
        LEFT JOIN {self._unique_keys_table_name} u ON u.job_id = j.job_id
        WHERE (
            u.unique_key = @key
            OR JSON_VALUE(j.headers, '$.key') = @key
            OR JSON_VALUE(j.headers, '$.idempotency_key') = @key
        ){queue_filter}
        ORDER BY j.created_at_ms DESC
        """
        return sql, params

    def _pop_dead_letter_sql(self, job_id: str) -> tuple[str, dict[str, str]]:
        return (
            (
                f"DELETE FROM {self._table_name} OUTPUT {_DELETED_ENTRY_COLUMNS} "
                "WHERE job_id = @job_id AND status = 'dead_letter'"
            ),
            {"job_id": job_id},
        )

    def _reserve_identity_sql(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None
    ) -> tuple[str, dict[str, Any]]:
        now_ms = self._now_ms()
        expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
        sql = f"""
        MERGE INTO {self._unique_keys_table_name} WITH (HOLDLOCK) AS u
        USING (
            SELECT @key AS unique_key, @job_id AS job_id, @task_name AS task_name,
                   CAST(@expires_at_ms AS BIGINT) AS expires_at_ms, @now_ms AS created_at_ms
        ) AS src
        ON u.unique_key = src.unique_key
        WHEN MATCHED AND (u.expires_at_ms IS NOT NULL AND u.expires_at_ms <= @now_ms) THEN
            UPDATE SET u.job_id = src.job_id,
                       u.task_name = src.task_name,
                       u.expires_at_ms = src.expires_at_ms,
                       u.created_at_ms = src.created_at_ms
        WHEN NOT MATCHED THEN
            INSERT (unique_key, job_id, task_name, expires_at_ms, created_at_ms)
            VALUES (src.unique_key, src.job_id, src.task_name, src.expires_at_ms, src.created_at_ms);
        """
        return sql, {
            "key": key,
            "job_id": job_id,
            "task_name": task_name,
            "expires_at_ms": expires_at_ms,
            "now_ms": now_ms,
        }

    def _reserve_unique_key_sql(self, key: str, ttl_seconds: float) -> tuple[str, dict[str, Any]]:
        now_ms = self._now_ms()
        sql = f"""
        MERGE INTO {self._unique_keys_table_name} WITH (HOLDLOCK) AS u
        USING (SELECT @key AS unique_key, @expires_at_ms AS expires_at_ms) AS src
        ON u.unique_key = src.unique_key
        WHEN MATCHED AND (u.expires_at_ms IS NOT NULL AND u.expires_at_ms <= @now_ms) THEN
            UPDATE SET u.expires_at_ms = src.expires_at_ms
        WHEN NOT MATCHED THEN
            INSERT (unique_key, expires_at_ms)
            VALUES (src.unique_key, src.expires_at_ms);
        """
        return sql, {"key": key, "expires_at_ms": now_ms + int(ttl_seconds * 1000), "now_ms": now_ms}

    def _acquire_lease_sql(self, lease_key: str, owner_id: str, ttl_seconds: float) -> tuple[str, dict[str, Any]]:
        now_ms = self._now_ms()
        sql = f"""
        MERGE INTO {self._lease_table_name} WITH (HOLDLOCK) AS l
        USING (SELECT @lease_key AS lease_key, @owner_id AS owner_id, @expires_at_ms AS expires_at_ms) AS src
        ON l.lease_key = src.lease_key
        WHEN MATCHED AND (l.expires_at_ms <= @now_ms OR l.owner_id = src.owner_id) THEN
            UPDATE SET l.owner_id = src.owner_id, l.expires_at_ms = src.expires_at_ms
        WHEN NOT MATCHED THEN
            INSERT (lease_key, owner_id, expires_at_ms)
            VALUES (src.lease_key, src.owner_id, src.expires_at_ms);
        """
        return sql, {
            "lease_key": lease_key,
            "owner_id": owner_id,
            "expires_at_ms": now_ms + int(ttl_seconds * 1000),
            "now_ms": now_ms,
        }


class SyncMSSQLQueueStore(_BaseMSSQLQueueStore, BaseSyncSqlQueueStore):
    """Synchronous SQL Server queue store backed by UPDLOCK/READPAST/ROWLOCK and MERGE leases."""

    __slots__ = ()

    def __init__(
        self,
        driver: "SyncMSSQLDriver",
        *,
        notification_source: SyncNotificationSource | None = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with a synchronous MSSQL driver and optional notification publisher."""
        self._init_sql_store(
            driver,
            table_name,
            notification_source=notification_source,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
        )

    def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        for stmt in self._ddl_statements():
            self._driver.execute(stmt)

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional notification wakeup."""
        jid = entry.job_id or uuid.uuid4().hex
        self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    def claim(
        self, queues: Sequence[str], *, limit: int = 1, worker_id: str, lease_seconds: float = 30.0
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease via UPDLOCK/READPAST/ROWLOCK."""
        validate_positive_limit(limit)
        if not queues:
            return []
        rows = self._driver.select(
            *self._claim_sql(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)
        )
        return [self._decode_entry(row) for row in rows]

    def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float = 30.0, expected_attempt: int | None = None
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        rows = self._driver.select(
            *self._claim_job_sql(
                job_id, worker_id=worker_id, lease_seconds=lease_seconds, expected_attempt=expected_attempt
            )
        )
        return self._decode_entry(rows[0]) if rows else None

    def renew_claims(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> QueueHeartbeatResult:
        """Renew leases for ``job_ids`` and report renewed, missed, and cancel-requested jobs in one round trip."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        rows = self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        return self._renewal_result(ids, rows)

    def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        rows = self._driver.select(*self._pop_dead_letter_sql(job_id))
        return self._decode_entry(rows[0]) if rows else None

    def reserve_identity(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            affected = self._driver.execute(
                *self._reserve_identity_sql(key, job_id=job_id, task_name=task_name, ttl_seconds=ttl_seconds)
            )
            if affected > 0:
                return None
            existing = self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return bool(self._driver.execute(*self._reserve_unique_key_sql(key, ttl_seconds)) > 0)

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return bool(self._driver.execute(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds)) > 0)


class AsyncMSSQLQueueStore(_BaseMSSQLQueueStore, BaseAsyncSqlQueueStore):
    """Asynchronous SQL Server queue store backed by UPDLOCK/READPAST/ROWLOCK and MERGE leases."""

    __slots__ = ()

    def __init__(
        self,
        driver: "AsyncMSSQLDriver",
        *,
        notification_source: AsyncNotificationSource | None = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with an asynchronous MSSQL driver and optional notification publisher."""
        self._init_sql_store(
            driver,
            table_name,
            notification_source=notification_source,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
        )

    async def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        for stmt in self._ddl_statements():
            await self._driver.execute(stmt)

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional notification wakeup."""
        jid = entry.job_id or uuid.uuid4().hex
        await self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            await self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    async def claim(
        self, queues: Sequence[str], *, limit: int = 1, worker_id: str, lease_seconds: float = 30.0
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease via UPDLOCK/READPAST/ROWLOCK."""
        validate_positive_limit(limit)
        if not queues:
            return []
        rows = await self._driver.select(
            *self._claim_sql(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)
        )
        return [self._decode_entry(row) for row in rows]

    async def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float = 30.0, expected_attempt: int | None = None
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        rows = await self._driver.select(
            *self._claim_job_sql(
                job_id, worker_id=worker_id, lease_seconds=lease_seconds, expected_attempt=expected_attempt
            )
        )
        return self._decode_entry(rows[0]) if rows else None

    async def renew_claims(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> QueueHeartbeatResult:
        """Renew leases for ``job_ids`` and report renewed, missed, and cancel-requested jobs in one round trip."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        rows = await self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        return self._renewal_result(ids, rows)

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        rows = await self._driver.select(*self._pop_dead_letter_sql(job_id))
        return self._decode_entry(rows[0]) if rows else None

    async def reserve_identity(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            affected = await self._driver.execute(
                *self._reserve_identity_sql(key, job_id=job_id, task_name=task_name, ttl_seconds=ttl_seconds)
            )
            if affected > 0:
                return None
            existing = await self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return bool((await self._driver.execute(*self._reserve_unique_key_sql(key, ttl_seconds))) > 0)

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return bool((await self._driver.execute(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))) > 0)
