"""DuckDB-backed synchronous and asynchronous SQL queue stores."""

import uuid
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from vertebra._vertebra import DatabaseError, SerializationFailure
from vertebra.db.driver.capabilities import (
    AsyncNotificationSource,
    QueueEntry,
    QueueReservation,
    SyncNotificationSource,
)
from vertebra.db.driver.sql_queue import (
    BaseAsyncSqlQueueStore,
    BaseSyncSqlQueueStore,
    SqlQueueDialect,
    SqlStatement,
    _BaseSqlQueueStore,
    parse_table_identifier,
    serialize_headers,
    serialize_metadata,
    validate_positive_limit,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.duckdb.driver import AsyncDuckDBDriver, SyncDuckDBDriver

__all__ = (
    "AsyncDuckDBQueueStore",
    "SyncDuckDBQueueStore",
)

_JOINED_ENTRY_SELECT_COLUMNS = (
    "j.job_id, j.queue, j.task_name, j.payload, j.attempt, j.max_attempts, "
    "j.lease_until_ms, j.scheduled_at_ms, j.headers, j.metadata, j.priority, j.expires_at_ms, "
    "j.completed_at_ms, j.worker_id, j.heartbeat_at_ms, j.result, j.error, j.last_error"
)
_CLAIM_MAX_RETRIES = 16
_IDENTITY_MAX_RETRIES = 16


class _BaseDuckDBQueueStore(_BaseSqlQueueStore):
    """Shared SQL and parameter builders for synchronous and asynchronous DuckDB queue stores."""

    __slots__ = ()

    _sql_dialect = SqlQueueDialect(
        "duckdb",
        "qmark",
        supports_returning=True,
        boolean_cancel_flag=True,
    )

    def _ddl_statements(self) -> tuple[str, ...]:
        _, bare_table = parse_table_identifier(self._table_name, "table_name")
        return (
            f"""
            CREATE TABLE IF NOT EXISTS {self._table_name} (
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
            )
            """,
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS priority INTEGER DEFAULT 0",
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS expires_at_ms BIGINT",
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS completed_at_ms BIGINT",
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS heartbeat_at_ms BIGINT",
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS result BLOB",
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS error VARCHAR",
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS metadata VARCHAR",
            f"ALTER TABLE {self._table_name} ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN DEFAULT FALSE",
            f"CREATE INDEX IF NOT EXISTS idx_{bare_table}_claim ON {self._table_name} (queue, status, scheduled_at_ms, lease_until_ms)",
            f"CREATE INDEX IF NOT EXISTS idx_{bare_table}_stale ON {self._table_name} (status, lease_until_ms)",
            f"CREATE INDEX IF NOT EXISTS idx_{bare_table}_expires ON {self._table_name} (status, expires_at_ms)",
            f"CREATE INDEX IF NOT EXISTS idx_{bare_table}_terminal ON {self._table_name} (status, completed_at_ms)",
            f"""
            CREATE TABLE IF NOT EXISTS {self._lease_table_name} (
                lease_key VARCHAR PRIMARY KEY,
                owner_id VARCHAR NOT NULL,
                expires_at_ms BIGINT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {self._unique_keys_table_name} (
                unique_key VARCHAR PRIMARY KEY,
                expires_at_ms BIGINT,
                job_id VARCHAR,
                task_name VARCHAR,
                created_at_ms BIGINT
            )
            """,
            f"ALTER TABLE {self._unique_keys_table_name} ADD COLUMN IF NOT EXISTS job_id VARCHAR",
            f"ALTER TABLE {self._unique_keys_table_name} ADD COLUMN IF NOT EXISTS task_name VARCHAR",
            f"ALTER TABLE {self._unique_keys_table_name} ADD COLUMN IF NOT EXISTS created_at_ms BIGINT",
        )

    def _enqueue_sql(self, entry: QueueEntry, job_id: str, now_ms: int) -> SqlStatement:
        sql = f"""
        INSERT INTO {self._table_name} (
            job_id, queue, task_name, payload, attempt, max_attempts,
            status, scheduled_at_ms, lease_until_ms, headers, priority,
            expires_at_ms, completed_at_ms, worker_id, heartbeat_at_ms,
            result, error, last_error, created_at_ms, updated_at_ms, metadata
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        params = (
            job_id,
            entry.queue,
            entry.task_name,
            entry.payload,
            entry.attempt,
            entry.max_attempts,
            "ready",
            entry.scheduled_at_ms,
            entry.lease_until_ms,
            serialize_headers(entry.headers),
            entry.priority,
            entry.expires_at_ms,
            entry.completed_at_ms,
            entry.worker_id,
            entry.heartbeat_at_ms,
            entry.result,
            entry.error,
            entry.error,
            now_ms,
            now_ms,
            serialize_metadata(entry.metadata),
        )
        return sql, params

    def _get_entry_by_key_sql(self, key: str, queue: str | None) -> SqlStatement:
        params: list[Any] = [key, key, key]
        queue_filter = ""
        if queue is not None:
            params.append(queue)
            queue_filter = "AND j.queue = ?"
        sql = f"""
        SELECT {_JOINED_ENTRY_SELECT_COLUMNS}
        FROM {self._table_name} j
        LEFT JOIN {self._unique_keys_table_name} u ON u.job_id = j.job_id
        WHERE (
            u.unique_key = ?
            OR (
                j.headers IS NOT NULL
                AND (
                    json_extract_string(j.headers, '$.key') = ?
                    OR json_extract_string(j.headers, '$.idempotency_key') = ?
                )
            )
        )
        {queue_filter}
        ORDER BY j.created_at_ms DESC
        LIMIT 1
        """
        return sql, tuple(params)

    def _claim_select_sql(self, queues: Sequence[str], *, now_ms: int, limit: int) -> SqlStatement:
        lanes, pairs = self._sql_dialect.in_clause("queue", queues, start_index=1, name_prefix="q")
        sql = f"""
        SELECT job_id
        FROM {self._table_name}
        WHERE {lanes}
          AND (
              (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= ?))
              OR (status = 'claimed' AND lease_until_ms <= ? AND attempt < max_attempts)
          )
        ORDER BY priority DESC, created_at_ms ASC
        LIMIT ?
        """
        return sql, (*self._sql_dialect.bind(pairs), now_ms, now_ms, limit)

    def _claim_job_select_sql(self, job_id: str, *, now_ms: int) -> SqlStatement:
        sql = f"""
        SELECT job_id, status, attempt
        FROM {self._table_name}
        WHERE job_id = ?
          AND (
              (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= ?))
              OR (status = 'claimed' AND lease_until_ms <= ? AND attempt < max_attempts)
          )
        """
        return sql, (job_id, now_ms, now_ms)

    def _claim_update_sql(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_until_ms: int,
        now_ms: int,
    ) -> SqlStatement:
        sql = f"""
        UPDATE {self._table_name}
        SET status = 'claimed',
            worker_id = ?,
            lease_until_ms = ?,
            attempt = CASE WHEN status = 'claimed' THEN attempt + 1 ELSE attempt END,
            cancel_requested = FALSE,
            updated_at_ms = ?
        WHERE job_id = ?
          AND status IN ('ready', 'claimed')
          AND (
              (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= ?))
              OR (status = 'claimed' AND lease_until_ms <= ? AND attempt < max_attempts)
          )
        RETURNING {self._select_entry_columns()}
        """
        return sql, (worker_id, lease_until_ms, now_ms, job_id, now_ms, now_ms)

    def _pop_dead_letter_sql(self, job_id: str) -> SqlStatement:
        return (
            (
                f"DELETE FROM {self._table_name} WHERE job_id = ? AND status = 'dead_letter' "
                f"RETURNING {self._select_entry_columns()}"
            ),
            (job_id,),
        )

    def _reserve_identity_sql(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None,
        now_ms: int,
    ) -> SqlStatement:
        expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
        sql = f"""
        INSERT INTO {self._unique_keys_table_name} (unique_key, job_id, task_name, expires_at_ms, created_at_ms)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (unique_key) DO UPDATE
        SET job_id = EXCLUDED.job_id,
            task_name = EXCLUDED.task_name,
            expires_at_ms = EXCLUDED.expires_at_ms,
            created_at_ms = EXCLUDED.created_at_ms
        WHERE {self._unique_keys_table_name}.expires_at_ms IS NOT NULL
          AND {self._unique_keys_table_name}.expires_at_ms <= ?
        RETURNING unique_key
        """
        return sql, (key, job_id, task_name, expires_at_ms, now_ms, now_ms)

    def _reserve_unique_key_sql(self, key: str, ttl_seconds: float) -> SqlStatement:
        now_ms = self._now_ms()
        sql = f"""
        INSERT INTO {self._unique_keys_table_name} (unique_key, expires_at_ms)
        VALUES (?, ?)
        ON CONFLICT (unique_key) DO UPDATE
        SET expires_at_ms = EXCLUDED.expires_at_ms
        WHERE {self._unique_keys_table_name}.expires_at_ms IS NOT NULL
          AND {self._unique_keys_table_name}.expires_at_ms <= ?
        RETURNING unique_key
        """
        return sql, (key, now_ms + int(ttl_seconds * 1000), now_ms)

    def _acquire_lease_sql(self, lease_key: str, owner_id: str, ttl_seconds: float) -> SqlStatement:
        now_ms = self._now_ms()
        sql = f"""
        INSERT INTO {self._lease_table_name} (lease_key, owner_id, expires_at_ms)
        VALUES (?, ?, ?)
        ON CONFLICT (lease_key) DO UPDATE
        SET owner_id = EXCLUDED.owner_id,
            expires_at_ms = EXCLUDED.expires_at_ms
        WHERE {self._lease_table_name}.expires_at_ms <= ?
           OR {self._lease_table_name}.owner_id = EXCLUDED.owner_id
        RETURNING lease_key
        """
        return sql, (lease_key, owner_id, now_ms + int(ttl_seconds * 1000), now_ms)


class SyncDuckDBQueueStore(_BaseDuckDBQueueStore, BaseSyncSqlQueueStore):
    """Synchronous DuckDB queue store backed by transactional candidate selection and RETURNING updates."""

    __slots__ = ()

    _driver: "SyncDuckDBDriver"

    def __init__(
        self,
        driver: "SyncDuckDBDriver",
        *,
        notification_source: SyncNotificationSource | None = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with a synchronous DuckDB driver and optional notification source."""
        self._init_sql_store(
            driver,
            table_name,
            notification_source=notification_source,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
        )

    def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        with self._driver.transaction():
            for stmt in self._ddl_statements():
                self._driver.execute(stmt)

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional wakeup notification."""
        jid = entry.job_id or uuid.uuid4().hex
        self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease."""
        validate_positive_limit(limit)
        if not queues:
            return []
        for attempt in range(_CLAIM_MAX_RETRIES):
            now_ms = self._now_ms()
            lease_until_ms = now_ms + int(lease_seconds * 1000)
            claimed: list[QueueEntry] = []
            try:
                with self._driver.transaction():
                    candidates = self._driver.select(*self._claim_select_sql(queues, now_ms=now_ms, limit=limit))
                    for candidate in candidates:
                        rows = self._driver.select(
                            *self._claim_update_sql(
                                str(candidate["job_id"]),
                                worker_id=worker_id,
                                lease_until_ms=lease_until_ms,
                                now_ms=now_ms,
                            )
                        )
                        if rows:
                            claimed.append(self._decode_entry(rows[0]))
            except Exception as exc:
                if not _is_duckdb_conflict_error(exc) or attempt + 1 >= _CLAIM_MAX_RETRIES:
                    raise
            else:
                return claimed
        return []

    def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        with self._driver.transaction():
            candidate = self._driver.select_one_or_none(*self._claim_job_select_sql(job_id, now_ms=now_ms))
            if candidate is None:
                return None
            next_attempt = (
                int(candidate["attempt"]) + 1 if str(candidate["status"]) == "claimed" else int(candidate["attempt"])
            )
            if expected_attempt is not None and next_attempt != expected_attempt:
                return None
            rows = self._driver.select(
                *self._claim_update_sql(
                    job_id,
                    worker_id=worker_id,
                    lease_until_ms=lease_until_ms,
                    now_ms=now_ms,
                )
            )
            return self._decode_entry(rows[0]) if rows else None

    def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        rows = self._driver.select(*self._pop_dead_letter_sql(job_id))
        return self._decode_entry(rows[0]) if rows else None

    def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            rows = self._driver.select(
                *self._reserve_identity_sql(
                    key,
                    job_id=job_id,
                    task_name=task_name,
                    ttl_seconds=ttl_seconds,
                    now_ms=self._now_ms(),
                )
            )
            if rows:
                return None
            existing = self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return len(self._driver.select(*self._reserve_unique_key_sql(key, ttl_seconds))) > 0

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return len(self._driver.select(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))) > 0


class AsyncDuckDBQueueStore(_BaseDuckDBQueueStore, BaseAsyncSqlQueueStore):
    """Asynchronous DuckDB queue store backed by transactional candidate selection and RETURNING updates."""

    __slots__ = ()

    _driver: "AsyncDuckDBDriver"

    def __init__(
        self,
        driver: "AsyncDuckDBDriver",
        *,
        notification_source: AsyncNotificationSource | None = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with an asynchronous DuckDB driver and optional notification source."""
        self._init_sql_store(
            driver,
            table_name,
            notification_source=notification_source,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
        )

    async def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and uniqueness tables and indexes."""
        async with self._driver.transaction():
            for stmt in self._ddl_statements():
                await self._driver.execute(stmt)

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single queue entry and emit an optional wakeup notification."""
        jid = entry.job_id or uuid.uuid4().hex
        await self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
        if self._notification_source is not None:
            await self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease."""
        validate_positive_limit(limit)
        if not queues:
            return []
        for attempt in range(_CLAIM_MAX_RETRIES):
            now_ms = self._now_ms()
            lease_until_ms = now_ms + int(lease_seconds * 1000)
            claimed: list[QueueEntry] = []
            try:
                async with self._driver.transaction():
                    candidates = await self._driver.select(*self._claim_select_sql(queues, now_ms=now_ms, limit=limit))
                    for candidate in candidates:
                        rows = await self._driver.select(
                            *self._claim_update_sql(
                                str(candidate["job_id"]),
                                worker_id=worker_id,
                                lease_until_ms=lease_until_ms,
                                now_ms=now_ms,
                            )
                        )
                        if rows:
                            claimed.append(self._decode_entry(rows[0]))
            except Exception as exc:
                if not _is_duckdb_conflict_error(exc) or attempt + 1 >= _CLAIM_MAX_RETRIES:
                    raise
            else:
                return claimed
        return []

    async def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically claim a specific ready job by job_id under a visibility lease."""
        now_ms = self._now_ms()
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        async with self._driver.transaction():
            candidate = await self._driver.select_one_or_none(*self._claim_job_select_sql(job_id, now_ms=now_ms))
            if candidate is None:
                return None
            next_attempt = (
                int(candidate["attempt"]) + 1 if str(candidate["status"]) == "claimed" else int(candidate["attempt"])
            )
            if expected_attempt is not None and next_attempt != expected_attempt:
                return None
            rows = await self._driver.select(
                *self._claim_update_sql(
                    job_id,
                    worker_id=worker_id,
                    lease_until_ms=lease_until_ms,
                    now_ms=now_ms,
                )
            )
            return self._decode_entry(rows[0]) if rows else None

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        rows = await self._driver.select(*self._pop_dead_letter_sql(job_id))
        return self._decode_entry(rows[0]) if rows else None

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            rows = await self._driver.select(
                *self._reserve_identity_sql(
                    key,
                    job_id=job_id,
                    task_name=task_name,
                    ttl_seconds=ttl_seconds,
                    now_ms=self._now_ms(),
                )
            )
            if rows:
                return None
            existing = await self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        return len(await self._driver.select(*self._reserve_unique_key_sql(key, ttl_seconds))) > 0

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        return len(await self._driver.select(*self._acquire_lease_sql(lease_key, owner_id, ttl_seconds))) > 0


def _is_duckdb_conflict_error(exc: BaseException) -> bool:
    """Return True when a DuckDB exception reflects an MVCC transaction write-write conflict."""
    if isinstance(exc, SerializationFailure):
        return True
    if isinstance(exc, DatabaseError):
        lowered = str(exc).lower()
        return "conflict" in lowered or "transactioncontext" in lowered
    return False
