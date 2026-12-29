"""PostgreSQL-backed synchronous and asynchronous queue stores using SKIP LOCKED."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from vertebra.db.driver.capabilities import QueueEntry, QueueHeartbeatResult
from vertebra.db.driver.sql_queue import (
    AsyncClaimableSqlQueueStore,
    SqlQueueDialect,
    SqlStatement,
    SyncClaimableSqlQueueStore,
    _BaseSqlQueueStore,
    normalize_job_ids,
    parse_table_identifier,
    serialize_headers,
    serialize_metadata,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.postgres.driver import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
    from vertebra.db.adapters.postgres.notify import (
        AsyncPostgresNotificationSource,
        SyncPostgresNotificationSource,
    )

__all__ = (
    "AsyncPostgresQueueStore",
    "SyncPostgresQueueStore",
)


class _BasePostgresQueueStore(_BaseSqlQueueStore):
    """Shared SQL and parameter builders for synchronous and asynchronous PostgreSQL queue stores."""

    __slots__ = ()

    _sql_dialect = SqlQueueDialect(
        "postgres",
        "dollar",
        list_predicate="any",
        supports_returning=True,
        boolean_cancel_flag=True,
    )
    _claim_mode = "single"
    _identity_max_retries = 1

    def _ddl_statements(self) -> tuple[str, ...]:
        return (
            _build_schema_ddl(
                self._table_name,
                lease_table_name=self._lease_table_name,
                unique_keys_table_name=self._unique_keys_table_name,
            ),
        )

    def _enqueue_sql(self, entry: QueueEntry, job_id: str, now_ms: int) -> tuple[str, tuple[Any, ...]]:
        return _build_enqueue_sql_and_params(self._table_name, entry, job_id, now_ms)

    def _reserve_identity_sql(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None
    ) -> tuple[str, tuple[Any, ...]]:
        return _build_reserve_identity_sql_and_params(
            key,
            job_id,
            task_name,
            ttl_seconds,
            self._now_ms(),
            unique_keys_table_name=self._unique_keys_table_name,
        )

    def _expire_overdue_sql(self, now_ms: int, limit: int | None) -> SqlStatement:
        if limit is None:
            return super()._expire_overdue_sql(now_ms, limit)
        sql = f"""
        WITH overdue AS (
            SELECT job_id FROM {self._table_name}
            WHERE status = 'ready' AND expires_at_ms <= $1
            ORDER BY expires_at_ms ASC
            LIMIT $2 FOR UPDATE SKIP LOCKED
        )
        UPDATE {self._table_name} q
        SET status = 'expired', lease_until_ms = 0, worker_id = NULL,
            completed_at_ms = $1, updated_at_ms = $1
        FROM overdue
        WHERE q.job_id = overdue.job_id
        """
        return sql, (now_ms, limit)

    def _cleanup_terminal_sql(self, before_ms: int, limit: int | None) -> SqlStatement:
        if limit is None:
            return super()._cleanup_terminal_sql(before_ms, limit)
        sql = f"""
        WITH doomed AS (
            SELECT job_id
            FROM {self._table_name}
            WHERE status IN ('completed', 'cancelled', 'dead_letter', 'expired')
              AND COALESCE(completed_at_ms, updated_at_ms) < $1
            ORDER BY COALESCE(completed_at_ms, updated_at_ms) ASC
            LIMIT $2 FOR UPDATE SKIP LOCKED
        )
        DELETE FROM {self._table_name} q
        USING doomed
        WHERE q.job_id = doomed.job_id
        """
        return sql, (before_ms, limit)

    def _get_entry_by_key_sql(self, key: str, queue: str | None) -> SqlStatement:
        params: list[Any] = [key]
        queue_filter = ""
        if queue is not None:
            params.append(queue)
            queue_filter = f"AND j.queue = ${len(params)}"
        sql = f"""
        SELECT {_JOINED_ENTRY_SELECT_COLUMNS}
        FROM {self._table_name} j
        LEFT JOIN {self._unique_keys_table_name} u ON u.job_id = j.job_id
        WHERE (
            u.unique_key = $1
            OR (j.headers IS NOT NULL AND (j.headers::jsonb ->> 'key' = $1 OR j.headers::jsonb ->> 'idempotency_key' = $1))
        )
        {queue_filter}
        ORDER BY j.created_at_ms DESC
        LIMIT 1
        """
        return sql, tuple(params)

    def _claim_sql(
        self, queues: Sequence[str], *, limit: int, worker_id: str, lease_seconds: float
    ) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        sql = f"""
        WITH next_jobs AS (
            SELECT q.job_id
            FROM {self._table_name} q
            WHERE q.queue = ANY($1)
              AND (
                  (q.status = 'ready' AND (q.scheduled_at_ms IS NULL OR q.scheduled_at_ms <= $2))
                  OR (q.status = 'claimed' AND q.lease_until_ms <= $2 AND q.attempt < q.max_attempts)
              )
            ORDER BY q.priority DESC, q.created_at_ms ASC
            LIMIT $3
            FOR UPDATE OF q SKIP LOCKED
        )
        UPDATE {self._table_name} u
        SET status = 'claimed',
            worker_id = $4,
            lease_until_ms = $5,
            attempt = CASE WHEN u.status = 'claimed' THEN u.attempt + 1 ELSE u.attempt END,
            cancel_requested = FALSE,
            updated_at_ms = $2
        FROM next_jobs
        WHERE u.job_id = next_jobs.job_id
        RETURNING {_QUALIFIED_ENTRY_SELECT_COLUMNS}
        """
        return sql, (list(queues), now_ms, limit, worker_id, now_ms + int(lease_seconds * 1000))

    def _claim_job_sql(
        self, job_id: str, *, worker_id: str, lease_seconds: float, expected_attempt: int | None
    ) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        sql = f"""
        UPDATE {self._table_name} u
        SET status = 'claimed',
            worker_id = $3,
            lease_until_ms = $4,
            attempt = CASE WHEN u.status = 'claimed' THEN u.attempt + 1 ELSE u.attempt END,
            cancel_requested = FALSE,
            updated_at_ms = $2
        WHERE u.job_id = $1
          AND (
              (u.status = 'ready' AND (u.scheduled_at_ms IS NULL OR u.scheduled_at_ms <= $2))
              OR (u.status = 'claimed' AND u.lease_until_ms <= $2 AND u.attempt < u.max_attempts)
          )
          AND (
              $5::INT IS NULL
              OR (CASE WHEN u.status = 'claimed' THEN u.attempt + 1 ELSE u.attempt END) = $5
          )
        RETURNING {_QUALIFIED_ENTRY_SELECT_COLUMNS}
        """
        return sql, (job_id, now_ms, worker_id, now_ms + int(lease_seconds * 1000), expected_attempt)

    def _promote_scheduled_sql(self, *, limit: int, now_ms: int | None = None) -> tuple[str, tuple[int, int]]:
        sql = f"""
        WITH due_jobs AS (
            SELECT job_id FROM {self._table_name}
            WHERE status = 'ready' AND scheduled_at_ms IS NOT NULL AND scheduled_at_ms <= $1
            LIMIT $2 FOR UPDATE SKIP LOCKED
        )
        UPDATE {self._table_name} u SET scheduled_at_ms = NULL, updated_at_ms = $1
        FROM due_jobs WHERE u.job_id = due_jobs.job_id
        """
        return sql, (self._now_ms() if now_ms is None else now_ms, limit)

    def _heartbeat_sql(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> SqlStatement:
        now_ms = self._now_ms()
        sorted_ids = sorted(job_ids)
        sql = f"""
        WITH locked AS (
            SELECT q.job_id
            FROM {self._table_name} q
            WHERE q.job_id = ANY($3)
              AND q.worker_id = $4
              AND q.status = 'claimed'
            ORDER BY q.job_id
            FOR NO KEY UPDATE OF q SKIP LOCKED
        )
        UPDATE {self._table_name} u
        SET lease_until_ms = $1,
            heartbeat_at_ms = $2,
            updated_at_ms = $2
        FROM locked
        WHERE u.job_id = locked.job_id
        """
        return sql, (now_ms + int(lease_seconds * 1000), now_ms, sorted_ids, worker_id)

    def _renew_claims_sql(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> SqlStatement:
        sql, params = self._heartbeat_sql(job_ids, worker_id=worker_id, lease_seconds=lease_seconds)
        return f"{sql} RETURNING u.job_id, u.cancel_requested", params

    def _locked_claims_select_sql(self, job_ids: Sequence[str], *, worker_id: str) -> SqlStatement:
        sorted_ids = sorted(job_ids)
        sql = (
            f"SELECT job_id FROM {self._table_name} "
            "WHERE job_id = ANY($1) AND worker_id = $2 AND status = 'claimed' "
            "ORDER BY job_id"
        )
        return sql, (sorted_ids, worker_id)

    def _touch_heartbeats_sql(self, job_ids: Sequence[str], heartbeat_at_ms: int) -> SqlStatement:
        sorted_ids = sorted(job_ids)
        sql = f"""
        WITH locked AS (
            SELECT q.job_id
            FROM {self._table_name} q
            WHERE q.status = 'claimed'
              AND q.job_id = ANY($3)
            ORDER BY q.job_id
            FOR NO KEY UPDATE OF q SKIP LOCKED
        )
        UPDATE {self._table_name} u
        SET heartbeat_at_ms = $1,
            updated_at_ms = $2
        FROM locked
        WHERE u.job_id = locked.job_id
        """
        return sql, (heartbeat_at_ms, self._now_ms(), sorted_ids)

    def _classify_locked_rows(
        self, base: QueueHeartbeatResult, locked_rows: Sequence[Mapping[str, Any]]
    ) -> QueueHeartbeatResult:
        locked = (
            frozenset(str({k.lower(): v for k, v in row.items()}[self._sql_dialect.id_column]) for row in locked_rows)
            & base.missed_job_ids
        )
        if not locked:
            return base
        return QueueHeartbeatResult(
            touched_job_ids=base.touched_job_ids,
            locked_job_ids=locked,
            missed_job_ids=base.missed_job_ids - locked,
            cancel_requested_job_ids=base.cancel_requested_job_ids,
        )

    def _pop_dead_letter_sql(self, job_id: str) -> tuple[str, tuple[str]]:
        return (
            (
                f"DELETE FROM {self._table_name} WHERE job_id = $1 AND status = 'dead_letter' "
                f"RETURNING {self._select_entry_columns()}"
            ),
            (job_id,),
        )

    def _reserve_unique_key_sql(self, key: str, ttl_seconds: float) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        sql = f"""
        INSERT INTO {self._unique_keys_table_name} (unique_key, expires_at_ms) VALUES ($1, $2)
        ON CONFLICT (unique_key) DO UPDATE SET expires_at_ms = EXCLUDED.expires_at_ms
        WHERE {self._unique_keys_table_name}.expires_at_ms IS NOT NULL
          AND {self._unique_keys_table_name}.expires_at_ms <= $3
        RETURNING unique_key;
        """
        return sql, (key, now_ms + int(ttl_seconds * 1000), now_ms)

    def _acquire_lease_sql(self, lease_key: str, owner_id: str, ttl_seconds: float) -> tuple[str, tuple[Any, ...]]:
        now_ms = self._now_ms()
        sql = f"""
        INSERT INTO {self._lease_table_name} (lease_key, owner_id, expires_at_ms) VALUES ($1, $2, $3)
        ON CONFLICT (lease_key) DO UPDATE
        SET owner_id = EXCLUDED.owner_id, expires_at_ms = EXCLUDED.expires_at_ms
        WHERE {self._lease_table_name}.expires_at_ms <= $4 OR {self._lease_table_name}.owner_id = EXCLUDED.owner_id
        RETURNING lease_key;
        """
        return sql, (lease_key, owner_id, now_ms + int(ttl_seconds * 1000), now_ms)


class SyncPostgresQueueStore(_BasePostgresQueueStore, SyncClaimableSqlQueueStore):
    """Synchronous PostgreSQL queue store backed by SKIP LOCKED and atomic CTE updates."""

    __slots__ = ()

    def __init__(
        self,
        driver: "SyncPostgreSQLDriver",
        *,
        notification_source: "SyncPostgresNotificationSource | None" = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with a synchronous driver and optional notification publisher."""
        self._init_sql_store(
            driver,
            table_name,
            notification_source=notification_source,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
        )

    def renew_claims(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> QueueHeartbeatResult:
        """Renew leases in sorted job_id order, classifying skipped locked rows separately from missed claims."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        rows = self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        base = self._renewal_result(ids, rows)
        omitted = [jid for jid in ids if jid not in base.touched_job_ids]
        if not omitted:
            return base
        locked_rows = self._driver.select(*self._locked_claims_select_sql(omitted, worker_id=worker_id))
        return self._classify_locked_rows(base, locked_rows)


class AsyncPostgresQueueStore(_BasePostgresQueueStore, AsyncClaimableSqlQueueStore):
    """Asynchronous PostgreSQL queue store backed by SKIP LOCKED and atomic CTE updates."""

    __slots__ = ()

    def __init__(
        self,
        driver: "AsyncPostgreSQLDriver",
        *,
        notification_source: "AsyncPostgresNotificationSource | None" = None,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with an asynchronous driver and optional notification publisher."""
        self._init_sql_store(
            driver,
            table_name,
            notification_source=notification_source,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
        )

    async def renew_claims(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> QueueHeartbeatResult:
        """Renew leases in sorted job_id order, classifying skipped locked rows separately from missed claims."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        rows = await self._driver.select(*self._renew_claims_sql(ids, worker_id=worker_id, lease_seconds=lease_seconds))
        base = self._renewal_result(ids, rows)
        omitted = [jid for jid in ids if jid not in base.touched_job_ids]
        if not omitted:
            return base
        locked_rows = await self._driver.select(*self._locked_claims_select_sql(omitted, worker_id=worker_id))
        return self._classify_locked_rows(base, locked_rows)


_QUALIFIED_ENTRY_SELECT_COLUMNS = (
    "u.job_id, u.queue, u.task_name, u.payload, u.attempt, u.max_attempts, "
    "u.lease_until_ms, u.scheduled_at_ms, u.headers, u.metadata, u.priority, u.expires_at_ms, "
    "u.completed_at_ms, u.worker_id, u.heartbeat_at_ms, u.result, u.error, u.last_error"
)

_JOINED_ENTRY_SELECT_COLUMNS = (
    "j.job_id, j.queue, j.task_name, j.payload, j.attempt, j.max_attempts, "
    "j.lease_until_ms, j.scheduled_at_ms, j.headers, j.metadata, j.priority, j.expires_at_ms, "
    "j.completed_at_ms, j.worker_id, j.heartbeat_at_ms, j.result, j.error, j.last_error"
)


def _build_schema_ddl(
    table_name: str,
    *,
    lease_table_name: str = "vertebra_queue_leases",
    unique_keys_table_name: str = "vertebra_queue_unique_keys",
) -> str:
    """Run all queue migrations as one prepared statement and one atomic transaction."""
    _, bare_table = parse_table_identifier(table_name, "table_name")
    return f"""
    DO $queue_schema$
    BEGIN
    CREATE TABLE IF NOT EXISTS {table_name} (
        job_id VARCHAR(64) PRIMARY KEY,
        queue VARCHAR(128) NOT NULL,
        task_name VARCHAR(256) NOT NULL,
        payload BYTEA NOT NULL,
        attempt INT NOT NULL DEFAULT 1,
        max_attempts INT NOT NULL DEFAULT 3,
        status VARCHAR(32) NOT NULL DEFAULT 'ready',
        scheduled_at_ms BIGINT,
        lease_until_ms BIGINT NOT NULL DEFAULT 0,
        worker_id VARCHAR(128),
        headers TEXT,
        metadata JSONB,
        cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
        last_error TEXT,
        priority INT NOT NULL DEFAULT 0,
        expires_at_ms BIGINT,
        completed_at_ms BIGINT,
        heartbeat_at_ms BIGINT,
        result BYTEA,
        error TEXT,
        created_at_ms BIGINT NOT NULL,
        updated_at_ms BIGINT NOT NULL
    );
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS priority INT NOT NULL DEFAULT 0;
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS expires_at_ms BIGINT;
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS completed_at_ms BIGINT;
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS heartbeat_at_ms BIGINT;
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS result BYTEA;
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS error TEXT;
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS metadata JSONB;
    ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;
    CREATE INDEX IF NOT EXISTS idx_{bare_table}_claim
        ON {table_name} (queue, status, scheduled_at_ms, lease_until_ms);
    CREATE INDEX IF NOT EXISTS idx_{bare_table}_stale
        ON {table_name} (status, lease_until_ms);
    CREATE INDEX IF NOT EXISTS idx_{bare_table}_expires
        ON {table_name} (status, expires_at_ms);
    CREATE INDEX IF NOT EXISTS idx_{bare_table}_terminal
        ON {table_name} (status, completed_at_ms);
    CREATE TABLE IF NOT EXISTS {lease_table_name} (
        lease_key VARCHAR(256) PRIMARY KEY,
        owner_id VARCHAR(128) NOT NULL,
        expires_at_ms BIGINT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS {unique_keys_table_name} (
        unique_key VARCHAR(256) PRIMARY KEY,
        expires_at_ms BIGINT,
        job_id VARCHAR(64),
        task_name VARCHAR(256),
        created_at_ms BIGINT
    );
    ALTER TABLE {unique_keys_table_name} ALTER COLUMN expires_at_ms DROP NOT NULL;
    ALTER TABLE {unique_keys_table_name} ADD COLUMN IF NOT EXISTS job_id VARCHAR(64);
    ALTER TABLE {unique_keys_table_name} ADD COLUMN IF NOT EXISTS task_name VARCHAR(256);
    ALTER TABLE {unique_keys_table_name} ADD COLUMN IF NOT EXISTS created_at_ms BIGINT;
    END;
    $queue_schema$
    """


def _build_enqueue_sql_and_params(
    table_name: str,
    entry: QueueEntry,
    job_id: str,
    now_ms: int,
) -> tuple[str, tuple[Any, ...]]:
    """Build INSERT SQL and positional parameters for enqueueing a QueueEntry."""
    sql = f"""
    INSERT INTO {table_name} (
        job_id, queue, task_name, payload, attempt, max_attempts,
        status, scheduled_at_ms, lease_until_ms, headers, priority,
        expires_at_ms, completed_at_ms, worker_id, heartbeat_at_ms,
        result, error, last_error, created_at_ms, updated_at_ms, metadata
    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21::jsonb)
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


def _build_reserve_identity_sql_and_params(
    key: str,
    job_id: str,
    task_name: str,
    ttl_seconds: float | None,
    now_ms: int,
    *,
    unique_keys_table_name: str = "vertebra_queue_unique_keys",
) -> tuple[str, tuple[Any, ...]]:
    """Build atomic UPSERT statement acquiring an identity reservation when absent or expired."""
    expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
    sql = f"""
    INSERT INTO {unique_keys_table_name} (unique_key, job_id, task_name, expires_at_ms, created_at_ms)
    VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (unique_key) DO UPDATE
    SET job_id = EXCLUDED.job_id,
        task_name = EXCLUDED.task_name,
        expires_at_ms = EXCLUDED.expires_at_ms,
        created_at_ms = EXCLUDED.created_at_ms
    WHERE {unique_keys_table_name}.expires_at_ms IS NOT NULL
      AND {unique_keys_table_name}.expires_at_ms <= $5
    RETURNING unique_key
    """
    return sql, (key, job_id, task_name, expires_at_ms, now_ms)
