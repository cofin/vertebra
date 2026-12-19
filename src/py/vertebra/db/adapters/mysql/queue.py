"""MySQL and MariaDB-backed synchronous and asynchronous queue stores using FOR UPDATE SKIP LOCKED."""

import uuid
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from vertebra.db.driver.capabilities import (
    AsyncQueueReleaseCapable,
    QueueEntry,
    QueueReservation,
    SyncQueueReleaseCapable,
)
from vertebra.db.driver.sql_queue import (
    BaseAsyncSqlQueueStore,
    BaseSyncSqlQueueStore,
    SqlQueueDialect,
    SqlStatement,
    _BaseSqlQueueStore,
    parse_table_identifier,
    row_to_reservation,
    serialize_headers,
    serialize_metadata,
    validate_positive_limit,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.mysql.driver import AsyncMySQLDriver, SyncMySQLDriver

__all__ = (
    "AsyncMySQLQueueStore",
    "SyncMySQLQueueStore",
)


class _BaseMySQLQueueStore(_BaseSqlQueueStore):
    """Shared SQL and parameter builders for synchronous and asynchronous MySQL and MariaDB queue stores."""

    __slots__ = ()

    _sql_dialect = SqlQueueDialect("mysql", "qmark", supports_returning=False)

    def _select_entry_columns(self) -> str:
        return _ENTRY_SELECT_COLUMNS

    @staticmethod
    def _schema_statements(
        table_name: str,
        *,
        lease_table_name: str = "vertebra_queue_leases",
        unique_keys_table_name: str = "vertebra_queue_unique_keys",
    ) -> tuple[str, ...]:
        """Build MySQL and MariaDB DDL statements for jobs, leases, unique keys, and indexes."""
        _, bare_table = parse_table_identifier(table_name, "table_name")
        index_prefix = f"idx_{bare_table}"
        return (
            f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                job_id VARCHAR(64) PRIMARY KEY,
                queue VARCHAR(128) NOT NULL,
                task_name VARCHAR(256) NOT NULL,
                payload LONGBLOB NOT NULL,
                attempt INT NOT NULL DEFAULT 1,
                max_attempts INT NOT NULL DEFAULT 3,
                status VARCHAR(32) NOT NULL DEFAULT 'ready',
                scheduled_at_ms BIGINT,
                lease_until_ms BIGINT NOT NULL DEFAULT 0,
                worker_id VARCHAR(128),
                headers LONGTEXT,
                metadata JSON,
                cancel_requested TINYINT(1) NOT NULL DEFAULT 0,
                last_error LONGTEXT,
                priority INT NOT NULL DEFAULT 0,
                expires_at_ms BIGINT,
                completed_at_ms BIGINT,
                heartbeat_at_ms BIGINT,
                result LONGBLOB,
                error LONGTEXT,
                created_at_ms BIGINT NOT NULL,
                updated_at_ms BIGINT NOT NULL
            ) ENGINE=InnoDB
            """,
            f"ALTER TABLE {table_name} ADD COLUMN priority INT NOT NULL DEFAULT 0",
            f"ALTER TABLE {table_name} ADD COLUMN expires_at_ms BIGINT",
            f"ALTER TABLE {table_name} ADD COLUMN completed_at_ms BIGINT",
            f"ALTER TABLE {table_name} ADD COLUMN heartbeat_at_ms BIGINT",
            f"ALTER TABLE {table_name} ADD COLUMN result LONGBLOB",
            f"ALTER TABLE {table_name} ADD COLUMN error LONGTEXT",
            f"ALTER TABLE {table_name} ADD COLUMN metadata JSON",
            f"ALTER TABLE {table_name} ADD COLUMN cancel_requested TINYINT(1) NOT NULL DEFAULT 0",
            f"CREATE INDEX {index_prefix}_claim ON {table_name} (queue, status, scheduled_at_ms, lease_until_ms)",
            f"CREATE INDEX {index_prefix}_stale ON {table_name} (status, lease_until_ms)",
            f"CREATE INDEX {index_prefix}_expires ON {table_name} (status, expires_at_ms)",
            f"CREATE INDEX {index_prefix}_terminal ON {table_name} (status, completed_at_ms)",
            f"""
            CREATE TABLE IF NOT EXISTS {lease_table_name} (
                lease_key VARCHAR(256) PRIMARY KEY,
                owner_id VARCHAR(128) NOT NULL,
                expires_at_ms BIGINT NOT NULL
            ) ENGINE=InnoDB
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {unique_keys_table_name} (
                unique_key VARCHAR(256) PRIMARY KEY,
                expires_at_ms BIGINT,
                job_id VARCHAR(64),
                task_name VARCHAR(256),
                created_at_ms BIGINT
            ) ENGINE=InnoDB
            """,
            f"ALTER TABLE {unique_keys_table_name} MODIFY COLUMN expires_at_ms BIGINT NULL",
            f"ALTER TABLE {unique_keys_table_name} ADD COLUMN job_id VARCHAR(64)",
            f"ALTER TABLE {unique_keys_table_name} ADD COLUMN task_name VARCHAR(256)",
            f"ALTER TABLE {unique_keys_table_name} ADD COLUMN created_at_ms BIGINT",
        )

    def _ddl_statements(self) -> tuple[str, ...]:
        return self._schema_statements(
            self._table_name,
            lease_table_name=self._lease_table_name,
            unique_keys_table_name=self._unique_keys_table_name,
        )

    def _enqueue_sql(self, entry: QueueEntry, job_id: str, now_ms: int) -> tuple[str, tuple[Any, ...]]:
        sql = f"""
        INSERT INTO {self._table_name} (
            job_id, queue, task_name, payload, attempt, max_attempts,
            status, scheduled_at_ms, lease_until_ms, headers, metadata,
            cancel_requested, priority, expires_at_ms, completed_at_ms,
            worker_id, heartbeat_at_ms, result, error, last_error,
            created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
            serialize_metadata(entry.metadata),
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
        )
        return sql, params

    def _claim_select_sql(self, queues: Sequence[str], *, now_ms: int, limit: int) -> tuple[str, tuple[Any, ...]]:
        in_clause = ", ".join("?" for _ in queues)
        sql = f"""
        SELECT {self._select_entry_columns()}
        FROM {self._table_name}
        WHERE queue IN ({in_clause})
          AND (
              (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= ?))
              OR (status = 'claimed' AND lease_until_ms <= ? AND attempt < max_attempts)
          )
        ORDER BY priority DESC, created_at_ms ASC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
        """
        return sql, (*queues, now_ms, now_ms, limit)

    def _claim_job_select_sql(self, job_id: str, now_ms: int) -> tuple[str, tuple[Any, ...]]:
        sql = f"""
        SELECT {self._select_entry_columns()}
        FROM {self._table_name}
        WHERE job_id = ?
          AND (
              (status = 'ready' AND (scheduled_at_ms IS NULL OR scheduled_at_ms <= ?))
              OR (status = 'claimed' AND lease_until_ms <= ? AND attempt < max_attempts)
          )
        FOR UPDATE SKIP LOCKED
        """
        return sql, (job_id, now_ms, now_ms)

    def _claim_update_sql(
        self, row: Mapping[str, Any], *, worker_id: str, lease_until_ms: int, now_ms: int
    ) -> tuple[str, tuple[Any, ...], dict[str, Any]]:
        lowered = {k.lower(): v for k, v in row.items()}
        current_attempt = int(lowered["attempt"])
        next_attempt = current_attempt + 1 if str(lowered.get("status") or "ready") == "claimed" else current_attempt
        sql = (
            f"UPDATE {self._table_name} SET status = 'claimed', worker_id = ?, "
            "lease_until_ms = ?, attempt = ?, cancel_requested = 0, updated_at_ms = ? "
            "WHERE job_id = ?"
        )
        job_id = str(lowered["job_id"])
        params = (worker_id, lease_until_ms, next_attempt, now_ms, job_id)
        lowered["status"] = "claimed"
        lowered["attempt"] = next_attempt
        lowered["lease_until_ms"] = lease_until_ms
        lowered["worker_id"] = worker_id
        return sql, params, lowered

    def _dead_letter_select_sql(self, job_id: str) -> tuple[str, tuple[str]]:
        sql = (
            f"SELECT {self._select_entry_columns()} FROM {self._table_name} "
            "WHERE job_id = ? AND status = 'dead_letter' FOR UPDATE"
        )
        return sql, (job_id,)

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
            OR JSON_UNQUOTE(JSON_EXTRACT(j.headers, '$.key')) = ?
            OR JSON_UNQUOTE(JSON_EXTRACT(j.headers, '$.idempotency_key')) = ?
        )
        {queue_filter}
        ORDER BY j.created_at_ms DESC
        LIMIT 1
        """
        return sql, tuple(params)

    def _reap_stale_sql(self) -> SqlStatement:
        return self._sql_dialect.statement(
            f"""
            UPDATE {self._table_name}
            SET status = CASE WHEN attempt >= max_attempts THEN 'dead_letter' ELSE 'ready' END,
                last_error = CASE WHEN attempt >= max_attempts THEN COALESCE(last_error, 'Visibility lease expired') ELSE last_error END,
                error = CASE WHEN attempt >= max_attempts THEN COALESCE(error, last_error, 'Visibility lease expired') ELSE error END,
                completed_at_ms = CASE WHEN attempt >= max_attempts THEN :now_ms ELSE completed_at_ms END,
                attempt = CASE WHEN attempt >= max_attempts THEN attempt ELSE attempt + 1 END,
                worker_id = NULL,
                lease_until_ms = 0,
                cancel_requested = 0,
                updated_at_ms = :now_ms
            WHERE status = 'claimed' AND lease_until_ms <= :now_ms
            """,
            now_ms=self._now_ms(),
        )

    def _maintenance_sql(
        self, operation: str, predicate: str, *, order_by: str, limit: int | None, **values: int
    ) -> SqlStatement:
        d = self._sql_dialect
        sql = f"{operation} WHERE {predicate}"
        if limit is not None:
            sql += f" ORDER BY {order_by} ASC {d.render_limit(':limit_val')}"
            values["limit_val"] = limit
        return d.statement(sql, **values)

    def _insert_ignore_identity_sql(
        self, key: str, job_id: str, task_name: str, expires_at_ms: int | None, now_ms: int
    ) -> SqlStatement:
        sql = (
            f"INSERT IGNORE INTO {self._unique_keys_table_name} "
            "(unique_key, job_id, task_name, expires_at_ms, created_at_ms) "
            "VALUES (?, ?, ?, ?, ?)"
        )
        return sql, (key, job_id, task_name, expires_at_ms, now_ms)

    def _select_identity_for_update_sql(self, key: str) -> SqlStatement:
        sql = (
            "SELECT unique_key, job_id, task_name, expires_at_ms, created_at_ms "
            f"FROM {self._unique_keys_table_name} WHERE unique_key = ? FOR UPDATE"
        )
        return sql, (key,)

    def _update_identity_sql(
        self, key: str, job_id: str, task_name: str, expires_at_ms: int | None, now_ms: int
    ) -> SqlStatement:
        sql = (
            f"UPDATE {self._unique_keys_table_name} "
            "SET job_id = ?, task_name = ?, expires_at_ms = ?, created_at_ms = ? "
            "WHERE unique_key = ?"
        )
        return sql, (job_id, task_name, expires_at_ms, now_ms, key)

    @staticmethod
    def _resolve_active_identity(row: Mapping[str, Any], *, now_ms: int) -> QueueReservation | None:
        lowered = {k.lower(): v for k, v in row.items()}
        exp = lowered.get("expires_at_ms")
        if exp is None or int(exp) > now_ms:
            return row_to_reservation(lowered)
        return None

    def _insert_ignore_unique_key_sql(self, key: str, expires_at_ms: int) -> SqlStatement:
        sql = f"INSERT IGNORE INTO {self._unique_keys_table_name} (unique_key, expires_at_ms) VALUES (?, ?)"
        return sql, (key, expires_at_ms)

    def _select_unique_key_for_update_sql(self, key: str) -> SqlStatement:
        sql = f"SELECT unique_key, expires_at_ms FROM {self._unique_keys_table_name} WHERE unique_key = ? FOR UPDATE"
        return sql, (key,)

    def _update_unique_key_sql(self, key: str, expires_at_ms: int) -> SqlStatement:
        sql = f"UPDATE {self._unique_keys_table_name} SET expires_at_ms = ? WHERE unique_key = ?"
        return sql, (expires_at_ms, key)

    @staticmethod
    def _is_unique_key_expired(row: Mapping[str, Any], *, now_ms: int) -> bool:
        lowered = {k.lower(): v for k, v in row.items()}
        exp = lowered.get("expires_at_ms")
        return exp is not None and int(exp) <= now_ms

    def _insert_ignore_lease_sql(self, lease_key: str, owner_id: str, expires_at_ms: int) -> SqlStatement:
        sql = f"INSERT IGNORE INTO {self._lease_table_name} (lease_key, owner_id, expires_at_ms) VALUES (?, ?, ?)"
        return sql, (lease_key, owner_id, expires_at_ms)

    def _select_lease_for_update_sql(self, lease_key: str) -> SqlStatement:
        sql = f"SELECT lease_key, owner_id, expires_at_ms FROM {self._lease_table_name} WHERE lease_key = ? FOR UPDATE"
        return sql, (lease_key,)

    def _update_lease_sql(self, lease_key: str, owner_id: str, expires_at_ms: int) -> SqlStatement:
        sql = f"UPDATE {self._lease_table_name} SET owner_id = ?, expires_at_ms = ? WHERE lease_key = ?"
        return sql, (owner_id, expires_at_ms, lease_key)

    @staticmethod
    def _can_take_lease(row: Mapping[str, Any], *, owner_id: str, now_ms: int) -> bool:
        lowered = {k.lower(): v for k, v in row.items()}
        return int(lowered["expires_at_ms"]) <= now_ms or str(lowered["owner_id"]) == owner_id


class SyncMySQLQueueStore(_BaseMySQLQueueStore, BaseSyncSqlQueueStore, SyncQueueReleaseCapable):
    """Synchronous MySQL and MariaDB queue store backed by FOR UPDATE SKIP LOCKED."""

    __slots__ = ()

    _driver: "SyncMySQLDriver"

    def __init__(
        self,
        driver: "SyncMySQLDriver",
        *,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with a synchronous MySQL or MariaDB driver."""
        self._init_sql_store(
            driver,
            table_name,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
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
        """Enqueue a single queue entry and return its assigned job identifier."""
        jid = entry.job_id or uuid.uuid4().hex
        self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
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

    def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        select_sql, select_params = self._dead_letter_select_sql(job_id)
        with self._driver.transaction():
            row = self._driver.select_one_or_none(select_sql, select_params)
            if row is None:
                return None
            self._driver.execute(
                f"DELETE FROM {self._table_name} WHERE job_id = ? AND status = 'dead_letter'",
                (job_id,),
            )
            return self._decode_entry(row)

    def reserve_identity(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
            if (
                self._driver.execute(*self._insert_ignore_identity_sql(key, job_id, task_name, expires_at_ms, now_ms))
                > 0
            ):
                return None
            with self._driver.transaction():
                row = self._driver.select_one_or_none(*self._select_identity_for_update_sql(key))
                if row is None:
                    continue
                existing = self._resolve_active_identity(row, now_ms=now_ms)
                if existing is not None:
                    return existing
                self._driver.execute(*self._update_identity_sql(key, job_id, task_name, expires_at_ms, now_ms))
                return None
        existing = self.get_reservation(key)
        if existing is not None:
            return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        for _ in range(3):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000)
            if self._driver.execute(*self._insert_ignore_unique_key_sql(key, expires_at_ms)) > 0:
                return True
            with self._driver.transaction():
                row = self._driver.select_one_or_none(*self._select_unique_key_for_update_sql(key))
                if row is None:
                    continue
                if not self._is_unique_key_expired(row, now_ms=now_ms):
                    return False
                self._driver.execute(*self._update_unique_key_sql(key, expires_at_ms))
                return True
        return False

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        for _ in range(3):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000)
            if self._driver.execute(*self._insert_ignore_lease_sql(lease_key, owner_id, expires_at_ms)) > 0:
                return True
            with self._driver.transaction():
                row = self._driver.select_one_or_none(*self._select_lease_for_update_sql(lease_key))
                if row is None:
                    continue
                if not self._can_take_lease(row, owner_id=owner_id, now_ms=now_ms):
                    return False
                self._driver.execute(*self._update_lease_sql(lease_key, owner_id, expires_at_ms))
                return True
        return False


class AsyncMySQLQueueStore(_BaseMySQLQueueStore, BaseAsyncSqlQueueStore, AsyncQueueReleaseCapable):
    """Asynchronous MySQL and MariaDB queue store backed by FOR UPDATE SKIP LOCKED."""

    __slots__ = ()

    _driver: "AsyncMySQLDriver"

    def __init__(
        self,
        driver: "AsyncMySQLDriver",
        *,
        table_name: str = "vertebra_queue_jobs",
        lease_table_name: str | None = None,
        unique_keys_table_name: str | None = None,
    ) -> None:
        """Initialize the queue store with an asynchronous MySQL or MariaDB driver."""
        self._init_sql_store(
            driver,
            table_name,
            lease_table_name=lease_table_name,
            unique_keys_table_name=unique_keys_table_name,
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
        """Enqueue a single queue entry and return its assigned job identifier."""
        jid = entry.job_id or uuid.uuid4().hex
        await self._driver.execute(*self._enqueue_sql(entry, jid, self._now_ms()))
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

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        select_sql, select_params = self._dead_letter_select_sql(job_id)
        async with self._driver.transaction():
            row = await self._driver.select_one_or_none(select_sql, select_params)
            if row is None:
                return None
            await self._driver.execute(
                f"DELETE FROM {self._table_name} WHERE job_id = ? AND status = 'dead_letter'",
                (job_id,),
            )
            return self._decode_entry(row)

    async def reserve_identity(
        self, key: str, *, job_id: str, task_name: str, ttl_seconds: float | None = None
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
            if (
                await self._driver.execute(
                    *self._insert_ignore_identity_sql(key, job_id, task_name, expires_at_ms, now_ms)
                )
                > 0
            ):
                return None
            async with self._driver.transaction():
                row = await self._driver.select_one_or_none(*self._select_identity_for_update_sql(key))
                if row is None:
                    continue
                existing = self._resolve_active_identity(row, now_ms=now_ms)
                if existing is not None:
                    return existing
                await self._driver.execute(*self._update_identity_sql(key, job_id, task_name, expires_at_ms, now_ms))
                return None
        existing = await self.get_reservation(key)
        if existing is not None:
            return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        for _ in range(3):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000)
            if (await self._driver.execute(*self._insert_ignore_unique_key_sql(key, expires_at_ms))) > 0:
                return True
            async with self._driver.transaction():
                row = await self._driver.select_one_or_none(*self._select_unique_key_for_update_sql(key))
                if row is None:
                    continue
                if not self._is_unique_key_expired(row, now_ms=now_ms):
                    return False
                await self._driver.execute(*self._update_unique_key_sql(key, expires_at_ms))
                return True
        return False

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        for _ in range(3):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000)
            if (await self._driver.execute(*self._insert_ignore_lease_sql(lease_key, owner_id, expires_at_ms))) > 0:
                return True
            async with self._driver.transaction():
                row = await self._driver.select_one_or_none(*self._select_lease_for_update_sql(lease_key))
                if row is None:
                    continue
                if not self._can_take_lease(row, owner_id=owner_id, now_ms=now_ms):
                    return False
                await self._driver.execute(*self._update_lease_sql(lease_key, owner_id, expires_at_ms))
                return True
        return False


_ENTRY_SELECT_COLUMNS = (
    "job_id, queue, task_name, payload, attempt, max_attempts, status, "
    "lease_until_ms, scheduled_at_ms, headers, metadata, priority, expires_at_ms, "
    "completed_at_ms, worker_id, heartbeat_at_ms, result, error, last_error"
)

_JOINED_ENTRY_SELECT_COLUMNS = (
    "j.job_id, j.queue, j.task_name, j.payload, j.attempt, j.max_attempts, j.status, "
    "j.lease_until_ms, j.scheduled_at_ms, j.headers, j.metadata, j.priority, j.expires_at_ms, "
    "j.completed_at_ms, j.worker_id, j.heartbeat_at_ms, j.result, j.error, j.last_error"
)

_IGNORED_DDL_ERRNOS = frozenset({1050, 1060, 1061})
_IGNORED_DDL_FRAGMENTS = ("already exists", "Duplicate column name", "Duplicate key name")
_IDENTITY_MAX_RETRIES = 16


def _is_ignored_ddl_error(exc: Exception) -> bool:
    """Return True when a MySQL or MariaDB DDL exception reflects an already-applied schema object."""
    vendor_code = getattr(exc, "vendor_code", None)
    if isinstance(vendor_code, int) and vendor_code in _IGNORED_DDL_ERRNOS:
        return True
    err_msg = str(exc)
    return any(fragment in err_msg for fragment in _IGNORED_DDL_FRAGMENTS)
