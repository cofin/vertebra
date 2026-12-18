"""Unit tests for native MySQL and MariaDB queue stores."""

import contextlib
from collections.abc import AsyncGenerator, Generator, Sequence
from typing import Any, Literal, cast

import pytest

from tests.unit.db._doubles import settle
from vertebra.db.adapters.mysql import (
    AsyncMySQLQueueStore,
    SyncMySQLQueueStore,
)
from vertebra.db.driver import ProgrammingError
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


class _FakeSyncMySQLDriver:
    """Synchronous MySQL driver fake recording SQL execution, transactions, and result rows."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.affected_rows: int = 1
        self.tx_depth: int = 0
        self.tx_count: int = 0
        self.closed: bool = False
        self.ddl_error: Exception | None = None

    def execute(self, sql: str, parameters: Sequence[Any] | None = None) -> int:
        self.executed.append((sql, parameters))
        if self.ddl_error is not None and sql.lstrip().startswith(("ALTER TABLE", "CREATE INDEX")):
            raise self.ddl_error
        return self.affected_rows

    def select(self, sql: str, parameters: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append((sql, parameters))
        return list(self.select_rows)

    def select_one_or_none(self, sql: str, parameters: Sequence[Any] | None = None) -> dict[str, Any] | None:
        self.executed.append((sql, parameters))
        return self.select_rows[0] if self.select_rows else None

    @contextlib.contextmanager
    def transaction(self) -> Generator["_FakeSyncMySQLDriver"]:
        self.tx_depth += 1
        self.tx_count += 1
        try:
            yield self
        finally:
            self.tx_depth -= 1

    def close(self) -> None:
        self.closed = True


class _FakeAsyncMySQLDriver:
    """Asynchronous MySQL driver fake recording SQL execution, transactions, and result rows."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.affected_rows: int = 1
        self.tx_depth: int = 0
        self.tx_count: int = 0
        self.closed: bool = False
        self.ddl_error: Exception | None = None

    async def execute(self, sql: str, parameters: Sequence[Any] | None = None) -> int:
        self.executed.append((sql, parameters))
        if self.ddl_error is not None and sql.lstrip().startswith(("ALTER TABLE", "CREATE INDEX")):
            raise self.ddl_error
        return self.affected_rows

    async def select(self, sql: str, parameters: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append((sql, parameters))
        return list(self.select_rows)

    async def select_one_or_none(self, sql: str, parameters: Sequence[Any] | None = None) -> dict[str, Any] | None:
        self.executed.append((sql, parameters))
        return self.select_rows[0] if self.select_rows else None

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncGenerator["_FakeAsyncMySQLDriver"]:
        self.tx_depth += 1
        self.tx_count += 1
        try:
            yield self
        finally:
            self.tx_depth -= 1

    async def close(self) -> None:
        self.closed = True


_QUEUE_DRIVER_FAKES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _FakeSyncMySQLDriver,
    "async": _FakeAsyncMySQLDriver,
}

_QUEUE_STORE_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncMySQLQueueStore,
    "async": AsyncMySQLQueueStore,
}

_QUEUE_STORE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueStore,
    "async": AsyncQueueStore,
}

_QUEUE_RELEASE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueReleaseCapable,
    "async": AsyncQueueReleaseCapable,
}

_QUEUE_CANCEL_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueCancelRequestCapable,
    "async": AsyncQueueCancelRequestCapable,
}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_queue_store_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify Sync/AsyncMySQLQueueStore protocols, DDL, SKIP LOCKED claim, fencing, and DLQ."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv))
    assert isinstance(store, _QUEUE_STORE_PROTOCOLS[mode])
    assert isinstance(store, _QUEUE_RELEASE_PROTOCOLS[mode])
    assert isinstance(store, _QUEUE_CANCEL_PROTOCOLS[mode])

    await settle(mode, store.ensure_schema())
    ddl_sql = " ".join(" ".join(call[0] for call in drv.executed).split())
    assert "CREATE TABLE IF NOT EXISTS vertebra_queue_jobs" in ddl_sql
    assert "payload LONGBLOB NOT NULL" in ddl_sql
    assert "result LONGBLOB" in ddl_sql
    assert "metadata JSON" in ddl_sql
    assert "cancel_requested TINYINT(1) NOT NULL DEFAULT 0" in ddl_sql
    assert "CREATE INDEX idx_vertebra_queue_jobs_claim ON vertebra_queue_jobs" in ddl_sql
    assert "CREATE TABLE IF NOT EXISTS vertebra_queue_leases" in ddl_sql
    assert "CREATE TABLE IF NOT EXISTS vertebra_queue_unique_keys" in ddl_sql

    entry = QueueEntry(
        job_id="my-job-1",
        queue="default",
        task_name="tasks.add",
        payload=b'{"a": 1}',
        headers={"x-trace": "trace-1"},
    )
    assigned = await settle(mode, store.enqueue(entry))
    assert assigned == "my-job-1"
    insert_sql, insert_params = drv.executed[-1]
    assert "INSERT INTO vertebra_queue_jobs" in insert_sql
    assert insert_params[0] == "my-job-1"
    assert insert_params[1] == "default"

    assert await settle(mode, store.claim([], worker_id="w-1")) == []

    drv.select_rows = [
        {
            "job_id": "my-job-1",
            "queue": "default",
            "task_name": "tasks.add",
            "payload": b'{"a": 1}',
            "attempt": 1,
            "max_attempts": 3,
            "status": "ready",
            "lease_until_ms": 0,
            "scheduled_at_ms": None,
            "headers": '{"x-trace": "trace-1"}',
        }
    ]
    claimed = await settle(mode, store.claim(["default"], worker_id="worker-1", lease_seconds=30.0))
    assert drv.tx_count == 1
    assert drv.tx_depth == 0
    assert len(claimed) == 1
    assert claimed[0].job_id == "my-job-1"
    assert claimed[0].attempt == 1
    assert claimed[0].worker_id == "worker-1"
    assert claimed[0].headers == {"x-trace": "trace-1"}
    claim_select_sql = drv.executed[-2][0]
    claim_update_sql, claim_update_params = drv.executed[-1]
    assert "FOR UPDATE SKIP LOCKED" in claim_select_sql
    assert "LIMIT ?" in claim_select_sql
    assert "UPDATE vertebra_queue_jobs SET status = 'claimed'" in claim_update_sql
    assert "cancel_requested = 0" in claim_update_sql
    assert claim_update_params[0] == "worker-1"
    assert claim_update_params[2] == 1
    assert claim_update_params[4] == "my-job-1"

    drv.select_rows = [
        {
            "job_id": "my-job-2",
            "queue": "default",
            "task_name": "tasks.retry",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "status": "claimed",
            "lease_until_ms": 100,
            "scheduled_at_ms": None,
            "headers": "{}",
        }
    ]
    assert await settle(mode, store.claim_job("my-job-2", worker_id="worker-2", expected_attempt=1)) is None
    reclaimed = await settle(mode, store.claim_job("my-job-2", worker_id="worker-2", expected_attempt=2))
    assert reclaimed is not None
    assert reclaimed.attempt == 2
    assert reclaimed.worker_id == "worker-2"

    assert await settle(mode, store.ack("my-job-1", attempt=1, worker_id="worker-1")) is True
    assert "cancel_requested = 0" in drv.executed[-1][0]
    assert await settle(mode, store.release("my-job-1", attempt=1, worker_id="worker-1", delay_seconds=5.0)) is True
    assert "cancel_requested = 0" in drv.executed[-1][0]
    assert await settle(mode, store.heartbeat(["my-job-1"], worker_id="worker-1", lease_seconds=15.0)) == 1

    drv.select_rows = [
        {
            "job_id": "my-job-1",
            "queue": "default",
            "task_name": "tasks.add",
            "payload": b'{"a": 1}',
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": "{}",
        }
    ]
    assert await settle(mode, store.nack("my-job-1", attempt=1, error="timeout", retry_delay_s=5.0)) is True
    assert "status = 'ready'" in drv.executed[-1][0]

    drv.select_rows = [
        {
            "job_id": "my-job-1",
            "queue": "default",
            "task_name": "tasks.add",
            "payload": b'{"a": 1}',
            "attempt": 3,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": "{}",
        }
    ]
    assert await settle(mode, store.nack("my-job-1", attempt=3, error="fatal")) is True
    assert "status = 'dead_letter'" in drv.executed[-1][0]

    popped = await settle(mode, store.pop_dead_letter("my-job-1"))
    assert popped is not None
    assert popped.job_id == "my-job-1"
    assert "FOR UPDATE" in drv.executed[-2][0]
    assert "DELETE FROM vertebra_queue_jobs WHERE job_id = ? AND status = 'dead_letter'" in drv.executed[-1][0]

    await settle(mode, store.close() if mode == "sync" else store.aclose())
    assert drv.closed is True


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_queue_store_ddl_idempotency_and_validation(mode: Literal["sync", "async"]) -> None:
    """Verify duplicate-column/index DDL errors are ignored while unexpected DDL errors and bad identifiers fail."""
    drv = _QUEUE_DRIVER_FAKES[mode]()

    with pytest.raises(ValueError, match="table_name"):
        _QUEUE_STORE_CLASSES[mode](cast("Any", drv), table_name="jobs; DROP TABLE users")

    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv), table_name="billing.custom_jobs")
    assert store.table_name == "billing.custom_jobs"
    assert store.lease_table_name == "billing.vertebra_queue_leases"
    assert store.unique_keys_table_name == "billing.vertebra_queue_unique_keys"

    dup_err = ProgrammingError("Duplicate column name 'priority'")
    dup_err.vendor_code = 1060
    drv.ddl_error = dup_err
    await settle(mode, store.ensure_schema())
    assert any("CREATE INDEX idx_custom_jobs_claim ON billing.custom_jobs" in call[0] for call in drv.executed)

    syntax_err = ProgrammingError("You have an error in your SQL syntax")
    syntax_err.vendor_code = 1064
    drv.ddl_error = syntax_err
    with pytest.raises(ProgrammingError, match="SQL syntax"):
        await settle(mode, store.ensure_schema())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_queue_store_metadata_and_cancel_requests(mode: Literal["sync", "async"]) -> None:
    """Verify metadata round-trip, request_cancel, and renew_claims QueueHeartbeatResult semantics."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv), table_name="billing.jobs")

    nested_metadata = {"tenant": "acme", "nested": {"flags": [1, 2], "active": True}}
    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="my-meta-1",
                queue="default",
                task_name="tasks.meta",
                payload=b"{}",
                metadata=nested_metadata,
            )
        ),
    )
    insert_sql, insert_params = drv.executed[-1]
    assert "metadata" in insert_sql
    assert insert_params[10] is not None
    assert '"tenant":"acme"' in insert_params[10]

    drv.select_rows = [
        {
            "job_id": "my-meta-1",
            "queue": "default",
            "task_name": "tasks.meta",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "status": "ready",
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": "{}",
            "metadata": '{"tenant":"acme","nested":{"flags":[1,2],"active":true}}',
        }
    ]
    claimed = await settle(mode, store.claim(["default"], worker_id="w-1"))
    assert "metadata" in drv.executed[-2][0]
    assert claimed[0].metadata == nested_metadata

    drv.select_rows = [
        {
            "job_id": "my-meta-2",
            "queue": "default",
            "task_name": "tasks.meta",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 0,
            "scheduled_at_ms": None,
            "headers": None,
            "metadata": nested_metadata,
        }
    ]
    fetched = await settle(mode, store.get_entry("my-meta-2"))
    assert fetched is not None
    assert fetched.metadata == nested_metadata

    drv.affected_rows = 1
    assert await settle(mode, store.request_cancel("my-c1")) is True
    cancel_sql, cancel_params = drv.executed[-1]
    assert cancel_sql == (
        "UPDATE billing.jobs SET cancel_requested = 1, updated_at_ms = ? WHERE job_id = ? AND status = 'claimed'"
    )
    assert cancel_params[1] == "my-c1"

    drv.affected_rows = 0
    assert await settle(mode, store.request_cancel("my-missing")) is False

    executed_before = len(drv.executed)
    assert await settle(mode, store.renew_claims([], worker_id="w-1", lease_seconds=30.0)) == QueueHeartbeatResult()
    assert len(drv.executed) == executed_before

    drv.affected_rows = 0
    missed = await settle(mode, store.renew_claims(["my-c1"], worker_id="w-1", lease_seconds=30.0))
    assert missed == QueueHeartbeatResult(missed_job_ids=frozenset({"my-c1"}))

    drv.affected_rows = 2
    drv.select_rows = [
        {"job_id": "my-c1", "cancel_requested": 1},
        {"job_id": "my-c2", "cancel_requested": 0},
    ]
    renewal = await settle(mode, store.renew_claims(["my-c1", "my-c2", "my-c3"], worker_id="w-1", lease_seconds=30.0))
    assert renewal == QueueHeartbeatResult(
        touched_job_ids=frozenset({"my-c1", "my-c2"}),
        missed_job_ids=frozenset({"my-c3"}),
        cancel_requested_job_ids=frozenset({"my-c1"}),
    )
    update_sql, update_params = drv.executed[-2]
    select_sql, select_params = drv.executed[-1]
    assert "UPDATE billing.jobs SET lease_until_ms = ?, heartbeat_at_ms = ?, updated_at_ms = ?" in update_sql
    assert "WHERE job_id IN (?, ?, ?) AND worker_id = ? AND status = 'claimed'" in update_sql
    assert update_params[3:] == ("my-c1", "my-c2", "my-c3", "w-1")
    assert select_sql == (
        "SELECT job_id, cancel_requested FROM billing.jobs "
        "WHERE job_id IN (?, ?, ?) AND worker_id = ? AND status = 'claimed'"
    )
    assert select_params == ("my-c1", "my-c2", "my-c3", "w-1")


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_queue_store_leases_unique_keys_and_maintenance(mode: Literal["sync", "async"]) -> None:
    """Verify ON DUPLICATE KEY UPDATE leases/reservations, JOIN key lookup, reap_stale order, and bounded maintenance."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv))

    drv.affected_rows = 1
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-1", ttl_seconds=60.0)) is True
    lease_sql, lease_params = drv.executed[-1]
    assert "INSERT IGNORE INTO vertebra_queue_leases" in lease_sql
    assert lease_params[0] == "lease-1"
    assert lease_params[1] == "w-1"

    drv.affected_rows = 0
    drv.select_rows = [{"lease_key": "lease-1", "owner_id": "w-1", "expires_at_ms": 9_999_999_999_999}]
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-2", ttl_seconds=60.0)) is False
    assert (
        "SELECT lease_key, owner_id, expires_at_ms FROM vertebra_queue_leases WHERE lease_key = ? FOR UPDATE"
        in (drv.executed[-1][0])
    )
    assert drv.tx_count == 1
    assert drv.tx_depth == 0
    assert await settle(mode, store.release_lease("lease-1", owner_id="w-1")) is False

    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-1", ttl_seconds=60.0)) is True
    assert "UPDATE vertebra_queue_leases SET owner_id = ?, expires_at_ms = ? WHERE lease_key = ?" in drv.executed[-1][0]

    drv.select_rows = [{"lease_key": "lease-1", "owner_id": "w-1", "expires_at_ms": 1}]
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-2", ttl_seconds=60.0)) is True
    assert "UPDATE vertebra_queue_leases SET owner_id = ?, expires_at_ms = ? WHERE lease_key = ?" in drv.executed[-1][0]
    assert drv.executed[-1][1][0] == "w-2"

    drv.affected_rows = 1
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is True
    uk_sql, uk_params = drv.executed[-1]
    assert "INSERT IGNORE INTO vertebra_queue_unique_keys" in uk_sql
    assert uk_params[0] == "uk-1"
    assert await settle(mode, store.release_unique_key("uk-1")) is True

    drv.affected_rows = 0
    drv.select_rows = [{"unique_key": "uk-1", "expires_at_ms": 9_999_999_999_999}]
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is False
    assert "FOR UPDATE" in drv.executed[-1][0]

    drv.select_rows = [{"unique_key": "uk-1", "expires_at_ms": None}]
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is False

    drv.select_rows = [{"unique_key": "uk-1", "expires_at_ms": 1}]
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is True
    assert "UPDATE vertebra_queue_unique_keys SET expires_at_ms = ? WHERE unique_key = ?" in drv.executed[-1][0]

    drv.affected_rows = 1
    assert await settle(mode, store.reserve_identity("id-1", job_id="j-1", task_name="t.run", ttl_seconds=None)) is None
    id_sql, id_params = drv.executed[-1]
    assert "INSERT IGNORE INTO vertebra_queue_unique_keys" in id_sql
    assert id_params[0] == "id-1"
    assert id_params[3] is None

    drv.affected_rows = 0
    drv.select_rows = [
        {
            "unique_key": "id-1",
            "job_id": "j-1",
            "task_name": "t.run",
            "expires_at_ms": 9_999_999_999_999,
            "created_at_ms": 1700000000000,
        }
    ]
    existing = await settle(mode, store.reserve_identity("id-1", job_id="j-2", task_name="t.run", ttl_seconds=60.0))
    assert existing == QueueReservation(
        key="id-1",
        job_id="j-1",
        task_name="t.run",
        created_at_ms=1700000000000,
    )
    assert "FOR UPDATE" in drv.executed[-1][0]

    drv.select_rows = [
        {
            "unique_key": "id-1",
            "job_id": "j-1",
            "task_name": "t.run",
            "expires_at_ms": None,
            "created_at_ms": 1700000000000,
        }
    ]
    forever = await settle(mode, store.reserve_identity("id-1", job_id="j-2", task_name="t.run", ttl_seconds=60.0))
    assert forever == QueueReservation(
        key="id-1",
        job_id="j-1",
        task_name="t.run",
        created_at_ms=1700000000000,
    )

    drv.select_rows = [
        {
            "unique_key": "id-1",
            "job_id": "j-1",
            "task_name": "t.run",
            "expires_at_ms": 1,
            "created_at_ms": 1700000000000,
        }
    ]
    assert await settle(mode, store.reserve_identity("id-1", job_id="j-2", task_name="t.run", ttl_seconds=60.0)) is None
    assert "UPDATE vertebra_queue_unique_keys SET job_id = ?, task_name = ?" in drv.executed[-1][0]
    assert drv.executed[-1][1][0] == "j-2"
    assert await settle(mode, store.reset_identity("id-1", expected_job_id="j-1")) is False

    drv.select_rows = [
        {
            "job_id": "j-1",
            "queue": "default",
            "task_name": "t.run",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 0,
            "scheduled_at_ms": None,
            "headers": '{"key": "id-1"}',
        }
    ]
    by_key = await settle(mode, store.get_entry_by_key("id-1", queue="default"))
    assert by_key is not None
    by_key_sql, by_key_params = drv.executed[-1]
    assert "LEFT JOIN vertebra_queue_unique_keys u ON u.job_id = j.job_id" in by_key_sql
    assert "JSON_UNQUOTE(JSON_EXTRACT(j.headers, '$.key')) = ?" in by_key_sql
    assert by_key_params == ("id-1", "id-1", "id-1", "default")

    drv.affected_rows = 1
    assert await settle(mode, store.reap_stale()) == 1
    reap_sql = drv.executed[-1][0]
    assert reap_sql.index("completed_at_ms = CASE") < reap_sql.index("attempt = CASE")
    assert "cancel_requested = 0" in reap_sql

    assert await settle(mode, store.promote_scheduled(limit=10, now_ms=5000)) == 1
    promote_sql, promote_params = drv.executed[-1]
    assert "IN (SELECT" not in promote_sql
    assert "ORDER BY scheduled_at_ms ASC LIMIT ?" in promote_sql
    assert promote_params == (5000, 5000, 10)

    assert await settle(mode, store.expire_overdue(now_ms=6000, limit=5)) == 1
    expire_sql, expire_params = drv.executed[-1]
    assert "IN (SELECT" not in expire_sql
    assert "ORDER BY expires_at_ms ASC LIMIT ?" in expire_sql
    assert expire_params == (6000, 6000, 6000, 5)

    assert await settle(mode, store.cleanup_terminal(before_ms=7000, limit=15)) == 1
    cleanup_sql, cleanup_params = drv.executed[-2]
    assert "IN (SELECT" not in cleanup_sql
    assert "ORDER BY COALESCE(completed_at_ms, updated_at_ms) ASC LIMIT ?" in cleanup_sql
    assert cleanup_params == (7000, 15)


@pytest.mark.parametrize("bad_limit", [0, -1])
@pytest.mark.anyio
async def test_mysql_queue_store_rejects_non_positive_limits(bad_limit: int) -> None:
    """Sync and async MySQL queue stores raise ValueError for non-positive limits."""
    sync_store = SyncMySQLQueueStore(cast("Any", _FakeSyncMySQLDriver()))
    async_store = AsyncMySQLQueueStore(cast("Any", _FakeAsyncMySQLDriver()))

    with pytest.raises(ValueError, match="limit"):
        sync_store.claim(["default"], limit=bad_limit, worker_id="w-1")
    with pytest.raises(ValueError, match="limit"):
        sync_store.promote_scheduled(limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        sync_store.list_entries(limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        sync_store.cleanup_terminal(before_ms=1000, limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        sync_store.expire_overdue(now_ms=1000, limit=bad_limit)

    with pytest.raises(ValueError, match="limit"):
        await async_store.claim(["default"], limit=bad_limit, worker_id="w-1")
    with pytest.raises(ValueError, match="limit"):
        await async_store.promote_scheduled(limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        await async_store.list_entries(limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        await async_store.cleanup_terminal(before_ms=1000, limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        await async_store.expire_overdue(now_ms=1000, limit=bad_limit)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_queue_store_cancel_task_and_reserve_identity_race_exhaustion(
    mode: Literal["sync", "async"],
) -> None:
    """Verify cancel_task SQL respects include_running and reserve_identity raises when delete-race exhausts."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv))

    drv.affected_rows = 1
    assert await settle(mode, store.cancel_task("my-1", include_running=False)) is True
    assert "AND status = 'ready'" in drv.executed[-1][0]

    assert await settle(mode, store.cancel_task("my-1", include_running=True)) is True
    assert "AND status IN ('ready', 'claimed')" in drv.executed[-1][0]

    drv.affected_rows = 0
    drv.select_rows = []
    with pytest.raises(RuntimeError, match="Failed to resolve identity reservation"):
        await settle(mode, store.reserve_identity("race-my", job_id="j-1", task_name="t.run", ttl_seconds=60.0))
