"""Unit tests for native PostgreSQL queue stores."""

from collections.abc import Iterator, Sequence
from typing import Any, Literal, cast

import pytest

from tests._support import settle
from vertebra.db.adapters.postgres import (
    AsyncPostgresQueueStore,
    SyncPostgresQueueStore,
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
from vertebra.framework.queues.backends.postgres import PostgreSQLQueueBackend


class _FakeSyncPostgresDriver:
    """Synchronous PostgreSQL driver fake for queue store testing."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.affected_rows: int = 1

    def execute(self, sql: str, parameters: Sequence[Any] | None = None) -> int:
        self.executed.append((sql, parameters))
        return self.affected_rows

    def select(self, sql: str, parameters: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append((sql, parameters))
        return list(self.select_rows)

    def select_one_or_none(self, sql: str, parameters: Sequence[Any] | None = None) -> dict[str, Any] | None:
        self.executed.append((sql, parameters))
        return self.select_rows[0] if self.select_rows else None

    def in_transaction(self) -> bool:
        return False


class _FakeAsyncPostgresDriver:
    """Asynchronous PostgreSQL driver fake for queue store testing."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.affected_rows: int = 1

    async def execute(self, sql: str, parameters: Sequence[Any] | None = None) -> int:
        self.executed.append((sql, parameters))
        return self.affected_rows

    async def select(self, sql: str, parameters: Sequence[Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append((sql, parameters))
        return list(self.select_rows)

    async def select_one_or_none(self, sql: str, parameters: Sequence[Any] | None = None) -> dict[str, Any] | None:
        self.executed.append((sql, parameters))
        return self.select_rows[0] if self.select_rows else None

    def in_transaction(self) -> bool:
        return False


class _FakeSyncPostgresNotifySource:
    """Fake synchronous notification source capturing published channel/payload events."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    def publish(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


class _FakeAsyncPostgresNotifySource:
    """Fake asynchronous notification source capturing published channel/payload events."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    async def publish(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


_QUEUE_DRIVER_FAKES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _FakeSyncPostgresDriver,
    "async": _FakeAsyncPostgresDriver,
}


_QUEUE_NOTIFY_FAKES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _FakeSyncPostgresNotifySource,
    "async": _FakeAsyncPostgresNotifySource,
}


_QUEUE_STORE_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncPostgresQueueStore,
    "async": AsyncPostgresQueueStore,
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


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_store_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify Sync/AsyncPostgresQueueStore protocol conformance, queries, claims, fencing, and DLQ."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    notify = _QUEUE_NOTIFY_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv), notification_source=cast("Any", notify))
    assert isinstance(store, _QUEUE_STORE_PROTOCOLS[mode])

    await settle(mode, store.ensure_schema())
    assert any("CREATE TABLE IF NOT EXISTS vertebra_queue_jobs" in call[0] for call in drv.executed)

    entry = QueueEntry(
        job_id="job-1",
        queue="default",
        task_name="tasks.add",
        payload=b'{"a": 1}',
        headers={"x-trace": "trace-1"},
    )
    assigned = await settle(mode, store.enqueue(entry))
    assert assigned == "job-1"
    assert notify.published == [("vtb:queue:default", "wakeup:job-1")]

    drv.select_rows = [
        {
            "job_id": "job-1",
            "queue": "default",
            "task_name": "tasks.add",
            "payload": b'{"a": 1}',
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": '{"x-trace": "trace-1"}',
        }
    ]
    claimed = await settle(mode, store.claim(["default"], worker_id="worker-1", lease_seconds=30.0))
    assert len(claimed) == 1
    assert claimed[0].job_id == "job-1"
    assert claimed[0].headers == {"x-trace": "trace-1"}
    assert any("FOR UPDATE OF q SKIP LOCKED" in call[0] for call in drv.executed)

    assert await settle(mode, store.ack("job-1", attempt=1)) is True
    assert await settle(mode, store.heartbeat(["job-1"], worker_id="worker-1", lease_seconds=15.0)) == 1

    drv.select_rows = [
        {
            "job_id": "job-1",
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
    assert await settle(mode, store.nack("job-1", attempt=1, error="timeout", retry_delay_s=5.0)) is True

    drv.select_rows = [
        {
            "job_id": "job-1",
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
    assert await settle(mode, store.nack("job-1", attempt=3, error="fatal")) is True

    assert await settle(mode, store.reserve_unique_key("key-1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_unique_key("key-1"))
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="worker-1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_lease("lease-1", owner_id="worker-1"))


async def test_postgres_queue_store_table_validation_reap_stale_and_pop_dead_letter() -> None:
    """Verify Postgres queue stores validate table_name, bump or dead-letter stale claims, and pop dead-letter rows."""
    sync_drv = _FakeSyncPostgresDriver()
    async_drv = _FakeAsyncPostgresDriver()

    with pytest.raises(ValueError, match="table_name"):
        SyncPostgresQueueStore(cast("Any", sync_drv), table_name="jobs; DROP TABLE users")
    with pytest.raises(ValueError, match="table_name"):
        AsyncPostgresQueueStore(cast("Any", async_drv), table_name="jobs; DROP TABLE users")

    sync_store = SyncPostgresQueueStore(cast("Any", sync_drv), table_name="custom_queue_jobs")
    async_store = AsyncPostgresQueueStore(cast("Any", async_drv), table_name="custom_queue_jobs")

    assert sync_store.reap_stale() == 1
    sync_reap_sql = sync_drv.executed[-1][0]
    assert "CASE WHEN attempt >= max_attempts THEN 'dead_letter' ELSE 'ready' END" in sync_reap_sql
    assert "CASE WHEN attempt >= max_attempts THEN attempt ELSE attempt + 1 END" in sync_reap_sql

    assert await async_store.reap_stale() == 1
    async_reap_sql = async_drv.executed[-1][0]
    assert "CASE WHEN attempt >= max_attempts THEN 'dead_letter' ELSE 'ready' END" in async_reap_sql
    assert "CASE WHEN attempt >= max_attempts THEN attempt ELSE attempt + 1 END" in async_reap_sql

    async_drv.select_rows = [
        {
            "job_id": "dlq-1",
            "queue": "io",
            "task_name": "tasks.fail",
            "payload": b'{"ok": false}',
            "attempt": 3,
            "max_attempts": 3,
            "lease_until_ms": 0,
            "scheduled_at_ms": None,
            "headers": "{}",
        }
    ]
    popped = await async_store.pop_dead_letter("dlq-1")
    assert popped is not None
    assert popped.job_id == "dlq-1"
    assert "DELETE FROM custom_queue_jobs" in async_drv.executed[-1][0]


@pytest.mark.parametrize("bad_limit", [0, -1, -100])
async def test_postgres_queue_store_rejects_non_positive_limits(bad_limit: int) -> None:
    """Sync and async Postgres queue stores raise ValueError for zero or negative limits."""
    sync_store = SyncPostgresQueueStore(cast("Any", _FakeSyncPostgresDriver()))
    async_store = AsyncPostgresQueueStore(cast("Any", _FakeAsyncPostgresDriver()))

    with pytest.raises(ValueError, match="limit"):
        sync_store.list_entries(limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        sync_store.cleanup_terminal(before_ms=1000, limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        sync_store.expire_overdue(now_ms=1000, limit=bad_limit)

    with pytest.raises(ValueError, match="limit"):
        await async_store.list_entries(limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        await async_store.cleanup_terminal(before_ms=1000, limit=bad_limit)
    with pytest.raises(ValueError, match="limit"):
        await async_store.expire_overdue(now_ms=1000, limit=bad_limit)


async def test_postgres_queue_store_extended_capabilities_sync_and_async() -> None:
    """Verify cleanup_terminal, identity reservations, heartbeats, expire_overdue, interrupt_task, and list_entries."""
    sync_drv = _FakeSyncPostgresDriver()
    async_drv = _FakeAsyncPostgresDriver()
    sync_store = SyncPostgresQueueStore(cast("Any", sync_drv), table_name="custom_pg_jobs")
    async_store = AsyncPostgresQueueStore(cast("Any", async_drv), table_name="custom_pg_jobs")

    sync_drv.select_rows = [{"unique_key": "idem-k1"}]
    assert sync_store.reserve_identity("idem-k1", job_id="j-1", task_name="t.run", ttl_seconds=None) is None
    reserve_sql, reserve_params = sync_drv.executed[-1]
    assert "ON CONFLICT (unique_key) DO UPDATE" in reserve_sql
    assert "expires_at_ms IS NOT NULL" in reserve_sql
    assert reserve_params[0] == "idem-k1"
    assert reserve_params[1] == "j-1"
    assert reserve_params[2] == "t.run"
    assert reserve_params[3] is None

    loser_calls: list[tuple[str, Any]] = []

    class _ContendedAsyncDriver(_FakeAsyncPostgresDriver):
        async def select(self, sql: str, parameters: Sequence[Any] | None = None) -> list[dict[str, Any]]:
            loser_calls.append((sql, parameters))
            return []

        async def select_one_or_none(self, sql: str, parameters: Sequence[Any] | None = None) -> dict[str, Any] | None:
            loser_calls.append((sql, parameters))
            return {
                "unique_key": "idem-k1",
                "job_id": "j-1",
                "task_name": "t.run",
                "created_at_ms": 1700000000000,
            }

    contended_store = AsyncPostgresQueueStore(cast("Any", _ContendedAsyncDriver()))
    existing = await contended_store.reserve_identity("idem-k1", job_id="j-2", task_name="t.other", ttl_seconds=30.0)
    assert existing == QueueReservation(
        key="idem-k1",
        job_id="j-1",
        task_name="t.run",
        created_at_ms=1700000000000,
    )
    assert "ON CONFLICT (unique_key) DO UPDATE" in loser_calls[0][0]
    assert "expires_at_ms IS NULL OR expires_at_ms > $2" in loser_calls[1][0]

    assert sync_store.reset_identity("idem-k1", expected_job_id="j-1") is True
    assert sync_drv.executed[-1][0] == "DELETE FROM vertebra_queue_unique_keys WHERE unique_key = $1 AND job_id = $2"
    assert sync_drv.executed[-1][1] == ("idem-k1", "j-1")

    assert await async_store.reset_identity("idem-k1") is True
    assert async_drv.executed[-1][0] == "DELETE FROM vertebra_queue_unique_keys WHERE unique_key = $1"
    assert async_drv.executed[-1][1] == ("idem-k1",)

    assert sync_store.cleanup_terminal(before_ms=5000, limit=10) == 1
    assert "WITH doomed AS" in sync_drv.executed[-2][0]
    assert sync_drv.executed[-2][1] == (5000, 10)
    assert "expires_at_ms IS NOT NULL AND expires_at_ms <= $1" in sync_drv.executed[-1][0]
    assert sync_drv.executed[-1][1] == (5000,)

    assert await async_store.cleanup_terminal(before_ms=9000) == 1
    assert "DELETE FROM custom_pg_jobs" in async_drv.executed[-2][0]
    assert async_drv.executed[-2][1] == (9000,)
    assert "expires_at_ms IS NOT NULL AND expires_at_ms <= $1" in async_drv.executed[-1][0]

    assert sync_store.assign_worker("j-1", worker_id="w-9", attempt=2) is True
    assert "SET worker_id = $2" in sync_drv.executed[-1][0]
    assert sync_drv.executed[-1][1][:3] == ("j-1", "w-9", 2)

    assert await async_store.touch_heartbeats(["j-1", "j-2"], heartbeat_at_ms=12345) == 1
    assert "SET heartbeat_at_ms = $1" in async_drv.executed[-1][0]
    assert async_drv.executed[-1][1][0] == 12345
    assert async_drv.executed[-1][1][2] == ["j-1", "j-2"]

    assert sync_store.null_heartbeats(["j-1"]) == 1
    assert "SET heartbeat_at_ms = NULL" in sync_drv.executed[-1][0]
    assert sync_drv.executed[-1][1][1] == ["j-1"]

    assert await async_store.interrupt_task("j-1", error="cancelled by operator") is True
    assert "error = $3" in async_drv.executed[-1][0]
    assert async_drv.executed[-1][1][0] == "j-1"
    assert async_drv.executed[-1][1][2] == "cancelled by operator"

    assert sync_store.expire_overdue(now_ms=7777, limit=25) == 1
    assert "SET status = 'expired'" in sync_drv.executed[-1][0]
    assert sync_drv.executed[-1][1] == (7777, 25)

    from vertebra.framework.queues.base import TaskEnvelope
    from vertebra.utils.serializers import encode_json_bytes

    sample_row = {
        "job_id": "j-key-1",
        "queue": "billing",
        "task_name": "tasks.bill",
        "payload": encode_json_bytes(TaskEnvelope(task_id="j-key-1", task_name="tasks.bill", lane="io")),
        "attempt": 1,
        "max_attempts": 3,
        "lease_until_ms": 0,
        "scheduled_at_ms": None,
        "headers": '{"key": "k-bill"}',
        "priority": 5,
        "expires_at_ms": 99999,
        "completed_at_ms": None,
        "worker_id": "w-1",
        "heartbeat_at_ms": 1111,
        "result": None,
        "error": None,
    }
    sync_drv.select_rows = [sample_row]
    async_drv.select_rows = [sample_row]

    by_key = sync_store.get_entry_by_key("k-bill", queue="billing")
    assert by_key is not None
    assert by_key.priority == 5
    assert by_key.expires_at_ms == 99999
    assert "LEFT JOIN vertebra_queue_unique_keys u ON u.job_id = j.job_id" in sync_drv.executed[-1][0]
    assert sync_drv.executed[-1][1] == ("k-bill", "billing")

    cross_queue = await async_store.list_entries(None, status="ready", limit=50)
    assert len(cross_queue) == 1
    assert cross_queue[0].worker_id == "w-1"
    assert "WHERE status = $1" in async_drv.executed[-1][0]
    assert async_drv.executed[-1][1] == ("ready", 50)

    backend = PostgreSQLQueueBackend(store=async_store)
    async_drv.select_rows = [sample_row]
    replayed = await backend.replay_dlq("j-key-1")
    assert replayed is not None
    assert replayed.task_name == "tasks.bill"
    assert any("DELETE FROM custom_pg_jobs" in sql for sql, _ in async_drv.executed)


@pytest.mark.parametrize(
    ("table_name", "expected_lease", "expected_unique", "expected_idx"),
    [
        pytest.param(
            "vertebra_queue_jobs",
            "vertebra_queue_leases",
            "vertebra_queue_unique_keys",
            "idx_vertebra_queue_jobs_claim",
            id="unqualified",
        ),
        pytest.param(
            "app_schema.custom_jobs",
            "app_schema.vertebra_queue_leases",
            "app_schema.vertebra_queue_unique_keys",
            "idx_custom_jobs_claim",
            id="schema-qualified",
        ),
    ],
)
def test_postgres_queue_store_qualifies_companion_tables_and_keeps_index_names_bare(
    table_name: str,
    expected_lease: str,
    expected_unique: str,
    expected_idx: str,
) -> None:
    """Verify Postgres queue stores qualify companion tables and emit index names without a schema prefix."""
    drv = _FakeSyncPostgresDriver()
    store = SyncPostgresQueueStore(cast("Any", drv), table_name=table_name)
    assert store.table_name == table_name
    assert store.lease_table_name == expected_lease
    assert store.unique_keys_table_name == expected_unique

    store.ensure_schema()
    ddl_sql = " ".join(" ".join(call[0] for call in drv.executed).split())
    assert f"CREATE TABLE IF NOT EXISTS {table_name}" in ddl_sql
    assert f"CREATE TABLE IF NOT EXISTS {expected_lease}" in ddl_sql
    assert f"CREATE TABLE IF NOT EXISTS {expected_unique}" in ddl_sql
    assert f"CREATE INDEX IF NOT EXISTS {expected_idx} ON {table_name}" in ddl_sql
    assert f"app_schema.{expected_idx}" not in ddl_sql


def test_postgres_queue_store_rejects_three_part_table_name() -> None:
    """Verify Postgres queue stores reject table names with more than one schema qualifier."""
    with pytest.raises(ValueError):
        SyncPostgresQueueStore(cast("Any", _FakeSyncPostgresDriver()), table_name="a.b.c")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_store_fences_ack_nack_and_release_on_worker_id(mode: Literal["sync", "async"]) -> None:
    """Verify Sync/AsyncPostgresQueueStore bind worker_id on ack, nack, and release, and release keeps the attempt."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv), table_name="billing.jobs")
    assert isinstance(store, _QUEUE_RELEASE_PROTOCOLS[mode])

    assert await settle(mode, store.ack("j1", attempt=2, worker_id="w-1")) is True
    ack_sql, ack_params = drv.executed[-1]
    assert "AND worker_id = $4" in ack_sql
    assert ack_params[-1] == "w-1"

    drv.select_rows = [
        {
            "job_id": "j1",
            "queue": "default",
            "task_name": "work",
            "payload": b"{}",
            "attempt": 2,
            "max_attempts": 5,
            "lease_until_ms": 9999999999,
            "worker_id": "w-1",
        }
    ]
    assert (
        await settle(mode, store.nack("j1", attempt=2, error="stale", retry_delay_s=5.0, worker_id="w-other")) is False
    )
    assert "UPDATE" not in drv.executed[-1][0]

    assert await settle(mode, store.nack("j1", attempt=2, error="boom", retry_delay_s=5.0, worker_id="w-1")) is True
    nack_sql, nack_params = drv.executed[-1]
    assert "AND worker_id = $6" in nack_sql
    assert nack_params[-1] == "w-1"

    assert await settle(mode, store.release("j1", attempt=2, worker_id="w-1", delay_seconds=2.0)) is True
    release_sql, release_params = drv.executed[-1]
    assert "SET status = 'ready'" in release_sql
    assert "attempt = attempt + 1" not in release_sql
    assert "AND worker_id = $5" in release_sql
    assert release_params[-1] == "w-1"

    drv.affected_rows = 0
    assert await settle(mode, store.release("j1", attempt=2, worker_id="w-other")) is False


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_store_metadata_ddl_bind_and_decode(mode: Literal["sync", "async"]) -> None:
    """Verify Postgres queue stores migrate metadata JSONB, bind serialized metadata, and decode text/dict rows."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](drv)

    await settle(mode, store.ensure_schema())
    ddl_sql = " ".join(" ".join(call[0] for call in drv.executed).split())
    assert "metadata JSONB" in ddl_sql
    assert "ALTER TABLE vertebra_queue_jobs ADD COLUMN IF NOT EXISTS metadata JSONB;" in ddl_sql

    nested_metadata = {"tenant": "acme", "nested": {"flags": [1, 2], "active": True}}
    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="pg-meta-1",
                queue="default",
                task_name="tasks.meta",
                payload=b"{}",
                metadata=nested_metadata,
            )
        ),
    )
    insert_sql, insert_params = drv.executed[-1]
    assert "metadata" in insert_sql
    assert "$21::jsonb" in insert_sql
    assert insert_params[20] is not None
    assert '"tenant":"acme"' in insert_params[20]

    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="pg-meta-empty",
                queue="default",
                task_name="tasks.empty",
                payload=b"{}",
            )
        ),
    )
    _, empty_params = drv.executed[-1]
    assert empty_params[20] is None

    drv.select_rows = [
        {
            "job_id": "pg-meta-1",
            "queue": "default",
            "task_name": "tasks.meta",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": "{}",
            "metadata": '{"tenant":"acme","nested":{"flags":[1,2],"active":true}}',
        }
    ]
    claimed = await settle(mode, store.claim(["default"], worker_id="w-1"))
    assert "u.metadata" in drv.executed[-1][0]
    assert claimed[0].metadata == nested_metadata

    drv.select_rows = [
        {
            "job_id": "pg-meta-2",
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
    fetched = await settle(mode, store.get_entry("pg-meta-2"))
    assert "metadata" in drv.executed[-1][0]
    assert fetched is not None
    assert fetched.metadata == nested_metadata

    drv.select_rows = [
        {
            "job_id": "pg-meta-empty",
            "queue": "default",
            "task_name": "tasks.empty",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 0,
            "scheduled_at_ms": None,
            "headers": None,
            "metadata": None,
        }
    ]
    fetched_empty = await settle(mode, store.get_entry("pg-meta-empty"))
    assert fetched_empty is not None
    assert fetched_empty.metadata == {}


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_store_request_cancel_and_renew_claims(mode: Literal["sync", "async"]) -> None:
    """Verify PostgreSQL queue stores persist cancel_requested, expose request_cancel, and return QueueHeartbeatResult."""
    drv = _QUEUE_DRIVER_FAKES[mode]()
    store = _QUEUE_STORE_CLASSES[mode](cast("Any", drv), table_name="billing.jobs")
    assert isinstance(store, _QUEUE_CANCEL_PROTOCOLS[mode])

    await settle(mode, store.ensure_schema())
    ddl_sql = " ".join(" ".join(call[0] for call in drv.executed).split())
    assert "cancel_requested BOOLEAN NOT NULL DEFAULT FALSE" in ddl_sql
    assert (
        "ALTER TABLE billing.jobs ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;" in ddl_sql
    )

    drv.executed.clear()
    drv.select_rows = []
    await settle(mode, store.claim(["default"], worker_id="w-1", lease_seconds=30.0))
    assert "cancel_requested = FALSE" in drv.executed[-1][0]

    await settle(mode, store.claim_job("pg-c1", worker_id="w-1", lease_seconds=30.0))
    assert "cancel_requested = FALSE" in drv.executed[-1][0]

    assert await settle(mode, store.ack("pg-c1", attempt=1, worker_id="w-1")) is True
    assert "cancel_requested = FALSE" in drv.executed[-1][0]

    assert await settle(mode, store.release("pg-c1", attempt=1, worker_id="w-1")) is True
    assert "cancel_requested = FALSE" in drv.executed[-1][0]

    drv.select_rows = [
        {
            "job_id": "pg-c1",
            "queue": "default",
            "task_name": "tasks.run",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "worker_id": "w-1",
        }
    ]
    assert await settle(mode, store.nack("pg-c1", attempt=1, error="err", retry_delay_s=5.0, worker_id="w-1")) is True
    assert "cancel_requested = FALSE" in drv.executed[-1][0]

    drv.affected_rows = 1
    assert await settle(mode, store.request_cancel("pg-c1")) is True
    cancel_sql, cancel_params = drv.executed[-1]
    assert cancel_sql == (
        "UPDATE billing.jobs SET cancel_requested = TRUE, updated_at_ms = $2 WHERE job_id = $1 AND status = 'claimed'"
    )
    assert cancel_params[0] == "pg-c1"

    drv.affected_rows = 0
    assert await settle(mode, store.request_cancel("pg-missing")) is False

    executed_before = len(drv.executed)
    assert await settle(mode, store.renew_claims([], worker_id="w-1", lease_seconds=30.0)) == QueueHeartbeatResult()
    assert len(drv.executed) == executed_before

    drv.select_rows = [
        {"job_id": "pg-c1", "cancel_requested": True},
        {"job_id": "pg-c2", "cancel_requested": False},
    ]
    renewal = await settle(mode, store.renew_claims(["pg-c1", "pg-c2", "pg-c3"], worker_id="w-1", lease_seconds=30.0))
    assert renewal == QueueHeartbeatResult(
        touched_job_ids=frozenset({"pg-c1", "pg-c2"}),
        missed_job_ids=frozenset({"pg-c3"}),
        cancel_requested_job_ids=frozenset({"pg-c1"}),
    )
    renew_sql, renew_params = drv.executed[-2]
    assert "FOR NO KEY UPDATE OF q SKIP LOCKED" in renew_sql
    assert "ORDER BY q.job_id" in renew_sql
    assert "SET lease_until_ms = $1," in renew_sql
    assert "heartbeat_at_ms = $2," in renew_sql
    assert "RETURNING u.job_id, u.cancel_requested" in renew_sql
    assert renew_params[2] == ["pg-c1", "pg-c2", "pg-c3"]
    assert renew_params[3] == "w-1"
    locked_select_sql, locked_select_params = drv.executed[-1]
    assert locked_select_sql == (
        "SELECT job_id FROM billing.jobs WHERE job_id = ANY($1) AND worker_id = $2 AND status = 'claimed' ORDER BY job_id"
    )
    assert locked_select_params == (["pg-c3"], "w-1")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_store_sorted_heartbeats_and_locked_classification(
    mode: Literal["sync", "async"],
) -> None:
    """Verify PostgreSQL queue stores sort bulk heartbeat IDs and classify locked rows separately from missed claims."""
    drv: Any = _QUEUE_DRIVER_FAKES[mode]()
    store: Any = _QUEUE_STORE_CLASSES[mode](cast("Any", drv), table_name="billing.jobs")

    await settle(mode, store.heartbeat(["pg-z", "pg-a", "pg-m"], worker_id="w-1", lease_seconds=30.0))
    hb_sql, hb_params = drv.executed[-1]
    assert "FOR NO KEY UPDATE OF q SKIP LOCKED" in hb_sql
    assert hb_params[2] == ["pg-a", "pg-m", "pg-z"]

    await settle(mode, store.touch_heartbeats(["pg-z", "pg-a"], heartbeat_at_ms=1_700_000_000_000))
    touch_sql, touch_params = drv.executed[-1]
    assert "FOR NO KEY UPDATE OF q SKIP LOCKED" in touch_sql
    assert touch_params[2] == ["pg-a", "pg-z"]

    await settle(mode, store.null_heartbeats(["pg-z", "pg-a"]))
    assert drv.executed[-1][1][1] == ["pg-a", "pg-z"]

    responses: Iterator[list[dict[str, Any]]] = iter(
        [
            [{"job_id": "pg-a", "cancel_requested": False}],
            [{"job_id": "pg-m"}],
        ]
    )

    if mode == "sync":
        drv.select = lambda sql, params=None: (drv.executed.append((sql, params)), next(responses))[1]
    else:

        async def _async_select(sql: str, params: Any = None) -> list[dict[str, Any]]:
            drv.executed.append((sql, params))
            return next(responses)

        drv.select = _async_select

    renewal = await settle(mode, store.renew_claims(["pg-z", "pg-a", "pg-m"], worker_id="w-1", lease_seconds=30.0))
    assert renewal == QueueHeartbeatResult(
        touched_job_ids=frozenset({"pg-a"}),
        locked_job_ids=frozenset({"pg-m"}),
        missed_job_ids=frozenset({"pg-z"}),
        cancel_requested_job_ids=frozenset(),
    )
    assert drv.executed[-2][1][2] == ["pg-a", "pg-m", "pg-z"]
    assert drv.executed[-1][1] == (["pg-m", "pg-z"], "w-1")
