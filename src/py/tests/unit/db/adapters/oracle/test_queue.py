"""Unit tests for Oracle sync and async queue stores, fencing, and extra columns."""

from typing import Any, Literal, cast

import pytest

from tests._support import settle
from tests._support.sql_adapters.oracle import (
    FakeAsyncOracleDriver,
    FakeAsyncOracleNotifySource,
    FakeSyncOracleDriver,
    FakeSyncOracleNotifySource,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleQueueStore,
    SyncOracleQueueStore,
)
from vertebra.db.driver import (
    NotSupportedError,
)
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueExtraColumn,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)
from vertebra.framework.queues.backends.oracle import OracleQueueBackend


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_queue_store_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async OracleQueueStore protocol conformance, :param binds, claims, fencing, and DLQ."""
    driver_cls: Any = {"sync": FakeSyncOracleDriver, "async": FakeAsyncOracleDriver}[mode]
    notify_cls: Any = {"sync": FakeSyncOracleNotifySource, "async": FakeAsyncOracleNotifySource}[mode]
    store_cls: Any = {"sync": SyncOracleQueueStore, "async": AsyncOracleQueueStore}[mode]
    protocol_cls: Any = {"sync": SyncQueueStore, "async": AsyncQueueStore}[mode]

    drv = driver_cls()
    notify = notify_cls()
    store = store_cls(cast("Any", drv), notification_source=cast("Any", notify))
    assert isinstance(store, protocol_cls)

    await settle(mode, store.ensure_schema())
    assert any("CREATE TABLE vertebra_queue_jobs" in call[0] for call in drv.executed)

    entry = QueueEntry(
        job_id="ora-job-1",
        queue="critical",
        task_name="tasks.billing",
        payload=b'{"amount": 100}',
        headers={"x-correlation": "corr-1"},
    )
    assigned = await settle(mode, store.enqueue(entry))
    assert assigned == "ora-job-1"
    assert notify.published == [("critical", "wakeup:ora-job-1")]

    drv.select_rows = [
        {
            "JOB_ID": "ora-job-1",
            "QUEUE": "critical",
            "TASK_NAME": "tasks.billing",
            "PAYLOAD": b'{"amount": 100}',
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "STATUS": "ready",
            "LEASE_UNTIL_MS": 1000,
            "SCHEDULED_AT_MS": None,
            "HEADERS": '{"x-correlation": "corr-1"}',
        }
    ]
    claimed = await settle(mode, store.claim(["critical"], worker_id="ora-w1", lease_seconds=30.0))
    assert len(claimed) == 1
    assert claimed[0].job_id == "ora-job-1"
    assert claimed[0].headers == {"x-correlation": "corr-1"}
    assert any("FOR UPDATE SKIP LOCKED" in call[0] for call in drv.executed)

    assert await settle(mode, store.ack("ora-job-1", attempt=1)) is True
    assert await settle(mode, store.heartbeat(["ora-job-1"], worker_id="ora-w1", lease_seconds=15.0)) == 1

    drv.select_rows = [
        {
            "JOB_ID": "ora-job-1",
            "QUEUE": "critical",
            "TASK_NAME": "tasks.billing",
            "PAYLOAD": b'{"amount": 100}',
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "STATUS": "claimed",
            "LEASE_UNTIL_MS": 1000,
            "SCHEDULED_AT_MS": None,
            "HEADERS": "{}",
        }
    ]
    assert await settle(mode, store.nack("ora-job-1", attempt=1, error="network failure", retry_delay_s=10.0)) is True

    drv.select_rows = [
        {
            "JOB_ID": "ora-job-1",
            "QUEUE": "critical",
            "TASK_NAME": "tasks.billing",
            "PAYLOAD": b'{"amount": 100}',
            "ATTEMPT": 3,
            "MAX_ATTEMPTS": 3,
            "STATUS": "claimed",
            "LEASE_UNTIL_MS": 1000,
            "SCHEDULED_AT_MS": None,
            "HEADERS": "{}",
        }
    ]
    assert await settle(mode, store.nack("ora-job-1", attempt=3, error="fatal error")) is True

    assert await settle(mode, store.reserve_unique_key("ora-key-1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_unique_key("ora-key-1"))
    assert await settle(mode, store.acquire_lease("ora-lease-1", owner_id="ora-w1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_lease("ora-lease-1", owner_id="ora-w1"))


def test_bounded_maintenance_rechecks_eligibility_on_write() -> None:
    """A worker can change a candidate between the read-consistent subquery and the write."""
    driver = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(cast("Any", driver))
    store.promote_scheduled(now_ms=10, limit=1)
    store.expire_overdue(now_ms=20, limit=2)
    store.cleanup_terminal(before_ms=30, limit=3)
    expected = (
        ("status = 'ready'", "scheduled_at_ms <= :now_ms", {"now_ms": 10, "limit_val": 1}),
        ("status = 'ready'", "expires_at_ms <= :now_ms", {"now_ms": 20, "limit_val": 2}),
        (
            "status IN ('completed', 'cancelled', 'dead_letter', 'expired')",
            "COALESCE(completed_at_ms, updated_at_ms) < :before_ms",
            {"before_ms": 30, "limit_val": 3},
        ),
    )
    for (sql, params), (status, deadline, binds) in zip(driver.executed[:3], expected, strict=True):
        outer, _, candidates = sql.partition("job_id IN (SELECT")
        assert status in outer and deadline in outer
        assert status in candidates and deadline in candidates
        assert "FETCH FIRST :limit_val ROWS ONLY" in candidates
        assert params == binds


def test_sync_oracle_queue_store_extended_capabilities() -> None:
    """Verify SyncOracleQueueStore extended reservation, heartbeat, expiration, and cross-queue listing."""
    drv = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(cast("Any", drv), table_name="custom_ora_jobs")
    assert isinstance(store, SyncQueueStore)

    with pytest.raises(ValueError):
        SyncOracleQueueStore(cast("Any", drv), table_name="bad; DROP TABLE x")

    store.ensure_schema()
    ddl_sql = "\n".join(call[0] for call in drv.executed)
    assert "priority NUMBER(10)" in ddl_sql
    assert "expires_at_ms NUMBER(19)" in ddl_sql
    assert "completed_at_ms NUMBER(19)" in ddl_sql
    assert "heartbeat_at_ms NUMBER(19)" in ddl_sql
    assert "job_id VARCHAR2(64)" in ddl_sql
    assert "task_name VARCHAR2(256)" in ddl_sql
    assert "created_at_ms NUMBER(19)" in ddl_sql

    drv.executed.clear()
    drv.affected_rows = 1
    assert store.reserve_identity("idem-forever", job_id="job-1", task_name="tasks.send", ttl_seconds=None) is None
    merge_sql, merge_params = drv.executed[-1]
    assert "MERGE INTO vertebra_queue_unique_keys" in merge_sql
    assert merge_params["expires_at_ms"] is None
    assert "expires_at_ms IS NOT NULL" in merge_sql

    drv.affected_rows = 0
    drv.select_rows = [
        {
            "UNIQUE_KEY": "idem-forever",
            "JOB_ID": "job-1",
            "TASK_NAME": "tasks.send",
            "CREATED_AT_MS": 1700000000000,
        }
    ]
    existing = store.reserve_identity("idem-forever", job_id="job-2", task_name="tasks.send", ttl_seconds=60.0)
    assert existing == QueueReservation(
        key="idem-forever",
        job_id="job-1",
        task_name="tasks.send",
        created_at_ms=1700000000000,
    )
    fetched_res = store.get_reservation("idem-forever")
    assert fetched_res == existing

    drv.affected_rows = 1
    assert store.reset_identity("idem-forever", expected_job_id="job-1") is True
    reset_sql, reset_params = drv.executed[-1]
    assert "expected_job_id" in reset_params
    assert "job_id = :expected_job_id" in reset_sql

    drv.executed.clear()
    deleted_count = store.cleanup_terminal(before_ms=1700000005000, limit=25)
    assert deleted_count == 1
    cleanup_job_sql, cleanup_job_params = drv.executed[0]
    cleanup_key_sql, cleanup_key_params = drv.executed[1]
    assert "FETCH FIRST :limit_val ROWS ONLY" in cleanup_job_sql
    assert cleanup_job_params == {"before_ms": 1700000005000, "limit_val": 25}
    assert "expires_at_ms IS NOT NULL" in cleanup_key_sql
    assert cleanup_key_params == {"before_ms": 1700000005000}

    assert store.assign_worker("job-1", worker_id="worker-9", attempt=1) is True
    assert store.touch_heartbeats(["job-1", "job-2"], heartbeat_at_ms=1700000001000) == 1
    assert store.null_heartbeats(["job-1"]) == 1
    assert store.interrupt_task("job-1", error="operator abort") is True
    assert store.expire_overdue(now_ms=1700000009000, limit=10) == 1
    exp_sql, exp_params = drv.executed[-1]
    assert "status = 'expired'" in exp_sql
    assert exp_params == {"now_ms": 1700000009000, "limit_val": 10}

    drv.select_rows = [
        {
            "JOB_ID": "job-1",
            "QUEUE": "default",
            "TASK_NAME": "tasks.send",
            "PAYLOAD": b"{}",
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "LEASE_UNTIL_MS": 0,
            "SCHEDULED_AT_MS": None,
            "HEADERS": '{"key": "idem-1"}',
            "PRIORITY": 5,
            "EXPIRES_AT_MS": 1700000099000,
            "COMPLETED_AT_MS": None,
            "WORKER_ID": "worker-9",
            "HEARTBEAT_AT_MS": 1700000001000,
            "RESULT": b"ok",
            "ERROR": None,
        }
    ]
    by_key = store.get_entry_by_key("idem-1", queue="default")
    assert by_key is not None
    assert by_key.priority == 5
    assert by_key.worker_id == "worker-9"
    assert by_key.result == b"ok"

    drv.executed.clear()
    cross_entries = store.list_entries(queue=None, status="ready", limit=50)
    assert len(cross_entries) == 1
    list_sql, list_params = drv.executed[-1]
    assert "queue = :queue" not in list_sql
    assert "WHERE status = :status" in list_sql
    assert list_params == {"status": "ready", "limit_val": 50}


async def test_async_oracle_queue_store_extended_capabilities_and_dlq_replay() -> None:
    """Verify AsyncOracleQueueStore extended capabilities, cross-queue listing, and DLQ pop narrowing."""
    drv = FakeAsyncOracleDriver()
    store = AsyncOracleQueueStore(cast("Any", drv))
    assert isinstance(store, AsyncQueueStore)

    drv.affected_rows = 1
    assert await store.reserve_identity("async-idem", job_id="ajob-1", task_name="tasks.async") is None
    drv.affected_rows = 0
    drv.select_rows = [
        {
            "UNIQUE_KEY": "async-idem",
            "JOB_ID": "ajob-1",
            "TASK_NAME": "tasks.async",
            "CREATED_AT_MS": 1700000000100,
        }
    ]
    owner = await store.reserve_identity("async-idem", job_id="ajob-2", task_name="tasks.async", ttl_seconds=10.0)
    assert owner is not None
    assert owner.job_id == "ajob-1"
    assert await store.get_reservation("async-idem") == owner

    drv.affected_rows = 1
    assert await store.reset_identity("async-idem") is True
    assert await store.cleanup_terminal(before_ms=1700000010000) == 1
    assert await store.assign_worker("ajob-1", worker_id="w-async", attempt=2) is True
    assert await store.touch_heartbeats(["ajob-1"], heartbeat_at_ms=1700000002000) == 1
    assert await store.null_heartbeats(["ajob-1"]) == 1
    assert await store.interrupt_task("ajob-1") is True
    assert await store.expire_overdue(now_ms=1700000020000) == 1

    drv.select_rows = [
        {
            "JOB_ID": "ajob-1",
            "QUEUE": "batch",
            "TASK_NAME": "tasks.async",
            "PAYLOAD": b"{}",
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "LEASE_UNTIL_MS": 0,
            "SCHEDULED_AT_MS": None,
            "HEADERS": "{}",
            "PRIORITY": 2,
        }
    ]
    assert await store.get_entry_by_key("async-idem") is not None
    drv.executed.clear()
    listed = await store.list_entries(queue=None, status=None, limit=15)
    assert len(listed) == 1
    list_sql, list_params = drv.executed[-1]
    assert "WHERE" not in list_sql
    assert list_params == {"limit_val": 15}

    from vertebra.framework.queues.base import TaskEnvelope
    from vertebra.utils.serializers import encode_json_bytes

    backend = OracleQueueBackend(store=store)
    drv.select_rows = [
        {
            "JOB_ID": "dlq-1",
            "QUEUE": "io",
            "TASK_NAME": "tasks.fail",
            "PAYLOAD": encode_json_bytes(
                TaskEnvelope(task_id="dlq-1", task_name="tasks.fail", lane="io", attempt=3, max_retries=3)
            ),
            "ATTEMPT": 3,
            "MAX_ATTEMPTS": 3,
            "LEASE_UNTIL_MS": 0,
            "SCHEDULED_AT_MS": None,
            "HEADERS": "{}",
        }
    ]
    replayed = await backend.replay_dlq("dlq-1")
    assert replayed is not None
    assert replayed.task_name == "tasks.fail"
    assert replayed.attempt == 1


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
            "app_schema.idx_custom_jobs_claim",
            id="schema-qualified",
        ),
    ],
)
def test_oracle_queue_store_qualifies_companion_tables_and_indexes(
    table_name: str,
    expected_lease: str,
    expected_unique: str,
    expected_idx: str,
) -> None:
    """Verify Oracle queue stores place companion tables and index names under the job table schema."""
    drv = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(cast("Any", drv), table_name=table_name)
    assert store.table_name == table_name
    assert store.lease_table_name == expected_lease
    assert store.unique_keys_table_name == expected_unique

    store.ensure_schema()
    ddl_sql = "\n".join(call[0] for call in drv.executed)
    assert f"CREATE TABLE {table_name}" in ddl_sql
    assert f"CREATE TABLE {expected_lease}" in ddl_sql
    assert f"CREATE TABLE {expected_unique}" in ddl_sql
    assert f"CREATE INDEX {expected_idx} ON {table_name}" in ddl_sql


def test_oracle_queue_store_companion_table_overrides_and_three_part_name_rejection() -> None:
    """Verify explicit companion table names win over the derived schema and three-part names are rejected."""
    drv = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(
        cast("Any", drv),
        table_name="app_schema.custom_jobs",
        lease_table_name="ops.my_leases",
        unique_keys_table_name="ops.my_unique_keys",
    )
    assert store.lease_table_name == "ops.my_leases"
    assert store.unique_keys_table_name == "ops.my_unique_keys"

    with pytest.raises(ValueError):
        SyncOracleQueueStore(cast("Any", drv), table_name="a.b.c")


def test_sync_oracle_queue_store_fences_ack_nack_and_release_on_worker_id() -> None:
    """Verify SyncOracleQueueStore binds worker_id on ack, nack, and release, and release keeps the attempt."""
    drv = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(cast("Any", drv), table_name="billing.jobs")
    assert isinstance(store, SyncQueueReleaseCapable)

    assert store.ack("j1", attempt=2, worker_id="w-1") is True
    ack_sql, ack_params = drv.executed[-1]
    assert "AND worker_id = :worker_id" in ack_sql
    assert ack_params["worker_id"] == "w-1"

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
    assert store.nack("j1", attempt=2, error="stale", retry_delay_s=5.0, worker_id="w-other") is False
    assert "UPDATE" not in drv.executed[-1][0]

    assert store.nack("j1", attempt=2, error="boom", retry_delay_s=5.0, worker_id="w-1") is True
    nack_sql, nack_params = drv.executed[-1]
    assert "AND worker_id = :worker_id" in nack_sql
    assert nack_params["worker_id"] == "w-1"

    assert store.release("j1", attempt=2, worker_id="w-1", delay_seconds=3.0) is True
    release_sql, release_params = drv.executed[-1]
    assert "SET status = 'ready'" in release_sql
    assert "attempt = attempt + 1" not in release_sql
    assert "AND worker_id = :worker_id" in release_sql
    assert release_params["worker_id"] == "w-1"
    assert release_params["scheduled_at_ms"] is not None

    drv.affected_rows = 0
    assert store.release("j1", attempt=2, worker_id="w-other") is False


async def test_async_oracle_queue_store_release_fences_on_worker_id() -> None:
    """Verify AsyncOracleQueueStore.release binds worker_id and reports a fenced release as False."""
    drv = FakeAsyncOracleDriver()
    store = AsyncOracleQueueStore(cast("Any", drv), table_name="billing.jobs")
    assert isinstance(store, AsyncQueueReleaseCapable)

    assert await store.release("j2", attempt=1, worker_id="w-2") is True
    release_sql, release_params = drv.executed[-1]
    assert "AND worker_id = :worker_id" in release_sql
    assert release_params["worker_id"] == "w-2"

    drv.affected_rows = 0
    assert await store.release("j2", attempt=1, worker_id="w-other") is False


_EXTRA_COLUMN_ROW = {
    "JOB_ID": "ora-x1",
    "QUEUE": "exports",
    "TASK_NAME": "tasks.export",
    "PAYLOAD": b"{}",
    "ATTEMPT": 1,
    "MAX_ATTEMPTS": 3,
    "STATUS": "ready",
    "LEASE_UNTIL_MS": 0,
    "SCHEDULED_AT_MS": None,
    "HEADERS": "{}",
    "EXECUTION_ID": "exec-1",
    "TENANT_CODE": "acme",
}


def test_sync_oracle_queue_store_writes_and_returns_extra_columns() -> None:
    """Verify declared application columns are bound on enqueue and returned in QueueEntry.metadata on every read."""
    drv = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(
        cast("Any", drv),
        table_name="billing.jobs",
        extra_columns=(QueueExtraColumn("execution_id"), QueueExtraColumn("tenant_code", source="tenant")),
    )
    assert [column.key for column in store.extra_columns] == ["execution_id", "tenant"]

    store.ensure_schema()
    assert not any("execution_id" in call[0] for call in drv.executed)

    store.enqueue(
        QueueEntry(
            job_id="ora-x1",
            queue="exports",
            task_name="tasks.export",
            payload=b"{}",
            metadata={"execution_id": "exec-1", "tenant": "acme", "unmapped": "dropped"},
        )
    )
    insert_sql, insert_params = drv.executed[-1]
    assert insert_sql.startswith("INSERT INTO billing.jobs (job_id, ")
    assert "updated_at_ms, execution_id, tenant_code, cancel_requested) VALUES (" in insert_sql
    assert insert_sql.endswith(":updated_at_ms, :x0, :x1, 0)")
    assert insert_params["x0"] == "exec-1"
    assert insert_params["x1"] == "acme"
    assert "dropped" not in insert_params.values()

    store.enqueue(QueueEntry(job_id="ora-x2", queue="exports", task_name="tasks.export", payload=b"{}"))
    assert drv.executed[-1][1]["x0"] is None
    assert drv.executed[-1][1]["x1"] is None

    expected_metadata = {"execution_id": "exec-1", "tenant": "acme"}
    drv.select_rows = [dict(_EXTRA_COLUMN_ROW)]

    fetched = store.get_entry("ora-x1")
    assert fetched is not None
    assert fetched.metadata == expected_metadata
    assert "last_error, execution_id, tenant_code FROM billing.jobs" in drv.executed[-1][0]

    assert [entry.metadata for entry in store.list_entries("exports")] == [expected_metadata]
    assert "last_error, execution_id, tenant_code" in drv.executed[-1][0]

    by_key = store.get_entry_by_key("export-key")
    assert by_key is not None
    assert by_key.metadata == expected_metadata
    assert "j.last_error, j.execution_id, j.tenant_code" in drv.executed[-1][0]

    claimed = store.claim(["exports"], worker_id="ora-w1")
    assert [entry.metadata for entry in claimed] == [expected_metadata]
    assert any(
        "last_error, execution_id, tenant_code" in call[0] and "FOR UPDATE SKIP LOCKED" in call[0]
        for call in drv.executed
    )


@pytest.mark.parametrize(
    ("store_kwargs", "match"),
    [
        ({"extra_columns": (QueueExtraColumn("payload"),)}, "store-owned column"),
        ({"extra_columns": (QueueExtraColumn("PAYLOAD"),)}, "store-owned column"),
        (
            {"extra_columns": (QueueExtraColumn("exec_id"), QueueExtraColumn("EXEC_ID", source="other"))},
            "more than once",
        ),
        (
            {"extra_columns": (QueueExtraColumn("exec_id"), QueueExtraColumn("run_id", source="exec_id"))},
            "metadata key",
        ),
        ({"extra_columns": (QueueExtraColumn("exec_id", source="  "),)}, "empty source key"),
        ({"extra_columns": (QueueExtraColumn("exec_id; DROP TABLE x"),)}, "extra_columns"),
        ({"extra_columns": (QueueExtraColumn("app.exec_id"),)}, "extra_columns"),
        ({"cancel_request_column": "status"}, "collides"),
        ({"cancel_request_column": "flag; DROP TABLE x"}, "cancel_request_column"),
        (
            {"extra_columns": (QueueExtraColumn("cancel_flag"),), "cancel_request_column": "CANCEL_FLAG"},
            "collides",
        ),
    ],
)
def test_oracle_queue_store_rejects_invalid_column_declarations(store_kwargs: dict[str, Any], match: str) -> None:
    """Verify extra column and cancel-request column declarations are validated at construction."""
    with pytest.raises(ValueError, match=match):
        SyncOracleQueueStore(cast("Any", FakeSyncOracleDriver()), **store_kwargs)
    with pytest.raises(ValueError, match=match):
        AsyncOracleQueueStore(cast("Any", FakeAsyncOracleDriver()), **store_kwargs)


def test_sync_oracle_queue_store_cancel_request_flag_and_renew_claims() -> None:
    """Verify request_cancel flags a claimed job and renew_claims reports it with the lease renewal."""
    drv = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(cast("Any", drv), table_name="billing.jobs", cancel_request_column="cancel_requested")
    assert isinstance(store, SyncQueueCancelRequestCapable)
    assert store.cancel_request_column == "cancel_requested"

    store.ensure_schema()
    assert any(
        call[0] == "ALTER TABLE billing.jobs ADD (cancel_requested NUMBER(1) DEFAULT 0 NOT NULL)"
        for call in drv.executed
    )

    store.enqueue(QueueEntry(job_id="ora-c1", queue="exports", task_name="tasks.export", payload=b"{}"))
    insert_sql, insert_params = drv.executed[-1]
    assert "updated_at_ms, cancel_requested) VALUES (" in insert_sql
    assert insert_sql.endswith(":updated_at_ms, 0)")
    assert "cancel_requested" not in insert_params

    assert store.request_cancel("ora-c1") is True
    cancel_sql, cancel_params = drv.executed[-1]
    assert cancel_sql.startswith("UPDATE billing.jobs SET cancel_requested = 1, updated_at_ms = :now_ms")
    assert cancel_sql.endswith("WHERE job_id = :job_id AND status = 'claimed'")
    assert cancel_params["job_id"] == "ora-c1"

    drv.affected_rows = 0
    assert store.request_cancel("ora-not-claimed") is False

    statements_before = len(drv.executed)
    assert store.renew_claims([], worker_id="ora-w1", lease_seconds=30.0) == QueueHeartbeatResult()
    assert len(drv.executed) == statements_before

    drv.select_rows = [
        {"JOB_ID": "ora-c1", "CANCEL_REQUESTED": "1"},
        {"JOB_ID": "ora-c2", "CANCEL_REQUESTED": 0},
    ]
    renewal = store.renew_claims(["ora-c1", "ora-c2", "ora-c3"], worker_id="ora-w1", lease_seconds=30.0)
    assert renewal.touched_job_ids == {"ora-c1", "ora-c2"}
    assert renewal.missed_job_ids == {"ora-c3"}
    assert renewal.cancel_requested_job_ids == {"ora-c1"}
    renew_sql, renew_params = drv.executed[-1]
    assert renew_sql.startswith("UPDATE billing.jobs SET lease_until_ms = :lease_until_ms")
    assert "WHERE worker_id = :worker_id AND status = 'claimed' AND job_id IN (:j0, :j1, :j2)" in renew_sql
    assert renew_sql.endswith("RETURNING job_id, cancel_requested INTO :out_job_id, :out_cancel")
    assert renew_params["worker_id"] == "ora-w1"
    assert len(drv.executed) == statements_before + 1


def test_sync_oracle_queue_store_renew_claims_without_cancel_request_column() -> None:
    """Verify explicit cancel_request_column=None disables request_cancel while renew_claims reports renewed/missed."""
    drv = FakeSyncOracleDriver()
    store = SyncOracleQueueStore(cast("Any", drv), cancel_request_column=None)
    assert store.cancel_request_column is None

    store.ensure_schema()
    assert not any("cancel_requested" in call[0] for call in drv.executed)

    with pytest.raises(NotSupportedError, match="cancel_request_column"):
        store.request_cancel("ora-n1")

    drv.select_rows = [{"JOB_ID": "ora-n1"}]
    renewal = store.renew_claims(["ora-n1", "ora-n2"], worker_id="ora-w1", lease_seconds=15.0)
    assert renewal.touched_job_ids == {"ora-n1"}
    assert renewal.missed_job_ids == {"ora-n2"}
    assert renewal.cancel_requested_job_ids == frozenset()
    assert drv.executed[-1][0].endswith("RETURNING job_id INTO :out_job_id")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_queue_store_enables_cancel_requested_by_default_and_clears_flag(
    mode: Literal["sync", "async"],
) -> None:
    """Verify default Oracle queue stores enable cancel_requested, clear it on lifecycle writes, and allow custom names."""
    driver_cls: Any = {"sync": FakeSyncOracleDriver, "async": FakeAsyncOracleDriver}[mode]
    store_cls: Any = {"sync": SyncOracleQueueStore, "async": AsyncOracleQueueStore}[mode]
    protocol_cls = SyncQueueCancelRequestCapable if mode == "sync" else AsyncQueueCancelRequestCapable

    drv = driver_cls()
    store = store_cls(cast("Any", drv), table_name="billing.jobs")
    cancel_capable: object = store
    assert isinstance(cancel_capable, protocol_cls)
    assert store.cancel_request_column == "cancel_requested"

    await settle(mode, store.ensure_schema())
    ddl_sql = "\n".join(call[0] for call in drv.executed)
    assert "cancel_requested NUMBER(1) DEFAULT 0 NOT NULL" in ddl_sql
    assert "ALTER TABLE billing.jobs ADD (cancel_requested NUMBER(1) DEFAULT 0 NOT NULL)" in ddl_sql

    drv.select_rows = [
        {
            "JOB_ID": "ora-d1",
            "QUEUE": "exports",
            "TASK_NAME": "tasks.export",
            "PAYLOAD": b"{}",
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "STATUS": "ready",
            "LEASE_UNTIL_MS": 0,
            "WORKER_ID": "ora-w1",
        }
    ]
    await settle(mode, store.claim(["exports"], worker_id="ora-w1"))
    assert any("cancel_requested = 0" in sql for sql, _ in drv.executed if sql.startswith("UPDATE billing.jobs"))

    assert await settle(mode, store.ack("ora-d1", attempt=1, worker_id="ora-w1")) is True
    assert "cancel_requested = 0" in drv.executed[-1][0]

    assert await settle(mode, store.release("ora-d1", attempt=1, worker_id="ora-w1")) is True
    assert "cancel_requested = 0" in drv.executed[-1][0]

    assert (
        await settle(mode, store.nack("ora-d1", attempt=1, error="boom", retry_delay_s=2.0, worker_id="ora-w1")) is True
    )
    assert "cancel_requested = 0" in drv.executed[-1][0]

    assert await settle(mode, store.reap_stale()) == 1
    assert "cancel_requested = 0" in drv.executed[-1][0]

    custom_drv = driver_cls()
    custom_store = store_cls(cast("Any", custom_drv), table_name="billing.jobs", cancel_request_column="stop_flag")
    assert custom_store.cancel_request_column == "stop_flag"
    assert await settle(mode, custom_store.request_cancel("ora-d1")) is True
    assert custom_drv.executed[-1][0].startswith("UPDATE billing.jobs SET stop_flag = 1")


async def test_async_oracle_queue_store_extra_columns_and_cancel_request() -> None:
    """Verify AsyncOracleQueueStore binds extra columns, flags cancel requests, and reports them on renewal."""
    drv = FakeAsyncOracleDriver()
    store = AsyncOracleQueueStore(
        cast("Any", drv),
        table_name="billing.jobs",
        extra_columns=(QueueExtraColumn("execution_id"), QueueExtraColumn("tenant_code", source="tenant")),
        cancel_request_column="cancel_requested",
    )
    assert isinstance(store, AsyncQueueCancelRequestCapable)

    await store.enqueue(
        QueueEntry(
            job_id="ora-x1",
            queue="exports",
            task_name="tasks.export",
            payload=b"{}",
            metadata={"execution_id": "exec-1", "tenant": "acme"},
        )
    )
    insert_sql, insert_params = drv.executed[-1]
    assert insert_sql.endswith(":updated_at_ms, :x0, :x1, 0)")
    assert (insert_params["x0"], insert_params["x1"]) == ("exec-1", "acme")

    drv.select_rows = [dict(_EXTRA_COLUMN_ROW)]
    fetched = await store.get_entry("ora-x1")
    assert fetched is not None
    assert fetched.metadata == {"execution_id": "exec-1", "tenant": "acme"}
    claimed = await store.claim(["exports"], worker_id="ora-w1")
    assert claimed[0].metadata == {"execution_id": "exec-1", "tenant": "acme"}

    assert await store.request_cancel("ora-x1") is True
    assert drv.executed[-1][0].startswith("UPDATE billing.jobs SET cancel_requested = 1")

    drv.select_rows = [{"job_id": "ora-x1", "cancel_requested": 1}]
    renewal = await store.renew_claims(["ora-x1", "ora-x9"], worker_id="ora-w1", lease_seconds=30.0)
    assert renewal.touched_job_ids == {"ora-x1"}
    assert renewal.missed_job_ids == {"ora-x9"}
    assert renewal.cancel_requested_job_ids == {"ora-x1"}
    assert drv.executed[-1][0].endswith("RETURNING job_id, cancel_requested INTO :out_job_id, :out_cancel")

    assert await store.renew_claims([], worker_id="ora-w1", lease_seconds=30.0) == QueueHeartbeatResult()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_queue_store_persists_and_decodes_metadata(mode: Literal["sync", "async"]) -> None:
    """Verify Oracle queue stores persist metadata CLOB, default NULL to {}, and overlay extra columns."""
    driver_cls: Any = {"sync": FakeSyncOracleDriver, "async": FakeAsyncOracleDriver}[mode]
    store_cls: Any = {"sync": SyncOracleQueueStore, "async": AsyncOracleQueueStore}[mode]

    drv = driver_cls()
    store = store_cls(
        cast("Any", drv),
        table_name="billing.jobs",
        extra_columns=(QueueExtraColumn("execution_id"), QueueExtraColumn("tenant_code", source="tenant")),
    )
    await settle(mode, store.ensure_schema())
    assert any("metadata CLOB" in call[0] for call in drv.executed)
    assert any(call[0] == "ALTER TABLE billing.jobs ADD (metadata CLOB)" for call in drv.executed)

    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="ora-meta-1",
                queue="exports",
                task_name="tasks.export",
                payload=b"{}",
                metadata={"execution_id": "exec-1", "tenant": "acme", "trace": {"id": 42}},
            )
        ),
    )
    _, insert_params = drv.executed[-1]
    assert insert_params["metadata"] == '{"execution_id":"exec-1","tenant":"acme","trace":{"id":42}}'
    assert insert_params["x0"] == "exec-1"
    assert insert_params["x1"] == "acme"

    await settle(
        mode,
        store.enqueue(QueueEntry(job_id="ora-meta-2", queue="exports", task_name="tasks.export", payload=b"{}")),
    )
    assert drv.executed[-1][1]["metadata"] is None

    drv.select_rows = [
        {
            "JOB_ID": "ora-meta-1",
            "QUEUE": "exports",
            "TASK_NAME": "tasks.export",
            "PAYLOAD": b"{}",
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "STATUS": "ready",
            "LEASE_UNTIL_MS": 0,
            "HEADERS": None,
            "METADATA": '{"execution_id":"stale","trace":{"id":42},"flags":["a","b"]}',
            "EXECUTION_ID": "exec-override",
            "TENANT_CODE": "acme",
        }
    ]
    fetched = await settle(mode, store.get_entry("ora-meta-1"))
    assert fetched is not None
    assert fetched.metadata == {
        "execution_id": "exec-override",
        "tenant": "acme",
        "trace": {"id": 42},
        "flags": ["a", "b"],
    }

    plain_store = store_cls(cast("Any", drv), table_name="billing.jobs")
    drv.select_rows = [
        {
            "JOB_ID": "ora-meta-2",
            "QUEUE": "exports",
            "TASK_NAME": "tasks.export",
            "PAYLOAD": b"{}",
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "STATUS": "ready",
            "LEASE_UNTIL_MS": 0,
            "HEADERS": None,
            "METADATA": None,
        }
    ]
    null_entry = await settle(mode, plain_store.get_entry("ora-meta-2"))
    assert null_entry is not None
    assert null_entry.metadata == {}


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_queue_store_sorted_heartbeat_updates_heartbeat_at_ms(
    mode: Literal["sync", "async"],
) -> None:
    """Verify Oracle queue store sorts bulk heartbeat IDs and updates heartbeat_at_ms in heartbeat and renew_claims."""
    if mode == "sync":
        drv: Any = FakeSyncOracleDriver()
        store: Any = SyncOracleQueueStore(drv, table_name="billing.jobs")
    else:
        drv = FakeAsyncOracleDriver()
        store = AsyncOracleQueueStore(drv, table_name="billing.jobs")

    await settle(mode, store.heartbeat(["ora-z", "ora-a", "ora-m"], worker_id="w-1", lease_seconds=30.0))
    hb_sql, hb_params = drv.executed[-1]
    assert "heartbeat_at_ms = :now_ms" in hb_sql
    assert [hb_params["j0"], hb_params["j1"], hb_params["j2"]] == ["ora-a", "ora-m", "ora-z"]

    drv.select_rows = [{"JOB_ID": "ora-a", "CANCEL_REQUESTED": 0}]
    renewal = await settle(mode, store.renew_claims(["ora-z", "ora-a"], worker_id="w-1", lease_seconds=30.0))
    renew_sql, renew_params = drv.executed[-1]
    assert "heartbeat_at_ms = :now_ms" in renew_sql
    assert [renew_params["j0"], renew_params["j1"]] == ["ora-a", "ora-z"]
    assert renewal.touched_job_ids == frozenset({"ora-a"})
    assert renewal.missed_job_ids == frozenset({"ora-z"})


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_queue_store_replace_payload_statistics_and_reap_stale(
    mode: Literal["sync", "async"],
) -> None:
    """Verify Oracle replace_payload uses DBMS_LOB.COMPARE, get_statistics normalizes uppercase rows, and reap_stale sets error and completed_at_ms."""
    driver_cls: Any = {"sync": FakeSyncOracleDriver, "async": FakeAsyncOracleDriver}[mode]
    store_cls: Any = {"sync": SyncOracleQueueStore, "async": AsyncOracleQueueStore}[mode]
    payload_proto: Any = {"sync": SyncQueuePayloadCapable, "async": AsyncQueuePayloadCapable}[mode]

    drv = driver_cls()
    store = store_cls(cast("Any", drv), table_name="billing.jobs")
    assert isinstance(store, payload_proto)

    assert await settle(mode, store.replace_payload("ora-1", attempt=2, expected=b"old", payload=b"new")) is True
    rp_sql, rp_params = drv.executed[-1]
    assert "DBMS_LOB.COMPARE(payload, :expected) = 0" in rp_sql
    assert "status IN ('ready', 'claimed')" in rp_sql
    assert rp_params["job_id"] == "ora-1"
    assert rp_params["attempt"] == 2
    assert rp_params["expected"] == b"old"
    assert rp_params["payload"] == b"new"

    await settle(mode, store.reap_stale())
    reap_sql, _ = drv.executed[-1]
    assert "error = CASE" in reap_sql
    assert "completed_at_ms = CASE WHEN attempt >= max_attempts THEN :now_ms ELSE completed_at_ms END" in reap_sql

    drv.select_rows = [
        {"STATUS": "ready", "CNT": 5, "SCHEDULED_CNT": 2},
        {"STATUS": "claimed", "CNT": 1, "SCHEDULED_CNT": 0},
        {"STATUS": "dead_letter", "CNT": 3, "SCHEDULED_CNT": 0},
    ]
    stats = await settle(mode, store.get_statistics("critical"))
    assert stats == {
        "ready": 3,
        "scheduled": 2,
        "claimed": 1,
        "completed": 0,
        "dead_letter": 3,
        "cancelled": 0,
        "expired": 0,
        "dlq": 3,
        "total": 9,
    }
