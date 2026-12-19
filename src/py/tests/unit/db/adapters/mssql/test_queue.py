"""Unit tests for SQL Server (MSSQL) sync and async queue stores."""

import re
from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import pytest

from tests.unit.db._doubles import settle
from vertebra.db.adapters.mssql import AsyncMSSQLQueueStore, SyncMSSQLQueueStore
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

_AT_PARAM_RE = re.compile(r"(?<!@)@([a-zA-Z_][a-zA-Z0-9_]*)")


class _FakeSyncMSSQLDriver:
    """Synchronous recording MSSQL driver for queue store unit tests."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.affected_rows: int = 1
        self.closed: bool = False

    def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int:
        self.executed.append((sql, parameters))
        return self.affected_rows

    def select(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append((sql, parameters))
        return list(self.select_rows)

    def select_one_or_none(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> dict[str, Any] | None:
        self.executed.append((sql, parameters))
        return self.select_rows[0] if self.select_rows else None

    def close(self) -> None:
        self.closed = True


class _FakeAsyncMSSQLDriver:
    """Asynchronous recording MSSQL driver for queue store unit tests."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.affected_rows: int = 1
        self.closed: bool = False

    async def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int:
        self.executed.append((sql, parameters))
        return self.affected_rows

    async def select(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        self.executed.append((sql, parameters))
        return list(self.select_rows)

    async def select_one_or_none(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> dict[str, Any] | None:
        self.executed.append((sql, parameters))
        return self.select_rows[0] if self.select_rows else None

    async def close(self) -> None:
        self.closed = True


class _FakeSyncNotifySource:
    """Synchronous recording notification source for queue wakeup assertions."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    def publish(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


class _FakeAsyncNotifySource:
    """Asynchronous recording notification source for queue wakeup assertions."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    async def publish(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


_DRIVER_FAKES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _FakeSyncMSSQLDriver,
    "async": _FakeAsyncMSSQLDriver,
}

_NOTIFY_FAKES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _FakeSyncNotifySource,
    "async": _FakeAsyncNotifySource,
}

_STORE_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncMSSQLQueueStore,
    "async": AsyncMSSQLQueueStore,
}

_STORE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueStore,
    "async": AsyncQueueStore,
}

_RELEASE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueReleaseCapable,
    "async": AsyncQueueReleaseCapable,
}

_CANCEL_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueCancelRequestCapable,
    "async": AsyncQueueCancelRequestCapable,
}


def _assert_tsql_binds_complete(sql: str, params: Any) -> None:
    """Verify every @name bind placeholder in sql is supplied in params and no LIMIT/RETURNING leaks exist."""
    assert " LIMIT " not in sql.upper()
    assert " RETURNING " not in sql.upper()
    if params is None:
        assert not _AT_PARAM_RE.findall(sql)
        return
    assert isinstance(params, dict)
    placeholders = set(_AT_PARAM_RE.findall(sql))
    assert placeholders.issubset(params.keys()), f"Missing binds: {placeholders - params.keys()}"


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_queue_store_ddl_and_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL queue store protocols, idempotent T-SQL DDL, UPDLOCK/READPAST/ROWLOCK claims, and lifecycle."""
    drv = _DRIVER_FAKES[mode]()
    notify = _NOTIFY_FAKES[mode]()
    store = _STORE_CLASSES[mode](
        cast("Any", drv),
        notification_source=cast("Any", notify),
        table_name="billing.jobs",
    )
    assert isinstance(store, _STORE_PROTOCOLS[mode])
    assert isinstance(store, _RELEASE_PROTOCOLS[mode])
    assert isinstance(store, _CANCEL_PROTOCOLS[mode])
    assert store.table_name == "billing.jobs"
    assert store.lease_table_name == "billing.vertebra_queue_leases"
    assert store.unique_keys_table_name == "billing.vertebra_queue_unique_keys"

    with pytest.raises(ValueError):
        _STORE_CLASSES[mode](cast("Any", drv), table_name="bad; DROP TABLE x")

    await settle(mode, store.ensure_schema())
    ddl_sql = "\n".join(call[0] for call in drv.executed)
    assert "IF OBJECT_ID(N'billing.jobs', N'U') IS NULL" in ddl_sql
    assert "metadata NVARCHAR(MAX) NULL" in ddl_sql
    assert "cancel_requested BIT NOT NULL DEFAULT 0" in ddl_sql
    assert "payload VARBINARY(MAX) NOT NULL" in ddl_sql
    assert "result VARBINARY(MAX) NULL" in ddl_sql
    assert "IF OBJECT_ID(N'billing.vertebra_queue_leases', N'U') IS NULL" in ddl_sql
    assert "IF OBJECT_ID(N'billing.vertebra_queue_unique_keys', N'U') IS NULL" in ddl_sql
    assert "CREATE INDEX idx_jobs_claim ON billing.jobs" in ddl_sql
    assert "CREATE INDEX billing.idx_jobs_claim" not in ddl_sql

    drv.executed.clear()
    entry = QueueEntry(
        job_id="mssql-job-1",
        queue="critical",
        task_name="tasks.billing",
        payload=b'{"amount": 100}',
        headers={"x-correlation": "corr-1"},
        metadata={"tenant": "acme", "attempt_budget": 3},
    )
    assigned = await settle(mode, store.enqueue(entry))
    assert assigned == "mssql-job-1"
    assert notify.published == [("vtb:queue:critical", "wakeup:mssql-job-1")]
    enqueue_sql, enqueue_params = drv.executed[-1]
    assert "CAST(@payload AS VARBINARY(MAX))" in enqueue_sql
    assert "CAST(@result AS VARBINARY(MAX))" in enqueue_sql
    _assert_tsql_binds_complete(enqueue_sql, enqueue_params)
    assert enqueue_params["metadata"] == '{"tenant":"acme","attempt_budget":3}'

    drv.select_rows = [
        {
            "job_id": "mssql-job-1",
            "queue": "critical",
            "task_name": "tasks.billing",
            "payload": b'{"amount": 100}',
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": '{"x-correlation": "corr-1"}',
            "metadata": '{"tenant":"acme","attempt_budget":3}',
        }
    ]
    assert await settle(mode, store.claim([], worker_id="mssql-w1")) == []
    claimed = await settle(mode, store.claim(["critical", "default"], worker_id="mssql-w1", lease_seconds=30.0))
    assert len(claimed) == 1
    assert claimed[0].job_id == "mssql-job-1"
    assert claimed[0].headers == {"x-correlation": "corr-1"}
    assert claimed[0].metadata == {"tenant": "acme", "attempt_budget": 3}
    claim_sql, claim_params = drv.executed[-1]
    assert "SELECT TOP (@limit_val) job_id" in claim_sql
    assert "WITH (UPDLOCK, READPAST, ROWLOCK)" in claim_sql
    assert "OUTPUT INSERTED.job_id" in claim_sql
    assert "cancel_requested = 0" in claim_sql
    _assert_tsql_binds_complete(claim_sql, claim_params)
    assert claim_params["limit_val"] == 1
    assert claim_params["q0"] == "critical"
    assert claim_params["q1"] == "default"

    specific = await settle(
        mode, store.claim_job("mssql-job-1", worker_id="mssql-w1", lease_seconds=20.0, expected_attempt=1)
    )
    assert specific is not None
    assert specific.job_id == "mssql-job-1"
    claim_job_sql, claim_job_params = drv.executed[-1]
    assert "WITH (UPDLOCK, READPAST, ROWLOCK)" in claim_job_sql
    assert "OUTPUT INSERTED.job_id" in claim_job_sql
    assert "@expected_attempt" in claim_job_sql
    _assert_tsql_binds_complete(claim_job_sql, claim_job_params)

    assert await settle(mode, store.ack("mssql-job-1", attempt=1, worker_id="mssql-w1")) is True
    ack_sql, ack_params = drv.executed[-1]
    assert "cancel_requested = 0" in ack_sql
    _assert_tsql_binds_complete(ack_sql, ack_params)

    assert await settle(mode, store.release("mssql-job-1", attempt=1, worker_id="mssql-w1", delay_seconds=5.0)) is True
    rel_sql, rel_params = drv.executed[-1]
    assert "status = 'ready'" in rel_sql
    assert "cancel_requested = 0" in rel_sql
    _assert_tsql_binds_complete(rel_sql, rel_params)

    assert await settle(mode, store.heartbeat(["mssql-job-1"], worker_id="mssql-w1", lease_seconds=15.0)) == 1
    hb_sql, hb_params = drv.executed[-1]
    _assert_tsql_binds_complete(hb_sql, hb_params)

    drv.select_rows = [
        {
            "job_id": "mssql-job-1",
            "queue": "critical",
            "task_name": "tasks.billing",
            "payload": b'{"amount": 100}',
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": "{}",
            "metadata": None,
        }
    ]
    assert await settle(mode, store.nack("mssql-job-1", attempt=1, error="transient", retry_delay_s=10.0)) is True
    nack_retry_sql, nack_retry_params = drv.executed[-1]
    assert "attempt = attempt + 1" in nack_retry_sql
    assert "cancel_requested = 0" in nack_retry_sql
    _assert_tsql_binds_complete(nack_retry_sql, nack_retry_params)

    drv.select_rows = [
        {
            "job_id": "mssql-job-1",
            "queue": "critical",
            "task_name": "tasks.billing",
            "payload": b'{"amount": 100}',
            "attempt": 3,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": "{}",
            "metadata": None,
        }
    ]
    assert await settle(mode, store.nack("mssql-job-1", attempt=3, error="fatal")) is True
    nack_dlq_sql, nack_dlq_params = drv.executed[-1]
    assert "status = 'dead_letter'" in nack_dlq_sql
    _assert_tsql_binds_complete(nack_dlq_sql, nack_dlq_params)

    popped = await settle(mode, store.pop_dead_letter("mssql-job-1"))
    assert popped is not None
    assert popped.job_id == "mssql-job-1"
    pop_sql, pop_params = drv.executed[-1]
    assert "DELETE FROM billing.jobs OUTPUT DELETED.job_id" in pop_sql
    _assert_tsql_binds_complete(pop_sql, pop_params)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_queue_store_merge_leases_and_reservations(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL MERGE statements for leases and identity reservations terminate with semicolons."""
    drv = _DRIVER_FAKES[mode]()
    store = _STORE_CLASSES[mode](cast("Any", drv))

    drv.affected_rows = 1
    assert await settle(mode, store.acquire_lease("cron-slot", owner_id="worker-a", ttl_seconds=30.0)) is True
    lease_sql, lease_params = drv.executed[-1]
    assert "MERGE INTO vertebra_queue_leases WITH (HOLDLOCK)" in lease_sql
    assert "WHEN MATCHED AND (l.expires_at_ms <= @now_ms OR l.owner_id = src.owner_id) THEN" in lease_sql
    assert lease_sql.strip().endswith(";")
    _assert_tsql_binds_complete(lease_sql, lease_params)

    assert await settle(mode, store.release_lease("cron-slot", owner_id="worker-a")) is True
    _assert_tsql_binds_complete(*drv.executed[-1])

    assert await settle(mode, store.reserve_unique_key("idem-key-1", ttl_seconds=60.0)) is True
    uniq_sql, uniq_params = drv.executed[-1]
    assert "MERGE INTO vertebra_queue_unique_keys WITH (HOLDLOCK)" in uniq_sql
    assert "WHEN MATCHED AND (u.expires_at_ms IS NOT NULL AND u.expires_at_ms <= @now_ms) THEN" in uniq_sql
    assert uniq_sql.strip().endswith(";")
    _assert_tsql_binds_complete(uniq_sql, uniq_params)

    assert await settle(mode, store.release_unique_key("idem-key-1")) is True

    res = await settle(
        mode, store.reserve_identity("idem-forever", job_id="job-1", task_name="tasks.send", ttl_seconds=None)
    )
    assert res is None
    id_sql, id_params = drv.executed[-1]
    assert "MERGE INTO vertebra_queue_unique_keys WITH (HOLDLOCK)" in id_sql
    assert "CAST(@expires_at_ms AS BIGINT)" in id_sql
    assert id_sql.strip().endswith(";")
    assert id_params["expires_at_ms"] is None
    _assert_tsql_binds_complete(id_sql, id_params)

    drv.affected_rows = 0
    drv.select_rows = [
        {
            "unique_key": "idem-forever",
            "job_id": "job-1",
            "task_name": "tasks.send",
            "created_at_ms": 1700000000000,
        }
    ]
    existing = await settle(
        mode, store.reserve_identity("idem-forever", job_id="job-2", task_name="tasks.send", ttl_seconds=60.0)
    )
    assert existing == QueueReservation(
        key="idem-forever",
        job_id="job-1",
        task_name="tasks.send",
        created_at_ms=1700000000000,
    )
    drv.affected_rows = 1
    assert await settle(mode, store.reset_identity("idem-forever", expected_job_id="job-1")) is True
    _assert_tsql_binds_complete(*drv.executed[-1])


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_queue_store_top_queries_and_metadata_decode(mode: Literal["sync", "async"]) -> None:
    """Verify T-SQL TOP (@limit_val) overrides on list/maintenance queries and JSON metadata decoding."""
    drv = _DRIVER_FAKES[mode]()
    store = _STORE_CLASSES[mode](cast("Any", drv))

    await settle(mode, store.promote_scheduled(now_ms=10, limit=5))
    promote_sql, promote_params = drv.executed[-1]
    assert "SELECT TOP (@limit_val) job_id" in promote_sql
    assert promote_params == {"now_ms": 10, "limit_val": 5}
    _assert_tsql_binds_complete(promote_sql, promote_params)

    await settle(mode, store.expire_overdue(now_ms=20, limit=7))
    expire_sql, expire_params = drv.executed[-1]
    assert "SELECT TOP (@limit_val) job_id" in expire_sql
    assert expire_params == {"now_ms": 20, "limit_val": 7}
    _assert_tsql_binds_complete(expire_sql, expire_params)

    await settle(mode, store.cleanup_terminal(before_ms=30, limit=9))
    cleanup_sql, cleanup_params = drv.executed[-2]
    assert "SELECT TOP (@limit_val) job_id" in cleanup_sql
    assert cleanup_params == {"before_ms": 30, "limit_val": 9}
    _assert_tsql_binds_complete(cleanup_sql, cleanup_params)

    drv.select_rows = [
        {
            "job_id": "mssql-m1",
            "queue": "default",
            "task_name": "tasks.meta",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 0,
            "scheduled_at_ms": None,
            "headers": None,
            "metadata": '{"trace":{"id":42},"flags":["a","b"]}',
        }
    ]
    entries = await settle(mode, store.list_entries("default", status="ready", limit=25))
    list_sql, list_params = drv.executed[-1]
    assert list_sql.startswith("SELECT TOP (@limit_val) ")
    assert list_params == {"limit_val": 25, "queue": "default", "status": "ready"}
    _assert_tsql_binds_complete(list_sql, list_params)
    assert entries[0].metadata == {"trace": {"id": 42}, "flags": ["a", "b"]}

    by_key = await settle(mode, store.get_entry_by_key("idem-1", queue="default"))
    key_sql, key_params = drv.executed[-1]
    assert "SELECT TOP (1) " in key_sql
    assert "JSON_VALUE(j.headers, '$.idempotency_key') = @key" in key_sql
    _assert_tsql_binds_complete(key_sql, key_params)
    assert by_key is not None
    assert by_key.job_id == "mssql-m1"

    drv.select_rows = [
        {
            "job_id": "mssql-m2",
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
    empty_entry = await settle(mode, store.get_entry("mssql-m2"))
    assert empty_entry is not None
    assert empty_entry.metadata == {}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_queue_store_request_cancel_and_renew_claims(mode: Literal["sync", "async"]) -> None:
    """Verify request_cancel sets cancel_requested=1 and renew_claims uses OUTPUT INSERTED."""
    drv = _DRIVER_FAKES[mode]()
    store = _STORE_CLASSES[mode](cast("Any", drv), table_name="billing.jobs")

    drv.affected_rows = 1
    assert await settle(mode, store.request_cancel("mssql-c1")) is True
    cancel_sql, cancel_params = drv.executed[-1]
    assert cancel_sql == (
        "UPDATE billing.jobs SET cancel_requested = 1, updated_at_ms = @now_ms "
        "WHERE job_id = @job_id AND status = 'claimed'"
    )
    assert cancel_params["job_id"] == "mssql-c1"
    _assert_tsql_binds_complete(cancel_sql, cancel_params)

    drv.affected_rows = 0
    assert await settle(mode, store.request_cancel("mssql-missing")) is False

    executed_before = len(drv.executed)
    assert await settle(mode, store.renew_claims([], worker_id="w-1", lease_seconds=30.0)) == QueueHeartbeatResult()
    assert len(drv.executed) == executed_before

    drv.select_rows = [
        {"job_id": "mssql-c1", "cancel_requested": True},
        {"job_id": "mssql-c2", "cancel_requested": 0},
    ]
    renewal = await settle(
        mode, store.renew_claims(["mssql-c1", "mssql-c2", "mssql-c3"], worker_id="w-1", lease_seconds=30.0)
    )
    assert renewal == QueueHeartbeatResult(
        touched_job_ids=frozenset({"mssql-c1", "mssql-c2"}),
        missed_job_ids=frozenset({"mssql-c3"}),
        cancel_requested_job_ids=frozenset({"mssql-c1"}),
    )
    renew_sql, renew_params = drv.executed[-1]
    assert "OUTPUT INSERTED.job_id, INSERTED.cancel_requested" in renew_sql
    assert "WHERE job_id IN (@j0, @j1, @j2) AND worker_id = @worker_id AND status = 'claimed'" in renew_sql
    assert renew_params["j0"] == "mssql-c1"
    assert renew_params["j1"] == "mssql-c2"
    assert renew_params["j2"] == "mssql-c3"
    assert renew_params["worker_id"] == "w-1"
    _assert_tsql_binds_complete(renew_sql, renew_params)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_queue_store_cancel_task_and_reserve_identity_race_exhaustion(
    mode: Literal["sync", "async"],
) -> None:
    """Verify cancel_task SQL respects include_running and reserve_identity raises if delete-race persists."""
    drv = _DRIVER_FAKES[mode]()
    store = _STORE_CLASSES[mode](cast("Any", drv))

    drv.affected_rows = 1
    assert await settle(mode, store.cancel_task("m-1", include_running=False)) is True
    sql_no_run, _ = drv.executed[-1]
    assert "AND status = 'ready'" in sql_no_run

    assert await settle(mode, store.cancel_task("m-1", include_running=True)) is True
    sql_with_run, _ = drv.executed[-1]
    assert "AND status IN ('ready', 'claimed')" in sql_with_run

    drv.affected_rows = 0
    drv.select_rows = []
    with pytest.raises(RuntimeError, match="Failed to resolve identity reservation"):
        await settle(mode, store.reserve_identity("race-k", job_id="j-1", task_name="t.run", ttl_seconds=60.0))
