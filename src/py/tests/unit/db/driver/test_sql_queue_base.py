"""Exercise shared SQL queue behavior through real bound statements and recording drivers."""

import sqlite3
from collections.abc import Mapping
from contextlib import closing
from typing import Any, Literal
from unittest.mock import AsyncMock, Mock

import pytest

from tests.unit.db._doubles import settle
from vertebra.db.driver._queue_rows import normalize_job_ids, resolve_companion_table, row_to_queue_entry
from vertebra.db.driver._sql_queue import (
    BaseAsyncSqlQueueStore,
    BaseSyncSqlQueueStore,
    SqlQueueDialect,
    _BaseSqlQueueStore,
)
from vertebra.db.driver.capabilities import QueueEntry, QueueExtraColumn


def test_dialect_binds_and_limits() -> None:
    postgres = SqlQueueDialect("postgres", "dollar", list_predicate="any", supports_returning=True)
    assert postgres.supports_returning
    sql, pairs = postgres.in_clause("queue", ["a", "b"], start_index=2, name_prefix="q")
    assert sql == "queue = ANY($2)"
    assert postgres.bind(pairs) == (["a", "b"],)
    assert postgres.limit_clause(4, next_index=3) == ("LIMIT $3", [("limit_val", 4)])
    assert postgres.statement("SET a=:second, b=:second WHERE c=:first", first=1, second=2) == (
        "SET a=$2, b=$2 WHERE c=$1",
        (1, 2),
    )
    oracle = SqlQueueDialect("oracle", "colon", named_params=True, limit_style="fetch_next")
    sql, pairs = oracle.in_clause("queue", ["a", "b"], start_index=2, name_prefix="q")
    assert sql == "queue IN (:q0, :q1)"
    assert oracle.bind(pairs) == {"q0": "a", "q1": "b"}
    assert oracle.limit_clause(4, next_index=3) == ("FETCH FIRST :limit_val ROWS ONLY", [("limit_val", 4)])


def test_companions_and_row_mapping() -> None:
    assert resolve_companion_table(None, "lease", "app", "locks") == "app.locks"
    assert resolve_companion_table("other.locks", "lease", "app", "unused") == "other.locks"
    assert resolve_companion_table("locks", "lease", "app", "unused") == "locks"
    with pytest.raises(ValueError, match="lease"):
        resolve_companion_table("a.b.c", "lease", None, "unused")
    assert normalize_job_ids(["b", "", "a", "b"]) == ["b", "a"]
    assert normalize_job_ids("one") == ["one"]
    entry = row_to_queue_entry(
        {
            "TASK_ID": "j",
            "QUEUE": "io",
            "TASK_NAME": "task",
            "PAYLOAD": memoryview(b"abc"),
            "ATTEMPT": 2,
            "MAX_RETRIES": 4,
            "HEADERS": '{"key":1}',
            "LAST_ERROR": "err",
            "TENANT": "tenant",
        },
        id_column="task_id",
        max_attempts_column="max_retries",
        extra_columns=[QueueExtraColumn(name="tenant", source="account")],
    )
    assert entry == QueueEntry(
        job_id="j",
        queue="io",
        task_name="task",
        payload=b"abc",
        attempt=2,
        max_attempts=4,
        headers={"key": "1"},
        error="err",
        metadata={"account": "tenant"},
    )


class _TestStore(_BaseSqlQueueStore):
    __slots__ = ()

    def __init__(self, driver: Any) -> None:
        self._init_sql_store(driver, "main.jobs", lease_table_name="locks")

    @property
    def dialect(self) -> str:
        return "application"

    @staticmethod
    def _now_ms() -> int:
        return 1000

    def _select_entry_columns(self) -> str:
        return super()._select_entry_columns() + ", tenant"

    def _decode_entry(self, row: Mapping[str, Any]) -> QueueEntry:
        return row_to_queue_entry(row, extra_columns=[QueueExtraColumn(name="tenant")])


class _SyncStore(_TestStore, BaseSyncSqlQueueStore):
    __slots__ = ()


class _AsyncStore(_TestStore, BaseAsyncSqlQueueStore):
    __slots__ = ()


_SCHEMA = """
CREATE TABLE jobs (
  job_id TEXT PRIMARY KEY, queue TEXT DEFAULT 'io', task_name TEXT DEFAULT 'task', payload BLOB,
  status TEXT DEFAULT 'claimed', worker_id TEXT DEFAULT 'worker', attempt INT DEFAULT 1,
  max_attempts INT DEFAULT 2, priority INT, lease_until_ms INT, scheduled_at_ms INT, heartbeat_at_ms INT,
  expires_at_ms INT, completed_at_ms INT, created_at_ms INT, updated_at_ms INT,
  headers TEXT, result BLOB, error TEXT, last_error TEXT, tenant TEXT DEFAULT 'acme'
);
CREATE TABLE vertebra_queue_unique_keys (unique_key TEXT, job_id TEXT, task_name TEXT, created_at_ms INT, expires_at_ms INT);
CREATE TABLE locks (lease_name TEXT, holder_id TEXT);
INSERT INTO jobs (job_id) VALUES ('a'), ('b'), ('c'), ('d'), ('e'), ('f');
UPDATE jobs SET expires_at_ms=2000 WHERE job_id='f';
INSERT INTO vertebra_queue_unique_keys VALUES ('keep','a','task',1,NULL), ('expire','b','task',2,1500);
INSERT INTO locks VALUES ('cron','worker');
"""


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("style", ["qmark", "at", "colon"])
async def test_shared_queue_operations(
    mode: Literal["sync", "async"], style: Literal["qmark", "at", "colon"], monkeypatch: pytest.MonkeyPatch
) -> None:
    dialect = SqlQueueDialect(
        "test",
        style,
        named_params=style != "qmark",
        lease_key_column="lease_name",
        lease_owner_column="holder_id",
        has_dlq_table=True,
    )
    assert dialect.has_dlq_table
    store_type: type[Any] = _SyncStore if mode == "sync" else _AsyncStore
    monkeypatch.setattr(store_type, "_sql_dialect", dialect, raising=False)
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.executescript(_SCHEMA)
        driver = Mock() if mode == "sync" else AsyncMock()
        driver.execute.side_effect = lambda sql, params: db.execute(sql, params).rowcount
        driver.select.side_effect = lambda sql, params: [dict(row) for row in db.execute(sql, params)]
        driver.select_one_or_none.side_effect = lambda sql, params: next(
            (dict(row) for row in db.execute(sql, params)), None
        )
        store = store_type(driver)
        assert store.dialect == "application"
        assert store.table_name == "main.jobs"
        assert store.unique_keys_table_name == "main.vertebra_queue_unique_keys"
        assert store.lease_table_name == "locks"

        assert await settle(mode, store.heartbeat([], worker_id="worker", lease_seconds=1)) == 0
        assert await settle(mode, store.touch_heartbeats([""], heartbeat_at_ms=2)) == 0
        assert await settle(mode, store.null_heartbeats([])) == 0
        assert await settle(mode, store.next_due_delay([])) is None
        with pytest.raises(ValueError, match="limit must be > 0"):
            await settle(mode, store.promote_scheduled(limit=0))
        with pytest.raises(ValueError, match="limit must be > 0"):
            await settle(mode, store.list_entries(limit=-1))
        assert not driver.mock_calls

        assert (await settle(mode, store.get_entry_by_key("keep", queue="io"))).job_id == "a"
        assert await settle(mode, store.get_entry_by_key("keep", queue="other")) is None
        assert not await settle(mode, store.nack("absent", attempt=1, error="fail"))
        assert not await settle(mode, store.nack("b", attempt=2, error="fail"))
        assert not await settle(mode, store.nack("b", attempt=1, worker_id="other", error="fail"))
        driver.execute.assert_not_called()
        assert await settle(mode, store.nack("b", attempt=1, error="retry", retry_delay_s=0.5))
        retry = await settle(mode, store.get_entry("b"))
        assert (retry.attempt, retry.error, retry.scheduled_at_ms, retry.metadata) == (
            2,
            "retry",
            1500,
            {"tenant": "acme"},
        )
        assert await settle(mode, store.next_due_delay(["io"])) == 0.5
        assert await settle(mode, store.promote_scheduled(limit=1, now_ms=1499)) == 0
        assert await settle(mode, store.promote_scheduled(limit=1, now_ms=1500)) == 1
        assert await settle(mode, store.next_due_delay(["io"])) is None
        db.execute("UPDATE jobs SET status='claimed' WHERE job_id='b'")
        assert await settle(mode, store.nack("b", attempt=2, error="final", retry_delay_s=0.5))
        assert await settle(mode, store.get_entry_status("b")) == "dead_letter"
        assert await settle(mode, store.assign_worker("a", worker_id="next", attempt=1))
        assert await settle(mode, store.heartbeat(["a", "a"], worker_id="next", lease_seconds=2)) == 1
        assert await settle(mode, store.touch_heartbeats(["a"], heartbeat_at_ms=1234)) == 1
        active = await settle(mode, store.get_entry("a"))
        assert (active.heartbeat_at_ms, active.lease_until_ms) == (1234, 3000)
        assert await settle(mode, store.null_heartbeats(["a"])) == 1
        assert (await settle(mode, store.get_entry("a"))).heartbeat_at_ms is None
        assert not await settle(mode, store.ack("a", attempt=1, worker_id="worker"))
        assert await settle(mode, store.ack("a", attempt=1, worker_id="next"))
        assert await settle(mode, store.release("c", attempt=1, delay_seconds=1))
        assert await settle(mode, store.cancel("d"))
        assert await settle(mode, store.interrupt_task("e", error="stop"))
        assert (await settle(mode, store.get_entry("e"))).error == "stop"
        assert await settle(mode, store.expire_overdue(now_ms=2000, limit=1)) == 1
        assert await settle(mode, store.get_entry_status("f")) == "expired"
        assert [row.job_id for row in await settle(mode, store.list_entries("io", status="ready"))] == ["c"]
        assert await settle(mode, store.cleanup_terminal(before_ms=2001, limit=4)) == 4
        assert await settle(mode, store.release_unique_key("expire")) is False
        assert (await settle(mode, store.get_reservation("keep"))).job_id == "a"
        assert not await settle(mode, store.reset_identity("keep", expected_job_id="wrong"))
        assert await settle(mode, store.reset_identity("keep", expected_job_id="a"))
        assert not await settle(mode, store.release_lease("cron", owner_id="other"))
        assert await settle(mode, store.release_lease("cron", owner_id="worker"))
        if mode == "sync":
            store.close()
            driver.close.assert_called_once_with()
        else:
            await store.aclose()
            driver.close.assert_awaited_once_with()
