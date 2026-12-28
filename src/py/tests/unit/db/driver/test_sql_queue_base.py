"""Exercise shared SQL queue behavior through real bound statements and recording drivers."""

import sqlite3
from collections.abc import Mapping
from contextlib import closing
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, Mock

import msgspec
import pytest

from tests._support import settle
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    QueueEntry,
    QueueExtraColumn,
    QueueHeartbeatResult,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
)
from vertebra.db.driver.sql_queue import (
    BaseAsyncSqlQueueStore,
    BaseSyncSqlQueueStore,
    SqlQueueDialect,
    _BaseSqlQueueStore,
    normalize_job_ids,
    parse_metadata,
    resolve_companion_table,
    row_to_queue_entry,
    serialize_metadata,
)
from vertebra.framework.queues.base import TaskEnvelope, TaskRecord
from vertebra.utils.serializers import decode_json, encode_json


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
            "METADATA": '{"trace":"t1","account":"from-json","nested":{"count":2}}',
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
        metadata={"trace": "t1", "account": "tenant", "nested": {"count": 2}},
    )


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (None, {}),
        ("", {}),
        (b"", {}),
        ({}, {}),
        ('{"env": "prod", "tags": ["a", "b"], "count": 3}', {"env": "prod", "tags": ["a", "b"], "count": 3}),
        (b'{"flag": true, "nested": {"k": "v"}}', {"flag": True, "nested": {"k": "v"}}),
        (memoryview(b'{"source": "buf"}'), {"source": "buf"}),
        ({"already": "dict", "n": 1}, {"already": "dict", "n": 1}),
    ],
)
def test_metadata_serialization_and_parsing(raw_value: Any, expected: dict[str, Any]) -> None:
    assert parse_metadata(raw_value) == expected
    serialized = serialize_metadata(expected)
    if not expected:
        assert serialized is None
    else:
        assert serialized is not None
        assert parse_metadata(serialized) == expected


@pytest.mark.parametrize(
    ("payload_metadata", "expected_metadata"),
    [
        (None, {}),
        ({"trace": "abc", "nested": {"attempt": 1}}, {"trace": "abc", "nested": {"attempt": 1}}),
    ],
)
def test_task_envelope_and_record_metadata_and_array_compat(
    payload_metadata: dict[str, Any] | None,
    expected_metadata: dict[str, Any],
) -> None:
    envelope_kwargs: dict[str, Any] = {"task_id": "t-1", "task_name": "jobs.run", "lane": "io"}
    record_kwargs: dict[str, Any] = {"task_id": "t-1", "task_name": "jobs.run", "status": "queued"}
    if payload_metadata is not None:
        envelope_kwargs["metadata"] = payload_metadata
        record_kwargs["metadata"] = payload_metadata
    envelope = TaskEnvelope(**envelope_kwargs)
    record = TaskRecord(**record_kwargs, envelope=envelope)
    assert envelope.metadata == expected_metadata
    assert record.metadata == expected_metadata
    decoded_envelope = msgspec.msgpack.decode(msgspec.msgpack.encode(envelope), type=TaskEnvelope)
    assert decoded_envelope.metadata == expected_metadata
    decoded_record = decode_json(encode_json(record), type=TaskRecord)
    assert decoded_record.metadata == expected_metadata

    legacy_15_tuple = [
        "t-legacy",
        "jobs.legacy",
        "io",
        [],
        {},
        1,
        3,
        0.0,
        None,
        None,
        None,
        None,
        0,
        None,
        None,
    ]
    legacy_decoded = msgspec.msgpack.decode(msgspec.msgpack.encode(legacy_15_tuple), type=TaskEnvelope)
    assert legacy_decoded.task_id == "t-legacy"
    assert legacy_decoded.metadata == {}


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
  headers TEXT, metadata TEXT, cancel_requested INT DEFAULT 0, result BLOB, error TEXT, last_error TEXT, tenant TEXT DEFAULT 'acme'
);
CREATE TABLE vertebra_queue_unique_keys (unique_key TEXT, job_id TEXT, task_name TEXT, created_at_ms INT, expires_at_ms INT);
CREATE TABLE locks (lease_name TEXT, holder_id TEXT);
INSERT INTO jobs (job_id) VALUES ('a'), ('b'), ('c'), ('d'), ('e'), ('f');
UPDATE jobs SET status='ready', expires_at_ms=2000 WHERE job_id='f';
UPDATE jobs SET expires_at_ms=2000 WHERE job_id='a';
UPDATE jobs SET metadata='{"region":"us-east","tenant":"ignored"}' WHERE job_id='b';
INSERT INTO vertebra_queue_unique_keys VALUES ('keep','a','task',1,NULL), ('expire','b','task',2,1500);
INSERT INTO locks VALUES ('cron','worker');
"""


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
            {"region": "us-east", "tenant": "acme"},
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


def test_base_sql_store_without_metadata_column(monkeypatch: pytest.MonkeyPatch) -> None:
    dialect = SqlQueueDialect("legacy", "qmark", has_metadata_column=False)
    monkeypatch.setattr(_SyncStore, "_sql_dialect", dialect, raising=False)
    legacy_schema = """
    CREATE TABLE jobs (
      job_id TEXT PRIMARY KEY, queue TEXT DEFAULT 'io', task_name TEXT DEFAULT 'task', payload BLOB,
      status TEXT DEFAULT 'claimed', worker_id TEXT DEFAULT 'worker', attempt INT DEFAULT 1,
      max_attempts INT DEFAULT 2, priority INT, lease_until_ms INT, scheduled_at_ms INT, heartbeat_at_ms INT,
      expires_at_ms INT, completed_at_ms INT, created_at_ms INT, updated_at_ms INT,
      headers TEXT, result BLOB, error TEXT, last_error TEXT, tenant TEXT DEFAULT 'legacy'
    );
    INSERT INTO jobs (job_id) VALUES ('legacy-1');
    """
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.executescript(legacy_schema)
        driver = Mock()
        driver.select_one_or_none.side_effect = lambda sql, params: next(
            (dict(row) for row in db.execute(sql, params)), None
        )
        store_type: type[Any] = _SyncStore
        store = store_type(driver)
        assert "metadata" not in store._select_entry_columns()
        entry = store.get_entry("legacy-1")
        assert entry is not None
        assert entry.metadata == {"tenant": "legacy"}
        plain = row_to_queue_entry(
            {
                "job_id": "legacy-2",
                "queue": "io",
                "task_name": "task",
                "payload": b"",
                "attempt": 1,
                "max_attempts": 2,
            }
        )
        assert plain.metadata == {}


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("supports_returning", [False, True])
@pytest.mark.parametrize("style", ["qmark", "at", "colon"])
async def test_shared_queue_cancel_request_and_renew_claims(
    mode: Literal["sync", "async"],
    supports_returning: bool,
    style: Literal["qmark", "at", "colon"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dialect = SqlQueueDialect(
        "test",
        style,
        named_params=style != "qmark",
        lease_key_column="lease_name",
        lease_owner_column="holder_id",
        supports_returning=supports_returning,
    )
    store_type: type[Any] = _SyncStore if mode == "sync" else _AsyncStore
    protocol_cls = SyncQueueCancelRequestCapable if mode == "sync" else AsyncQueueCancelRequestCapable
    monkeypatch.setattr(store_type, "_sql_dialect", dialect, raising=False)
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.executescript(_SCHEMA)
        db.execute("UPDATE jobs SET status = 'ready', worker_id = NULL WHERE job_id = 'd'")
        driver = Mock() if mode == "sync" else AsyncMock()
        driver.execute.side_effect = lambda sql, params: db.execute(sql, params).rowcount
        driver.select.side_effect = lambda sql, params: [dict(row) for row in db.execute(sql, params)]
        driver.select_one_or_none.side_effect = lambda sql, params: next(
            (dict(row) for row in db.execute(sql, params)), None
        )
        store = store_type(driver)
        cancel_capable: object = store
        assert isinstance(cancel_capable, protocol_cls)

        assert (
            await settle(mode, store.renew_claims([], worker_id="worker", lease_seconds=30.0)) == QueueHeartbeatResult()
        )
        assert not driver.mock_calls

        assert await settle(mode, store.request_cancel("a")) is True
        assert await settle(mode, store.request_cancel("d")) is False
        assert await settle(mode, store.request_cancel("missing")) is False

        renewal = await settle(
            mode,
            store.renew_claims(["a", "b", "d", "missing"], worker_id="worker", lease_seconds=30.0),
        )
        assert renewal == QueueHeartbeatResult(
            touched_job_ids=frozenset({"a", "b"}),
            missed_job_ids=frozenset({"d", "missing"}),
            cancel_requested_job_ids=frozenset({"a"}),
        )

        all_missed = await settle(
            mode,
            store.renew_claims(["d", "missing"], worker_id="worker", lease_seconds=30.0),
        )
        assert all_missed == QueueHeartbeatResult(
            touched_job_ids=frozenset(),
            missed_job_ids=frozenset({"d", "missing"}),
            cancel_requested_job_ids=frozenset(),
        )

        assert await settle(mode, store.release("a", attempt=1, worker_id="worker")) is True
        flag_after_release = db.execute("SELECT cancel_requested FROM jobs WHERE job_id = 'a'").fetchone()[0]
        assert flag_after_release == 0

        assert await settle(mode, store.request_cancel("b")) is True
        assert await settle(mode, store.ack("b", attempt=1, worker_id="worker")) is True
        flag_after_ack = db.execute("SELECT cancel_requested FROM jobs WHERE job_id = 'b'").fetchone()[0]
        assert flag_after_ack == 0


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("style", ["qmark", "at", "colon"])
async def test_shared_queue_replace_payload_statistics_and_ready_only_expire(
    mode: Literal["sync", "async"],
    style: Literal["qmark", "at", "colon"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify replace_payload CAS, get_statistics grouping, and ready-only expire_overdue across bind styles."""
    dialect = SqlQueueDialect("test", style, named_params=style != "qmark")
    store_type: type[Any] = _SyncStore if mode == "sync" else _AsyncStore
    protocol_cls = SyncQueuePayloadCapable if mode == "sync" else AsyncQueuePayloadCapable
    monkeypatch.setattr(store_type, "_sql_dialect", dialect, raising=False)
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.executescript(_SCHEMA)
        db.execute("UPDATE jobs SET payload = ?, status = 'ready', scheduled_at_ms = NULL WHERE job_id = 'c'", (b"v1",))
        db.execute(
            "UPDATE jobs SET payload = ?, status = 'ready', scheduled_at_ms = 5000 WHERE job_id = 'd'",
            (b"sched",),
        )
        db.execute(
            "UPDATE jobs SET payload = ?, status = 'claimed', expires_at_ms = 1500 WHERE job_id = 'a'", (b"run",)
        )
        db.execute("UPDATE jobs SET payload = ?, status = 'completed' WHERE job_id = 'b'", (b"done",))
        db.execute("UPDATE jobs SET status = 'dead_letter', queue = 'other' WHERE job_id = 'e'")
        db.execute("UPDATE jobs SET status = 'ready', expires_at_ms = 1500 WHERE job_id = 'f'")

        driver = Mock() if mode == "sync" else AsyncMock()
        driver.execute.side_effect = lambda sql, params: db.execute(sql, params).rowcount
        driver.select.side_effect = lambda sql, params: [dict(row) for row in db.execute(sql, params)]
        driver.select_one_or_none.side_effect = lambda sql, params: next(
            (dict(row) for row in db.execute(sql, params)), None
        )
        store: Any = store_type(driver)
        assert isinstance(cast("object", store), protocol_cls)

        assert await settle(mode, store.replace_payload("c", attempt=1, expected=b"wrong", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("c", attempt=2, expected=b"v1", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("b", attempt=1, expected=b"done", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("c", attempt=1, expected=b"v1", payload=b"v2")) is True
        assert (await settle(mode, store.get_entry("c"))).payload == b"v2"
        assert await settle(mode, store.replace_payload("a", attempt=1, expected=b"run", payload=b"run2")) is True
        assert (await settle(mode, store.get_entry("a"))).payload == b"run2"

        assert await settle(mode, store.expire_overdue(now_ms=2000, limit=5)) == 1
        assert await settle(mode, store.get_entry_status("f")) == "expired"
        assert await settle(mode, store.get_entry_status("a")) == "claimed"

        all_stats = await settle(mode, store.get_statistics())
        assert all_stats == {
            "ready": 1,
            "scheduled": 1,
            "claimed": 1,
            "completed": 1,
            "dead_letter": 1,
            "cancelled": 0,
            "expired": 1,
            "dlq": 1,
            "total": 6,
        }
        io_stats = await settle(mode, store.get_statistics("io"))
        assert io_stats == {
            "ready": 1,
            "scheduled": 1,
            "claimed": 1,
            "completed": 1,
            "dead_letter": 0,
            "cancelled": 0,
            "expired": 1,
            "dlq": 0,
            "total": 5,
        }
