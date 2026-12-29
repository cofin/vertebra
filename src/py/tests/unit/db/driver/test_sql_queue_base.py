"""Exercise shared and dialect-specific SQL queue behavior through bound statements and recording drivers."""

import contextlib
import re
import sqlite3
from collections.abc import AsyncGenerator, Generator, Iterator, Mapping, Sequence
from contextlib import closing
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, Mock

import msgspec
import pytest

from tests._support import settle
from vertebra.db.adapters.mssql import AsyncMSSQLQueueStore, SyncMSSQLQueueStore
from vertebra.db.adapters.mysql import AsyncMySQLQueueStore, SyncMySQLQueueStore
from vertebra.db.adapters.oracle import AsyncOracleQueueStore, SyncOracleQueueStore
from vertebra.db.adapters.postgres import AsyncPostgresQueueStore, SyncPostgresQueueStore
from vertebra.db.driver import NotSupportedError, ProgrammingError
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
from vertebra.framework.queues.backends.oracle import OracleQueueBackend
from vertebra.framework.queues.backends.postgres import PostgreSQLQueueBackend
from vertebra.framework.queues.base import TaskEnvelope, TaskRecord
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

_AT_PARAM_RE = re.compile(r"(?<!@)@([a-zA-Z_][a-zA-Z0-9_]*)")


class _RecordingSqlState:
    """Shared state backing sync and async recording SQL queue drivers."""

    __slots__ = ("affected_rows", "closed", "ddl_error", "executed", "select_rows", "tx_count", "tx_depth")

    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.select_rows: list[dict[str, Any]] = []
        self.affected_rows: int = 1
        self.tx_depth: int = 0
        self.tx_count: int = 0
        self.closed: bool = False
        self.ddl_error: Exception | None = None

    def record_execute(self, sql: str, parameters: Any) -> int:
        self.executed.append((sql, parameters))
        if self.ddl_error is not None and sql.lstrip().startswith(("ALTER TABLE", "CREATE INDEX")):
            raise self.ddl_error
        return self.affected_rows

    def record_select(self, sql: str, parameters: Any) -> list[dict[str, Any]]:
        self.executed.append((sql, parameters))
        return list(self.select_rows)

    def record_select_one(self, sql: str, parameters: Any) -> dict[str, Any] | None:
        self.executed.append((sql, parameters))
        return self.select_rows[0] if self.select_rows else None


class _RecordingSyncSqlDriver:
    """Synchronous recording SQL driver supporting MSSQL, MySQL, PostgreSQL, and Oracle stores."""

    def __init__(self) -> None:
        self._state = _RecordingSqlState()

    @property
    def executed(self) -> list[tuple[str, Any]]:
        return self._state.executed

    @property
    def select_rows(self) -> list[dict[str, Any]]:
        return self._state.select_rows

    @select_rows.setter
    def select_rows(self, rows: list[dict[str, Any]]) -> None:
        self._state.select_rows = rows

    @property
    def affected_rows(self) -> int:
        return self._state.affected_rows

    @affected_rows.setter
    def affected_rows(self, value: int) -> None:
        self._state.affected_rows = value

    @property
    def tx_depth(self) -> int:
        return self._state.tx_depth

    @property
    def tx_count(self) -> int:
        return self._state.tx_count

    @property
    def closed(self) -> bool:
        return self._state.closed

    @property
    def ddl_error(self) -> Exception | None:
        return self._state.ddl_error

    @ddl_error.setter
    def ddl_error(self, err: Exception | None) -> None:
        self._state.ddl_error = err

    def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int:
        return self._state.record_execute(sql, parameters)

    def select(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        return self._state.record_select(sql, parameters)

    def select_one_or_none(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> dict[str, Any] | None:
        return self._state.record_select_one(sql, parameters)

    @contextlib.contextmanager
    def transaction(self) -> Generator["_RecordingSyncSqlDriver"]:
        self._state.tx_depth += 1
        self._state.tx_count += 1
        try:
            yield self
        finally:
            self._state.tx_depth -= 1

    def in_transaction(self) -> bool:
        return self._state.tx_depth > 0

    def close(self) -> None:
        self._state.closed = True


class _RecordingAsyncSqlDriver:
    """Asynchronous recording SQL driver supporting MSSQL, MySQL, PostgreSQL, and Oracle stores."""

    def __init__(self) -> None:
        self._state = _RecordingSqlState()

    @property
    def executed(self) -> list[tuple[str, Any]]:
        return self._state.executed

    @property
    def select_rows(self) -> list[dict[str, Any]]:
        return self._state.select_rows

    @select_rows.setter
    def select_rows(self, rows: list[dict[str, Any]]) -> None:
        self._state.select_rows = rows

    @property
    def affected_rows(self) -> int:
        return self._state.affected_rows

    @affected_rows.setter
    def affected_rows(self, value: int) -> None:
        self._state.affected_rows = value

    @property
    def tx_depth(self) -> int:
        return self._state.tx_depth

    @property
    def tx_count(self) -> int:
        return self._state.tx_count

    @property
    def closed(self) -> bool:
        return self._state.closed

    @property
    def ddl_error(self) -> Exception | None:
        return self._state.ddl_error

    @ddl_error.setter
    def ddl_error(self, err: Exception | None) -> None:
        self._state.ddl_error = err

    async def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int:
        return self._state.record_execute(sql, parameters)

    async def select(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        return self._state.record_select(sql, parameters)

    async def select_one_or_none(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> dict[str, Any] | None:
        return self._state.record_select_one(sql, parameters)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncGenerator["_RecordingAsyncSqlDriver"]:
        self._state.tx_depth += 1
        self._state.tx_count += 1
        try:
            yield self
        finally:
            self._state.tx_depth -= 1

    def in_transaction(self) -> bool:
        return self._state.tx_depth > 0

    async def close(self) -> None:
        self._state.closed = True


class _RecordingSyncNotifySource:
    """Synchronous recording notification source for queue wakeup assertions."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    def publish(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


class _RecordingAsyncNotifySource:
    """Asynchronous recording notification source for queue wakeup assertions."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    async def publish(self, channel: str, payload: str) -> None:
        self.published.append((channel, payload))


class _SqlQueueEngineSpec(msgspec.Struct, frozen=True):
    """Descriptor defining adapter classes, dialect SQL fragments, and optional capabilities."""

    engine: Literal["mssql", "mysql", "postgres", "oracle"]
    sync_cls: type[Any]
    async_cls: type[Any]
    qualified_index: str
    ddl_fragments: tuple[str, ...]
    forbidden_ddl_fragment: str | None
    claim_fragment: str
    cancel_clear_fragment: str
    notify_channel: str | None
    uppercase_rows: bool = False
    supports_tx_claim: bool = False
    supports_payload_proto: bool = False


_ENGINE_SPECS: dict[str, _SqlQueueEngineSpec] = {
    "mssql": _SqlQueueEngineSpec(
        engine="mssql",
        sync_cls=SyncMSSQLQueueStore,
        async_cls=AsyncMSSQLQueueStore,
        qualified_index="idx_jobs_claim",
        ddl_fragments=(
            "IF OBJECT_ID(N'billing.jobs', N'U') IS NULL",
            "metadata NVARCHAR(MAX) NULL",
            "cancel_requested BIT NOT NULL DEFAULT 0",
            "payload VARBINARY(MAX) NOT NULL",
            "result VARBINARY(MAX) NULL",
            "IF OBJECT_ID(N'billing.vertebra_queue_leases', N'U') IS NULL",
            "IF OBJECT_ID(N'billing.vertebra_queue_unique_keys', N'U') IS NULL",
            "CREATE INDEX idx_jobs_claim ON billing.jobs",
        ),
        forbidden_ddl_fragment="CREATE INDEX billing.idx_jobs_claim",
        claim_fragment="WITH (UPDLOCK, READPAST, ROWLOCK)",
        cancel_clear_fragment="cancel_requested = 0",
        notify_channel="vtb:queue:critical",
    ),
    "mysql": _SqlQueueEngineSpec(
        engine="mysql",
        sync_cls=SyncMySQLQueueStore,
        async_cls=AsyncMySQLQueueStore,
        qualified_index="idx_jobs_claim",
        ddl_fragments=(
            "CREATE TABLE IF NOT EXISTS billing.jobs",
            "payload LONGBLOB NOT NULL",
            "result LONGBLOB",
            "metadata JSON",
            "cancel_requested TINYINT(1) NOT NULL DEFAULT 0",
            "CREATE INDEX idx_jobs_claim ON billing.jobs",
            "CREATE TABLE IF NOT EXISTS billing.vertebra_queue_leases",
            "CREATE TABLE IF NOT EXISTS billing.vertebra_queue_unique_keys",
        ),
        forbidden_ddl_fragment="CREATE INDEX billing.idx_jobs_claim",
        claim_fragment="FOR UPDATE SKIP LOCKED",
        cancel_clear_fragment="cancel_requested = 0",
        notify_channel=None,
        supports_tx_claim=True,
    ),
    "postgres": _SqlQueueEngineSpec(
        engine="postgres",
        sync_cls=SyncPostgresQueueStore,
        async_cls=AsyncPostgresQueueStore,
        qualified_index="idx_jobs_claim",
        ddl_fragments=(
            "CREATE TABLE IF NOT EXISTS billing.jobs",
            "CREATE TABLE IF NOT EXISTS billing.vertebra_queue_leases",
            "CREATE TABLE IF NOT EXISTS billing.vertebra_queue_unique_keys",
            "CREATE INDEX IF NOT EXISTS idx_jobs_claim ON billing.jobs",
            "metadata JSONB",
            "ALTER TABLE billing.jobs ADD COLUMN IF NOT EXISTS metadata JSONB;",
            "cancel_requested BOOLEAN NOT NULL DEFAULT FALSE",
            "ALTER TABLE billing.jobs ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;",
        ),
        forbidden_ddl_fragment="CREATE INDEX IF NOT EXISTS billing.idx_jobs_claim",
        claim_fragment="FOR UPDATE OF q SKIP LOCKED",
        cancel_clear_fragment="cancel_requested = FALSE",
        notify_channel="vtb:queue:critical",
    ),
    "oracle": _SqlQueueEngineSpec(
        engine="oracle",
        sync_cls=SyncOracleQueueStore,
        async_cls=AsyncOracleQueueStore,
        qualified_index="billing.idx_jobs_claim",
        ddl_fragments=(
            "CREATE TABLE billing.jobs",
            "CREATE TABLE billing.vertebra_queue_leases",
            "CREATE TABLE billing.vertebra_queue_unique_keys",
            "CREATE INDEX billing.idx_jobs_claim ON billing.jobs",
            "priority NUMBER(10)",
            "expires_at_ms NUMBER(19)",
            "completed_at_ms NUMBER(19)",
            "heartbeat_at_ms NUMBER(19)",
            "job_id VARCHAR2(64)",
            "task_name VARCHAR2(256)",
            "created_at_ms NUMBER(19)",
            "metadata CLOB",
            "ALTER TABLE billing.jobs ADD (metadata CLOB)",
            "cancel_requested NUMBER(1) DEFAULT 0 NOT NULL",
            "ALTER TABLE billing.jobs ADD (cancel_requested NUMBER(1) DEFAULT 0 NOT NULL)",
        ),
        forbidden_ddl_fragment=None,
        claim_fragment="FOR UPDATE SKIP LOCKED",
        cancel_clear_fragment="cancel_requested = 0",
        notify_channel="critical",
        uppercase_rows=True,
        supports_payload_proto=True,
    ),
}

_DRIVER_FAKES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _RecordingSyncSqlDriver,
    "async": _RecordingAsyncSqlDriver,
}
_NOTIFY_FAKES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _RecordingSyncNotifySource,
    "async": _RecordingAsyncNotifySource,
}
_STORE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {"sync": SyncQueueStore, "async": AsyncQueueStore}
_RELEASE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueReleaseCapable,
    "async": AsyncQueueReleaseCapable,
}
_CANCEL_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueCancelRequestCapable,
    "async": AsyncQueueCancelRequestCapable,
}
_PAYLOAD_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueuePayloadCapable,
    "async": AsyncQueuePayloadCapable,
}


def _make_row(spec: _SqlQueueEngineSpec, data: Mapping[str, Any]) -> dict[str, Any]:
    if spec.uppercase_rows:
        return {k.upper(): v for k, v in data.items()}
    return dict(data)


def _store_cls(spec: _SqlQueueEngineSpec, mode: Literal["sync", "async"]) -> type[Any]:
    return spec.sync_cls if mode == "sync" else spec.async_cls


def _make_store(
    engine: str,
    mode: Literal["sync", "async"],
    **kwargs: Any,
) -> tuple[_SqlQueueEngineSpec, Any, Any]:
    spec = _ENGINE_SPECS[engine]
    drv = _DRIVER_FAKES[mode]()
    store = _store_cls(spec, mode)(cast("Any", drv), **kwargs)
    return spec, drv, store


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


def test_dialect_binds_and_limits() -> None:
    """Verify placeholder rendering, ANY/IN clauses, and LIMIT/FETCH NEXT generation."""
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
    """Verify companion table qualification, job ID deduplication, and row decoding."""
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
    """Verify parse_metadata and serialize_metadata round-trip across input types."""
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
    """Verify TaskEnvelope/TaskRecord metadata defaults and legacy 15-tuple msgpack decode."""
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

    legacy_15_tuple = ["t-legacy", "jobs.legacy", "io", [], {}, 1, 3, 0.0, None, None, None, None, 0, None, None]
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
    """Exercise shared BaseSync/BaseAsyncSqlQueueStore operations against in-memory SQLite."""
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
    """Verify stores configured with has_metadata_column=False omit metadata from SELECT."""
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
    """Verify request_cancel and renew_claims with and without RETURNING across bind styles."""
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
        assert isinstance(cast("object", store), protocol_cls)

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
        all_missed = await settle(mode, store.renew_claims(["d", "missing"], worker_id="worker", lease_seconds=30.0))
        assert all_missed == QueueHeartbeatResult(
            touched_job_ids=frozenset(),
            missed_job_ids=frozenset({"d", "missing"}),
            cancel_requested_job_ids=frozenset(),
        )
        assert await settle(mode, store.release("a", attempt=1, worker_id="worker")) is True
        assert db.execute("SELECT cancel_requested FROM jobs WHERE job_id = 'a'").fetchone()[0] == 0
        assert await settle(mode, store.request_cancel("b")) is True
        assert await settle(mode, store.ack("b", attempt=1, worker_id="worker")) is True
        assert db.execute("SELECT cancel_requested FROM jobs WHERE job_id = 'b'").fetchone()[0] == 0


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

        assert await settle(mode, store.get_statistics()) == {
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
        assert await settle(mode, store.get_statistics("io")) == {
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


@pytest.mark.parametrize("engine", ["mssql", "mysql", "postgres", "oracle"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sql_queue_adapter_protocols_ddl_and_lifecycle(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Verify protocol conformance, schema qualification, DDL, enqueue/claim/ack/release/nack/DLQ, and fencing."""
    spec = _ENGINE_SPECS[engine]
    drv = _DRIVER_FAKES[mode]()
    notify = _NOTIFY_FAKES[mode]() if spec.notify_channel is not None else None
    store_cls = _store_cls(spec, mode)
    kwargs: dict[str, Any] = {"table_name": "billing.jobs"}
    if notify is not None:
        kwargs["notification_source"] = cast("Any", notify)
    store = store_cls(cast("Any", drv), **kwargs)

    assert isinstance(store, _STORE_PROTOCOLS[mode])
    assert isinstance(store, _RELEASE_PROTOCOLS[mode])
    assert isinstance(store, _CANCEL_PROTOCOLS[mode])
    if spec.supports_payload_proto:
        assert isinstance(store, _PAYLOAD_PROTOCOLS[mode])
    assert store.table_name == "billing.jobs"
    assert store.lease_table_name == "billing.vertebra_queue_leases"
    assert store.unique_keys_table_name == "billing.vertebra_queue_unique_keys"

    with pytest.raises(ValueError, match="table_name"):
        store_cls(cast("Any", drv), table_name="bad; DROP TABLE x")

    await settle(mode, store.ensure_schema())
    ddl_sql = " ".join(" ".join(call[0] for call in drv.executed).split())
    for fragment in spec.ddl_fragments:
        assert fragment in ddl_sql
    if spec.forbidden_ddl_fragment is not None:
        assert spec.forbidden_ddl_fragment not in ddl_sql

    drv.executed.clear()
    nested_meta = {"tenant": "acme", "nested": {"flags": [1, 2], "active": True}}
    entry = QueueEntry(
        job_id=f"{engine}-job-1",
        queue="critical",
        task_name="tasks.billing",
        payload=b'{"amount": 100}',
        headers={"x-correlation": "corr-1"},
        metadata=nested_meta,
    )
    assert await settle(mode, store.enqueue(entry)) == f"{engine}-job-1"
    if notify is not None:
        assert notify.published == [(spec.notify_channel, f"wakeup:{engine}-job-1")]
    enqueue_sql, enqueue_params = drv.executed[-1]
    assert "metadata" in enqueue_sql
    if engine == "mssql":
        assert "CAST(@payload AS VARBINARY(MAX))" in enqueue_sql
        assert "CAST(@result AS VARBINARY(MAX))" in enqueue_sql
        _assert_tsql_binds_complete(enqueue_sql, enqueue_params)
    elif engine == "postgres":
        assert "$21::jsonb" in enqueue_sql
    assert '"tenant":"acme"' in str(enqueue_params)

    assert await settle(mode, store.claim([], worker_id=f"{engine}-w1")) == []
    drv.select_rows = [
        _make_row(
            spec,
            {
                "job_id": f"{engine}-job-1",
                "queue": "critical",
                "task_name": "tasks.billing",
                "payload": b'{"amount": 100}',
                "attempt": 1,
                "max_attempts": 3,
                "status": "ready",
                "lease_until_ms": 1000,
                "scheduled_at_ms": None,
                "headers": '{"x-correlation": "corr-1"}',
                "metadata": '{"tenant":"acme","nested":{"flags":[1,2],"active":true}}',
                "worker_id": f"{engine}-w1",
            },
        )
    ]
    claimed = await settle(mode, store.claim(["critical", "default"], worker_id=f"{engine}-w1", lease_seconds=30.0))
    assert len(claimed) == 1
    assert claimed[0].job_id == f"{engine}-job-1"
    assert claimed[0].headers == {"x-correlation": "corr-1"}
    assert claimed[0].metadata == nested_meta
    if spec.supports_tx_claim:
        assert drv.tx_count == 1
        assert drv.tx_depth == 0
    assert any(spec.claim_fragment in sql for sql, _ in drv.executed)
    assert any(spec.cancel_clear_fragment in sql for sql, _ in drv.executed)
    if engine == "mssql":
        claim_sql, claim_params = drv.executed[-1]
        assert "SELECT TOP (@limit_val) job_id" in claim_sql
        assert "OUTPUT INSERTED.job_id" in claim_sql
        assert claim_params["limit_val"] == 1
        assert (claim_params["q0"], claim_params["q1"]) == ("critical", "default")
        _assert_tsql_binds_complete(claim_sql, claim_params)

    assert await settle(mode, store.ack(f"{engine}-job-1", attempt=1, worker_id=f"{engine}-w1")) is True
    assert spec.cancel_clear_fragment in drv.executed[-1][0]
    assert (
        await settle(mode, store.release(f"{engine}-job-1", attempt=1, worker_id=f"{engine}-w1", delay_seconds=3.0))
        is True
    )
    rel_sql, rel_params = drv.executed[-1]
    assert "SET status = 'ready'" in rel_sql
    assert "attempt = attempt + 1" not in rel_sql
    assert spec.cancel_clear_fragment in rel_sql
    if engine == "mssql":
        _assert_tsql_binds_complete(rel_sql, rel_params)
    assert await settle(mode, store.heartbeat([f"{engine}-job-1"], worker_id=f"{engine}-w1", lease_seconds=15.0)) == 1
    if engine == "mssql":
        _assert_tsql_binds_complete(*drv.executed[-1])

    drv.select_rows = [
        _make_row(
            spec,
            {
                "job_id": f"{engine}-job-1",
                "queue": "critical",
                "task_name": "tasks.billing",
                "payload": b'{"amount": 100}',
                "attempt": 1,
                "max_attempts": 3,
                "status": "claimed",
                "lease_until_ms": 1000,
                "scheduled_at_ms": None,
                "headers": "{}",
                "metadata": None,
                "worker_id": f"{engine}-w1",
            },
        )
    ]
    assert (
        await settle(
            mode,
            store.nack(f"{engine}-job-1", attempt=1, error="stale", retry_delay_s=5.0, worker_id="w-other"),
        )
        is False
    )
    assert "UPDATE" not in drv.executed[-1][0]
    assert (
        await settle(
            mode,
            store.nack(f"{engine}-job-1", attempt=1, error="timeout", retry_delay_s=5.0, worker_id=f"{engine}-w1"),
        )
        is True
    )
    assert "status = 'ready'" in drv.executed[-1][0]
    assert spec.cancel_clear_fragment in drv.executed[-1][0]
    if engine == "mssql":
        assert "attempt = attempt + 1" in drv.executed[-1][0]
        _assert_tsql_binds_complete(*drv.executed[-1])

    drv.select_rows = [
        _make_row(
            spec,
            {
                "job_id": f"{engine}-job-1",
                "queue": "critical",
                "task_name": "tasks.billing",
                "payload": b'{"amount": 100}',
                "attempt": 3,
                "max_attempts": 3,
                "status": "claimed",
                "lease_until_ms": 1000,
                "scheduled_at_ms": None,
                "headers": "{}",
                "metadata": None,
                "worker_id": f"{engine}-w1",
            },
        )
    ]
    assert await settle(mode, store.nack(f"{engine}-job-1", attempt=3, error="fatal")) is True
    assert "status = 'dead_letter'" in drv.executed[-1][0]
    if engine == "mssql":
        _assert_tsql_binds_complete(*drv.executed[-1])

    popped = await settle(mode, store.pop_dead_letter(f"{engine}-job-1"))
    assert popped is not None
    assert popped.job_id == f"{engine}-job-1"
    if engine == "mssql":
        assert "DELETE FROM billing.jobs OUTPUT DELETED.job_id" in drv.executed[-1][0]
        _assert_tsql_binds_complete(*drv.executed[-1])
    elif engine == "mysql":
        assert "FOR UPDATE" in drv.executed[-2][0]
        assert "DELETE FROM billing.jobs WHERE job_id = ? AND status = 'dead_letter'" in drv.executed[-1][0]
    else:
        assert "DELETE FROM billing.jobs" in drv.executed[-1][0]

    drv.affected_rows = 0
    assert await settle(mode, store.release(f"{engine}-job-1", attempt=1, worker_id="w-other")) is False

    await settle(mode, store.close() if mode == "sync" else store.aclose())
    if engine == "mysql":
        assert drv.closed is True


@pytest.mark.parametrize("engine", ["mssql", "mysql", "postgres", "oracle"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("bad_limit", [0, -1])
async def test_sql_queue_adapter_rejects_non_positive_limits(
    engine: str,
    mode: Literal["sync", "async"],
    bad_limit: int,
) -> None:
    """Verify all SQL queue adapters reject zero and negative limits."""
    _, _, store = _make_store(engine, mode)
    with pytest.raises(ValueError, match="limit"):
        await settle(mode, store.list_entries(limit=bad_limit))
    with pytest.raises(ValueError, match="limit"):
        await settle(mode, store.cleanup_terminal(before_ms=1000, limit=bad_limit))
    with pytest.raises(ValueError, match="limit"):
        await settle(mode, store.expire_overdue(now_ms=1000, limit=bad_limit))
    if engine == "mysql":
        with pytest.raises(ValueError, match="limit"):
            await settle(mode, store.claim(["default"], limit=bad_limit, worker_id="w-1"))
        with pytest.raises(ValueError, match="limit"):
            await settle(mode, store.promote_scheduled(limit=bad_limit))


@pytest.mark.parametrize("engine", ["mssql", "mysql", "postgres", "oracle"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sql_queue_adapter_request_cancel_and_renew_claims(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Verify request_cancel and renew_claims SQL semantics and QueueHeartbeatResult mapping."""
    spec, drv, store = _make_store(engine, mode, table_name="billing.jobs")

    drv.affected_rows = 1
    assert await settle(mode, store.request_cancel(f"{engine}-c1")) is True
    cancel_sql, _ = drv.executed[-1]
    assert "UPDATE billing.jobs SET cancel_requested =" in cancel_sql
    assert "status = 'claimed'" in cancel_sql
    if engine == "mssql":
        assert cancel_sql == (
            "UPDATE billing.jobs SET cancel_requested = 1, updated_at_ms = @now_ms "
            "WHERE job_id = @job_id AND status = 'claimed'"
        )
        _assert_tsql_binds_complete(*drv.executed[-1])
    elif engine == "mysql":
        assert cancel_sql == (
            "UPDATE billing.jobs SET cancel_requested = 1, updated_at_ms = ? WHERE job_id = ? AND status = 'claimed'"
        )
    elif engine == "postgres":
        assert cancel_sql == (
            "UPDATE billing.jobs SET cancel_requested = TRUE, updated_at_ms = $2 "
            "WHERE job_id = $1 AND status = 'claimed'"
        )
    else:
        assert cancel_sql.startswith("UPDATE billing.jobs SET cancel_requested = 1, updated_at_ms = :now_ms")
        assert cancel_sql.endswith("WHERE job_id = :job_id AND status = 'claimed'")

    drv.affected_rows = 0
    assert await settle(mode, store.request_cancel(f"{engine}-missing")) is False

    before = len(drv.executed)
    assert await settle(mode, store.renew_claims([], worker_id="w-1", lease_seconds=30.0)) == QueueHeartbeatResult()
    assert len(drv.executed) == before

    drv.affected_rows = 2
    drv.select_rows = [
        _make_row(spec, {"job_id": f"{engine}-c1", "cancel_requested": "1" if engine == "oracle" else True}),
        _make_row(spec, {"job_id": f"{engine}-c2", "cancel_requested": 0}),
    ]
    renewal = await settle(
        mode,
        store.renew_claims([f"{engine}-c1", f"{engine}-c2", f"{engine}-c3"], worker_id="w-1", lease_seconds=30.0),
    )
    assert renewal == QueueHeartbeatResult(
        touched_job_ids=frozenset({f"{engine}-c1", f"{engine}-c2"}),
        missed_job_ids=frozenset({f"{engine}-c3"}),
        cancel_requested_job_ids=frozenset({f"{engine}-c1"}),
    )
    if engine == "mssql":
        renew_sql, renew_params = drv.executed[-1]
        assert "OUTPUT INSERTED.job_id, INSERTED.cancel_requested" in renew_sql
        assert renew_params["worker_id"] == "w-1"
        _assert_tsql_binds_complete(renew_sql, renew_params)
    elif engine == "mysql":
        update_sql, update_params = drv.executed[-2]
        select_sql, select_params = drv.executed[-1]
        assert "UPDATE billing.jobs SET lease_until_ms = ?, heartbeat_at_ms = ?, updated_at_ms = ?" in update_sql
        assert update_params[3:] == ("mysql-c1", "mysql-c2", "mysql-c3", "w-1")
        assert select_sql == (
            "SELECT job_id, cancel_requested FROM billing.jobs "
            "WHERE job_id IN (?, ?, ?) AND worker_id = ? AND status = 'claimed'"
        )
        assert select_params == ("mysql-c1", "mysql-c2", "mysql-c3", "w-1")
        drv.affected_rows = 0
        missed = await settle(mode, store.renew_claims(["mysql-c1"], worker_id="w-1", lease_seconds=30.0))
        assert missed == QueueHeartbeatResult(missed_job_ids=frozenset({"mysql-c1"}))
    elif engine == "postgres":
        renew_sql, renew_params = drv.executed[-2]
        assert "FOR NO KEY UPDATE OF q SKIP LOCKED" in renew_sql
        assert "ORDER BY q.job_id" in renew_sql
        assert "RETURNING u.job_id, u.cancel_requested" in renew_sql
        assert renew_params[2] == ["postgres-c1", "postgres-c2", "postgres-c3"]
        assert drv.executed[-1][0] == (
            "SELECT job_id FROM billing.jobs WHERE job_id = ANY($1) AND worker_id = $2 AND status = 'claimed' "
            "ORDER BY job_id"
        )
    else:
        renew_sql, renew_params = drv.executed[-1]
        assert "heartbeat_at_ms = :now_ms" in renew_sql
        assert renew_sql.endswith("RETURNING job_id, cancel_requested INTO :out_job_id, :out_cancel")
        assert renew_params["worker_id"] == "w-1"


@pytest.mark.parametrize("engine", ["mssql", "mysql"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sql_queue_mssql_mysql_cancel_task_and_reserve_identity_race_exhaustion(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Verify cancel_task respects include_running and reserve_identity raises when delete-race exhausts."""
    _, drv, store = _make_store(engine, mode)
    drv.affected_rows = 1
    assert await settle(mode, store.cancel_task(f"{engine}-1", include_running=False)) is True
    assert "AND status = 'ready'" in drv.executed[-1][0]
    assert await settle(mode, store.cancel_task(f"{engine}-1", include_running=True)) is True
    assert "AND status IN ('ready', 'claimed')" in drv.executed[-1][0]

    drv.affected_rows = 0
    drv.select_rows = []
    with pytest.raises(RuntimeError, match="Failed to resolve identity reservation"):
        await settle(mode, store.reserve_identity(f"race-{engine}", job_id="j-1", task_name="t.run", ttl_seconds=60.0))


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_queue_store_merge_top_and_metadata_queries(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL MERGE leases/reservations, claim_job, TOP (@limit_val) maintenance, and JSON_VALUE lookup."""
    _, drv, store = _make_store("mssql", mode)
    drv.select_rows = [
        {
            "job_id": "mssql-job-1",
            "queue": "critical",
            "task_name": "tasks.billing",
            "payload": b"{}",
            "attempt": 1,
            "max_attempts": 3,
            "lease_until_ms": 1000,
            "scheduled_at_ms": None,
            "headers": "{}",
            "metadata": '{"trace":{"id":42},"flags":["a","b"]}',
        }
    ]
    specific = await settle(
        mode, store.claim_job("mssql-job-1", worker_id="mssql-w1", lease_seconds=20.0, expected_attempt=1)
    )
    assert specific is not None
    assert "WITH (UPDLOCK, READPAST, ROWLOCK)" in drv.executed[-1][0]
    assert "@expected_attempt" in drv.executed[-1][0]
    _assert_tsql_binds_complete(*drv.executed[-1])

    drv.affected_rows = 1
    assert await settle(mode, store.acquire_lease("cron-slot", owner_id="worker-a", ttl_seconds=30.0)) is True
    lease_sql, lease_params = drv.executed[-1]
    assert "MERGE INTO vertebra_queue_leases WITH (HOLDLOCK)" in lease_sql
    assert lease_sql.strip().endswith(";")
    _assert_tsql_binds_complete(lease_sql, lease_params)
    assert await settle(mode, store.release_lease("cron-slot", owner_id="worker-a")) is True
    _assert_tsql_binds_complete(*drv.executed[-1])

    assert await settle(mode, store.reserve_unique_key("idem-key-1", ttl_seconds=60.0)) is True
    uniq_sql, uniq_params = drv.executed[-1]
    assert "MERGE INTO vertebra_queue_unique_keys WITH (HOLDLOCK)" in uniq_sql
    assert uniq_sql.strip().endswith(";")
    _assert_tsql_binds_complete(uniq_sql, uniq_params)
    assert await settle(mode, store.release_unique_key("idem-key-1")) is True

    assert (
        await settle(
            mode,
            store.reserve_identity("idem-forever", job_id="job-1", task_name="tasks.send", ttl_seconds=None),
        )
        is None
    )
    id_sql, id_params = drv.executed[-1]
    assert "CAST(@expires_at_ms AS BIGINT)" in id_sql
    assert id_sql.strip().endswith(";")
    assert id_params["expires_at_ms"] is None
    _assert_tsql_binds_complete(id_sql, id_params)

    drv.affected_rows = 0
    drv.select_rows = [
        {"unique_key": "idem-forever", "job_id": "job-1", "task_name": "tasks.send", "created_at_ms": 1700000000000}
    ]
    existing = await settle(
        mode, store.reserve_identity("idem-forever", job_id="job-2", task_name="tasks.send", ttl_seconds=60.0)
    )
    assert existing == QueueReservation(
        key="idem-forever", job_id="job-1", task_name="tasks.send", created_at_ms=1700000000000
    )
    drv.affected_rows = 1
    assert await settle(mode, store.reset_identity("idem-forever", expected_job_id="job-1")) is True
    _assert_tsql_binds_complete(*drv.executed[-1])

    await settle(mode, store.promote_scheduled(now_ms=10, limit=5))
    assert "SELECT TOP (@limit_val) job_id" in drv.executed[-1][0]
    assert drv.executed[-1][1] == {"now_ms": 10, "limit_val": 5}
    _assert_tsql_binds_complete(*drv.executed[-1])

    await settle(mode, store.expire_overdue(now_ms=20, limit=7))
    assert "SELECT TOP (@limit_val) job_id" in drv.executed[-1][0]
    assert drv.executed[-1][1] == {"now_ms": 20, "limit_val": 7}
    _assert_tsql_binds_complete(*drv.executed[-1])

    await settle(mode, store.cleanup_terminal(before_ms=30, limit=9))
    assert "SELECT TOP (@limit_val) job_id" in drv.executed[-2][0]
    assert drv.executed[-2][1] == {"before_ms": 30, "limit_val": 9}
    _assert_tsql_binds_complete(*drv.executed[-2])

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
    assert drv.executed[-1][0].startswith("SELECT TOP (@limit_val) ")
    assert entries[0].metadata == {"trace": {"id": 42}, "flags": ["a", "b"]}
    _assert_tsql_binds_complete(*drv.executed[-1])

    by_key = await settle(mode, store.get_entry_by_key("idem-1", queue="default"))
    assert by_key is not None
    assert "SELECT TOP (1) " in drv.executed[-1][0]
    assert "JSON_VALUE(j.headers, '$.idempotency_key') = @key" in drv.executed[-1][0]
    _assert_tsql_binds_complete(*drv.executed[-1])

    drv.select_rows[0]["metadata"] = None
    empty_entry = await settle(mode, store.get_entry("mssql-m1"))
    assert empty_entry is not None
    assert empty_entry.metadata == {}


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_queue_store_ddl_idempotency_locks_and_maintenance(mode: Literal["sync", "async"]) -> None:
    """Verify MySQL duplicate DDL tolerance, claim_job attempt check, INSERT IGNORE locks, and maintenance SQL."""
    _, drv, store = _make_store("mysql", mode, table_name="billing.custom_jobs")
    dup_err = ProgrammingError("Duplicate column name 'priority'")
    dup_err.vendor_code = 1060
    drv.ddl_error = dup_err
    await settle(mode, store.ensure_schema())
    assert any("CREATE INDEX idx_custom_jobs_claim ON billing.custom_jobs" in sql for sql, _ in drv.executed)

    syntax_err = ProgrammingError("You have an error in your SQL syntax")
    syntax_err.vendor_code = 1064
    drv.ddl_error = syntax_err
    with pytest.raises(ProgrammingError, match="SQL syntax"):
        await settle(mode, store.ensure_schema())
    drv.ddl_error = None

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
            "metadata": {"nested": {"ok": True}},
        }
    ]
    assert await settle(mode, store.claim_job("my-job-2", worker_id="worker-2", expected_attempt=1)) is None
    reclaimed = await settle(mode, store.claim_job("my-job-2", worker_id="worker-2", expected_attempt=2))
    assert reclaimed is not None
    assert reclaimed.attempt == 2
    assert reclaimed.metadata == {"nested": {"ok": True}}
    fetched = await settle(mode, store.get_entry("my-job-2"))
    assert fetched is not None
    assert fetched.metadata == {"nested": {"ok": True}}

    drv.affected_rows = 1
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-1", ttl_seconds=60.0)) is True
    assert "INSERT IGNORE INTO billing.vertebra_queue_leases" in drv.executed[-1][0]
    drv.affected_rows = 0
    drv.select_rows = [{"lease_key": "lease-1", "owner_id": "w-1", "expires_at_ms": 9_999_999_999_999}]
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-2", ttl_seconds=60.0)) is False
    assert "FOR UPDATE" in drv.executed[-1][0]
    assert await settle(mode, store.release_lease("lease-1", owner_id="w-1")) is False
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-1", ttl_seconds=60.0)) is True
    assert "UPDATE billing.vertebra_queue_leases SET owner_id = ?" in drv.executed[-1][0]
    drv.select_rows = [{"lease_key": "lease-1", "owner_id": "w-1", "expires_at_ms": 1}]
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="w-2", ttl_seconds=60.0)) is True
    assert drv.executed[-1][1][0] == "w-2"

    drv.affected_rows = 1
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is True
    assert await settle(mode, store.release_unique_key("uk-1")) is True
    drv.affected_rows = 0
    drv.select_rows = [{"unique_key": "uk-1", "expires_at_ms": 9_999_999_999_999}]
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is False
    drv.select_rows = [{"unique_key": "uk-1", "expires_at_ms": None}]
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is False
    drv.select_rows = [{"unique_key": "uk-1", "expires_at_ms": 1}]
    assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=30.0)) is True

    drv.affected_rows = 1
    assert await settle(mode, store.reserve_identity("id-1", job_id="j-1", task_name="t.run", ttl_seconds=None)) is None
    assert drv.executed[-1][1][3] is None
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
    assert await settle(
        mode, store.reserve_identity("id-1", job_id="j-2", task_name="t.run", ttl_seconds=60.0)
    ) == QueueReservation(key="id-1", job_id="j-1", task_name="t.run", created_at_ms=1700000000000)
    drv.select_rows[0]["expires_at_ms"] = None
    assert (
        await settle(mode, store.reserve_identity("id-1", job_id="j-2", task_name="t.run", ttl_seconds=60.0))
        is not None
    )
    drv.select_rows[0]["expires_at_ms"] = 1
    assert await settle(mode, store.reserve_identity("id-1", job_id="j-2", task_name="t.run", ttl_seconds=60.0)) is None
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
    assert await settle(mode, store.get_entry_by_key("id-1", queue="default")) is not None
    assert "LEFT JOIN billing.vertebra_queue_unique_keys u ON u.job_id = j.job_id" in drv.executed[-1][0]
    assert "JSON_UNQUOTE(JSON_EXTRACT(j.headers, '$.key')) = ?" in drv.executed[-1][0]

    drv.affected_rows = 1
    assert await settle(mode, store.reap_stale()) == 1
    reap_sql = drv.executed[-1][0]
    assert reap_sql.index("completed_at_ms = CASE") < reap_sql.index("attempt = CASE")
    assert "cancel_requested = 0" in reap_sql
    assert await settle(mode, store.promote_scheduled(limit=10, now_ms=5000)) == 1
    assert "IN (SELECT" not in drv.executed[-1][0]
    assert "ORDER BY scheduled_at_ms ASC LIMIT ?" in drv.executed[-1][0]
    assert await settle(mode, store.expire_overdue(now_ms=6000, limit=5)) == 1
    assert "ORDER BY expires_at_ms ASC LIMIT ?" in drv.executed[-1][0]
    assert await settle(mode, store.cleanup_terminal(before_ms=7000, limit=15)) == 1
    assert "ORDER BY COALESCE(completed_at_ms, updated_at_ms) ASC LIMIT ?" in drv.executed[-2][0]


@pytest.mark.parametrize(
    ("table_name", "expected_lease", "expected_unique", "expected_idx"),
    [
        pytest.param(
            "vertebra_queue_jobs",
            "vertebra_queue_leases",
            "vertebra_queue_unique_keys",
            "idx_vertebra_queue_jobs_claim",
            id="postgres-unqualified",
        ),
        pytest.param(
            "app_schema.custom_jobs",
            "app_schema.vertebra_queue_leases",
            "app_schema.vertebra_queue_unique_keys",
            "idx_custom_jobs_claim",
            id="postgres-schema-qualified",
        ),
    ],
)
def test_postgres_queue_store_qualifies_companion_tables_and_rejects_three_part_name(
    table_name: str,
    expected_lease: str,
    expected_unique: str,
    expected_idx: str,
) -> None:
    """Verify PostgreSQL companion qualification, bare index name, and three-part rejection."""
    drv = _RecordingSyncSqlDriver()
    store = SyncPostgresQueueStore(cast("Any", drv), table_name=table_name)
    assert (store.table_name, store.lease_table_name, store.unique_keys_table_name) == (
        table_name,
        expected_lease,
        expected_unique,
    )
    store.ensure_schema()
    ddl_sql = " ".join(" ".join(call[0] for call in drv.executed).split())
    assert f"CREATE TABLE IF NOT EXISTS {table_name}" in ddl_sql
    assert f"CREATE INDEX IF NOT EXISTS {expected_idx} ON {table_name}" in ddl_sql
    assert f"app_schema.{expected_idx}" not in ddl_sql
    with pytest.raises(ValueError):
        SyncPostgresQueueStore(cast("Any", drv), table_name="a.b.c")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_store_extended_ops_dlq_replay_and_sorted_heartbeats(
    mode: Literal["sync", "async"],
) -> None:
    """Verify PostgreSQL ON CONFLICT identity reservations, maintenance, replay_dlq, and locked classification."""
    _, drv, store = _make_store("postgres", mode, table_name="custom_pg_jobs")
    await settle(mode, store.enqueue(QueueEntry(job_id="pg-empty", queue="default", task_name="t", payload=b"{}")))
    assert drv.executed[-1][1][20] is None
    await settle(mode, store.claim_job("pg-c1", worker_id="w-1", lease_seconds=30.0))
    assert "cancel_requested = FALSE" in drv.executed[-1][0]

    drv.select_rows = [{"unique_key": "key-1"}]
    assert await settle(mode, store.reserve_unique_key("key-1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_unique_key("key-1"))
    assert await settle(mode, store.acquire_lease("lease-1", owner_id="worker-1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_lease("lease-1", owner_id="worker-1"))
    assert await settle(mode, store.reap_stale()) == 1
    assert "CASE WHEN attempt >= max_attempts THEN 'dead_letter' ELSE 'ready' END" in drv.executed[-1][0]

    drv.select_rows = [{"unique_key": "idem-k1"}]
    assert (
        await settle(mode, store.reserve_identity("idem-k1", job_id="j-1", task_name="t.run", ttl_seconds=None)) is None
    )
    assert "ON CONFLICT (unique_key) DO UPDATE" in drv.executed[-1][0]
    assert "expires_at_ms IS NOT NULL" in drv.executed[-1][0]

    drv.select_rows = []
    if mode == "sync":
        loser_drv: Any = _RecordingSyncSqlDriver()
        loser_drv.select_one_or_none = lambda sql, params=None: (
            loser_drv.executed.append((sql, params)),
            {"unique_key": "idem-k1", "job_id": "j-1", "task_name": "t.run", "created_at_ms": 1700000000000},
        )[1]
        contended_store: Any = SyncPostgresQueueStore(loser_drv)
    else:
        loser_drv = _RecordingAsyncSqlDriver()

        async def _loser_one(sql: str, params: Any = None) -> dict[str, Any]:
            loser_drv.executed.append((sql, params))
            return {"unique_key": "idem-k1", "job_id": "j-1", "task_name": "t.run", "created_at_ms": 1700000000000}

        loser_drv.select_one_or_none = _loser_one
        contended_store = AsyncPostgresQueueStore(loser_drv)
    assert await settle(
        mode, contended_store.reserve_identity("idem-k1", job_id="j-2", task_name="t.other", ttl_seconds=30.0)
    ) == QueueReservation(key="idem-k1", job_id="j-1", task_name="t.run", created_at_ms=1700000000000)
    assert "expires_at_ms IS NULL OR expires_at_ms > $2" in loser_drv.executed[1][0]

    assert await settle(mode, store.reset_identity("idem-k1", expected_job_id="j-1")) is True
    assert "job_id = $2" in drv.executed[-1][0]
    assert await settle(mode, store.reset_identity("idem-k1")) is True
    assert await settle(mode, store.cleanup_terminal(before_ms=5000, limit=10)) == 1
    assert "WITH doomed AS" in drv.executed[-2][0]
    assert await settle(mode, store.cleanup_terminal(before_ms=9000)) == 1
    assert "DELETE FROM custom_pg_jobs" in drv.executed[-2][0]
    assert await settle(mode, store.assign_worker("j-1", worker_id="w-9", attempt=2)) is True
    assert await settle(mode, store.touch_heartbeats(["pg-z", "pg-a"], heartbeat_at_ms=12345)) == 1
    assert "FOR NO KEY UPDATE OF q SKIP LOCKED" in drv.executed[-1][0]
    assert drv.executed[-1][1][2] == ["pg-a", "pg-z"]
    assert await settle(mode, store.null_heartbeats(["pg-z", "pg-a"])) == 1
    assert drv.executed[-1][1][1] == ["pg-a", "pg-z"]
    assert await settle(mode, store.interrupt_task("j-1", error="cancelled by operator")) is True
    assert await settle(mode, store.expire_overdue(now_ms=7777, limit=25)) == 1
    assert await settle(mode, store.heartbeat(["pg-z", "pg-a", "pg-m"], worker_id="w-1", lease_seconds=30.0)) == 1
    assert "FOR NO KEY UPDATE OF q SKIP LOCKED" in drv.executed[-1][0]
    assert drv.executed[-1][1][2] == ["pg-a", "pg-m", "pg-z"]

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
        "metadata": None,
    }
    drv.select_rows = [sample_row]
    by_key = await settle(mode, store.get_entry_by_key("k-bill", queue="billing"))
    assert by_key is not None
    assert by_key.priority == 5
    assert by_key.metadata == {}
    assert "LEFT JOIN vertebra_queue_unique_keys u ON u.job_id = j.job_id" in drv.executed[-1][0]
    listed = await settle(mode, store.list_entries(None, status="ready", limit=50))
    assert len(listed) == 1
    assert "WHERE status = $1" in drv.executed[-1][0]
    if mode == "async":
        backend = PostgreSQLQueueBackend(store=store)
        replayed = await backend.replay_dlq("j-key-1")
        assert replayed is not None
        assert replayed.task_name == "tasks.bill"

    responses: Iterator[list[dict[str, Any]]] = iter(
        [[{"job_id": "pg-a", "cancel_requested": False}], [{"job_id": "pg-m"}]]
    )
    if mode == "sync":
        drv.select = lambda sql, params=None: (drv.executed.append((sql, params)), next(responses))[1]
    else:

        async def _locked_select(sql: str, params: Any = None) -> list[dict[str, Any]]:
            drv.executed.append((sql, params))
            return next(responses)

        drv.select = _locked_select
    renewal = await settle(mode, store.renew_claims(["pg-z", "pg-a", "pg-m"], worker_id="w-1", lease_seconds=30.0))
    assert renewal == QueueHeartbeatResult(
        touched_job_ids=frozenset({"pg-a"}),
        locked_job_ids=frozenset({"pg-m"}),
        missed_job_ids=frozenset({"pg-z"}),
        cancel_requested_job_ids=frozenset(),
    )


def test_oracle_bounded_maintenance_and_companion_overrides() -> None:
    """Verify Oracle maintenance rechecks eligibility on write, overrides companion tables, and rejects 3-part names."""
    drv = _RecordingSyncSqlDriver()
    store = SyncOracleQueueStore(
        cast("Any", drv),
        table_name="app_schema.custom_jobs",
        lease_table_name="ops.my_leases",
        unique_keys_table_name="ops.my_unique_keys",
    )
    assert (store.lease_table_name, store.unique_keys_table_name) == ("ops.my_leases", "ops.my_unique_keys")
    with pytest.raises(ValueError):
        SyncOracleQueueStore(cast("Any", drv), table_name="a.b.c")

    plain = SyncOracleQueueStore(cast("Any", drv))
    plain.promote_scheduled(now_ms=10, limit=1)
    plain.expire_overdue(now_ms=20, limit=2)
    plain.cleanup_terminal(before_ms=30, limit=3)
    for (sql, params), (status, deadline, binds) in zip(
        drv.executed[:3],
        (
            ("status = 'ready'", "scheduled_at_ms <= :now_ms", {"now_ms": 10, "limit_val": 1}),
            ("status = 'ready'", "expires_at_ms <= :now_ms", {"now_ms": 20, "limit_val": 2}),
            (
                "status IN ('completed', 'cancelled', 'dead_letter', 'expired')",
                "COALESCE(completed_at_ms, updated_at_ms) < :before_ms",
                {"before_ms": 30, "limit_val": 3},
            ),
        ),
        strict=True,
    ):
        outer, _, candidates = sql.partition("job_id IN (SELECT")
        assert status in outer and deadline in outer
        assert status in candidates and deadline in candidates
        assert "FETCH FIRST :limit_val ROWS ONLY" in candidates
        assert params == binds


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
        ({"extra_columns": (QueueExtraColumn("cancel_flag"),), "cancel_request_column": "CANCEL_FLAG"}, "collides"),
    ],
)
def test_oracle_queue_store_rejects_invalid_column_declarations(store_kwargs: dict[str, Any], match: str) -> None:
    """Verify Oracle extra column and cancel-request column declarations are validated at construction."""
    with pytest.raises(ValueError, match=match):
        SyncOracleQueueStore(cast("Any", _RecordingSyncSqlDriver()), **store_kwargs)
    with pytest.raises(ValueError, match=match):
        AsyncOracleQueueStore(cast("Any", _RecordingAsyncSqlDriver()), **store_kwargs)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_queue_store_extra_columns_cancel_config_replace_payload_and_stats(
    mode: Literal["sync", "async"],
) -> None:
    """Verify Oracle MERGE reservations, extra columns, cancel_request_column options, DBMS_LOB.COMPARE, reap_stale, and stats."""
    _, drv, store = _make_store(
        "oracle",
        mode,
        table_name="billing.jobs",
        extra_columns=(QueueExtraColumn("execution_id"), QueueExtraColumn("tenant_code", source="tenant")),
    )
    assert [col.key for col in store.extra_columns] == ["execution_id", "tenant"]
    await settle(mode, store.ensure_schema())
    assert not any("execution_id" in sql for sql, _ in drv.executed)

    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="ora-x1",
                queue="exports",
                task_name="tasks.export",
                payload=b"{}",
                metadata={"execution_id": "exec-1", "tenant": "acme", "unmapped": "dropped"},
            )
        ),
    )
    insert_sql, insert_params = drv.executed[-1]
    assert "updated_at_ms, execution_id, tenant_code, cancel_requested) VALUES (" in insert_sql
    assert insert_sql.endswith(":updated_at_ms, :x0, :x1, 0)")
    assert (insert_params["x0"], insert_params["x1"]) == ("exec-1", "acme")
    assert "dropped" not in insert_params.values()

    await settle(mode, store.enqueue(QueueEntry(job_id="ora-x2", queue="exports", task_name="t", payload=b"{}")))
    assert drv.executed[-1][1]["metadata"] is None
    assert drv.executed[-1][1]["x0"] is None

    drv.select_rows = [
        {
            "JOB_ID": "ora-x1",
            "QUEUE": "exports",
            "TASK_NAME": "tasks.export",
            "PAYLOAD": b"{}",
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "STATUS": "ready",
            "LEASE_UNTIL_MS": 0,
            "HEADERS": None,
            "METADATA": '{"execution_id":"stale","trace":{"id":42}}',
            "EXECUTION_ID": "exec-override",
            "TENANT_CODE": "acme",
        }
    ]
    fetched = await settle(mode, store.get_entry("ora-x1"))
    assert fetched is not None
    assert fetched.metadata == {"execution_id": "exec-override", "tenant": "acme", "trace": {"id": 42}}
    assert [e.metadata for e in await settle(mode, store.list_entries("exports"))] == [fetched.metadata]
    assert (await settle(mode, store.get_entry_by_key("export-key", queue="exports"))) is not None
    assert (await settle(mode, store.get_entry_by_key("export-key"))) is not None
    assert [e.metadata for e in await settle(mode, store.claim(["exports"], worker_id="ora-w1"))] == [fetched.metadata]

    assert (
        await settle(mode, store.reserve_identity("idem-forever", job_id="job-1", task_name="t", ttl_seconds=None))
        is None
    )
    assert "MERGE INTO billing.vertebra_queue_unique_keys" in drv.executed[-1][0]
    drv.affected_rows = 0
    drv.select_rows = [{"UNIQUE_KEY": "idem-forever", "JOB_ID": "job-1", "TASK_NAME": "t", "CREATED_AT_MS": 1700}]
    res = await settle(mode, store.reserve_identity("idem-forever", job_id="job-2", task_name="t", ttl_seconds=60.0))
    assert res == QueueReservation(key="idem-forever", job_id="job-1", task_name="t", created_at_ms=1700)
    assert await settle(mode, store.get_reservation("idem-forever")) == res
    drv.affected_rows = 1
    assert await settle(mode, store.reset_identity("idem-forever", expected_job_id="job-1")) is True
    assert "job_id = :expected_job_id" in drv.executed[-1][0]
    assert await settle(mode, store.reset_identity("idem-forever")) is True
    assert await settle(mode, store.assign_worker("job-1", worker_id="w-9", attempt=1)) is True
    assert await settle(mode, store.touch_heartbeats(["ora-z", "ora-a"], heartbeat_at_ms=1234)) == 1
    assert await settle(mode, store.null_heartbeats(["ora-a"])) == 1
    assert await settle(mode, store.interrupt_task("job-1", error="stop")) is True
    assert await settle(mode, store.cleanup_terminal(before_ms=17000)) == 1
    assert await settle(mode, store.expire_overdue(now_ms=17000)) == 1
    assert await settle(mode, store.reserve_unique_key("ora-key-1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_unique_key("ora-key-1"))
    assert await settle(mode, store.acquire_lease("ora-lease-1", owner_id="ora-w1", ttl_seconds=60.0)) is True
    await settle(mode, store.release_lease("ora-lease-1", owner_id="ora-w1"))

    await settle(mode, store.heartbeat(["ora-z", "ora-a", "ora-m"], worker_id="w-1", lease_seconds=30.0))
    hb_sql, hb_params = drv.executed[-1]
    assert "heartbeat_at_ms = :now_ms" in hb_sql
    assert [hb_params["j0"], hb_params["j1"], hb_params["j2"]] == ["ora-a", "ora-m", "ora-z"]

    assert await settle(mode, store.replace_payload("ora-1", attempt=2, expected=b"old", payload=b"new")) is True
    assert "DBMS_LOB.COMPARE(payload, :expected) = 0" in drv.executed[-1][0]
    assert "status IN ('ready', 'claimed')" in drv.executed[-1][0]

    await settle(mode, store.reap_stale())
    reap_sql = drv.executed[-1][0]
    assert "cancel_requested = 0" in reap_sql
    assert "error = CASE" in reap_sql
    assert "completed_at_ms = CASE WHEN attempt >= max_attempts THEN :now_ms ELSE completed_at_ms END" in reap_sql

    drv.select_rows = [
        {"STATUS": "ready", "CNT": 5, "SCHEDULED_CNT": 2},
        {"STATUS": "claimed", "CNT": 1, "SCHEDULED_CNT": 0},
        {"STATUS": "dead_letter", "CNT": 3, "SCHEDULED_CNT": 0},
    ]
    assert await settle(mode, store.get_statistics("critical")) == {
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
    drv.select_rows = [
        {
            "JOB_ID": "ora-x1",
            "QUEUE": "exports",
            "TASK_NAME": "tasks.export",
            "PAYLOAD": b"{}",
            "ATTEMPT": 1,
            "MAX_ATTEMPTS": 3,
            "STATUS": "ready",
            "LEASE_UNTIL_MS": 0,
            "HEADERS": None,
        }
    ]
    assert await settle(mode, store.list_entries(queue=None, status="ready", limit=50))
    assert "queue = :queue" not in drv.executed[-1][0]
    assert await settle(mode, store.list_entries(queue=None, status=None, limit=15))
    assert "WHERE" not in drv.executed[-1][0]

    if mode == "async":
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
        replayed = await OracleQueueBackend(store=store).replay_dlq("dlq-1")
        assert replayed is not None
        assert replayed.attempt == 1

    _, custom_drv, custom_store = _make_store(
        "oracle", mode, table_name="billing.jobs", cancel_request_column="stop_flag"
    )
    assert custom_store.cancel_request_column == "stop_flag"
    assert await settle(mode, custom_store.request_cancel("ora-d1")) is True
    assert custom_drv.executed[-1][0].startswith("UPDATE billing.jobs SET stop_flag = 1")

    _, disabled_drv, disabled_store = _make_store("oracle", mode, cancel_request_column=None)
    assert disabled_store.cancel_request_column is None
    await settle(mode, disabled_store.ensure_schema())
    assert not any("cancel_requested" in sql for sql, _ in disabled_drv.executed)
    with pytest.raises(NotSupportedError, match="cancel_request_column"):
        await settle(mode, disabled_store.request_cancel("ora-n1"))
    disabled_drv.select_rows = [{"JOB_ID": "ora-n1"}]
    renewal = await settle(
        mode, disabled_store.renew_claims(["ora-n1", "ora-n2"], worker_id="ora-w1", lease_seconds=15.0)
    )
    assert renewal == QueueHeartbeatResult(touched_job_ids=frozenset({"ora-n1"}), missed_job_ids=frozenset({"ora-n2"}))
    assert disabled_drv.executed[-1][0].endswith("RETURNING job_id INTO :out_job_id")
