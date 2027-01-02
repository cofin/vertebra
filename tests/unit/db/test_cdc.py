"""Unit tests for ChangeFeed spill handling, shared helpers, and database change-stream adapters."""

import asyncio
import threading
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Literal, cast

import msgspec
import pytest

import vertebra.db as db_pkg
import vertebra.db.driver as driver_pkg
from tests._support.sql_adapters.oracle import StubAsyncOracleClient, StubSyncOracleClient
from tests._support.sql_adapters.spanner import FakeSpannerClient
from vertebra._vertebra import (
    DataError,
    IntegrityError,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    SerializationFailure,
)
from vertebra.db import (
    AsyncObjectStoreCheckpointStore,
    AsyncSQLCheckpointStore,
    CheckpointConflictError,
    DurableCheckpoint,
    SyncObjectStoreCheckpointStore,
    SyncSQLCheckpointStore,
)
from vertebra.db.adapters import mongodb, mssql, mysql, oracle, spanner
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.adapters.mongodb import (
    AsyncMongoDBChangeStreamSource,
    AsyncMongoDBDriver,
    MemoryMongoDBCheckpointStore,
    MongoDBChangeConfig,
    MongoDBCheckpoint,
    MongoDBCheckpointStore,
    MongoDBConfig,
    SyncMongoDBChangeStreamSource,
    SyncMongoDBDriver,
)
from vertebra.db.adapters.mssql import (
    AsyncMSSQLChangeStreamSource,
    AsyncMSSQLDriver,
    MemoryMSSQLCheckpointStore,
    MSSQLChangeConfig,
    MSSQLCheckpoint,
    MSSQLCheckpointStore,
    SyncMSSQLChangeStreamSource,
    SyncMSSQLDriver,
)
from vertebra.db.adapters.mssql.change_stream import MSSQLCheckpointConflictError
from vertebra.db.adapters.mysql import (
    AsyncMySQLChangeStreamSource,
    AsyncMySQLDriver,
    MemoryMySQLCheckpointStore,
    MySQLChangeConfig,
    MySQLCheckpoint,
    MySQLCheckpointStore,
    SyncMySQLChangeStreamSource,
    SyncMySQLDriver,
)
from vertebra.db.adapters.mysql.change_stream import MySQLCheckpointConflictError
from vertebra.db.adapters.oracle import (
    AsyncOracleChangeStreamSource,
    AsyncOracleCheckpointStore,
    AsyncOracleDriver,
    MemoryOracleCheckpointStore,
    OracleChangeConfig,
    OracleCheckpoint,
    OracleCheckpointConflictError,
    OracleCheckpointStore,
    SyncOracleChangeStreamSource,
    SyncOracleDriver,
)
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver
from vertebra.db.adapters.spanner.change_stream import (
    AsyncSpannerChangeStreamSource,
    SpannerChangeStreamRecord,
    SyncSpannerChangeStreamSource,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver import (
    DUCKDB_DIALECT_TAG,
    ORACLE_DIALECT_TAG,
    POSTGRES_DIALECT_TAG,
    SQLITE_DIALECT_TAG,
)
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.db.driver.change_stream import (
    AsyncMemoryCASCheckpointStore,
    AsyncPollingChangeStreamSource,
    SyncPollingChangeStreamSource,
    _encode_checkpoint_payload,
    compute_backoff_delay,
)
from vertebra.framework.realtime.channels import ChannelBus
from vertebra.storage import AsyncObjectStore, LocalConfig, ObjectMeta, PutResult, SyncObjectStore
from vertebra.typing import ImproperConfigurationError, PreconditionError
from vertebra.utils.serializers import decode_json, encode_json

_SPANNER_START = "2026-11-02T00:00:00Z"
_SPANNER_END = "2026-11-02T01:00:00Z"


class _BlockingSpillStore:
    """In-memory spill store that blocks on put() until released or raises on failure."""

    def __init__(self, *, fail_with: Exception | None = None) -> None:
        self.put_started = threading.Event()
        self.allow_put_finish = threading.Event()
        self.fail_with = fail_with
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, data: bytes) -> None:
        """Record put start, wait for release, and store or raise."""
        self.put_started.set()
        if self.fail_with is not None:
            raise self.fail_with
        self.allow_put_finish.wait(timeout=5.0)
        self.objects[key] = data

    def get(self, key: str) -> bytes:
        """Return stored bytes for key."""
        return self.objects[key]


class _CheckpointConflictError(RuntimeError):
    """Conflict error raised by _TestAsyncCheckpointStore on CAS mismatch."""


class _TestCheckpoint(msgspec.Struct, frozen=True):
    """Minimal immutable checkpoint satisfying the CAS checkpoint protocol."""

    stream_key: str
    version: int
    next_event_id: int


class _TestAsyncCheckpointStore(AsyncMemoryCASCheckpointStore[str, _TestCheckpoint]):
    """Concrete async in-memory CAS checkpoint store for cross-loop tests."""

    async def load(self, key: str) -> _TestCheckpoint | None:
        """Load the stored checkpoint for key."""
        return await self._load(key)

    def _get_key(self, checkpoint: _TestCheckpoint) -> str:
        return checkpoint.stream_key

    def _build_conflict(
        self,
        message: str,
        key: str,
        expected_version: int | None,
        actual_version: int | None,
    ) -> Exception:
        return _CheckpointConflictError(f"{key}: {message} (expected={expected_version}, actual={actual_version})")


class _RecordingSelectState:
    """Shared queue-backed response state for sync and async SQL select stand-ins."""

    __slots__ = ("_responses", "calls")

    def __init__(self, responses: Sequence[list[dict[str, Any]] | BaseException] = ()) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]] = []

    def next_rows(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None) -> list[Any]:
        self.calls.append((sql, parameters))
        if not self._responses:
            return []
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class _RecordingSyncSelectDriver:
    """Synchronous driver stand-in serving queued row batches or scripted errors."""

    def __init__(self, responses: Sequence[list[dict[str, Any]] | BaseException] = ()) -> None:
        self._state = _RecordingSelectState(responses)

    @property
    def calls(self) -> list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]]:
        return self._state.calls

    def select(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> list[Any]:
        return self._state.next_rows(sql, parameters)

    def select_one_or_none(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> Any | None:
        rows = self._state.next_rows(sql, parameters)
        return rows[0] if rows else None


class _RecordingAsyncSelectDriver:
    """Asynchronous driver stand-in serving queued row batches or scripted errors."""

    def __init__(self, responses: Sequence[list[dict[str, Any]] | BaseException] = ()) -> None:
        self._state = _RecordingSelectState(responses)

    @property
    def calls(self) -> list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]]:
        return self._state.calls

    async def select(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> list[Any]:
        return self._state.next_rows(sql, parameters)

    async def select_one_or_none(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> Any | None:
        rows = self._state.next_rows(sql, parameters)
        return rows[0] if rows else None


class _FakeSyncSqlCursor:
    """Minimal sync DB-API cursor double backing MSSQL and MySQL open_change_stream tests."""

    def __init__(
        self,
        responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]],
        executed_sql: list[str],
    ) -> None:
        self._responses = responses
        self._executed_sql = executed_sql
        self.description: tuple[tuple[str, ...], ...] | None = None
        self.lastrowid: int | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0

    def execute(self, sql: str, parameters: Any = ()) -> "_FakeSyncSqlCursor":
        _ = parameters
        self._executed_sql.append(sql)
        self.description, self._rows = self._responses.pop(0) if self._responses else (None, [])
        self._idx = 0
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def fetchall(self) -> list[tuple[Any, ...]]:
        remaining = self._rows[self._idx :]
        self._idx = len(self._rows)
        return remaining

    def close(self) -> None:
        """Close the cursor double."""


class _FakeAsyncSqlCursor:
    """Minimal async DB-API cursor double backing MSSQL and MySQL open_change_stream tests."""

    def __init__(
        self,
        responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]],
        executed_sql: list[str],
    ) -> None:
        self._responses = responses
        self._executed_sql = executed_sql
        self.description: tuple[tuple[str, ...], ...] | None = None
        self.lastrowid: int | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0

    async def execute(self, sql: str, parameters: Any = ()) -> "_FakeAsyncSqlCursor":
        _ = parameters
        self._executed_sql.append(sql)
        self.description, self._rows = self._responses.pop(0) if self._responses else (None, [])
        self._idx = 0
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    async def fetchall(self) -> list[tuple[Any, ...]]:
        remaining = self._rows[self._idx :]
        self._idx = len(self._rows)
        return remaining

    async def close(self) -> None:
        """Close the async cursor double."""


class _FakeSyncSqlClient:
    """Minimal sync client stand-in backing MSSQL and MySQL driver open_change_stream tests."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self.closed = False
        self.is_closed = False
        self.in_transaction = False
        self.routing_destination = None
        self.connection_id = 42
        self._responses = list(responses)
        self.executed_sql: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _FakeSyncSqlCursor:
        _ = lazy_begin
        return _FakeSyncSqlCursor(self._responses, self.executed_sql)

    def statement_cache_len(self) -> int:
        return 0

    def close(self) -> None:
        self.closed = True
        self.is_closed = True


class _FakeAsyncSqlClient:
    """Minimal async client stand-in backing MSSQL and MySQL driver open_change_stream tests."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self.closed = False
        self.is_closed = False
        self.in_transaction = False
        self.routing_destination = None
        self.connection_id = 43
        self._responses = list(responses)
        self.executed_sql: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _FakeAsyncSqlCursor:
        _ = lazy_begin
        return _FakeAsyncSqlCursor(self._responses, self.executed_sql)

    def statement_cache_len(self) -> int:
        return 0

    async def close(self) -> None:
        self.closed = True
        self.is_closed = True


class _FakeMongoCursorState:
    """Shared iteration state for sync and async fake MongoDB cursors."""

    __slots__ = ("_index", "_items", "_use_fetch_batch", "closed", "fetch_batch_limits")

    def __init__(self, items: Sequence[Mapping[str, Any] | Exception], *, use_fetch_batch: bool = False) -> None:
        self._items = list(items)
        self._index = 0
        self._use_fetch_batch = use_fetch_batch
        self.closed = False
        self.fetch_batch_limits: list[int | None] = []

    def next_batch(self, max_docs: int | None = None) -> list[dict[str, Any]]:
        self.fetch_batch_limits.append(max_docs)
        limit = max_docs if max_docs is not None and max_docs > 0 else len(self._items)
        batch: list[dict[str, Any]] = []
        while self._index < len(self._items) and len(batch) < limit:
            item = self._items[self._index]
            self._index += 1
            if isinstance(item, Exception):
                raise item
            batch.append(dict(item))
        return batch

    def next_doc(self) -> dict[str, Any] | None:
        if self._use_fetch_batch:
            batch = self.next_batch(1)
            return batch[0] if batch else None
        if self._index >= len(self._items):
            return None
        item = self._items[self._index]
        self._index += 1
        if isinstance(item, Exception):
            raise item
        return dict(item)


class _FakeSyncMongoCursor:
    """Fake synchronous MongoDB cursor yielding batches or raising scripted errors."""

    def __init__(self, items: Sequence[Mapping[str, Any] | Exception], *, use_fetch_batch: bool = False) -> None:
        self._state = _FakeMongoCursorState(items, use_fetch_batch=use_fetch_batch)

    def fetch_batch(self, max_docs: int | None = None) -> list[dict[str, Any]]:
        return self._state.next_batch(max_docs)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return self

    def __next__(self) -> dict[str, Any]:
        doc = self._state.next_doc()
        if doc is None:
            raise StopIteration
        return doc

    def close(self) -> None:
        self._state.closed = True


class _FakeAsyncMongoCursor:
    """Fake asynchronous MongoDB cursor yielding batches or raising scripted errors."""

    def __init__(self, items: Sequence[Mapping[str, Any] | Exception], *, use_fetch_batch: bool = False) -> None:
        self._state = _FakeMongoCursorState(items, use_fetch_batch=use_fetch_batch)

    async def fetch_batch(self, max_docs: int | None = None) -> list[dict[str, Any]]:
        return self._state.next_batch(max_docs)

    def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        return self

    async def __anext__(self) -> dict[str, Any]:
        doc = self._state.next_doc()
        if doc is None:
            raise StopAsyncIteration
        return doc

    async def aclose(self) -> None:
        self._state.closed = True


class _FakeSyncAggregateDriver:
    """Fake synchronous MongoDB driver recording aggregate calls and returning scripted cursors."""

    def __init__(self, outcomes: Sequence[Any], *, database: str | None = "appdb") -> None:
        self.config = MongoDBConfig(database=database)
        self._outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []

    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> Any:
        self.calls.append(
            {
                "collection": collection,
                "pipeline": [dict(stage) for stage in pipeline],
                "database": database,
                "max_time_ms": max_time_ms,
                "batch_size": batch_size,
            }
        )
        if not self._outcomes:
            return _FakeSyncMongoCursor([])
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class _FakeAsyncAggregateDriver:
    """Fake asynchronous MongoDB driver recording aggregate calls and returning scripted cursors."""

    def __init__(self, outcomes: Sequence[Any], *, database: str | None = "appdb") -> None:
        self.config = MongoDBConfig(database=database)
        self._outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []

    async def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> Any:
        self.calls.append(
            {
                "collection": collection,
                "pipeline": [dict(stage) for stage in pipeline],
                "database": database,
                "max_time_ms": max_time_ms,
                "batch_size": batch_size,
            }
        )
        if not self._outcomes:
            return _FakeAsyncMongoCursor([])
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class _PartitionSpannerDriver(_RecordingSyncSelectDriver):
    """Return root and child Spanner change-stream records in the active dialect format."""

    def __init__(self, dialect: Literal["googlesql", "spangres"]) -> None:
        super().__init__()
        self.dialect = dialect

    def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        self.calls.append((sql, parameters))
        token = parameters[2] if self.dialect == "spangres" else parameters["token"]
        record: dict[str, Any] = {
            "data_change_record": [{"table_name": "orders", "mod_type": "INSERT", "mods": [{"keys": {"id": token}}]}]
        }
        if token == "root":
            record["child_partitions_record"] = [
                {
                    "start_timestamp": _SPANNER_END,
                    "child_partitions": [{"token": "child", "parent_partition_tokens": ["root"]}],
                }
            ]
        if self.dialect == "spangres":
            return [{"read_json_orders_stream": encode_json(record)}]
        return [{"ChangeRecord": [record]}]


class _AsyncPartitionSpannerDriver:
    """Async adapter over _PartitionSpannerDriver."""

    def __init__(self, dialect: Literal["googlesql", "spangres"]) -> None:
        self.recording = _PartitionSpannerDriver(dialect)
        self.dialect = dialect

    async def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        return self.recording.select(sql, parameters)


def _make_mongo_doc(
    token: str,
    operation: str,
    *,
    db: str = "appdb",
    coll: str = "orders",
    doc_id: str = "ord-1",
    full_document: dict[str, Any] | None = None,
    before_document: dict[str, Any] | None = None,
) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "_id": {"_data": token},
        "operationType": operation,
        "ns": {"db": db, "coll": coll},
        "documentKey": {"_id": doc_id},
    }
    if full_document is not None:
        doc["fullDocument"] = full_document
    if before_document is not None:
        doc["fullDocumentBeforeChange"] = before_document
    return doc


class _ChangeStreamSpec(msgspec.Struct, frozen=True):
    """Engine metadata for parametrized export, protocol, spill, and crash tests."""

    engine: str
    module: Any
    export_names: tuple[str, ...]
    sync_cls: type[Any]
    async_cls: type[Any]
    checkpoint_store_cls: type[Any] | None = None
    checkpoint_proto: type[Any] | None = None


_CHANGE_STREAM_SPECS: dict[str, _ChangeStreamSpec] = {
    "mssql": _ChangeStreamSpec(
        engine="mssql",
        module=mssql,
        export_names=(
            "MSSQLChangeConfig",
            "MSSQLCheckpoint",
            "MSSQLCheckpointStore",
            "MemoryMSSQLCheckpointStore",
            "SyncMSSQLChangeStreamSource",
            "AsyncMSSQLChangeStreamSource",
        ),
        sync_cls=SyncMSSQLChangeStreamSource,
        async_cls=AsyncMSSQLChangeStreamSource,
        checkpoint_store_cls=MemoryMSSQLCheckpointStore,
        checkpoint_proto=MSSQLCheckpointStore,
    ),
    "oracle": _ChangeStreamSpec(
        engine="oracle",
        module=oracle,
        export_names=(
            "AsyncOracleChangeStreamSource",
            "AsyncOracleCheckpointStore",
            "MemoryOracleCheckpointStore",
            "OracleChangeConfig",
            "OracleCheckpoint",
            "OracleCheckpointConflictError",
            "OracleCheckpointStore",
            "SyncOracleChangeStreamSource",
        ),
        sync_cls=SyncOracleChangeStreamSource,
        async_cls=AsyncOracleChangeStreamSource,
        checkpoint_store_cls=MemoryOracleCheckpointStore,
        checkpoint_proto=OracleCheckpointStore,
    ),
    "mysql": _ChangeStreamSpec(
        engine="mysql",
        module=mysql,
        export_names=(
            "AsyncMySQLChangeStreamSource",
            "MemoryMySQLCheckpointStore",
            "MySQLChangeConfig",
            "MySQLCheckpoint",
            "MySQLCheckpointStore",
            "SyncMySQLChangeStreamSource",
        ),
        sync_cls=SyncMySQLChangeStreamSource,
        async_cls=AsyncMySQLChangeStreamSource,
        checkpoint_store_cls=MemoryMySQLCheckpointStore,
        checkpoint_proto=MySQLCheckpointStore,
    ),
    "mongodb": _ChangeStreamSpec(
        engine="mongodb",
        module=mongodb,
        export_names=(
            "AsyncMongoDBChangeStreamSource",
            "MemoryMongoDBCheckpointStore",
            "MongoDBChangeConfig",
            "MongoDBCheckpoint",
            "MongoDBCheckpointStore",
            "SyncMongoDBChangeStreamSource",
        ),
        sync_cls=SyncMongoDBChangeStreamSource,
        async_cls=AsyncMongoDBChangeStreamSource,
        checkpoint_store_cls=MemoryMongoDBCheckpointStore,
        checkpoint_proto=MongoDBCheckpointStore,
    ),
    "spanner": _ChangeStreamSpec(
        engine="spanner",
        module=spanner,
        export_names=(
            "SyncSpannerChangeStreamSource",
            "AsyncSpannerChangeStreamSource",
            "SpannerChildPartition",
            "SpannerChangeStreamRecord",
        ),
        sync_cls=SyncSpannerChangeStreamSource,
        async_cls=AsyncSpannerChangeStreamSource,
    ),
}


def test_change_feed_spill_put_runs_outside_id_lock() -> None:
    """Concurrent inline publishes commit first while spilled events get ordered IDs and distinct spill keys."""
    store = _BlockingSpillStore()
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16), store=cast("Any", store))
    spilled_payload = {"blob": "x" * 128}
    spilled_result: list[tuple[str, ChangeEvent]] = []

    worker = threading.Thread(target=lambda: spilled_result.append(feed.publish_event("INSERT", spilled_payload)))
    worker.start()
    try:
        assert store.put_started.wait(timeout=2.0)
        _, inline_evt = feed.publish_event("INSERT", {"k": 1})
        assert inline_evt.spilled is False
        assert inline_evt.event_id == 1
        assert [evt.event_id for evt in feed.replay_since(0)] == [1]
    finally:
        store.allow_put_finish.set()
        worker.join(timeout=2.0)

    assert not worker.is_alive()
    spilled_wire, spilled_evt = spilled_result[0]
    assert spilled_evt.event_id == 2
    assert spilled_evt.spilled is True
    assert [evt.event_id for evt in feed.replay_since(1)] == [2]
    first_spill_key = decode_json(spilled_wire)["spill_key"]
    assert first_spill_key in store.objects
    assert first_spill_key.endswith("1.json")
    assert feed.hydrate_notification(spilled_wire) == spilled_evt

    second_payload = {"blob": "z" * 128}
    second_wire, second_evt = feed.publish_event("UPDATE", second_payload)
    assert second_evt.event_id == 3
    assert decode_json(second_wire)["spill_key"] != first_spill_key
    assert feed.hydrate_notification(second_wire) == second_evt
    assert feed.hydrate_notification(spilled_wire).payload == spilled_payload


def test_change_feed_failed_spill_put_does_not_pollute_history_or_listeners() -> None:
    """When store.put() fails, neither history nor listeners observe the failed event."""
    store = _BlockingSpillStore(fail_with=OSError("object store unavailable"))
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16), store=cast("Any", store))
    seen: list[ChangeEvent] = []
    feed.add_listener(seen.append)
    with pytest.raises(OSError, match="object store unavailable"):
        feed.publish_event("INSERT", {"blob": "y" * 128})
    assert seen == []
    assert feed.replay_since(0) == []


@pytest.mark.parametrize("spill_threshold_bytes", [8, 4096], ids=["spanner-spilled", "spanner-inline"])
def test_change_feed_concurrent_publish_event_assigns_unique_contiguous_ids(spill_threshold_bytes: int) -> None:
    """Concurrent ChangeFeed.publish_event calls produce strictly unique contiguous 1..N*M event_ids."""
    num_threads = 8
    events_per_thread = 25
    total_events = num_threads * events_per_thread
    feed = ChangeFeed(
        CDCConfig(
            channel="concurrent_cdc",
            spill_threshold_bytes=spill_threshold_bytes,
            max_history_size=total_events,
            max_memory_spills=total_events,
        )
    )
    barrier = threading.Barrier(num_threads)
    results_lock = threading.Lock()
    published: list[tuple[str, Any]] = []

    def _worker(worker_id: int) -> None:
        barrier.wait(timeout=5.0)
        local_results = [
            feed.publish_event("INSERT", {"worker": worker_id, "seq": seq}) for seq in range(events_per_thread)
        ]
        with results_lock:
            published.extend(local_results)

    with ThreadPoolExecutor(max_workers=num_threads) as executor:
        for fut in [executor.submit(_worker, idx) for idx in range(num_threads)]:
            fut.result(timeout=10.0)

    assert len(published) == total_events
    assert {evt.event_id for _, evt in published} == set(range(1, total_events + 1))
    assert [evt.event_id for evt in feed.replay_since(0)] == list(range(1, total_events + 1))
    for wire_envelope, evt in published:
        assert feed.hydrate_notification(wire_envelope) == evt


@pytest.mark.parametrize(
    ("attempt", "initial_seconds", "max_seconds", "expected"),
    [
        (1, 0.0, 30.0, 0.0),
        (1, 0.5, 30.0, 0.5),
        (4, 0.5, 30.0, 4.0),
        (10_000, 0.5, 30.0, 30.0),
        (10**18, 1e-300, 12.5, 12.5),
    ],
)
def test_compute_backoff_delay_caps_huge_attempts_without_overflow(
    attempt: int,
    initial_seconds: float,
    max_seconds: float,
    expected: float,
) -> None:
    """Verify _compute_backoff_delay caps arbitrarily large attempt counts at max_seconds."""
    assert compute_backoff_delay(attempt, initial_seconds, max_seconds) == expected


def test_async_memory_cas_checkpoint_store_is_safe_across_loops_and_threads() -> None:
    """Verify _AsyncMemoryCASCheckpointStore enforces CAS across distinct event loops and threads."""
    store = _TestAsyncCheckpointStore()
    initial = _TestCheckpoint(stream_key="orders", version=1, next_event_id=10)
    assert asyncio.run(store.save(initial)) == initial
    assert asyncio.run(store.load("orders")) == initial

    workers = 6
    barrier = threading.Barrier(workers, timeout=5.0)

    def _race_save(idx: int) -> str:
        candidate = _TestCheckpoint(stream_key="orders", version=2, next_event_id=20 + idx)

        async def _run() -> str:
            barrier.wait(timeout=5.0)
            try:
                await store.save(candidate, expected=initial)
            except _CheckpointConflictError:
                return "conflict"
            return f"won:{idx}"

        return asyncio.run(_run())

    with ThreadPoolExecutor(max_workers=workers) as pool:
        outcomes = list(pool.map(_race_save, range(workers), timeout=5.0))

    winners = [item for item in outcomes if item.startswith("won:")]
    assert len(winners) == 1
    assert outcomes.count("conflict") == workers - 1
    winner_idx = int(winners[0].split(":", 1)[1])
    assert asyncio.run(store.load("orders")) == _TestCheckpoint(
        stream_key="orders", version=2, next_event_id=20 + winner_idx
    )


@pytest.mark.parametrize("engine", ["mssql", "oracle", "mysql", "mongodb", "spanner"])
def test_change_stream_exports_and_protocol_conformance(engine: str) -> None:
    """Verify adapter exports, SyncChangeSource/AsyncChangeSource protocols, and checkpoint store protocols."""
    spec = _CHANGE_STREAM_SPECS[engine]
    for name in spec.export_names:
        assert getattr(spec.module, name) is not None
        if engine in ("oracle", "mysql"):
            assert name in spec.module.__all__

    if spec.checkpoint_store_cls is not None and spec.checkpoint_proto is not None:
        assert isinstance(spec.checkpoint_store_cls(), spec.checkpoint_proto)

    if engine == "mssql":
        cfg: Any = MSSQLChangeConfig(table="orders", schema="sales", start_version=4, max_rows_per_poll=250)
        sync_src: Any = SyncMSSQLChangeStreamSource(
            _RecordingSyncSelectDriver(), cfg, checkpoint_store=MemoryMSSQLCheckpointStore()
        )
        async_src: Any = AsyncMSSQLChangeStreamSource(
            _RecordingAsyncSelectDriver(), cfg, checkpoint_store=MemoryMSSQLCheckpointStore()
        )
        assert sync_src.build_current_version_query() == "SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version"
        assert (
            sync_src.build_min_valid_version_query()
            == "SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('[sales].[orders]')) AS min_valid_version"
        )
        assert sync_src.build_changes_query() == (
            "SELECT TOP (250) WITH TIES CT.SYS_CHANGE_VERSION, CT.SYS_CHANGE_OPERATION, CT.* "
            "FROM CHANGETABLE(CHANGES [sales].[orders], @P1) AS CT "
            "WHERE CT.SYS_CHANGE_VERSION <= @P2 ORDER BY CT.SYS_CHANGE_VERSION ASC"
        )
        assert async_src.build_changes_query() == sync_src.build_changes_query()
    elif engine == "oracle":
        ocfg = OracleChangeConfig(table="ORDERS", schema="APP")
        ostore = MemoryOracleCheckpointStore()
        odrv_s = SyncOracleDriver(client=StubSyncOracleClient())
        odrv_a = AsyncOracleDriver(client=StubAsyncOracleClient())
        custom_feed = ChangeFeed(CDCConfig(channel="custom_oracle"))
        try:
            sync_src = odrv_s.open_change_stream(ocfg, ostore)
            async_src = odrv_a.open_change_stream(ocfg, ostore, feed=custom_feed)
            assert async_src.feed is custom_feed
            assert sync_src.checkpoint_store is ostore
        finally:
            odrv_s.close()
    elif engine == "mysql":
        mcfg = MySQLChangeConfig(log_file="mysql-bin.000001")
        sync_src = SyncMySQLChangeStreamSource(_RecordingSyncSelectDriver(), mcfg)
        async_src = AsyncMySQLChangeStreamSource(_RecordingAsyncSelectDriver(), mcfg)
    elif engine == "mongodb":
        mdrv_s = SyncMongoDBDriver(MongoDBConfig(database="appdb"))
        mdrv_a = AsyncMongoDBDriver(MongoDBConfig(database="appdb"))
        sync_src = mdrv_s.open_change_stream(MongoDBChangeConfig(collection="orders"))
        async_src = mdrv_a.open_change_stream(MongoDBChangeConfig(collection="orders"))
        assert isinstance(sync_src.checkpoint_store, MongoDBCheckpointStore)
        mdrv_s.close()
        with pytest.raises(InterfaceError, match="closed"):
            mdrv_s.open_change_stream()
    else:
        sync_src = SyncSpannerChangeStreamSource(_RecordingSyncSelectDriver(), "orders_stream")
        async_src = AsyncSpannerChangeStreamSource(_RecordingAsyncSelectDriver(), "orders_stream")

    assert isinstance(sync_src, SyncChangeSource)
    assert isinstance(async_src, AsyncChangeSource)


@pytest.mark.parametrize(
    ("config_cls", "kwargs", "exc_type"),
    [
        pytest.param(MSSQLChangeConfig, {"table": ""}, ValueError, id="mssql-empty-table"),
        pytest.param(MSSQLChangeConfig, {"table": "dbo.orders"}, ValueError, id="mssql-dotted-table"),
        pytest.param(MSSQLChangeConfig, {"table": "orders; DROP TABLE orders"}, ValueError, id="mssql-inj-table"),
        pytest.param(MSSQLChangeConfig, {"table": "orders", "schema": "sales.east"}, ValueError, id="mssql-dot-schema"),
        pytest.param(MSSQLChangeConfig, {"table": "orders", "schema": "dbo]--"}, ValueError, id="mssql-inj-schema"),
        pytest.param(
            MSSQLChangeConfig, {"table": "orders", "start_version": -1}, ImproperConfigurationError, id="mssql-neg-ver"
        ),
        pytest.param(
            MSSQLChangeConfig,
            {"table": "orders", "poll_interval_seconds": -0.01},
            ImproperConfigurationError,
            id="mssql-neg-poll",
        ),
        pytest.param(
            MSSQLChangeConfig, {"table": "orders", "max_rows_per_poll": 0}, ImproperConfigurationError, id="mssql-rows0"
        ),
        pytest.param(OracleChangeConfig, {"table": "APP.ORDERS"}, ValueError, id="oracle-dotted-table"),
        pytest.param(OracleChangeConfig, {"table": "ORDERS; DROP TABLE X"}, ValueError, id="oracle-inj-table"),
        pytest.param(OracleChangeConfig, {"table": "ORDERS", "schema": "APP.SUB"}, ValueError, id="oracle-dot-schema"),
        pytest.param(
            OracleChangeConfig, {"table": "ORDERS", "schema": 'APP"BAD'}, ValueError, id="oracle-quote-schema"
        ),
        pytest.param(
            OracleChangeConfig, {"table": "ORDERS", "start_scn": -1}, ImproperConfigurationError, id="oracle-neg-scn"
        ),
        pytest.param(
            OracleChangeConfig, {"table": "ORDERS", "start_scn": True}, ImproperConfigurationError, id="oracle-bool-scn"
        ),
        pytest.param(
            OracleChangeConfig,
            {"table": "ORDERS", "poll_interval_seconds": -0.1},
            ImproperConfigurationError,
            id="oracle-neg-poll",
        ),
        pytest.param(
            OracleChangeConfig,
            {"table": "ORDERS", "poll_interval_seconds": float("nan")},
            ImproperConfigurationError,
            id="oracle-nan-poll",
        ),
        pytest.param(
            OracleChangeConfig,
            {"table": "ORDERS", "poll_interval_seconds": float("inf")},
            ImproperConfigurationError,
            id="oracle-inf-poll",
        ),
        pytest.param(
            OracleChangeConfig,
            {"table": "ORDERS", "poll_interval_seconds": False},
            ImproperConfigurationError,
            id="oracle-bool-poll",
        ),
        pytest.param(
            OracleChangeConfig,
            {"table": "ORDERS", "max_rows_per_poll": 0},
            ImproperConfigurationError,
            id="oracle-rows0",
        ),
        pytest.param(
            OracleChangeConfig,
            {"table": "ORDERS", "max_rows_per_poll": True},
            ImproperConfigurationError,
            id="oracle-bool-rows",
        ),
        pytest.param(MySQLChangeConfig, {"log_file": ""}, ImproperConfigurationError, id="mysql-empty-log"),
        pytest.param(MySQLChangeConfig, {"log_file": " "}, ImproperConfigurationError, id="mysql-blank-log"),
        pytest.param(MySQLChangeConfig, {"log_file": "."}, ImproperConfigurationError, id="mysql-dot-log"),
        pytest.param(MySQLChangeConfig, {"log_file": ".."}, ImproperConfigurationError, id="mysql-dotdot-log"),
        pytest.param(
            MySQLChangeConfig, {"log_file": "../mysql-bin.000001"}, ImproperConfigurationError, id="mysql-traversal"
        ),
        pytest.param(
            MySQLChangeConfig, {"log_file": "dir/mysql-bin.000001"}, ImproperConfigurationError, id="mysql-slash"
        ),
        pytest.param(
            MySQLChangeConfig,
            {"log_file": "mysql-bin.000001'; DROP TABLE users;--"},
            ImproperConfigurationError,
            id="mysql-inj-log",
        ),
        pytest.param(MySQLChangeConfig, {"log_file": "mysql bin.000001"}, ImproperConfigurationError, id="mysql-space"),
        pytest.param(MySQLChangeConfig, {"log_file": "mysql-bin.000001`"}, ImproperConfigurationError, id="mysql-tick"),
        pytest.param(MySQLChangeConfig, {"start_position": 3}, ImproperConfigurationError, id="mysql-pos3"),
        pytest.param(MySQLChangeConfig, {"start_position": True}, ImproperConfigurationError, id="mysql-bool-pos"),
        pytest.param(
            MySQLChangeConfig, {"poll_interval_seconds": -0.1}, ImproperConfigurationError, id="mysql-neg-poll"
        ),
        pytest.param(
            MySQLChangeConfig,
            {"poll_interval_seconds": float("nan")},
            ImproperConfigurationError,
            id="mysql-nan-poll",
        ),
        pytest.param(MySQLChangeConfig, {"batch_limit": 0}, ImproperConfigurationError, id="mysql-batch0"),
        pytest.param(MySQLChangeConfig, {"batch_limit": False}, ImproperConfigurationError, id="mysql-bool-batch"),
        pytest.param(MySQLChangeConfig, {"stream_key": "   "}, ImproperConfigurationError, id="mysql-blank-key"),
        pytest.param(MongoDBChangeConfig, {"collection": ""}, ImproperConfigurationError, id="mongodb-empty-coll"),
        pytest.param(MongoDBChangeConfig, {"collection": "   "}, ImproperConfigurationError, id="mongodb-blank-coll"),
        pytest.param(MongoDBChangeConfig, {"database": ""}, ImproperConfigurationError, id="mongodb-empty-db"),
        pytest.param(
            MongoDBChangeConfig, {"max_await_time_ms": -1}, ImproperConfigurationError, id="mongodb-neg-await"
        ),
        pytest.param(
            MongoDBChangeConfig, {"max_await_time_ms": True}, ImproperConfigurationError, id="mongodb-bool-await"
        ),
        pytest.param(MongoDBChangeConfig, {"batch_size": 0}, ImproperConfigurationError, id="mongodb-batch0"),
        pytest.param(MongoDBChangeConfig, {"batch_size": False}, ImproperConfigurationError, id="mongodb-bool-batch"),
        pytest.param(
            MongoDBChangeConfig, {"max_reconnect_attempts": -1}, ImproperConfigurationError, id="mongodb-neg-retries"
        ),
        pytest.param(
            MongoDBChangeConfig, {"max_reconnect_attempts": True}, ImproperConfigurationError, id="mongodb-bool-retries"
        ),
        pytest.param(MongoDBChangeConfig, {"resume_after": {}}, ImproperConfigurationError, id="mongodb-empty-resume"),
        pytest.param(MongoDBChangeConfig, {"start_after": {}}, ImproperConfigurationError, id="mongodb-empty-start"),
        pytest.param(
            MongoDBChangeConfig,
            {"resume_after": {"_data": "tok-1"}, "start_after": {"_data": "tok-2"}},
            ImproperConfigurationError,
            id="mongodb-both-tokens",
        ),
        pytest.param(
            MongoDBChangeConfig, {"full_document": "invalid"}, ImproperConfigurationError, id="mongodb-bad-full-doc"
        ),
        pytest.param(
            MongoDBChangeConfig,
            {"full_document_before_change": "invalid"},
            ImproperConfigurationError,
            id="mongodb-bad-before-doc",
        ),
    ],
)
def test_change_config_validation_rejects_invalid_inputs(
    config_cls: type[Any],
    kwargs: dict[str, Any],
    exc_type: type[Exception],
) -> None:
    """Reject unsafe identifiers, conflicting tokens, and out-of-range bounds across all CDC configs."""
    with pytest.raises(exc_type):
        config_cls(**kwargs)


@pytest.mark.parametrize("engine", ["mssql", "oracle", "mysql", "mongodb"])
def test_memory_checkpoint_store_optimistic_cas(engine: str) -> None:
    """Verify optimistic CAS versioning, monotonicity, key matching, and field validation per engine."""
    if engine == "mssql":
        store: Any = MemoryMSSQLCheckpointStore()
        cp1: Any = MSSQLCheckpoint(table_key="dbo.orders", sync_version=10, next_event_id=2, version=1)
        assert store.save(cp1, expected=None) == cp1
        with pytest.raises(MSSQLCheckpointConflictError, match="already exists"):
            store.save(cp1, expected=None)
        cp2 = cp1.advance(sync_version=15, next_event_id=5)
        assert store.save(cp2, expected=cp1) == cp2
        with pytest.raises(MSSQLCheckpointConflictError, match="Stale checkpoint"):
            store.save(cp2.advance(sync_version=16, next_event_id=6), expected=cp1)
        with pytest.raises(MSSQLCheckpointConflictError, match="sync_version cannot regress"):
            store.save(
                MSSQLCheckpoint(table_key="dbo.orders", sync_version=12, next_event_id=6, version=3), expected=cp2
            )
        with pytest.raises(MSSQLCheckpointConflictError, match="table_key does not match"):
            store.save(
                MSSQLCheckpoint(table_key="dbo.other", sync_version=20, next_event_id=6, version=3), expected=cp2
            )
        with pytest.raises(ValueError, match="table_key"):
            MSSQLCheckpoint(table_key="   ", sync_version=1, next_event_id=1)
    elif engine == "oracle":
        store = MemoryOracleCheckpointStore()
        cp1 = OracleCheckpoint(table_key="APP.ORDERS", scn=100, next_event_id=1, version=1)
        assert store.save(cp1, expected=None) == cp1
        with pytest.raises(OracleCheckpointConflictError):
            store.save(first := cp1, expected=None)
        with pytest.raises(OracleCheckpointConflictError):
            store.save(OracleCheckpoint(table_key="APP.ORDERS", scn=110, next_event_id=2, version=1), expected=first)
        with pytest.raises(OracleCheckpointConflictError):
            store.save(
                OracleCheckpoint(table_key="APP.ORDERS", scn=105, next_event_id=2, version=2),
                expected=OracleCheckpoint(table_key="APP.ORDERS", scn=100, next_event_id=1, version=99),
            )
        with pytest.raises(OracleCheckpointConflictError):
            store.save(OracleCheckpoint(table_key="APP.ORDERS", scn=90, next_event_id=2, version=2), expected=first)
        with pytest.raises(OracleCheckpointConflictError):
            store.save(OracleCheckpoint(table_key="APP.ORDERS", scn=110, next_event_id=1, version=1), expected=None)
        with pytest.raises(OracleCheckpointConflictError, match="table_key does not match"):
            store.save(OracleCheckpoint(table_key="APP.OTHER", scn=110, next_event_id=2, version=2), expected=first)
        with pytest.raises(ValueError, match="table_key"):
            OracleCheckpoint(table_key="   ", scn=1, next_event_id=1)
        with pytest.raises(ValueError, match="scn"):
            OracleCheckpoint(table_key="ORDERS", scn=True, next_event_id=1)
    elif engine == "mysql":
        store = MemoryMySQLCheckpointStore()
        cp1 = MySQLCheckpoint(stream_key="mysql:orders", log_file="mysql-bin.000001", position=120, next_event_id=1)
        assert store.save(cp1, expected=None) == cp1
        assert store.load("mysql:orders") == cp1
        with pytest.raises(MySQLCheckpointConflictError):
            store.save(cp1, expected=None)
        with pytest.raises(MySQLCheckpointConflictError):
            store.save(cp1.advance(log_file="mysql-bin.000001", position=250, next_event_id=2), expected=None)
        cp2 = cp1.advance(log_file="mysql-bin.000001", position=250, next_event_id=4)
        assert store.save(cp2, expected=cp1) == cp2
        with pytest.raises(MySQLCheckpointConflictError):
            store.save(cp1.advance(log_file="mysql-bin.000001", position=300, next_event_id=5), expected=cp1)
        with pytest.raises(ValueError, match="position regression"):
            cp2.advance(log_file="mysql-bin.000001", position=200, next_event_id=4)
        rotated = cp2.advance(log_file="mysql-bin.000002", position=4, next_event_id=4)
        assert store.save(rotated, expected=cp2) == rotated
        with pytest.raises(MySQLCheckpointConflictError, match="stream_key does not match"):
            store.save(
                MySQLCheckpoint(
                    stream_key="mysql:other", log_file="mysql-bin.000002", position=4, next_event_id=4, version=4
                ),
                expected=rotated,
            )
        with pytest.raises(ValueError, match="stream_key"):
            MySQLCheckpoint(stream_key="   ", log_file="mysql-bin.000001", position=4, next_event_id=1)
    else:
        store = MemoryMongoDBCheckpointStore()
        assert store.load("mongodb:appdb:orders") is None
        with pytest.raises(SerializationFailure, match="version == 1"):
            store.save(
                MongoDBCheckpoint(
                    stream_key="mongodb:appdb:orders", resume_token={"_data": "t1"}, next_event_id=2, version=2
                ),
                expected=None,
            )
        cp1 = store.save(
            MongoDBCheckpoint(stream_key="mongodb:appdb:orders", resume_token={"_data": "t1"}, next_event_id=2),
            expected=None,
        )
        assert cp1.version == 1
        with pytest.raises(SerializationFailure, match="already exists"):
            store.save(cp1, expected=None)
        cp2 = store.save(cp1.advance(resume_token={"_data": "t2"}, next_event_id=3), expected=cp1)
        assert cp2.version == 2
        with pytest.raises(SerializationFailure, match="Stale"):
            store.save(cp1.advance(resume_token={"_data": "stale"}, next_event_id=4), expected=cp1)
        with pytest.raises(SerializationFailure, match="next_event_id"):
            store.save(
                MongoDBCheckpoint(
                    stream_key="mongodb:appdb:orders", resume_token={"_data": "t3"}, next_event_id=2, version=3
                ),
                expected=cp2,
            )
        with pytest.raises(ValueError, match="resume_token"):
            MongoDBCheckpoint(stream_key="mongodb:appdb:orders", resume_token={}, next_event_id=1)
        with pytest.raises(ValueError, match="next_event_id"):
            MongoDBCheckpoint(stream_key="mongodb:appdb:orders", resume_token={"_data": "t1"}, next_event_id=True)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_change_stream_poll_gap_spill_open_and_crash(mode: Literal["sync", "async"]) -> None:
    """Verify MSSQL I/U/D polling, resume, disabled CT, retention gap, spill/close, open_change_stream, and crash safety."""
    batch_1 = [
        {"SYS_CHANGE_VERSION": 11, "SYS_CHANGE_OPERATION": "I", "order_id": 101},
        {"SYS_CHANGE_VERSION": 12, "SYS_CHANGE_OPERATION": "U", "order_id": 102},
        {"SYS_CHANGE_VERSION": 13, "SYS_CHANGE_OPERATION": "D", "order_id": 103},
    ]
    responses: list[list[dict[str, Any]]] = [
        [{"current_version": 13}],
        [{"min_valid_version": 0}],
        batch_1,
        [{"current_version": 13}],
        [{"current_version": 15}],
        [{"min_valid_version": 10}],
        [{"SYS_CHANGE_VERSION": 15, "SYS_CHANGE_OPERATION": "U", "order_id": 104}],
    ]
    cfg = MSSQLChangeConfig(table="orders", schema="dbo", start_version=10, poll_interval_seconds=0.0)
    cp_store = MemoryMSSQLCheckpointStore()
    drv_cls: Any = _RecordingSyncSelectDriver if mode == "sync" else _RecordingAsyncSelectDriver
    src_cls: Any = SyncMSSQLChangeStreamSource if mode == "sync" else AsyncMSSQLChangeStreamSource
    standin = drv_cls(responses)
    source: Any = src_cls(standin, cfg, checkpoint_store=cp_store)
    events_1 = source.poll_once() if mode == "sync" else await source.poll_once()
    assert [evt.operation for evt in events_1] == ["INSERT", "UPDATE", "DELETE"]
    assert [evt.event_id for evt in events_1] == [1, 2, 3]
    assert (source.poll_once() if mode == "sync" else await source.poll_once()) == []
    resumed: Any = src_cls(standin, cfg, checkpoint_store=cp_store)
    events_2 = resumed.poll_once() if mode == "sync" else await resumed.poll_once()
    assert len(events_2) == 1
    assert resumed.replay_since(3) == events_2
    assert (standin.calls[2][1], standin.calls[6][1]) == ((10, 13), (13, 15))
    assert cp_store.load("dbo.orders") == MSSQLCheckpoint(
        table_key="dbo.orders", sync_version=15, next_event_id=5, version=2
    )

    disabled_src: Any = src_cls(drv_cls([[{"current_version": None}]]), cfg)
    with pytest.raises(OperationalError, match="Change Tracking is not enabled"):
        disabled_src.poll_once() if mode == "sync" else await disabled_src.poll_once()

    gap_cases: tuple[tuple[list[dict[str, Any]], str], ...] = (
        ([{"min_valid_version": 12}], "retention gap"),
        ([{"min_valid_version": None}], "not enabled on table"),
    )
    for min_valid_row, match in gap_cases:
        gap_src: Any = src_cls(drv_cls([[{"current_version": 20}], min_valid_row]), cfg)
        with pytest.raises(OperationalError, match=match):
            gap_src.poll_once() if mode == "sync" else await gap_src.poll_once()

    store = SyncObjectStore("memory://")
    spill_cfg = MSSQLChangeConfig(
        table="audit_log",
        schema="dbo",
        poll_interval_seconds=0.0,
        cdc_config=CDCConfig(channel="mssql_audit", spill_threshold_bytes=120, spill_prefix="cdc/mssql/test"),
    )
    large_note = "X" * 512
    feed = ChangeFeed(spill_cfg.cdc_config, store=store)
    wire_ids: list[str] = []
    feed.add_listener(lambda evt: wire_ids.append(str(evt.event_id)))
    spill_src: Any = src_cls(
        drv_cls(
            [
                [{"current_version": 2}],
                [{"min_valid_version": 0}],
                [{"SYS_CHANGE_VERSION": 2, "SYS_CHANGE_OPERATION": "I", "id": 1, "note": large_note}],
            ]
        ),
        spill_cfg,
        feed=feed,
    )
    collected: list[ChangeEvent] = []
    if mode == "sync":
        for evt in spill_src.stream():
            collected.append(evt)
            spill_src.close()
        with pytest.raises(OperationalError, match="closed"):
            spill_src.poll_once()
    else:
        async for evt in spill_src.stream():
            collected.append(evt)
            await spill_src.aclose()
        with pytest.raises(OperationalError, match="closed"):
            await spill_src.poll_once()
    assert collected[0].spilled is True
    assert collected[0].payload["row"]["note"] == large_note
    assert wire_ids == ["1"]

    open_responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]] = [
        ((("current_version",),), [(5,)]),
        ((("min_valid_version",),), [(0,)]),
        ((("SYS_CHANGE_VERSION",), ("SYS_CHANGE_OPERATION",), ("id",)), [(5, "I", 42)]),
    ]
    open_cfg = MSSQLChangeConfig(table="items", schema="dbo", start_version=1, poll_interval_seconds=0.0)
    if mode == "sync":
        opened = SyncMSSQLDriver(client=cast("Any", _FakeSyncSqlClient(open_responses))).open_change_stream(open_cfg)
        open_events = opened.poll_once()
        opened.close()
    else:
        opened_a = AsyncMSSQLDriver(client=cast("Any", _FakeAsyncSqlClient(open_responses))).open_change_stream(
            open_cfg
        )
        open_events = await opened_a.poll_once()
        await opened_a.aclose()
    assert open_events[0].payload["row"] == {"SYS_CHANGE_VERSION": 5, "SYS_CHANGE_OPERATION": "I", "id": 42}

    crash_cp = MemoryMSSQLCheckpointStore()
    crash_batch: list[list[dict[str, Any]]] = [[{"current_version": 12}], [{"min_valid_version": 0}], [batch_1[0]]]
    crash_src: Any = src_cls(drv_cls(crash_batch), cfg, checkpoint_store=crash_cp)
    with pytest.raises(RuntimeError, match="consumer boom"):
        if mode == "sync":
            for _ in crash_src.stream():
                raise RuntimeError("consumer boom")
        else:
            async for _ in crash_src.stream():
                raise RuntimeError("consumer boom")
    assert crash_cp.load("dbo.orders") is None
    replayed_src: Any = src_cls(drv_cls(crash_batch), cfg, checkpoint_store=crash_cp)
    assert len(replayed_src.poll_once() if mode == "sync" else await replayed_src.poll_once()) == 1
    saved_cp = crash_cp.load("dbo.orders")
    assert saved_cp is not None and saved_cp.sync_version == 12


def test_mssql_change_stream_caps_checkpoint_at_max_row_version_when_batch_full() -> None:
    """When max_rows_per_poll truncates a batch with WITH TIES, advance checkpoint to max row version read."""
    cp_store = MemoryMSSQLCheckpointStore()
    src = SyncMSSQLChangeStreamSource(
        _RecordingSyncSelectDriver(
            [
                [{"current_version": 100}],
                [{"min_valid_version": 0}],
                [
                    {"SYS_CHANGE_VERSION": 10, "SYS_CHANGE_OPERATION": "I", "id": 1},
                    {"SYS_CHANGE_VERSION": 25, "SYS_CHANGE_OPERATION": "U", "id": 2},
                    {"SYS_CHANGE_VERSION": 25, "SYS_CHANGE_OPERATION": "U", "id": 3},
                ],
            ]
        ),
        MSSQLChangeConfig(table="orders", schema="dbo", start_version=0, max_rows_per_poll=2),
        checkpoint_store=cp_store,
    )
    assert len(src.poll_once()) == 3
    assert cp_store.load("dbo.orders") == MSSQLCheckpoint(
        table_key="dbo.orders", sync_version=25, next_event_id=4, version=1
    )


@pytest.mark.parametrize(
    ("schema", "expected_from"),
    [
        ("APP", 'FROM "APP"."ORDERS" VERSIONS BETWEEN SCN :start_scn AND :end_scn t'),
        (None, 'FROM "ORDERS" VERSIONS BETWEEN SCN :start_scn AND :end_scn t'),
    ],
)
def test_oracle_change_stream_sql_builders_and_identifier_guard(schema: str | None, expected_from: str) -> None:
    """Verify Oracle CURRENT_SCN and VERSIONS BETWEEN SCN query generation and pre-SQL identifier check."""
    source = SyncOracleChangeStreamSource(
        _RecordingSyncSelectDriver(), OracleChangeConfig(table="ORDERS", schema=schema)
    )
    assert source.build_current_scn_query() == "SELECT CURRENT_SCN AS current_scn FROM V$DATABASE"
    versions_sql = source.build_versions_query()
    assert expected_from in versions_sql
    assert "RAWTOHEX(VERSIONS_XID) AS VERSIONS_XID" in versions_sql
    assert "FETCH FIRST :max_rows ROWS WITH TIES" in versions_sql
    msgspec.structs.force_setattr(source.config, "table", "ORDERS;DROP")
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        source.build_versions_query()


@pytest.mark.parametrize(
    ("op_code", "expected_op", "lowercase_cols"),
    [("I", "INSERT", False), ("U", "UPDATE", False), ("D", "DELETE", True)],
)
def test_oracle_sync_baseline_mapping_and_resume(op_code: str, expected_op: str, lowercase_cols: bool) -> None:
    """Verify Oracle first-poll SCN baseline, I/U/D mapping, checkpoint advance, and resume."""
    row = (
        {
            "order_id": 42,
            "versions_startscn": 102,
            "versions_endscn": 103,
            "versions_operation": op_code,
            "versions_xid": "0A001200",
        }
        if lowercase_cols
        else {
            "ORDER_ID": 42,
            "VERSIONS_STARTSCN": 102,
            "VERSIONS_ENDSCN": 103,
            "VERSIONS_OPERATION": op_code,
            "VERSIONS_XID": "0A001200",
        }
    )
    driver = _RecordingSyncSelectDriver(
        [[{"current_scn": 100}], [{"current_scn": 100}], [{"current_scn": 105}], [row], [{"current_scn": 110}], []]
    )
    store = MemoryOracleCheckpointStore()
    cfg = OracleChangeConfig(table="ORDERS", schema="APP", poll_interval_seconds=0.0, max_rows_per_poll=250)
    source = SyncOracleChangeStreamSource(driver, cfg, store)
    assert source.poll_once() == []
    assert source.checkpoint is not None and source.checkpoint.scn == 100
    assert source.poll_once() == []
    events = source.poll_once()
    assert [e.operation for e in events] == [expected_op]
    assert events[0].payload["table_key"] == "APP.ORDERS"
    assert driver.calls[3][1] == {"start_scn": 101, "end_scn": 105, "max_rows": 250}
    resumed = SyncOracleChangeStreamSource(driver, cfg, store)
    assert resumed.poll_once() == []
    assert resumed.checkpoint is not None and resumed.checkpoint.scn == 110
    assert driver.calls[5][1] == {"start_scn": 106, "end_scn": 110, "max_rows": 250}
    assert source.replay_since(0) == events


@pytest.mark.parametrize(("op_code", "expected_op"), [("I", "INSERT"), ("U", "UPDATE"), ("D", "DELETE")])
async def test_oracle_async_poll_stream_close_and_crash(op_code: str, expected_op: str) -> None:
    """Verify AsyncOracleChangeStreamSource streaming, graceful aclose, and crash-before-ack safety."""
    driver = _RecordingAsyncSelectDriver(
        [
            [{"CURRENT_SCN": 500}],
            [
                {
                    "ID": 7,
                    "VERSIONS_STARTSCN": 495,
                    "VERSIONS_ENDSCN": None,
                    "VERSIONS_OPERATION": op_code,
                    "VERSIONS_XID": "BEEF",
                }
            ],
            [{"CURRENT_SCN": 505}],
            [
                {
                    "ID": 8,
                    "VERSIONS_STARTSCN": 503,
                    "VERSIONS_ENDSCN": None,
                    "VERSIONS_OPERATION": op_code,
                    "VERSIONS_XID": "CAFE",
                }
            ],
        ]
    )
    cfg = OracleChangeConfig(table="EVENTS", start_scn=490, poll_interval_seconds=0.0)
    store = MemoryOracleCheckpointStore()
    collected: list[ChangeEvent] = []
    async with AsyncOracleChangeStreamSource(driver, cfg, store) as source:
        async for evt in source.stream():
            collected.append(evt)
            if len(collected) == 2:
                await source.aclose()
    assert source.closed is True
    assert [e.operation for e in collected] == [expected_op, expected_op]
    assert driver.calls[3][1] == {"start_scn": 501, "end_scn": 505, "max_rows": 1000}
    saved = store.load("EVENTS")
    assert saved is not None and (saved.scn, saved.next_event_id) == (505, 3)


async def test_oracle_spill_invalid_op_truncation_closed_and_crash() -> None:
    """Verify Oracle ObjectStore spill, invalid op rollback, max_row_scn truncation, closed guards, and crash safety."""
    obj_store = SyncObjectStore("memory://")
    big_note = "Z" * 512
    spill_cfg = OracleChangeConfig(
        table="ORDERS",
        schema="SALES",
        start_scn=190,
        poll_interval_seconds=0.0,
        cdc_config=CDCConfig(channel="oracle_orders", spill_threshold_bytes=128, spill_prefix="cdc/oracle/orders"),
    )
    with SyncOracleChangeStreamSource(
        _RecordingSyncSelectDriver(
            [
                [{"current_scn": 200}],
                [
                    {
                        "ORDER_ID": 99,
                        "NOTES": big_note,
                        "VERSIONS_STARTSCN": 195,
                        "VERSIONS_ENDSCN": 196,
                        "VERSIONS_OPERATION": "I",
                        "VERSIONS_XID": "ABCD",
                    }
                ],
            ]
        ),
        spill_cfg,
        store=obj_store,
    ) as source:
        streamed = []
        for event in source.stream():
            streamed.append(event)
            source.close()
        assert streamed[0].spilled is True
        hydrated = source.feed.hydrate_notification(
            encode_json(
                {
                    "event_id": 1,
                    "channel": "oracle_orders",
                    "operation": "INSERT",
                    "spilled": True,
                    "spill_key": "cdc/oracle/orders/1.json",
                }
            )
        )
        assert hydrated.payload["row"]["NOTES"] == big_note

    bad_source = SyncOracleChangeStreamSource(
        _RecordingSyncSelectDriver(
            [
                [{"current_scn": 20}],
                [
                    {"ID": 1, "VERSIONS_STARTSCN": 14, "VERSIONS_OPERATION": "I"},
                    {"ID": 2, "VERSIONS_STARTSCN": 15, "VERSIONS_OPERATION": "X"},
                ],
            ]
        ),
        OracleChangeConfig(table="ORDERS", start_scn=10),
    )
    with pytest.raises(OperationalError, match="Unsupported Oracle VERSIONS_OPERATION"):
        bad_source.poll_once()
    assert bad_source.checkpoint is None
    assert bad_source.replay_since(0) == []

    trunc_drv = _RecordingSyncSelectDriver(
        [
            [{"current_scn": 200}],
            [
                {"ID": 1, "VERSIONS_STARTSCN": 110, "VERSIONS_OPERATION": "I"},
                {"ID": 2, "VERSIONS_STARTSCN": 120, "VERSIONS_OPERATION": "U"},
                {"ID": 3, "VERSIONS_STARTSCN": 120, "VERSIONS_OPERATION": "I"},
            ],
            [{"current_scn": 200}],
            [{"ID": 4, "VERSIONS_STARTSCN": 180, "VERSIONS_OPERATION": "D"}],
        ]
    )
    trunc_src = SyncOracleChangeStreamSource(
        trunc_drv, OracleChangeConfig(table="ORDERS", start_scn=100, max_rows_per_poll=2, poll_interval_seconds=0.0)
    )
    assert len(trunc_src.poll_once()) == 3
    assert trunc_src.checkpoint is not None and trunc_src.checkpoint.scn == 120
    assert len(trunc_src.poll_once()) == 1
    assert trunc_drv.calls[3][1] == {"start_scn": 121, "end_scn": 200, "max_rows": 2}

    cfg = OracleChangeConfig(table="ORDERS", start_scn=100, poll_interval_seconds=0.0)
    sync_driver = SyncOracleDriver(client=StubSyncOracleClient())
    sync_driver.close()
    with pytest.raises(InterfaceError, match="closed"):
        sync_driver.open_change_stream(cfg)
    async_driver = AsyncOracleDriver(client=StubAsyncOracleClient())
    await async_driver.close()
    with pytest.raises(InterfaceError, match="closed"):
        async_driver.open_change_stream(cfg)
    trunc_src.close()
    with pytest.raises(OperationalError, match="closed"):
        trunc_src.poll_once()
    closed_async = AsyncOracleChangeStreamSource(_RecordingAsyncSelectDriver(), cfg)
    await closed_async.aclose()
    with pytest.raises(OperationalError, match="closed"):
        await closed_async.poll_once()

    row = {
        "ORDER_ID": 7,
        "VERSIONS_STARTSCN": 105,
        "VERSIONS_ENDSCN": None,
        "VERSIONS_OPERATION": "I",
        "VERSIONS_XID": "BEEF",
    }
    for mode in ("sync", "async"):
        cp_store = MemoryOracleCheckpointStore()
        if mode == "sync":
            csrc: Any = SyncOracleChangeStreamSource(
                _RecordingSyncSelectDriver([[{"current_scn": 110}], [row]]), cfg, cp_store
            )
            with pytest.raises(RuntimeError, match="consumer boom"):
                for _ in csrc.stream():
                    raise RuntimeError("consumer boom")
            assert cp_store.load("ORDERS") is None
            resumed: Any = SyncOracleChangeStreamSource(
                _RecordingSyncSelectDriver([[{"current_scn": 110}], [row]]), cfg, cp_store
            )
            assert len(resumed.poll_once()) == 1
        else:
            csrc = AsyncOracleChangeStreamSource(
                _RecordingAsyncSelectDriver([[{"current_scn": 110}], [row]]), cfg, cp_store
            )
            with pytest.raises(RuntimeError, match="consumer boom"):
                async for _ in csrc.stream():
                    raise RuntimeError("consumer boom")
            assert cp_store.load("ORDERS") is None
            resumed = AsyncOracleChangeStreamSource(
                _RecordingAsyncSelectDriver([[{"current_scn": 110}], [row]]), cfg, cp_store
            )
            assert len(await resumed.poll_once()) == 1
        saved = cp_store.load("ORDERS")
        assert saved is not None and saved.scn == 110


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("use_fallback", [False, True])
async def test_mysql_status_fallback_mapping_and_resume(mode: Literal["sync", "async"], use_fallback: bool) -> None:
    """Verify MySQL SHOW BINARY LOG STATUS / SHOW MASTER STATUS fallback, event mapping, and resume."""
    cp_store = MemoryMySQLCheckpointStore()
    cfg = MySQLChangeConfig(poll_interval_seconds=0.0, batch_limit=200, stream_key=f"mysql:{mode}:{use_fallback}")
    status_row = [{"File": "mysql-bin.000003", "Position": 4}]
    batch_1 = [
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 4,
            "Event_type": "Format_desc",
            "Server_id": 1,
            "End_log_pos": 126,
            "Info": "ver 8.4",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 126,
            "Event_type": "Query",
            "Server_id": 1,
            "End_log_pos": 200,
            "Info": "BEGIN",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 200,
            "Event_type": "Table_map",
            "Server_id": 1,
            "End_log_pos": 260,
            "Info": "orders",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 260,
            "Event_type": "Write_rows",
            "Server_id": 1,
            "End_log_pos": 330,
            "Info": "ins",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 330,
            "Event_type": "Update_rows",
            "Server_id": 1,
            "End_log_pos": 410,
            "Info": "upd",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 410,
            "Event_type": "Delete_rows",
            "Server_id": 1,
            "End_log_pos": 470,
            "Info": "del",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 470,
            "Event_type": "Xid",
            "Server_id": 1,
            "End_log_pos": 501,
            "Info": "COMMIT",
        },
    ]
    batch_2 = [
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 501,
            "Event_type": "Write_rows",
            "Server_id": 1,
            "End_log_pos": 580,
            "Info": "ins2",
        }
    ]
    responses: list[list[dict[str, Any]] | BaseException] = (
        [ProgrammingError("syntax error near 'BINARY LOG STATUS'"), status_row] if use_fallback else [status_row]
    )
    responses.extend([batch_1, [], batch_2])
    drv_cls: Any = _RecordingSyncSelectDriver if mode == "sync" else _RecordingAsyncSelectDriver
    src_cls: Any = SyncMySQLChangeStreamSource if mode == "sync" else AsyncMySQLChangeStreamSource
    standin = drv_cls(responses)
    src: Any = src_cls(standin, cfg, checkpoint_store=cp_store)
    events_1 = src.poll_once() if mode == "sync" else await src.poll_once()
    assert [evt.operation for evt in events_1] == ["Query", "INSERT", "UPDATE", "DELETE", "Xid"]
    assert (src.poll_once() if mode == "sync" else await src.poll_once()) == []
    resumed: Any = src_cls(standin, cfg, checkpoint_store=cp_store)
    events_2 = resumed.poll_once() if mode == "sync" else await resumed.poll_once()
    acked = resumed.acknowledge() if mode == "sync" else await resumed.acknowledge()
    assert [evt.event_id for evt in events_2] == [6]
    assert resumed.replay_since(5) == events_2
    assert acked == MySQLCheckpoint(
        stream_key=cfg.stream_key, log_file="mysql-bin.000003", position=580, next_event_id=7, version=2
    )
    sql_calls = [sql for sql, _ in standin.calls]
    assert ("SHOW MASTER STATUS" in sql_calls) is use_fallback


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_rotation_disabled_spill_open_ack_and_crash(mode: Literal["sync", "async"]) -> None:
    """Verify MySQL binlog rotation, invalid rotate rejection, disabled binlog, spill/close, open_change_stream, ack safety, and crash safety."""
    drv_cls: Any = _RecordingSyncSelectDriver if mode == "sync" else _RecordingAsyncSelectDriver
    src_cls: Any = SyncMySQLChangeStreamSource if mode == "sync" else AsyncMySQLChangeStreamSource
    cfg = MySQLChangeConfig(log_file="mysql-bin.000001", start_position=120, poll_interval_seconds=0.0)
    with pytest.raises(ImproperConfigurationError):
        SyncMySQLChangeStreamSource(_RecordingSyncSelectDriver(), MySQLChangeConfig()).build_binlog_events_query(
            "../bad", 4
        )

    cp_store = MemoryMySQLCheckpointStore()
    rot_drv = drv_cls(
        [
            [
                {
                    "Log_name": "mysql-bin.000001",
                    "Pos": 120,
                    "Event_type": "Write_rows",
                    "Server_id": 1,
                    "End_log_pos": 210,
                    "Info": "r1",
                },
                {
                    "Log_name": "mysql-bin.000001",
                    "Pos": 210,
                    "Event_type": "Rotate",
                    "Server_id": 1,
                    "End_log_pos": 255,
                    "Info": "mysql-bin.000002;pos=4",
                },
            ],
            [
                {
                    "Log_name": "mysql-bin.000002",
                    "Pos": 4,
                    "Event_type": "Format_desc",
                    "Server_id": 1,
                    "End_log_pos": 126,
                    "Info": "ver",
                },
                {
                    "Log_name": "mysql-bin.000002",
                    "Pos": 126,
                    "Event_type": "Delete_rows",
                    "Server_id": 1,
                    "End_log_pos": 195,
                    "Info": "r2",
                },
            ],
            [
                {
                    "Log_name": "mysql-bin.000002",
                    "Pos": 195,
                    "Event_type": "Rotate",
                    "Server_id": 1,
                    "End_log_pos": 240,
                    "Info": "../evil;pos=4",
                }
            ],
        ]
    )
    rot_src: Any = src_cls(rot_drv, cfg, checkpoint_store=cp_store)
    first = rot_src.poll_once() if mode == "sync" else await rot_src.poll_once()
    second = rot_src.poll_once() if mode == "sync" else await rot_src.poll_once()
    assert ([e.operation for e in first], [e.operation for e in second]) == (["INSERT"], ["DELETE"])
    assert rot_drv.calls[1][0] == "SHOW BINLOG EVENTS IN 'mysql-bin.000002' FROM 4 LIMIT 500"
    with pytest.raises(ImproperConfigurationError):
        rot_src.poll_once() if mode == "sync" else await rot_src.poll_once()

    disabled_cases: tuple[list[list[dict[str, Any]] | BaseException], ...] = (
        [[]],
        [ProgrammingError("syntax error"), []],
    )
    for disabled_resp in disabled_cases:
        dsrc: Any = src_cls(drv_cls(disabled_resp), MySQLChangeConfig(poll_interval_seconds=0.0))
        with pytest.raises(OperationalError, match="binary logging is disabled or unavailable"):
            dsrc.poll_once() if mode == "sync" else await dsrc.poll_once()

    store = SyncObjectStore("memory://")
    spill_cfg = MySQLChangeConfig(
        log_file="mysql-bin.000009",
        start_position=4,
        poll_interval_seconds=0.0,
        cdc_config=CDCConfig(channel="mysql_cdc", spill_threshold_bytes=120, spill_prefix="cdc/mysql/test"),
    )
    large_info = "B" * 512
    spill_src: Any = src_cls(
        drv_cls(
            [
                [
                    {
                        "Log_name": "mysql-bin.000009",
                        "Pos": 4,
                        "Event_type": "Write_rows",
                        "Server_id": 1,
                        "End_log_pos": 600,
                        "Info": large_info,
                    }
                ]
            ]
        ),
        spill_cfg,
        feed=ChangeFeed(spill_cfg.cdc_config, store=store),
    )
    collected: list[ChangeEvent] = []
    if mode == "sync":
        for evt in spill_src.stream():
            collected.append(evt)
            spill_src.close()
        with pytest.raises(OperationalError, match="closed"):
            spill_src.poll_once()
    else:
        async for evt in spill_src.stream():
            collected.append(evt)
            await spill_src.aclose()
        with pytest.raises(OperationalError, match="closed"):
            await spill_src.poll_once()
    assert collected[0].spilled is True and collected[0].payload["info"] == large_info

    raw_responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]] = [
        ((("File",), ("Position",)), [("mysql-bin.000010", 4)]),
        (
            (("Log_name",), ("Pos",), ("Event_type",), ("Server_id",), ("End_log_pos",), ("Info",)),
            [("mysql-bin.000010", 4, "Write_rows", 1, 140, "row insert")],
        ),
    ]
    open_cfg = MySQLChangeConfig(
        poll_interval_seconds=0.0,
        stream_key=f"driver:{mode}",
        cdc_config=CDCConfig(channel="driver_cdc", spill_threshold_bytes=64, spill_prefix="cdc/mysql/driver"),
    )
    if mode == "sync":
        client = _FakeSyncSqlClient(raw_responses)
        with SyncMySQLDriver(client=cast("Any", client)).open_change_stream(
            open_cfg, MemoryMySQLCheckpointStore(), store=store
        ) as s:
            open_evts = s.poll_once()
            acked = s.acknowledge(open_evts[0])
        assert client.executed_sql == [
            "SHOW BINARY LOG STATUS",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000010' FROM 4 LIMIT 500",
        ]
    else:
        aclient = _FakeAsyncSqlClient(raw_responses)
        async with AsyncMySQLDriver(client=cast("Any", aclient)).open_change_stream(
            open_cfg, MemoryMySQLCheckpointStore(), store=store
        ) as s:
            open_evts = await s.poll_once()
            acked = await s.acknowledge(open_evts[0])
        assert aclient.executed_sql == [
            "SHOW BINARY LOG STATUS",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000010' FROM 4 LIMIT 500",
        ]
    assert acked.position == 140 and open_evts[0].spilled is True

    ack_src: Any = src_cls(
        drv_cls(
            [
                [
                    {
                        "Log_name": "mysql-bin.000001",
                        "Pos": 4,
                        "Event_type": "Write_rows",
                        "Server_id": 1,
                        "End_log_pos": 100,
                        "Info": "1",
                    },
                    {
                        "Log_name": "mysql-bin.000001",
                        "Pos": 100,
                        "Event_type": "Update_rows",
                        "Server_id": 1,
                        "End_log_pos": 200,
                        "Info": "2",
                    },
                    {
                        "Log_name": "mysql-bin.000001",
                        "Pos": 200,
                        "Event_type": "Rotate",
                        "Server_id": 1,
                        "End_log_pos": 245,
                        "Info": "mysql-bin.000002;pos=4",
                    },
                ]
            ]
        ),
        MySQLChangeConfig(log_file="mysql-bin.000001", start_position=4, stream_key=f"mysql:ack:{mode}"),
        checkpoint_store=MemoryMySQLCheckpointStore(),
    )
    ack_evts = ack_src.poll_once() if mode == "sync" else await ack_src.poll_once()
    cp_after = ack_src.checkpoint
    assert (cp_after.log_file, cp_after.position) == ("mysql-bin.000002", 4)
    assert (ack_src.acknowledge(ack_evts[0]) if mode == "sync" else await ack_src.acknowledge(ack_evts[0])) == cp_after
    advanced = (
        ack_src.acknowledge(100, position=150) if mode == "sync" else await ack_src.acknowledge(100, position=150)
    )
    assert advanced.position == 150

    crash_cfg = MySQLChangeConfig(
        log_file="mysql-bin.000001", start_position=4, poll_interval_seconds=0.0, stream_key=f"mysql:crash:{mode}"
    )
    crash_cp = MemoryMySQLCheckpointStore()
    row = {
        "Log_name": "mysql-bin.000001",
        "Pos": 4,
        "Event_type": "Write_rows",
        "Server_id": 1,
        "End_log_pos": 150,
        "Info": "row 1",
    }
    csrc: Any = src_cls(drv_cls([[row]]), crash_cfg, checkpoint_store=crash_cp)
    with pytest.raises(RuntimeError, match="consumer boom"):
        if mode == "sync":
            for _ in csrc.stream():
                raise RuntimeError("consumer boom")
        else:
            async for _ in csrc.stream():
                raise RuntimeError("consumer boom")
    assert crash_cp.load(crash_cfg.stream_key) is None
    resumed_c: Any = src_cls(drv_cls([[row]]), crash_cfg, checkpoint_store=crash_cp)
    assert len(resumed_c.poll_once() if mode == "sync" else await resumed_c.poll_once()) == 1
    saved_crash = crash_cp.load(crash_cfg.stream_key)
    assert saved_crash is not None and saved_crash.position == 150


def test_mysql_mariadb_v1_events_cas_conflict_and_midbatch_error() -> None:
    """Verify MariaDB *_v1 row events, CAS conflict cursor preservation, and mid-batch rollback."""
    v1_src = SyncMySQLChangeStreamSource(
        _RecordingSyncSelectDriver(
            [
                [
                    {
                        "Log_name": "mariadb-bin.000001",
                        "Pos": 4,
                        "Event_type": "Write_rows_v1",
                        "Server_id": 1,
                        "End_log_pos": 80,
                        "Info": "i",
                    },
                    {
                        "Log_name": "mariadb-bin.000001",
                        "Pos": 80,
                        "Event_type": "Update_rows_v1",
                        "Server_id": 1,
                        "End_log_pos": 160,
                        "Info": "u",
                    },
                    {
                        "Log_name": "mariadb-bin.000001",
                        "Pos": 160,
                        "Event_type": "Delete_rows_v1",
                        "Server_id": 1,
                        "End_log_pos": 240,
                        "Info": "d",
                    },
                ]
            ]
        ),
        MySQLChangeConfig(log_file="mariadb-bin.000001", start_position=4),
    )
    assert [e.operation for e in v1_src.poll_once()] == ["INSERT", "UPDATE", "DELETE"]

    cfg = MySQLChangeConfig(log_file="mysql-bin.000001", start_position=4, stream_key="mysql:cas-test")
    cp_store = MemoryMySQLCheckpointStore()
    cp_store.save(
        MySQLCheckpoint(stream_key=cfg.stream_key, log_file="mysql-bin.000001", position=100, next_event_id=1),
        expected=None,
    )
    cas_src = SyncMySQLChangeStreamSource(
        _RecordingSyncSelectDriver(
            [
                [
                    {
                        "Log_name": "mysql-bin.000001",
                        "Pos": 100,
                        "Event_type": "Write_rows",
                        "Server_id": 1,
                        "End_log_pos": 200,
                        "Info": "r",
                    }
                ]
            ]
        ),
        cfg,
        checkpoint_store=cp_store,
    )
    cas_src._ensure_initialized()
    cp_store.save(
        MySQLCheckpoint(
            stream_key=cfg.stream_key, log_file="mysql-bin.000001", position=150, next_event_id=2, version=2
        ),
        expected=cas_src.checkpoint,
    )
    with pytest.raises(MySQLCheckpointConflictError):
        cas_src.poll_once()
    assert (cas_src._cursor_log_file, cas_src._cursor_position) == ("mysql-bin.000001", 100)

    bad_src = SyncMySQLChangeStreamSource(
        _RecordingSyncSelectDriver(
            [
                [
                    {
                        "Log_name": "mysql-bin.000001",
                        "Pos": 4,
                        "Event_type": "Write_rows",
                        "Server_id": 1,
                        "End_log_pos": 100,
                        "Info": "ok",
                    },
                    {
                        "Log_name": "mysql-bin.000001",
                        "Pos": 100,
                        "Event_type": "Rotate",
                        "Server_id": 1,
                        "End_log_pos": 150,
                        "Info": "../bad-file;pos=4",
                    },
                ]
            ]
        ),
        MySQLChangeConfig(log_file="mysql-bin.000001", start_position=4),
    )
    with pytest.raises(ImproperConfigurationError):
        bad_src.poll_once()
    assert bad_src.replay_since(0) == [] and bad_src.checkpoint is None


@pytest.mark.parametrize("use_fetch_batch", [False, True])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_consume_documents_checkpoint_and_pipeline(
    use_fetch_batch: bool, mode: Literal["sync", "async"]
) -> None:
    """Verify MongoDB $changeStream pipeline building, consumption, checkpoint persistence, and close."""
    store = MemoryMongoDBCheckpointStore()
    pipe_cfg = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        pipeline=({"$match": {"operationType": "insert"}},),
        full_document="updateLookup",
        full_document_before_change="whenAvailable",
        start_after={"_data": "initial-start"},
    )
    pipe_src = SyncMongoDBChangeStreamSource(_FakeSyncAggregateDriver([]), pipe_cfg, store)
    assert pipe_src.build_pipeline()[0]["$changeStream"]["startAfter"] == {"_data": "initial-start"}
    pipe_src.acknowledge(resume_token={"_data": "persisted-tok"}, next_event_id=4)
    assert "startAfter" not in pipe_src.build_pipeline()[0]["$changeStream"]
    assert pipe_src.build_pipeline()[0]["$changeStream"]["resumeAfter"] == {"_data": "persisted-tok"}

    doc1 = _make_mongo_doc("tok-1", "insert", full_document={"_id": "ord-1", "total": 10})
    doc2 = _make_mongo_doc(
        "tok-2", "update", full_document={"_id": "ord-1", "total": 20}, before_document={"_id": "ord-1", "total": 10}
    )
    cfg = MongoDBChangeConfig(collection="orders", database="appdb", batch_size=1)
    cp_store = MemoryMongoDBCheckpointStore()
    if mode == "sync":
        src = SyncMongoDBChangeStreamSource(
            _FakeSyncAggregateDriver([_FakeSyncMongoCursor([doc1, doc2], use_fetch_batch=use_fetch_batch)]),
            cfg,
            cp_store,
        )
        events = list(src.stream())
        assert src.replay_since(1) == [events[1]]
        assert events[1].payload["full_document_before_change"] == {"_id": "ord-1", "total": 10}
        assert src.checkpoint is not None
        assert src.acknowledge(events[0]).resume_token == {"_data": "tok-2"}
        assert src.acknowledge(events[0].event_id).resume_token == {"_data": "tok-2"}
        restarted = SyncMongoDBChangeStreamSource(_FakeSyncAggregateDriver([]), cfg, cp_store)
        assert restarted.build_pipeline()[0]["$changeStream"]["resumeAfter"] == {"_data": "tok-2"}
        stream_key = src.stream_key
        src.close()
        with pytest.raises(OperationalError, match="closed"):
            src.poll_once()
    else:
        asrc = AsyncMongoDBChangeStreamSource(
            _FakeAsyncAggregateDriver([_FakeAsyncMongoCursor([doc1, doc2], use_fetch_batch=use_fetch_batch)]),
            cfg,
            cp_store,
        )
        polled = await asrc.poll_once()
        remaining = [evt async for evt in asrc.stream()]
        events = polled + remaining
        assert (await asrc.acknowledge(events[0])).resume_token == {"_data": "tok-2"}
        stream_key = asrc.stream_key
        await asrc.aclose()
        assert asrc.closed is True
        with pytest.raises(OperationalError, match="closed"):
            await asrc.poll_once()
    assert [evt.operation for evt in events] == ["insert", "update"]
    saved = cp_store.load(stream_key)
    assert saved is not None and saved.resume_token == {"_data": "tok-2"}


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_reconnect_invalidate_backoff_and_crash(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify MongoDB reconnect with resumeAfter, invalidate->startAfter, bounded backoff, and crash safety."""
    doc1 = _make_mongo_doc("tok-1", "insert", full_document={"_id": "1"})
    doc2 = _make_mongo_doc("tok-2", "update", full_document={"_id": "1", "v": 2})
    inv_doc = {"_id": {"_data": "inv-tok"}, "operationType": "invalidate"}
    cfg = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        start_after={"_data": "boot"},
        reconnect=True,
        max_reconnect_attempts=4,
        reconnect_backoff_seconds=0.1,
        max_reconnect_backoff_seconds=0.25,
    )
    delays: list[float] = []
    if mode == "sync":
        monkeypatch.setattr("vertebra.db.adapters.mongodb.change_stream.time.sleep", delays.append)
        driver = _FakeSyncAggregateDriver(
            [
                OperationalError("e1"),
                OperationalError("e2"),
                OperationalError("e3"),
                _FakeSyncMongoCursor([doc1, OperationalError("e4")]),
                _FakeSyncMongoCursor([inv_doc, ConnectionError("inv")]),
                _FakeSyncMongoCursor([doc2]),
            ]
        )
        events = list(SyncMongoDBChangeStreamSource(driver, cfg).stream())
        calls = driver.calls
    else:

        async def _fake_sleep(d: float) -> None:
            delays.append(d)

        monkeypatch.setattr(asyncio, "sleep", _fake_sleep)
        adriver = _FakeAsyncAggregateDriver(
            [
                OperationalError("e1"),
                OperationalError("e2"),
                OperationalError("e3"),
                _FakeAsyncMongoCursor([doc1, OperationalError("e4")]),
                _FakeAsyncMongoCursor([inv_doc, ConnectionError("inv")]),
                _FakeAsyncMongoCursor([doc2]),
            ]
        )
        events = [evt async for evt in AsyncMongoDBChangeStreamSource(adriver, cfg).stream()]
        calls = adriver.calls
    assert [e.operation for e in events] == ["insert", "invalidate", "update"]
    assert delays == [0.1, 0.2, 0.25, 0.1, 0.1]
    assert calls[4]["pipeline"][0]["$changeStream"]["resumeAfter"] == {"_data": "tok-1"}
    assert calls[5]["pipeline"][0]["$changeStream"]["startAfter"] == {"_data": "inv-tok"}
    assert "resumeAfter" not in calls[5]["pipeline"][0]["$changeStream"]

    cp_store = MemoryMongoDBCheckpointStore()
    crash_cfg = MongoDBChangeConfig(
        collection="orders", database="appdb", reconnect_backoff_seconds=0.0, max_reconnect_backoff_seconds=0.0
    )
    if mode == "sync":
        csrc = SyncMongoDBChangeStreamSource(
            _FakeSyncAggregateDriver([_FakeSyncMongoCursor([doc1, doc2])]), crash_cfg, cp_store
        )
        seen = 0
        with pytest.raises(RuntimeError, match="consumer boom"):
            for _ in csrc.stream():
                seen += 1
                if seen == 2:
                    raise RuntimeError("consumer boom")
    else:
        acsrc = AsyncMongoDBChangeStreamSource(
            _FakeAsyncAggregateDriver([_FakeAsyncMongoCursor([doc1, doc2])]), crash_cfg, cp_store
        )
        seen = 0
        with pytest.raises(RuntimeError, match="consumer boom"):
            async for _ in acsrc.stream():
                seen += 1
                if seen == 2:
                    raise RuntimeError("consumer boom")
    saved = cp_store.load("mongodb:appdb:orders")
    assert saved is not None and saved.resume_token == {"_data": "tok-1"}

    zero_cfg = MongoDBChangeConfig(
        collection="orders",
        database="appdb",
        reconnect=True,
        max_reconnect_attempts=2,
        reconnect_backoff_seconds=0.0,
        max_reconnect_backoff_seconds=0.0,
    )
    if mode == "sync":
        zero_events = list(
            SyncMongoDBChangeStreamSource(
                _FakeSyncAggregateDriver([OperationalError("drop"), _FakeSyncMongoCursor([doc1])]),
                zero_cfg,
            ).stream()
        )
    else:
        zero_events = [
            evt
            async for evt in AsyncMongoDBChangeStreamSource(
                _FakeAsyncAggregateDriver([OperationalError("drop"), _FakeAsyncMongoCursor([doc1])]),
                zero_cfg,
            ).stream()
        ]
    assert [evt.operation for evt in zero_events] == ["insert"]


async def test_mongodb_spill_no_reconnect_eof_awaitable_and_checkpoint_error() -> None:
    """Verify MongoDB ObjectStore spill, reconnect=False, fetch_batch(1)/fetch_one EOF reopen, and non-coroutine awaitable stores."""
    obj_store = SyncObjectStore("memory://")
    big_doc = _make_mongo_doc("tok-big", "insert", full_document={"_id": "big-1", "blob": "x" * 1024})
    spill_src = SyncMongoDBChangeStreamSource(
        _FakeSyncAggregateDriver([_FakeSyncMongoCursor([big_doc])]),
        MongoDBChangeConfig(
            collection="orders",
            database="appdb",
            cdc_config=CDCConfig(channel="mongo_cdc", spill_threshold_bytes=128, spill_prefix="cdc/mongo"),
        ),
        store=obj_store,
    )
    events = list(spill_src.stream())
    assert events[0].spilled is True and b"big-1" in obj_store.get("cdc/mongo/1.json")

    custom_feed = ChangeFeed(CDCConfig(channel="custom_mongo"))
    no_retry_drv = _FakeSyncAggregateDriver([_FakeSyncMongoCursor([ConnectionError("broken")])])
    no_retry_src = SyncMongoDBChangeStreamSource(
        no_retry_drv, MongoDBChangeConfig(collection="orders", reconnect=False), feed=custom_feed
    )
    with pytest.raises(ConnectionError, match="broken"):
        no_retry_src.poll_once()
    assert len(no_retry_drv.calls) == 1 and no_retry_src.feed is custom_feed

    class _FailSaveStore:
        def load(self, stream_key: str) -> MongoDBCheckpoint | None:
            _ = stream_key
            return None

        def save(
            self, checkpoint: MongoDBCheckpoint, *, expected: MongoDBCheckpoint | None = None
        ) -> MongoDBCheckpoint:
            _ = (checkpoint, expected)
            raise OperationalError("transient checkpoint write failure")

    fail_drv = _FakeSyncAggregateDriver([_FakeSyncMongoCursor([_make_mongo_doc("t1", "insert")])])
    fail_src = SyncMongoDBChangeStreamSource(
        fail_drv,
        MongoDBChangeConfig(collection="orders", reconnect=True, max_reconnect_attempts=3),
        checkpoint_store=_FailSaveStore(),
    )
    with pytest.raises(OperationalError, match="transient checkpoint write failure"):
        fail_src.poll_once()
    assert len(fail_drv.calls) == 1 and len(fail_src.replay_since(0)) == 1

    bounded_drv = _FakeAsyncAggregateDriver([ConnectionError("drop 1"), OperationalError("drop 2")])
    with pytest.raises(OperationalError, match="drop 2"):
        _ = [
            evt
            async for evt in AsyncMongoDBChangeStreamSource(
                bounded_drv, MongoDBChangeConfig(collection="orders", reconnect=True, max_reconnect_attempts=1)
            ).stream()
        ]
    assert len(bounded_drv.calls) == 2

    class _FetchBatchOnly:
        def __init__(self, items: Sequence[Mapping[str, Any]]) -> None:
            self._items = [dict(i) for i in items]
            self.closed = False
            self.limits: list[int | None] = []

        def fetch_batch(self, max_docs: int | None = None) -> list[dict[str, Any]]:
            self.limits.append(max_docs)
            if not self._items:
                return []
            batch = self._items[: max_docs or len(self._items)]
            self._items = self._items[len(batch) :]
            return batch

    class _FetchOneOnly:
        def __init__(self, items: Sequence[Mapping[str, Any]]) -> None:
            self._items = [dict(i) for i in items]
            self.closed = False

        async def fetch_one(self) -> dict[str, Any] | None:
            return self._items.pop(0) if self._items else None

    c1, c2 = _FetchBatchOnly([_make_mongo_doc("t1", "insert")]), _FetchBatchOnly([_make_mongo_doc("t2", "update")])
    eof_drv = _FakeSyncAggregateDriver([c1, c2])
    eof_src = SyncMongoDBChangeStreamSource(eof_drv, MongoDBChangeConfig(collection="orders", batch_size=50))
    assert len(eof_src.poll_once()) == 1 and c1.limits == [1]
    assert eof_src.poll_once() == []
    assert len(eof_src.poll_once()) == 1 and eof_drv.calls[1]["pipeline"][0]["$changeStream"]["resumeAfter"] == {
        "_data": "t1"
    }

    aeof_drv = _FakeAsyncAggregateDriver(
        [_FetchOneOnly([_make_mongo_doc("a1", "insert")]), _FetchOneOnly([_make_mongo_doc("a2", "update")])]
    )
    aeof_src = AsyncMongoDBChangeStreamSource(aeof_drv, MongoDBChangeConfig(collection="orders", batch_size=50))
    assert (
        len(await aeof_src.poll_once()) == 1
        and await aeof_src.poll_once() == []
        and len(await aeof_src.poll_once()) == 1
    )

    class _TaskAwaitable:
        def __init__(self, value: Any) -> None:
            self._value = value

        def __await__(self) -> Iterator[Any]:
            async def _resolve() -> Any:
                return self._value

            return _resolve().__await__()

    class _AwaitableStore:
        def __init__(self) -> None:
            self.load_calls = 0
            self._stored: MongoDBCheckpoint | None = None

        def load(self, stream_key: str) -> Any:
            _ = stream_key
            self.load_calls += 1
            return _TaskAwaitable(self._stored)

        def save(self, checkpoint: MongoDBCheckpoint, *, expected: MongoDBCheckpoint | None = None) -> Any:
            _ = expected
            self._stored = checkpoint
            return _TaskAwaitable(checkpoint)

    aw_store = _AwaitableStore()
    aw_src = AsyncMongoDBChangeStreamSource(
        _FakeAsyncAggregateDriver([_FakeAsyncMongoCursor([]), _FakeAsyncMongoCursor([])]),
        MongoDBChangeConfig(collection="orders"),
        checkpoint_store=aw_store,
    )
    assert aw_store.load_calls == 0
    assert await aw_src.poll_once() == [] and await aw_src.poll_once() == [] and aw_store.load_calls == 1


async def test_spanner_change_stream_partitions_spill_json_and_reschedule() -> None:
    """Verify Spanner queries, child partition merge promotion, ObjectStore spill, ChannelBus history, JSON narrowing, and root watermark."""
    driver = SyncSpannerDriver(SpannerConfig(), client=FakeSpannerClient())
    store = SyncObjectStore("memory://")
    feed = ChangeFeed(CDCConfig(channel="orders_cdc", spill_threshold_bytes=400), store=store)
    channel_bus = ChannelBus(change_feed=feed, history=16)
    source = SyncSpannerChangeStreamSource(
        driver, "orders_stream", channel="orders_cdc", change_feed=feed, store=store, spill_threshold_bytes=400
    )
    assert "READ_orders_stream" in source.build_read_query("googlesql")
    assert "spanner.read_json_orders_stream" in source.build_read_query("spangres")

    source.schedule_partition("p1", "2026-11-02T00:00:00Z")
    source.schedule_partition("p2", "2026-11-02T00:00:00Z")
    parsed = [
        rec
        for row in (
            {
                "data_change_record": [
                    {
                        "commit_timestamp": "2026-11-02T00:01:00Z",
                        "record_sequence": "0001",
                        "server_transaction_id": "tx-100",
                        "table_name": "orders",
                        "mod_type": "INSERT",
                        "mods": [{"keys": {"order_id": "o1"}, "new_values": {"status": "NEW"}, "old_values": {}}],
                    }
                ]
            },
            {"heartbeat_record": [{"timestamp": "2026-11-02T00:02:00Z"}]},
            {
                "child_partitions_record": [
                    {
                        "start_timestamp": "2026-11-02T00:03:00Z",
                        "record_sequence": "0002",
                        "child_partitions": [{"token": "merged", "parent_partition_tokens": ["p1", "p2"]}],
                    }
                ]
            },
        )
        for rec in source.parse_raw_row(cast("Mapping[str, Any] | str", row), partition_token="p1")
    ]
    assert len(parsed) == 3
    emitted = source.ingest_records(parsed, partition_token="p1")
    assert len(emitted) == 1 and emitted[0].operation == "INSERT" and emitted[0].spilled is False
    assert source.watermarks["p1"] == "2026-11-02T00:03:00Z"
    assert source.complete_partition("p1") == []
    assert source.complete_partition("p2") == ["merged"]

    blob = "X" * 512
    spilled = source.ingest_records(
        source.parse_raw_row(
            {
                "read_json_orders_stream": f'{{"data_change_record": [{{"commit_timestamp": "2026-11-02T00:04:00Z", "table_name": "orders", "mod_type": "UPDATE", "mods": [{{"keys": {{"order_id": "o1"}}, "new_values": {{"notes": "{blob}"}}}}]}}]}}'
            },
            partition_token="merged",
        ),
        partition_token="merged",
    )
    assert len(spilled) == 1 and spilled[0].spilled is True
    assert len(await channel_bus.get_history("orders_cdc")) == 2
    driver.close()

    rec_src = SyncSpannerChangeStreamSource(_RecordingSyncSelectDriver(), "orders_stream")
    rec_src.poll_partition("tok-window", start_timestamp=_SPANNER_START, end_timestamp=_SPANNER_END)
    assert "tok-window" in rec_src.completed_partitions
    rec_src.schedule_partition("tok-window", _SPANNER_END)
    assert "tok-window" not in rec_src.completed_partitions and rec_src.active_partitions == ("tok-window",)
    rec_src.ingest_records(
        [
            SpannerChangeStreamRecord(
                record_type="heartbeat", watermark_timestamp="2026-11-02T00:05:00Z", partition_token=None
            ),
            SpannerChangeStreamRecord(
                record_type="data_change",
                commit_timestamp="2026-11-02T00:06:00Z",
                table_name="orders",
                mod_type="INSERT",
                mods=({"keys": {"id": 1}},),
                partition_token=None,
            ),
        ],
        partition_token=None,
    )
    assert rec_src.watermarks[""] == "2026-11-02T00:06:00Z"

    flat = rec_src.parse_raw_row(
        {
            "payload": '{"table_name": "orders", "mod_type": "UPDATE", "commit_timestamp": "2026-11-02T00:07:00Z", "mods": [{"keys": {"id": 2}}]}'
        },
        partition_token="tok-json",
    )
    assert flat[0].mod_type == "UPDATE" and flat[0].partition_token == "tok-json"
    fallback = rec_src.parse_raw_row(
        {"broken_json": "{not valid json", "table_name": "orders", "mod_type": "DELETE", "mods": [{"keys": {"id": 3}}]},
        partition_token="tok-fallback",
    )
    assert fallback[0].mod_type == "DELETE" and fallback[0].partition_token == "tok-fallback"
    with pytest.raises(TypeError):
        rec_src.parse_raw_row({"payload": '{"data_change_record": [{"mods": 123}]}'})


@pytest.mark.parametrize("stream_name", ["orders-stream", "orders.stream", "orders; DROP TABLE orders", ""])
@pytest.mark.parametrize("source_type", [SyncSpannerChangeStreamSource, AsyncSpannerChangeStreamSource])
def test_spanner_change_stream_rejects_invalid_identifiers(stream_name: str, source_type: Any) -> None:
    """Reject Spanner change-stream names that cannot safely form the TVF identifier."""
    with pytest.raises(ValueError):
        source_type(_RecordingSyncSelectDriver(), stream_name)


@pytest.mark.parametrize("dialect", ["spangres", "googlesql"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_change_stream_poll_defaults_overrides_and_child_promotion(
    dialect: Literal["spangres", "googlesql"],
    mode: Literal["sync", "async"],
) -> None:
    """Verify Spanner dialect-specific parameter binding, constructor defaults, overrides, and child promotion."""
    drv_cls: Any = _RecordingSyncSelectDriver if mode == "sync" else _RecordingAsyncSelectDriver
    src_cls: Any = SyncSpannerChangeStreamSource if mode == "sync" else AsyncSpannerChangeStreamSource
    driver = drv_cls()
    reader = src_cls(
        driver,
        "orders_stream",
        dialect=dialect,
        start_timestamp=_SPANNER_START,
        end_timestamp=_SPANNER_END,
        partition_token="configured",
        heartbeat_milliseconds=2500,
    )
    if mode == "sync":
        assert reader.poll_partition() == []
        assert (
            reader.poll_partition(
                "override", start_timestamp=_SPANNER_END, end_timestamp=_SPANNER_START, heartbeat_milliseconds=5000
            )
            == []
        )
    else:
        assert await reader.poll_partition() == []
        assert (
            await reader.poll_partition(
                "override", start_timestamp=_SPANNER_END, end_timestamp=_SPANNER_START, heartbeat_milliseconds=5000
            )
            == []
        )
    params = [call[1] for call in driver.calls]
    if dialect == "spangres":
        assert params == [
            [_SPANNER_START, _SPANNER_END, "configured", 2500],
            [_SPANNER_END, _SPANNER_START, "override", 5000],
        ]
    else:
        assert params == [
            {"start_ts": _SPANNER_START, "end_ts": _SPANNER_END, "token": "configured", "heartbeat_ms": 2500},
            {"start_ts": _SPANNER_END, "end_ts": _SPANNER_START, "token": "override", "heartbeat_ms": 5000},
        ]
    assert "configured" in reader.completed_partitions

    part_drv: Any = _PartitionSpannerDriver(dialect) if mode == "sync" else _AsyncPartitionSpannerDriver(dialect)
    extra: dict[str, Any] = {"poll_interval_seconds": 0} if mode == "async" else {}
    cap_reader = src_cls(
        part_drv,
        "orders_stream",
        start_timestamp=_SPANNER_START,
        end_timestamp=_SPANNER_END,
        partition_token="root",
        heartbeat_milliseconds=2500,
        **extra,
    )
    events = list(cap_reader.stream()) if mode == "sync" else [e async for e in cap_reader.stream()]
    assert [e.payload["partition_token"] for e in events] == ["root", "child"]
    if mode == "async":
        assert cap_reader.completed_partitions == frozenset({"root", "child"})


class _TaggedDriverConfig:
    """Minimal config stand-in carrying only a dialect_tag integer."""

    def __init__(self, dialect_tag: int) -> None:
        self.dialect_tag = dialect_tag


class _DialectSQLDouble:
    """In-memory dialect-verifying SQL double for Oracle (:1) and PostgreSQL ($1) checkpoint tests."""

    def __init__(
        self,
        dialect: Literal["oracle", "postgres"],
        *,
        ddl_error: Exception | None = None,
    ) -> None:
        self.dialect = dialect
        self.config = _TaggedDriverConfig(ORACLE_DIALECT_TAG if dialect == "oracle" else POSTGRES_DIALECT_TAG)
        self.ddl_error = ddl_error
        self.ddl_calls: list[str] = []
        self.sql_calls: list[tuple[str, tuple[Any, ...]]] = []
        self.rows: dict[str, tuple[str, int, int]] = {}

    def _run_execute(self, sql: str, params: Sequence[Any] | None = None) -> int:
        bound = tuple(params or ())
        self.sql_calls.append((sql, bound))
        upper = sql.strip().upper()
        if upper.startswith("CREATE TABLE"):
            self.ddl_calls.append(sql)
            if self.ddl_error is not None:
                err = self.ddl_error
                self.ddl_error = None
                raise err
            return 0
        if upper.startswith("INSERT INTO"):
            stream_key, payload_text, next_event_id = str(bound[0]), str(bound[1]), int(bound[2])
            if stream_key in self.rows:
                raise IntegrityError("unique constraint violated")
            self.rows[stream_key] = (payload_text, next_event_id, 1)
            return 1
        if upper.startswith("UPDATE "):
            payload_text, next_event_id, stream_key, expected_ver, min_event_id = (
                str(bound[0]),
                int(bound[1]),
                str(bound[2]),
                int(bound[3]),
                int(bound[4]),
            )
            current = self.rows.get(stream_key)
            if current is None or current[2] != expected_ver or current[1] > min_event_id:
                return 0
            self.rows[stream_key] = (payload_text, next_event_id, current[2] + 1)
            return 1
        raise AssertionError(f"Unexpected SQL statement: {sql}")

    def _run_select_one_or_none(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any] | None:
        bound = tuple(params or ())
        self.sql_calls.append((sql, bound))
        upper = sql.strip().upper()
        if upper.startswith("SELECT "):
            stream_key = str(bound[0])
            stored = self.rows.get(stream_key)
            if stored is None:
                return None
            if self.dialect == "oracle":
                return {
                    "CURSOR_PAYLOAD": stored[0],
                    "NEXT_EVENT_ID": stored[1],
                    "VERSION": stored[2],
                }
            return {
                "cursor_payload": stored[0],
                "next_event_id": stored[1],
                "version": stored[2],
            }
        if self.dialect == "postgres" and upper.startswith("INSERT INTO"):
            stream_key, payload_text, next_event_id = str(bound[0]), str(bound[1]), int(bound[2])
            if stream_key in self.rows:
                return None
            self.rows[stream_key] = (payload_text, next_event_id, 1)
            return {"version": 1}
        if self.dialect == "postgres" and upper.startswith("UPDATE "):
            stream_key, payload_text, next_event_id, expected_ver = (
                str(bound[0]),
                str(bound[1]),
                int(bound[2]),
                int(bound[3]),
            )
            current = self.rows.get(stream_key)
            if current is None or current[2] != expected_ver or current[1] > next_event_id:
                return None
            new_version = current[2] + 1
            self.rows[stream_key] = (payload_text, next_event_id, new_version)
            return {"version": new_version}
        raise AssertionError(f"Unexpected select_one_or_none statement: {sql}")


class _SyncDialectSQLDouble(_DialectSQLDouble):
    """Synchronous SQL driver double for Oracle and PostgreSQL dialect contract tests."""

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> int:
        return self._run_execute(sql, params)

    def execute_dml(self, sql: str, params: Sequence[Any] | None = None) -> tuple[int, Any]:
        return (self._run_execute(sql, params), None)

    def select_one_or_none(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any] | None:
        return self._run_select_one_or_none(sql, params)


class _SyncExecuteOnlyDialectDouble(_DialectSQLDouble):
    """Minimal sync SQL double exposing only execute() and select_one_or_none()."""

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> int:
        return self._run_execute(sql, params)

    def select_one_or_none(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any] | None:
        return self._run_select_one_or_none(sql, params)


class _AsyncDialectSQLDouble(_DialectSQLDouble):
    """Asynchronous SQL driver double for Oracle and PostgreSQL dialect contract tests."""

    async def execute(self, sql: str, params: Sequence[Any] | None = None) -> int:
        return self._run_execute(sql, params)

    async def execute_dml(self, sql: str, params: Sequence[Any] | None = None) -> tuple[int, Any]:
        return (self._run_execute(sql, params), None)

    async def select_one_or_none(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any] | None:
        return self._run_select_one_or_none(sql, params)


class _FlakyETagObjectStore:
    """Instrumented object store double returning scripted head ETags for retry verification."""

    def __init__(self, head_etags: Sequence[str | None], payload: bytes) -> None:
        self._head_etags = list(head_etags)
        self._payload = payload
        self.head_calls = 0
        self.get_calls = 0
        self.put_calls: list[dict[str, Any]] = []

    def head(self, path: str) -> ObjectMeta:
        self.head_calls += 1
        etag = self._head_etags.pop(0) if self._head_etags else None
        return ObjectMeta(path=path, size=len(self._payload), etag=etag)

    def get(self, path: str) -> bytes:
        _ = path
        self.get_calls += 1
        return self._payload

    def put(
        self,
        path: str,
        data: bytes,
        *,
        content_type: str | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
    ) -> PutResult:
        self.put_calls.append(
            {
                "path": path,
                "content_type": content_type,
                "if_not_exists": if_not_exists,
                "if_match": if_match,
            }
        )
        self._payload = data
        return PutResult(path=path, size=len(data), etag="etag-next", content_type=content_type)


class _AsyncFlakyETagObjectStore:
    """Async wrapper over _FlakyETagObjectStore."""

    def __init__(self, head_etags: Sequence[str | None], payload: bytes) -> None:
        self._inner = _FlakyETagObjectStore(head_etags, payload)

    @property
    def head_calls(self) -> int:
        return self._inner.head_calls

    @property
    def get_calls(self) -> int:
        return self._inner.get_calls

    async def head(self, path: str) -> ObjectMeta:
        return self._inner.head(path)

    async def get(self, path: str) -> bytes:
        return self._inner.get(path)

    async def put(
        self,
        path: str,
        data: bytes,
        *,
        content_type: str | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
    ) -> PutResult:
        return self._inner.put(
            path,
            data,
            content_type=content_type,
            if_not_exists=if_not_exists,
            if_match=if_match,
        )


class _PostPutRaceObjectStore:
    """In-memory CAS object store double that can omit PutResult.etag and fire post-put hooks."""

    def __init__(self) -> None:
        self._objects: dict[str, tuple[bytes, str]] = {}
        self._etag_seq = 0
        self.omit_put_etag = False
        self.on_after_put: Any = None
        self.put_calls: list[dict[str, Any]] = []

    def head(self, path: str) -> ObjectMeta:
        entry = self._objects.get(path)
        if entry is None:
            raise FileNotFoundError(path)
        payload, etag = entry
        return ObjectMeta(path=path, size=len(payload), etag=etag)

    def get(self, path: str) -> bytes:
        entry = self._objects.get(path)
        if entry is None:
            raise FileNotFoundError(path)
        return entry[0]

    def put(
        self,
        path: str,
        data: bytes,
        *,
        content_type: str | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
    ) -> PutResult:
        self.put_calls.append(
            {
                "path": path,
                "content_type": content_type,
                "if_not_exists": if_not_exists,
                "if_match": if_match,
            }
        )
        existing = self._objects.get(path)
        if if_not_exists and existing is not None:
            raise FileExistsError(path)
        if if_match is not None and (existing is None or existing[1] != if_match):
            raise PreconditionError(f"ETag mismatch for {path}")
        self._etag_seq += 1
        new_etag = f"etag-{self._etag_seq}"
        self._objects[path] = (data, new_etag)
        returned_etag = None if self.omit_put_etag else new_etag
        hook = self.on_after_put
        if hook is not None:
            self.on_after_put = None
            hook()
        return PutResult(path=path, size=len(data), etag=returned_etag, content_type=content_type)


class _AsyncPostPutRaceObjectStore:
    """Async wrapper over _PostPutRaceObjectStore."""

    def __init__(self, inner: _PostPutRaceObjectStore) -> None:
        self._inner = inner

    async def head(self, path: str) -> ObjectMeta:
        return self._inner.head(path)

    async def get(self, path: str) -> bytes:
        return self._inner.get(path)

    async def put(
        self,
        path: str,
        data: bytes,
        *,
        content_type: str | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
    ) -> PutResult:
        return self._inner.put(
            path,
            data,
            content_type=content_type,
            if_not_exists=if_not_exists,
            if_match=if_match,
        )


class _OracleVendorCodeError(OperationalError):
    """OperationalError subclass carrying a numeric Oracle vendor_code without ORA text."""

    def __init__(self, message: str, *, vendor_code: int) -> None:
        super().__init__(message)
        self.vendor_code = vendor_code


class _GenericPollConfig(msgspec.Struct, frozen=True):
    """Minimal polling config for generic ChangeFeed crash-recovery tests."""

    stream_key: str
    poll_interval_seconds: float = 0.0
    batch_size: int = 2


class _GenericSyncPollingSource(
    SyncPollingChangeStreamSource[
        list[dict[str, Any]],
        _GenericPollConfig,
        DurableCheckpoint,
        Any,
        tuple[int, int],
    ]
):
    """Concrete SyncPollingChangeStreamSource reading from an ordered row log."""

    __slots__ = ()

    def _poll_batch(self) -> tuple[list[ChangeEvent], tuple[int, int] | None]:
        with self._op_lock:
            self._ensure_open()
            if self._checkpoint is None:
                loaded = self._checkpoint_store.load(self._config.stream_key)
                if loaded is not None:
                    self._checkpoint = loaded
                    self._sync_feed_cursor(loaded.next_event_id)
            last_seq = int(self._checkpoint.cursor["seq"]) if self._checkpoint is not None else 0
            pending = [row for row in self._driver if int(row["seq"]) > last_seq][: self._config.batch_size]
            if not pending:
                return [], None
            events = [self._feed.publish_event(str(row["op"]), dict(row))[1] for row in pending]
            return events, (int(pending[-1]["seq"]), self._read_feed_next_id())

    def _commit_batch(self, token: tuple[int, int]) -> None:
        seq, next_event_id = token
        if self._checkpoint is None:
            target = DurableCheckpoint(
                stream_key=self._config.stream_key,
                cursor={"seq": seq},
                next_event_id=next_event_id,
                version=1,
            )
            self._checkpoint = self._checkpoint_store.save(target, expected=None)
        else:
            target = self._checkpoint.advance(cursor={"seq": seq}, next_event_id=next_event_id)
            self._checkpoint = self._checkpoint_store.save(target, expected=self._checkpoint)


class _GenericAsyncPollingSource(
    AsyncPollingChangeStreamSource[
        list[dict[str, Any]],
        _GenericPollConfig,
        DurableCheckpoint,
        Any,
        tuple[int, int],
    ]
):
    """Concrete AsyncPollingChangeStreamSource reading from an ordered row log with async checkpointing."""

    __slots__ = ()

    async def _poll_batch(self) -> tuple[list[ChangeEvent], tuple[int, int] | None]:
        async with self._op_lock:
            self._ensure_open()
            if self._checkpoint is None:
                loaded = await self._checkpoint_store.load(self._config.stream_key)
                if loaded is not None:
                    self._checkpoint = loaded
                    self._sync_feed_cursor(loaded.next_event_id)
            last_seq = int(self._checkpoint.cursor["seq"]) if self._checkpoint is not None else 0
            pending = [row for row in self._driver if int(row["seq"]) > last_seq][: self._config.batch_size]
            if not pending:
                return [], None
            events = [self._feed.publish_event(str(row["op"]), dict(row))[1] for row in pending]
            return events, (int(pending[-1]["seq"]), self._read_feed_next_id())

    async def _commit_batch(self, token: tuple[int, int]) -> None:
        seq, next_event_id = token
        if self._checkpoint is None:
            target = DurableCheckpoint(
                stream_key=self._config.stream_key,
                cursor={"seq": seq},
                next_event_id=next_event_id,
                version=1,
            )
            self._checkpoint = await self._checkpoint_store.save(target, expected=None)
        else:
            target = self._checkpoint.advance(cursor={"seq": seq}, next_event_id=next_event_id)
            self._checkpoint = await self._checkpoint_store.save(target, expected=self._checkpoint)


class _DynamicOracleLogBase:
    """Shared Flashback row filtering state for sync and async Oracle log doubles."""

    def __init__(self, rows: Sequence[dict[str, Any]], current_scn: int) -> None:
        self.rows = list(rows)
        self.current_scn = current_scn

    def _query(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        if "CURRENT_SCN" in sql:
            return [{"current_scn": self.current_scn}]
        assert isinstance(parameters, Mapping)
        start_scn = int(parameters["start_scn"])
        end_scn = int(parameters["end_scn"])
        max_rows = int(parameters["max_rows"])
        matched = [dict(row) for row in self.rows if start_scn <= int(row["VERSIONS_STARTSCN"]) <= end_scn]
        matched.sort(key=lambda r: int(r["VERSIONS_STARTSCN"]))
        if len(matched) <= max_rows:
            return matched
        cutoff_scn = int(matched[max_rows - 1]["VERSIONS_STARTSCN"])
        return [row for row in matched if int(row["VERSIONS_STARTSCN"]) <= cutoff_scn]


class _DynamicOracleLogDriver(_DynamicOracleLogBase):
    """Sync Oracle Flashback stand-in serving rows by SCN window from an immutable log."""

    def select(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        return self._query(sql, parameters)


class _AsyncDynamicOracleLogDriver(_DynamicOracleLogBase):
    """Async Oracle Flashback stand-in serving rows by SCN window from an immutable log."""

    async def select(
        self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        return self._query(sql, parameters)


def _read_parquet_rows(store: SyncObjectStore, paths: Sequence[str]) -> list[dict[str, Any]]:
    """Read and concatenate Parquet objects stored in ``store`` via pyarrow."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    tables = [pq.read_table(pa.BufferReader(store.get(path))) for path in paths]
    combined = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
    rows: list[dict[str, Any]] = combined.to_pylist()
    for row in rows:
        row["payload"] = decode_json(row["payload"])
    return rows


def test_durable_checkpoint_exports_validation_and_determinism() -> None:
    """Verify durable checkpoint exports, DurableCheckpoint invariants, error hierarchy, and canonical JSON."""
    for name in (
        "CheckpointConflictError",
        "DurableCheckpoint",
        "SQLCheckpointDialect",
        "SyncSQLCheckpointStore",
        "AsyncSQLCheckpointStore",
        "SyncObjectStoreCheckpointStore",
        "AsyncObjectStoreCheckpointStore",
    ):
        assert name in driver_pkg.__all__
        assert name in db_pkg.__all__
        assert getattr(db_pkg, name) is getattr(driver_pkg, name)

    err = OracleCheckpointConflictError("race", table_key="APP.ORDERS", expected_version=1, actual_version=2)
    assert isinstance(err, CheckpointConflictError)
    assert isinstance(err, SerializationFailure)
    assert (err.table_key, err.stream_key, err.expected_version, err.actual_version) == (
        "APP.ORDERS",
        "APP.ORDERS",
        1,
        2,
    )

    cp1 = DurableCheckpoint(stream_key="orders", cursor={"b": 2, "a": {"y": 1, "x": 0}}, next_event_id=1)
    cp1_reordered = DurableCheckpoint(stream_key="orders", cursor={"a": {"x": 0, "y": 1}, "b": 2}, next_event_id=1)
    assert _encode_checkpoint_payload(cp1) == _encode_checkpoint_payload(cp1_reordered)

    cp2 = cp1.advance(cursor={"seq": 5}, next_event_id=6)
    assert (cp2.version, cp2.next_event_id, cp2.cursor) == (2, 6, {"seq": 5})

    with pytest.raises(ValueError, match="stream_key"):
        DurableCheckpoint(stream_key="   ", cursor={}, next_event_id=1)
    with pytest.raises(ValueError, match="next_event_id"):
        DurableCheckpoint(stream_key="orders", cursor={}, next_event_id=0)
    with pytest.raises(ValueError, match="version"):
        DurableCheckpoint(stream_key="orders", cursor={}, next_event_id=1, version=0)
    with pytest.raises(ValueError, match="next_event_id"):
        DurableCheckpoint(stream_key="orders", cursor={}, next_event_id=True)
    with pytest.raises(ValueError, match="next_event_id regression"):
        cp2.advance(cursor={"seq": 4}, next_event_id=5)

    for tag, expected_dialect in (
        (ORACLE_DIALECT_TAG, "oracle"),
        (POSTGRES_DIALECT_TAG, "postgres"),
        (SQLITE_DIALECT_TAG, "sqlite"),
        (DUCKDB_DIALECT_TAG, "duckdb"),
    ):
        dummy = type("_DummyDriver", (), {"config": _TaggedDriverConfig(tag)})()
        assert SyncSQLCheckpointStore(dummy).dialect == expected_dialect
    assert SyncSQLCheckpointStore(object(), dialect="postgresql").dialect == "postgres"
    with pytest.raises(ImproperConfigurationError, match="Unable to infer"):
        SyncSQLCheckpointStore(object())
    with pytest.raises(ImproperConfigurationError, match="Unsupported SQL checkpoint dialect"):
        SyncSQLCheckpointStore(object(), dialect=cast("Any", "mysql"))
    for bad_table in ("cp; DROP TABLE x", "a..b"):
        with pytest.raises(ValueError, match="table_name"):
            SyncSQLCheckpointStore(object(), table_name=bad_table, dialect="sqlite")
        with pytest.raises(ValueError, match="table_name"):
            AsyncSQLCheckpointStore(object(), table_name=bad_table, dialect="sqlite")


def test_sync_sql_checkpoint_store_sqlite_cas_and_race(tmp_path: Path) -> None:
    """Verify SyncSQLCheckpointStore lifecycle, CAS conflicts, and 6-worker barrier race on real SQLite."""
    db_path = tmp_path / "sync_cp.db"
    with SyncSQLiteDriver(SQLiteConfig(path=str(db_path))) as driver:
        store = SyncSQLCheckpointStore(driver)
        assert store.dialect == "sqlite"
        assert store.load("orders") is None

        v1 = DurableCheckpoint(stream_key="orders", cursor={"seq": 10}, next_event_id=11)
        assert store.save(v1, expected=None) == v1
        assert store.load("orders") == v1

        with pytest.raises(CheckpointConflictError, match="already exists"):
            store.save(v1, expected=None)
        with pytest.raises(CheckpointConflictError, match="version == 1"):
            store.save(
                DurableCheckpoint(stream_key="other", cursor={"seq": 1}, next_event_id=2, version=2), expected=None
            )

        v2 = v1.advance(cursor={"seq": 20}, next_event_id=21)
        assert store.save(v2, expected=v1) == v2
        assert store.load("orders") == v2

        with pytest.raises(CheckpointConflictError, match="Stale checkpoint"):
            store.save(v1.advance(cursor={"seq": 25}, next_event_id=26), expected=v1)
        with pytest.raises(CheckpointConflictError, match="next_event_id cannot regress"):
            store.save(
                DurableCheckpoint(stream_key="orders", cursor={"seq": 21}, next_event_id=15, version=3), expected=v2
            )
        with pytest.raises(CheckpointConflictError, match="stream_key does not match"):
            store.save(
                DurableCheckpoint(stream_key="other", cursor={"seq": 21}, next_event_id=22, version=3), expected=v2
            )

        workers = 6
        barrier = threading.Barrier(workers, timeout=5.0)

        def _race(idx: int) -> str:
            candidate = v2.advance(cursor={"seq": 30 + idx}, next_event_id=30 + idx)
            with SyncSQLiteDriver(SQLiteConfig(path=str(db_path))) as worker_drv:
                worker_store = SyncSQLCheckpointStore(worker_drv)
                worker_store.ensure_table()
                barrier.wait(timeout=5.0)
                try:
                    worker_store.save(candidate, expected=v2)
                except CheckpointConflictError:
                    return "conflict"
                return f"won:{idx}"

        with ThreadPoolExecutor(max_workers=workers) as pool:
            outcomes = list(pool.map(_race, range(workers), timeout=10.0))

        winners = [item for item in outcomes if item.startswith("won:")]
        assert len(winners) == 1
        assert outcomes.count("conflict") == workers - 1
        winner_idx = int(winners[0].split(":", 1)[1])
        loaded = store.load("orders")
        assert loaded == DurableCheckpoint(
            stream_key="orders",
            cursor={"seq": 30 + winner_idx},
            next_event_id=30 + winner_idx,
            version=3,
        )


async def test_async_sql_checkpoint_store_sqlite_cas_and_race(tmp_path: Path) -> None:
    """Verify AsyncSQLCheckpointStore lifecycle, CAS conflicts, and 6-task concurrent race on real SQLite."""
    db_path = tmp_path / "async_cp.db"
    async with AsyncSQLiteDriver(SQLiteConfig(path=str(db_path))) as driver:
        store = AsyncSQLCheckpointStore(driver)
        assert store.dialect == "sqlite"
        assert await store.load("orders") is None

        v1 = DurableCheckpoint(stream_key="orders", cursor={"seq": 10}, next_event_id=11)
        assert await store.save(v1, expected=None) == v1
        assert await store.load("orders") == v1

        with pytest.raises(CheckpointConflictError, match="already exists"):
            await store.save(v1, expected=None)

        v2 = v1.advance(cursor={"seq": 20}, next_event_id=21)
        assert await store.save(v2, expected=v1) == v2
        with pytest.raises(CheckpointConflictError, match="Stale checkpoint"):
            await store.save(v1.advance(cursor={"seq": 25}, next_event_id=26), expected=v1)

        workers = 6
        start_event = asyncio.Event()
        ready = 0

        async def _race(idx: int) -> str:
            nonlocal ready
            candidate = v2.advance(cursor={"seq": 40 + idx}, next_event_id=40 + idx)
            ready += 1
            if ready == workers:
                start_event.set()
            await start_event.wait()
            try:
                await store.save(candidate, expected=v2)
            except CheckpointConflictError:
                return "conflict"
            return f"won:{idx}"

        outcomes = await asyncio.gather(*(_race(i) for i in range(workers)))
        winners = [item for item in outcomes if item.startswith("won:")]
        assert len(winners) == 1
        assert outcomes.count("conflict") == workers - 1
        winner_idx = int(winners[0].split(":", 1)[1])
        assert await store.load("orders") == DurableCheckpoint(
            stream_key="orders",
            cursor={"seq": 40 + winner_idx},
            next_event_id=40 + winner_idx,
            version=3,
        )


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sql_checkpoint_store_duckdb_roundtrip_and_cas(mode: Literal["sync", "async"], tmp_path: Path) -> None:
    """Verify Sync/AsyncSQLCheckpointStore round-trip and CAS conflict detection on real DuckDB."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native")
    db_path = tmp_path / f"duck_{mode}.duckdb"
    v1 = DurableCheckpoint(stream_key="analytics", cursor={"offset": 100}, next_event_id=5)
    v2 = v1.advance(cursor={"offset": 200}, next_event_id=9)
    if mode == "sync":
        with SyncDuckDBDriver(DuckDBConfig(path=str(db_path))) as drv:
            store = SyncSQLCheckpointStore(drv)
            assert store.dialect == "duckdb"
            assert store.load("analytics") is None
            assert store.save(v1, expected=None) == v1
            with pytest.raises(CheckpointConflictError):
                store.save(v1, expected=None)
            assert store.save(v2, expected=v1) == v2
            assert store.load("analytics") == v2
            with pytest.raises(CheckpointConflictError):
                store.save(v1.advance(cursor={"offset": 250}, next_event_id=10), expected=v1)
    else:
        async with AsyncDuckDBDriver(DuckDBConfig(path=str(db_path))) as adrv:
            astore = AsyncSQLCheckpointStore(adrv)
            assert astore.dialect == "duckdb"
            assert await astore.load("analytics") is None
            assert await astore.save(v1, expected=None) == v1
            with pytest.raises(CheckpointConflictError):
                await astore.save(v1, expected=None)
            assert await astore.save(v2, expected=v1) == v2
            assert await astore.load("analytics") == v2
            with pytest.raises(CheckpointConflictError):
                await astore.save(v1.advance(cursor={"offset": 250}, next_event_id=10), expected=v1)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sql_checkpoint_store_oracle_and_postgres_dialect_contracts(mode: Literal["sync", "async"]) -> None:
    """Verify Oracle (:1, ORA-00955, execute_dml/execute) and PostgreSQL ($1, RETURNING) SQL contracts."""
    v1 = DurableCheckpoint(stream_key="APP.ORDERS", cursor={"scn": 100}, next_event_id=2)
    v2 = v1.advance(cursor={"scn": 150}, next_event_id=5)

    oracle_drv: Any = (
        _SyncDialectSQLDouble(
            "oracle", ddl_error=OperationalError("ORA-00955: name is already used by an existing object")
        )
        if mode == "sync"
        else _AsyncDialectSQLDouble(
            "oracle", ddl_error=OperationalError("ORA-00955: name is already used by an existing object")
        )
    )
    oracle_store: Any = SyncSQLCheckpointStore(oracle_drv) if mode == "sync" else AsyncSQLCheckpointStore(oracle_drv)
    assert oracle_store.dialect == "oracle"
    oracle_ddl = oracle_store.ddl()
    assert "VARCHAR2(512) PRIMARY KEY" in oracle_ddl
    assert "CLOB NOT NULL" in oracle_ddl
    assert "NUMBER(19) NOT NULL" in oracle_ddl

    assert (oracle_store.load("APP.ORDERS") if mode == "sync" else await oracle_store.load("APP.ORDERS")) is None
    assert (
        oracle_store.save(v1, expected=None) if mode == "sync" else await oracle_store.save(v1, expected=None)
    ) == v1
    with pytest.raises(CheckpointConflictError):
        oracle_store.save(v1, expected=None) if mode == "sync" else await oracle_store.save(v1, expected=None)
    assert (oracle_store.save(v2, expected=v1) if mode == "sync" else await oracle_store.save(v2, expected=v1)) == v2
    assert (oracle_store.load("APP.ORDERS") if mode == "sync" else await oracle_store.load("APP.ORDERS")) == v2
    with pytest.raises(CheckpointConflictError):
        oracle_store.save(
            v1.advance(cursor={"scn": 160}, next_event_id=6), expected=v1
        ) if mode == "sync" else await oracle_store.save(v1.advance(cursor={"scn": 160}, next_event_id=6), expected=v1)
    oracle_sqls = [sql for sql, _ in oracle_drv.sql_calls]
    assert any("VALUES (:1, :2, :3, 1)" in sql for sql in oracle_sqls)
    assert any("WHERE stream_key = :3 AND version = :4 AND next_event_id <= :5" in sql for sql in oracle_sqls)

    vendor_code_drv: Any = (
        _SyncDialectSQLDouble("oracle", ddl_error=_OracleVendorCodeError("object exists", vendor_code=955))
        if mode == "sync"
        else _AsyncDialectSQLDouble("oracle", ddl_error=_OracleVendorCodeError("object exists", vendor_code=955))
    )
    vendor_code_store: Any = (
        SyncSQLCheckpointStore(vendor_code_drv) if mode == "sync" else AsyncSQLCheckpointStore(vendor_code_drv)
    )
    vendor_code_store.ensure_table() if mode == "sync" else await vendor_code_store.ensure_table()

    priv_drv: Any = (
        _SyncDialectSQLDouble("oracle", ddl_error=OperationalError("ORA-01031: insufficient privileges"))
        if mode == "sync"
        else _AsyncDialectSQLDouble("oracle", ddl_error=OperationalError("ORA-01031: insufficient privileges"))
    )
    priv_store: Any = SyncSQLCheckpointStore(priv_drv) if mode == "sync" else AsyncSQLCheckpointStore(priv_drv)
    with pytest.raises(OperationalError, match="ORA-01031"):
        priv_store.ensure_table() if mode == "sync" else await priv_store.ensure_table()

    if mode == "sync":
        fallback_drv = _SyncExecuteOnlyDialectDouble("oracle")
        fallback_store = SyncSQLCheckpointStore(fallback_drv)
        assert fallback_store.save(v1, expected=None) == v1
        assert fallback_store.save(v2, expected=v1) == v2

    pg_drv: Any = _SyncDialectSQLDouble("postgres") if mode == "sync" else _AsyncDialectSQLDouble("postgres")
    pg_store: Any = SyncSQLCheckpointStore(pg_drv) if mode == "sync" else AsyncSQLCheckpointStore(pg_drv)
    assert pg_store.dialect == "postgres"
    assert "CREATE TABLE IF NOT EXISTS" in pg_store.ddl()
    assert (pg_store.save(v1, expected=None) if mode == "sync" else await pg_store.save(v1, expected=None)) == v1
    with pytest.raises(CheckpointConflictError):
        pg_store.save(v1, expected=None) if mode == "sync" else await pg_store.save(v1, expected=None)
    assert (pg_store.save(v2, expected=v1) if mode == "sync" else await pg_store.save(v2, expected=v1)) == v2
    assert (pg_store.load("APP.ORDERS") if mode == "sync" else await pg_store.load("APP.ORDERS")) == v2
    with pytest.raises(CheckpointConflictError):
        pg_store.save(
            v1.advance(cursor={"scn": 160}, next_event_id=6), expected=v1
        ) if mode == "sync" else await pg_store.save(v1.advance(cursor={"scn": 160}, next_event_id=6), expected=v1)
    pg_sqls = [sql for sql, _ in pg_drv.sql_calls]
    assert any("ON CONFLICT (stream_key) DO NOTHING RETURNING version" in sql for sql in pg_sqls)
    assert any(
        "WHERE stream_key = $1 AND version = $4 AND next_event_id <= $3 RETURNING version" in sql for sql in pg_sqls
    )


def test_sql_checkpoint_store_oracle_struct_and_metadata_integrity(tmp_path: Path) -> None:
    """Verify OracleCheckpoint round-trip, SCN monotonicity, and DataError on corrupt or divergent SQL rows."""
    db_path = tmp_path / "oracle_struct_cp.db"
    with SyncSQLiteDriver(SQLiteConfig(path=str(db_path))) as driver:
        store = SyncSQLCheckpointStore(
            driver,
            checkpoint_type=OracleCheckpoint,
            check_monotonic=OracleCheckpoint.check_monotonic,
            conflict_error_factory=OracleCheckpoint.build_conflict_error,
        )
        assert isinstance(store, OracleCheckpointStore)
        cp1 = OracleCheckpoint(table_key="APP.ORDERS", scn=100, next_event_id=1, version=1)
        assert store.save(cp1, expected=None) == cp1
        assert store.load("APP.ORDERS") == cp1
        with pytest.raises(OracleCheckpointConflictError, match="scn cannot regress"):
            store.save(OracleCheckpoint(table_key="APP.ORDERS", scn=90, next_event_id=2, version=2), expected=cp1)

        driver.execute(
            "UPDATE vertebra_cdc_checkpoints SET version = 99 WHERE stream_key = ?",
            ("APP.ORDERS",),
        )
        with pytest.raises(DataError, match="divergence"):
            store.load("APP.ORDERS")

        driver.execute(
            "UPDATE vertebra_cdc_checkpoints SET version = 1, next_event_id = 55 WHERE stream_key = ?",
            ("APP.ORDERS",),
        )
        with pytest.raises(DataError, match="divergence"):
            store.load("APP.ORDERS")

        driver.execute(
            "UPDATE vertebra_cdc_checkpoints SET cursor_payload = '{bad json' WHERE stream_key = ?",
            ("APP.ORDERS",),
        )
        with pytest.raises(DataError, match="Failed to decode"):
            store.load("APP.ORDERS")

        wrong_key_payload = _encode_checkpoint_payload(
            OracleCheckpoint(table_key="APP.OTHER", scn=100, next_event_id=1, version=1)
        ).decode("utf-8")
        driver.execute(
            "UPDATE vertebra_cdc_checkpoints SET cursor_payload = ?, next_event_id = 1, version = 1 WHERE stream_key = ?",
            (wrong_key_payload, "APP.ORDERS"),
        )
        with pytest.raises(DataError, match="key mismatch"):
            store.load("APP.ORDERS")

        valid_payload = _encode_checkpoint_payload(cp1).decode("utf-8")
        with pytest.raises(DataError, match="boolean"):
            store._decode_row({"cursor_payload": valid_payload, "next_event_id": True, "version": 1}, "APP.ORDERS")
        with pytest.raises(DataError, match="boolean"):
            store._decode_row({"cursor_payload": valid_payload, "next_event_id": 1, "version": False}, "APP.ORDERS")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_object_store_checkpoint_store_lifecycle_race_and_local_restart(
    mode: Literal["sync", "async"], tmp_path: Path
) -> None:
    """Verify Sync/AsyncObjectStoreCheckpointStore memory:// CAS, two-writer races, LocalConfig restart, and guards."""
    v1 = DurableCheckpoint(stream_key="orders", cursor={"seq": 1}, next_event_id=2)
    v2 = v1.advance(cursor={"seq": 2}, next_event_id=3)

    if mode == "sync":
        mem = SyncObjectStore("memory://")
        store = SyncObjectStoreCheckpointStore(mem)
        assert store.load("orders") is None
        assert store.save(v1, expected=None) == v1
        meta = mem.head(store.object_key("orders"))
        assert meta.content_type == "application/json"
        with pytest.raises(CheckpointConflictError, match="already exists"):
            store.save(v1, expected=None)
        assert store.save(v2, expected=v1) == v2
        with pytest.raises(CheckpointConflictError, match="Tracked ETag"):
            store.save(v1.advance(cursor={"seq": 3}, next_event_id=4), expected=v1)

        fresh_unloaded = SyncObjectStoreCheckpointStore(mem)
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            fresh_unloaded.save(v2.advance(cursor={"seq": 4}, next_event_id=5), expected=v2)

        writer_a = SyncObjectStoreCheckpointStore(mem)
        writer_b = SyncObjectStoreCheckpointStore(mem)
        loaded_a = writer_a.load("orders")
        loaded_b = writer_b.load("orders")
        assert loaded_a == v2 and loaded_b == v2
        barrier = threading.Barrier(2, timeout=5.0)

        def _race_sync(pair: tuple[int, SyncObjectStoreCheckpointStore[DurableCheckpoint]]) -> str:
            idx, writer = pair
            candidate = v2.advance(cursor={"seq": 100 + idx}, next_event_id=100 + idx)
            barrier.wait(timeout=5.0)
            try:
                writer.save(candidate, expected=v2)
            except CheckpointConflictError:
                return "conflict"
            return f"won:{idx}"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(_race_sync, [(0, writer_a), (1, writer_b)], timeout=5.0))
        winners = [item for item in outcomes if item.startswith("won:")]
        assert len(winners) == 1 and outcomes.count("conflict") == 1
        win_idx = int(winners[0].split(":", 1)[1])
        assert SyncObjectStoreCheckpointStore(mem).load("orders") == v2.advance(
            cursor={"seq": 100 + win_idx}, next_event_id=100 + win_idx
        )

        local_root = tmp_path / "local_sync"
        local_store = SyncObjectStore(LocalConfig(root=local_root))
        local_cp_1 = SyncObjectStoreCheckpointStore(local_store)
        assert local_cp_1.save(v1, expected=None) == v1
        restarted_local = SyncObjectStoreCheckpointStore(SyncObjectStore(LocalConfig(root=local_root)))
        assert restarted_local.load("orders") == v1
        assert restarted_local.save(v2, expected=v1) == v2
        with pytest.raises(CheckpointConflictError):
            local_cp_1.save(v1.advance(cursor={"seq": 99}, next_event_id=99), expected=v1)

        mem.put(store.object_key("corrupt"), b"{not json")
        with pytest.raises(DataError, match="Failed to decode"):
            store.load("corrupt")

        mem.put(
            store.object_key("mismatched"),
            _encode_checkpoint_payload(
                DurableCheckpoint(stream_key="other_stream", cursor={"seq": 1}, next_event_id=1)
            ),
        )
        with pytest.raises(DataError, match="key mismatch"):
            store.load("mismatched")
    else:
        amem = AsyncObjectStore("memory://")
        astore = AsyncObjectStoreCheckpointStore(amem)
        assert await astore.load("orders") is None
        assert await astore.save(v1, expected=None) == v1
        ameta = await amem.head(astore.object_key("orders"))
        assert ameta.content_type == "application/json"
        with pytest.raises(CheckpointConflictError, match="already exists"):
            await astore.save(v1, expected=None)
        assert await astore.save(v2, expected=v1) == v2
        with pytest.raises(CheckpointConflictError, match="Tracked ETag"):
            await astore.save(v1.advance(cursor={"seq": 3}, next_event_id=4), expected=v1)

        afresh_unloaded = AsyncObjectStoreCheckpointStore(amem)
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            await afresh_unloaded.save(v2.advance(cursor={"seq": 4}, next_event_id=5), expected=v2)

        awriter_a = AsyncObjectStoreCheckpointStore(amem)
        awriter_b = AsyncObjectStoreCheckpointStore(amem)
        assert await awriter_a.load("orders") == v2
        assert await awriter_b.load("orders") == v2
        astart_event = asyncio.Event()
        aready = 0

        async def _race_async(idx: int, writer: AsyncObjectStoreCheckpointStore[DurableCheckpoint]) -> str:
            nonlocal aready
            candidate = v2.advance(cursor={"seq": 200 + idx}, next_event_id=200 + idx)
            aready += 1
            if aready == 2:
                astart_event.set()
            await astart_event.wait()
            try:
                await writer.save(candidate, expected=v2)
            except CheckpointConflictError:
                return "conflict"
            return f"won:{idx}"

        aoutcomes = await asyncio.gather(_race_async(0, awriter_a), _race_async(1, awriter_b))
        awinners = [item for item in aoutcomes if item.startswith("won:")]
        assert len(awinners) == 1 and aoutcomes.count("conflict") == 1
        awin_idx = int(awinners[0].split(":", 1)[1])
        assert await AsyncObjectStoreCheckpointStore(amem).load("orders") == v2.advance(
            cursor={"seq": 200 + awin_idx}, next_event_id=200 + awin_idx
        )

        local_root = tmp_path / "local_async"
        alocal_store = AsyncObjectStore(LocalConfig(root=local_root))
        alocal_cp_1 = AsyncObjectStoreCheckpointStore(alocal_store)
        assert await alocal_cp_1.save(v1, expected=None) == v1
        arestarted_local = AsyncObjectStoreCheckpointStore(AsyncObjectStore(LocalConfig(root=local_root)))
        assert await arestarted_local.load("orders") == v1
        assert await arestarted_local.save(v2, expected=v1) == v2
        with pytest.raises(CheckpointConflictError):
            await alocal_cp_1.save(v1.advance(cursor={"seq": 99}, next_event_id=99), expected=v1)

        await amem.put(astore.object_key("corrupt"), b"{not json")
        with pytest.raises(DataError, match="Failed to decode"):
            await astore.load("corrupt")

        await amem.put(
            astore.object_key("mismatched"),
            _encode_checkpoint_payload(
                DurableCheckpoint(stream_key="other_stream", cursor={"seq": 1}, next_event_id=1)
            ),
        )
        with pytest.raises(DataError, match="key mismatch"):
            await astore.load("mismatched")

    bad_prefixes = (
        "   ",
        "   /",
        "/leading",
        "../escape",
        "a/../b",
        "%2e%2e/escape",
        "a/%2e%2e/b",
        ".%2e/escape",
        "%2e./escape",
        "a%2fb",
        "a%5cb",
        "foo\r\nbar",
        "bad\x00prefix",
        "bad\x7fprefix",
        "bad\\slash",
    )
    bad_keys = (
        "",
        "   ",
        "../escape",
        "/abs",
        "a/../b",
        "%2e%2e/escape",
        "a/%2e%2e/b",
        ".%2e/escape",
        "%2e./escape",
        "a%2fb",
        "a%5cb",
        "foo\r\nbar",
        "a\x00b",
        "a\x7fb",
        "trail/",
        "back\\slash",
    )
    if mode == "sync":
        for bad_prefix in bad_prefixes:
            with pytest.raises(ImproperConfigurationError):
                SyncObjectStoreCheckpointStore(SyncObjectStore("memory://"), prefix=bad_prefix)
        guard_store = SyncObjectStoreCheckpointStore(SyncObjectStore("memory://"))
        for bad_key in bad_keys:
            with pytest.raises(ValueError):
                guard_store.load(bad_key)
    else:
        for bad_prefix in bad_prefixes:
            with pytest.raises(ImproperConfigurationError):
                AsyncObjectStoreCheckpointStore(AsyncObjectStore("memory://"), prefix=bad_prefix)
        aguard_store = AsyncObjectStoreCheckpointStore(AsyncObjectStore("memory://"))
        for bad_key in bad_keys:
            with pytest.raises(ValueError):
                await aguard_store.load(bad_key)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_object_store_checkpoint_head_get_head_etag_retry_contract(mode: Literal["sync", "async"]) -> None:
    """Verify bounded 3-retry head->get->head ETag consistency check and fail-closed on missing/mutating ETags."""
    cp = DurableCheckpoint(stream_key="orders", cursor={"seq": 1}, next_event_id=2)
    payload = _encode_checkpoint_payload(cp)
    cp_next = cp.advance(cursor={"seq": 2}, next_event_id=3)

    if mode == "sync":
        stabilizing = _FlakyETagObjectStore(["e1", "e2", "e2", "e2"], payload)
        store = SyncObjectStoreCheckpointStore(stabilizing)
        assert store.load("orders") == cp
        assert stabilizing.head_calls == 4 and stabilizing.get_calls == 2
        assert store.save(cp_next, expected=cp) == cp_next
        assert stabilizing.put_calls[0]["if_match"] == "e2"

        always_mutating = _FlakyETagObjectStore(["e1", "e1", "e1", "e2", "e2", "e3", "e3", "e4"], payload)
        mut_store = SyncObjectStoreCheckpointStore(always_mutating)
        assert mut_store.load("orders") == cp
        with pytest.raises(CheckpointConflictError, match="consistent ETag"):
            mut_store.load("orders")
        assert always_mutating.head_calls == 8 and always_mutating.get_calls == 4
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            mut_store.save(cp_next, expected=cp)

        no_etag = _FlakyETagObjectStore([None, None], payload)
        no_etag_store = SyncObjectStoreCheckpointStore(no_etag)
        assert no_etag_store.load("orders") == cp
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            no_etag_store.save(cp_next, expected=cp)
    else:
        astabilizing = _AsyncFlakyETagObjectStore(["e1", "e2", "e2", "e2"], payload)
        astore = AsyncObjectStoreCheckpointStore(astabilizing)
        assert await astore.load("orders") == cp
        assert astabilizing.head_calls == 4 and astabilizing.get_calls == 2
        assert await astore.save(cp_next, expected=cp) == cp_next
        assert astabilizing._inner.put_calls[0]["if_match"] == "e2"

        aalways_mutating = _AsyncFlakyETagObjectStore(["e1", "e1", "e1", "e2", "e2", "e3", "e3", "e4"], payload)
        amut_store = AsyncObjectStoreCheckpointStore(aalways_mutating)
        assert await amut_store.load("orders") == cp
        with pytest.raises(CheckpointConflictError, match="consistent ETag"):
            await amut_store.load("orders")
        assert aalways_mutating.head_calls == 8 and aalways_mutating.get_calls == 4
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            await amut_store.save(cp_next, expected=cp)

        ano_etag = _AsyncFlakyETagObjectStore([None, None], payload)
        ano_etag_store = AsyncObjectStoreCheckpointStore(ano_etag)
        assert await ano_etag_store.load("orders") == cp
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            await ano_etag_store.save(cp_next, expected=cp)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_object_store_checkpoint_post_put_toctou_and_etag_cache_invalidation(
    mode: Literal["sync", "async"],
) -> None:
    """Verify post-put None ETag resolution rejects intervening writes and invalidates stale ETags on conflict."""
    v1 = DurableCheckpoint(stream_key="orders", cursor={"seq": 1}, next_event_id=2)
    v2_writer_a = v1.advance(cursor={"seq": 2}, next_event_id=3)
    v2_writer_b = v1.advance(cursor={"seq": 20}, next_event_id=21)
    v3_writer_b = v2_writer_b.advance(cursor={"seq": 30}, next_event_id=31)
    v3_stale_a = v2_writer_a.advance(cursor={"seq": 3}, next_event_id=4)

    backend = _PostPutRaceObjectStore()
    backend.omit_put_etag = True

    if mode == "sync":
        writer_a = SyncObjectStoreCheckpointStore(backend)

        assert writer_a.save(v1, expected=None) == v1
        assert writer_a.save(v2_writer_a, expected=v1) == v2_writer_a
        assert backend.put_calls[1]["if_match"] == "etag-1"

        race_backend = _PostPutRaceObjectStore()
        race_backend.omit_put_etag = True
        racer_a = SyncObjectStoreCheckpointStore(race_backend)
        racer_b = SyncObjectStoreCheckpointStore(race_backend)
        assert racer_a.save(v1, expected=None) == v1

        def _intervening_sync_write() -> None:
            loaded_b = racer_b.load("orders")
            assert loaded_b == v2_writer_a
            racer_b.save(v3_writer_b, expected=loaded_b)

        race_backend.on_after_put = _intervening_sync_write
        assert racer_a.save(v2_writer_a, expected=v1) == v2_writer_a

        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            racer_a.save(v3_stale_a, expected=v2_writer_a)
        assert SyncObjectStoreCheckpointStore(race_backend).load("orders") == v3_writer_b

        inv_backend = _PostPutRaceObjectStore()
        inv_a = SyncObjectStoreCheckpointStore(inv_backend)
        inv_b = SyncObjectStoreCheckpointStore(inv_backend)
        assert inv_a.save(v1, expected=None) == v1
        assert inv_b.load("orders") == v1
        assert inv_b.save(v2_writer_b, expected=v1) == v2_writer_b
        puts_before = len(inv_backend.put_calls)
        with pytest.raises(CheckpointConflictError, match="Stale checkpoint writer"):
            inv_a.save(v2_writer_a, expected=v1)
        assert len(inv_backend.put_calls) == puts_before + 1
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            inv_a.save(v2_writer_a, expected=v1)
        assert len(inv_backend.put_calls) == puts_before + 1

        inv_b._record_etag("orders", 1, "stale-etag")
        assert inv_b._require_tracked_etag("orders", 2) == "etag-2"
        inv_b._invalidate_etag("orders", 1, "stale-etag")
        assert inv_b._require_tracked_etag("orders", 2) == "etag-2"
    else:
        abackend = _AsyncPostPutRaceObjectStore(backend)
        awriter_a = AsyncObjectStoreCheckpointStore(abackend)

        assert await awriter_a.save(v1, expected=None) == v1
        assert await awriter_a.save(v2_writer_a, expected=v1) == v2_writer_a
        assert backend.put_calls[1]["if_match"] == "etag-1"

        arace_inner = _PostPutRaceObjectStore()
        arace_inner.omit_put_etag = True
        arace_backend = _AsyncPostPutRaceObjectStore(arace_inner)
        aracer_a = AsyncObjectStoreCheckpointStore(arace_backend)
        aracer_b_sync = SyncObjectStoreCheckpointStore(arace_inner)
        assert await aracer_a.save(v1, expected=None) == v1

        def _intervening_write_for_async() -> None:
            loaded_b = aracer_b_sync.load("orders")
            assert loaded_b == v2_writer_a
            aracer_b_sync.save(v3_writer_b, expected=loaded_b)

        arace_inner.on_after_put = _intervening_write_for_async
        assert await aracer_a.save(v2_writer_a, expected=v1) == v2_writer_a

        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            await aracer_a.save(v3_stale_a, expected=v2_writer_a)
        assert await AsyncObjectStoreCheckpointStore(arace_backend).load("orders") == v3_writer_b

        ainv_inner = _PostPutRaceObjectStore()
        ainv_backend = _AsyncPostPutRaceObjectStore(ainv_inner)
        ainv_a = AsyncObjectStoreCheckpointStore(ainv_backend)
        ainv_b = AsyncObjectStoreCheckpointStore(ainv_backend)
        assert await ainv_a.save(v1, expected=None) == v1
        assert await ainv_b.load("orders") == v1
        assert await ainv_b.save(v2_writer_b, expected=v1) == v2_writer_b
        aputs_before = len(ainv_inner.put_calls)
        with pytest.raises(CheckpointConflictError, match="Stale checkpoint writer"):
            await ainv_a.save(v2_writer_a, expected=v1)
        assert len(ainv_inner.put_calls) == aputs_before + 1
        with pytest.raises(CheckpointConflictError, match="No tracked ETag"):
            await ainv_a.save(v2_writer_a, expected=v1)
        assert len(ainv_inner.put_calls) == aputs_before + 1

        ainv_b._record_etag("orders", 1, "stale-etag")
        assert ainv_b._require_tracked_etag("orders", 2) == "etag-2"
        ainv_b._invalidate_etag("orders", 1, "stale-etag")
        assert ainv_b._require_tracked_etag("orders", 2) == "etag-2"


@pytest.mark.parametrize("backend", ["sql", "object_store"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_change_stream_durable_checkpoint_wiring_and_fencing(
    backend: Literal["sql", "object_store"],
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify Sync/AsyncOracleChangeStreamSource with durable SQL and object-store CAS checkpoint stores."""
    cfg = OracleChangeConfig(table="ORDERS", schema="APP", poll_interval_seconds=0.0, max_rows_per_poll=10)
    rows_log = [
        {
            "ORDER_ID": 1,
            "VERSIONS_STARTSCN": 102,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "I",
            "VERSIONS_XID": "A1",
        },
        {
            "ORDER_ID": 2,
            "VERSIONS_STARTSCN": 108,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "U",
            "VERSIONS_XID": "A2",
        },
    ]

    if mode == "sync":
        if backend == "sql":
            sql_drv = SyncSQLiteDriver(SQLiteConfig(path=str(tmp_path / "oracle_sync.db")))
            sql_drv.connect()
            store: OracleCheckpointStore = SyncSQLCheckpointStore(
                sql_drv,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
            store_peer: OracleCheckpointStore = SyncSQLCheckpointStore(
                sql_drv,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
        else:
            sql_drv = None
            obj = SyncObjectStore("memory://")
            store = SyncObjectStoreCheckpointStore(
                obj,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
            store_peer = SyncObjectStoreCheckpointStore(
                obj,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
        try:
            assert isinstance(store, OracleCheckpointStore)
            drv = _DynamicOracleLogDriver(rows_log, current_scn=100)
            src = SyncOracleChangeStreamSource(drv, cfg, store)
            assert src.poll_once() == []
            assert src.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=100, next_event_id=1, version=1)

            drv.current_scn = 105
            evts_1 = src.poll_once()
            assert [e.payload["row"]["ORDER_ID"] for e in evts_1] == [1]
            assert src.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=105, next_event_id=2, version=2)

            restarted = SyncOracleChangeStreamSource(drv, cfg, store_peer)
            drv.current_scn = 110
            evts_2 = restarted.poll_once()
            assert [e.payload["row"]["ORDER_ID"] for e in evts_2] == [2]
            assert [e.event_id for e in evts_2] == [2]
            assert restarted.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=110, next_event_id=3, version=3)

            drv.current_scn = 115
            with pytest.raises(OracleCheckpointConflictError):
                src.poll_once()
        finally:
            if sql_drv is not None:
                sql_drv.close()
    else:
        asql_drv: AsyncSQLiteDriver | None = None
        compat_sync_sql_drv: SyncSQLiteDriver | None = None
        if backend == "sql":
            live_asql_drv = AsyncSQLiteDriver(SQLiteConfig(path=str(tmp_path / "oracle_async.db")))
            await live_asql_drv.connect()
            asql_drv = live_asql_drv
            astore: AsyncOracleCheckpointStore = AsyncSQLCheckpointStore(
                live_asql_drv,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
            astore_peer: AsyncOracleCheckpointStore = AsyncSQLCheckpointStore(
                live_asql_drv,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
            compat_sync_sql_drv = SyncSQLiteDriver(SQLiteConfig(path=str(tmp_path / "oracle_async_sync_cp.db")))
            compat_sync_sql_drv.connect()
            sync_compat_store: OracleCheckpointStore = SyncSQLCheckpointStore(
                compat_sync_sql_drv,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
        else:
            aobj = AsyncObjectStore("memory://")
            astore = AsyncObjectStoreCheckpointStore(
                aobj,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
            astore_peer = AsyncObjectStoreCheckpointStore(
                aobj,
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
            sync_compat_store = SyncObjectStoreCheckpointStore(
                SyncObjectStore("memory://"),
                checkpoint_type=OracleCheckpoint,
                check_monotonic=OracleCheckpoint.check_monotonic,
                conflict_error_factory=OracleCheckpoint.build_conflict_error,
            )
        try:
            assert isinstance(astore, AsyncOracleCheckpointStore)
            assert isinstance(sync_compat_store, OracleCheckpointStore)
            oracle_async_drv = AsyncOracleDriver(client=StubAsyncOracleClient())
            try:
                opened_async = oracle_async_drv.open_change_stream(cfg, astore)
                opened_sync = oracle_async_drv.open_change_stream(cfg, sync_compat_store)
                assert isinstance(opened_async, AsyncOracleChangeStreamSource)
                assert isinstance(opened_sync, AsyncOracleChangeStreamSource)
                assert opened_async.checkpoint_store is astore
                assert opened_sync.checkpoint_store is sync_compat_store
            finally:
                await oracle_async_drv.close()

            adrv = _AsyncDynamicOracleLogDriver(rows_log, current_scn=100)
            asrc = AsyncOracleChangeStreamSource(adrv, cfg, astore)
            assert await asrc.poll_once() == []
            assert asrc.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=100, next_event_id=1, version=1)

            adrv.current_scn = 105
            aevts_1 = await asrc.poll_once()
            assert [e.payload["row"]["ORDER_ID"] for e in aevts_1] == [1]

            arestarted = AsyncOracleChangeStreamSource(adrv, cfg, astore_peer)
            adrv.current_scn = 110
            aevts_2 = await arestarted.poll_once()
            assert [e.payload["row"]["ORDER_ID"] for e in aevts_2] == [2]
            assert [e.event_id for e in aevts_2] == [2]
            assert arestarted.checkpoint == OracleCheckpoint(
                table_key="APP.ORDERS", scn=110, next_event_id=3, version=3
            )

            adrv.current_scn = 115
            with pytest.raises(OracleCheckpointConflictError):
                await asrc.poll_once()

            compat_drv = _AsyncDynamicOracleLogDriver(rows_log, current_scn=100)
            compat_src = AsyncOracleChangeStreamSource(compat_drv, cfg, sync_compat_store)
            assert await compat_src.poll_once() == []
            compat_drv.current_scn = 105
            compat_evts = await compat_src.poll_once()
            assert [e.payload["row"]["ORDER_ID"] for e in compat_evts] == [1]
            assert sync_compat_store.load("APP.ORDERS") == OracleCheckpoint(
                table_key="APP.ORDERS", scn=105, next_event_id=2, version=2
            )
        finally:
            if asql_drv is not None:
                await asql_drv.close()
            if compat_sync_sql_drv is not None:
                compat_sync_sql_drv.close()


@pytest.mark.parametrize("backend", ["sql", "object_store"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_crash_recovery_parquet_flush_zero_duplicates_zero_gaps(
    backend: Literal["sql", "object_store"],
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify Oracle Flashback CDC crash recovery across Parquet flushes with zero duplicates and zero missed rows."""
    pytest.importorskip("pyarrow.parquet")
    parquet_store = SyncObjectStore("memory://")
    rows_log = [
        {
            "ORDER_ID": 101,
            "VERSIONS_STARTSCN": 11,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "I",
            "VERSIONS_XID": "01",
        },
        {
            "ORDER_ID": 102,
            "VERSIONS_STARTSCN": 12,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "U",
            "VERSIONS_XID": "02",
        },
        {
            "ORDER_ID": 103,
            "VERSIONS_STARTSCN": 13,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "I",
            "VERSIONS_XID": "03",
        },
        {
            "ORDER_ID": 104,
            "VERSIONS_STARTSCN": 14,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "U",
            "VERSIONS_XID": "04",
        },
        {
            "ORDER_ID": 105,
            "VERSIONS_STARTSCN": 15,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "D",
            "VERSIONS_XID": "05",
        },
        {
            "ORDER_ID": 106,
            "VERSIONS_STARTSCN": 16,
            "VERSIONS_ENDSCN": None,
            "VERSIONS_OPERATION": "I",
            "VERSIONS_XID": "06",
        },
    ]
    cfg = OracleChangeConfig(table="ORDERS", schema="APP", start_scn=11, poll_interval_seconds=0.0, max_rows_per_poll=2)
    flushed_paths = ["cdc/oracle/batch-001.parquet", "cdc/oracle/batch-002.parquet", "cdc/oracle/batch-003.parquet"]

    if mode == "sync":
        db_path = tmp_path / "oracle_crash_sync.db"
        cp_obj = SyncObjectStore("memory://")

        def _open_sync_store() -> tuple[OracleCheckpointStore, SyncSQLiteDriver | None]:
            if backend == "sql":
                sql_drv = SyncSQLiteDriver(SQLiteConfig(path=str(db_path)))
                sql_drv.connect()
                return (
                    SyncSQLCheckpointStore(
                        sql_drv,
                        checkpoint_type=OracleCheckpoint,
                        check_monotonic=OracleCheckpoint.check_monotonic,
                        conflict_error_factory=OracleCheckpoint.build_conflict_error,
                    ),
                    sql_drv,
                )
            return (
                SyncObjectStoreCheckpointStore(
                    cp_obj,
                    checkpoint_type=OracleCheckpoint,
                    check_monotonic=OracleCheckpoint.check_monotonic,
                    conflict_error_factory=OracleCheckpoint.build_conflict_error,
                ),
                None,
            )

        drv = _DynamicOracleLogDriver(rows_log, current_scn=16)

        store1, sql_drv1 = _open_sync_store()
        try:
            src1 = SyncOracleChangeStreamSource(drv, cfg, store1, store=parquet_store)
            batch1: list[ChangeEvent] = []
            for evt in src1.stream():
                batch1.append(evt)
                if len(batch1) == 2:
                    src1.feed.flush_to_parquet(flushed_paths[0])
                    src1.close()
            assert [e.payload["row"]["ORDER_ID"] for e in batch1] == [101, 102]
            assert src1.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=12, next_event_id=3, version=1)
        finally:
            if sql_drv1 is not None:
                sql_drv1.close()

        stale_store, stale_sql_drv = _open_sync_store()
        try:
            stale_src = SyncOracleChangeStreamSource(drv, cfg, stale_store, store=parquet_store)
            crashed_batch: list[ChangeEvent] = []
            with pytest.raises(RuntimeError, match="mid-batch parquet flush crash before commit"):
                for evt in stale_src.stream():
                    crashed_batch.append(evt)
                    if len(crashed_batch) == 2:
                        raise RuntimeError("mid-batch parquet flush crash before commit")
            assert [e.payload["row"]["ORDER_ID"] for e in crashed_batch] == [103, 104]
            with pytest.raises(FileNotFoundError):
                parquet_store.head(flushed_paths[1])

            verify_store, verify_sql_drv = _open_sync_store()
            try:
                assert verify_store.load("APP.ORDERS") == OracleCheckpoint(
                    table_key="APP.ORDERS", scn=12, next_event_id=3, version=1
                )
            finally:
                if verify_sql_drv is not None:
                    verify_sql_drv.close()

            store2, sql_drv2 = _open_sync_store()
            try:
                src2 = SyncOracleChangeStreamSource(drv, cfg, store2, store=parquet_store)
                batch2: list[ChangeEvent] = []
                for evt in src2.stream():
                    batch2.append(evt)
                    if len(batch2) == 2:
                        src2.feed.flush_to_parquet(flushed_paths[1])
                        src2.close()
                assert [e.payload["row"]["ORDER_ID"] for e in batch2] == [103, 104]
                assert src2.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=14, next_event_id=5, version=2)
            finally:
                if sql_drv2 is not None:
                    sql_drv2.close()

            store3, sql_drv3 = _open_sync_store()
            try:
                src3 = SyncOracleChangeStreamSource(drv, cfg, store3, store=parquet_store)
                batch3: list[ChangeEvent] = []
                for evt in src3.stream():
                    batch3.append(evt)
                    if len(batch3) == 2:
                        src3.feed.flush_to_parquet(flushed_paths[2])
                        src3.close()
                assert [e.payload["row"]["ORDER_ID"] for e in batch3] == [105, 106]
                assert src3.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=16, next_event_id=7, version=3)
            finally:
                if sql_drv3 is not None:
                    sql_drv3.close()

            with pytest.raises(OracleCheckpointConflictError):
                stale_src.poll_once()
        finally:
            if stale_sql_drv is not None:
                stale_sql_drv.close()
    else:
        adb_path = tmp_path / "oracle_crash_async.db"
        acp_obj = AsyncObjectStore("memory://")

        async def _open_async_store() -> tuple[AsyncOracleCheckpointStore, AsyncSQLiteDriver | None]:
            if backend == "sql":
                asql_drv = AsyncSQLiteDriver(SQLiteConfig(path=str(adb_path)))
                await asql_drv.connect()
                return (
                    AsyncSQLCheckpointStore(
                        asql_drv,
                        checkpoint_type=OracleCheckpoint,
                        check_monotonic=OracleCheckpoint.check_monotonic,
                        conflict_error_factory=OracleCheckpoint.build_conflict_error,
                    ),
                    asql_drv,
                )
            return (
                AsyncObjectStoreCheckpointStore(
                    acp_obj,
                    checkpoint_type=OracleCheckpoint,
                    check_monotonic=OracleCheckpoint.check_monotonic,
                    conflict_error_factory=OracleCheckpoint.build_conflict_error,
                ),
                None,
            )

        adrv = _AsyncDynamicOracleLogDriver(rows_log, current_scn=16)

        astore1, asql_drv1 = await _open_async_store()
        try:
            asrc1 = AsyncOracleChangeStreamSource(adrv, cfg, astore1, store=parquet_store)
            abatch1: list[ChangeEvent] = []
            async for evt in asrc1.stream():
                abatch1.append(evt)
                if len(abatch1) == 2:
                    asrc1.feed.flush_to_parquet(flushed_paths[0])
                    await asrc1.aclose()
            assert [e.payload["row"]["ORDER_ID"] for e in abatch1] == [101, 102]
            assert asrc1.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=12, next_event_id=3, version=1)
        finally:
            if asql_drv1 is not None:
                await asql_drv1.close()

        astale_store, astale_sql_drv = await _open_async_store()
        try:
            astale_src = AsyncOracleChangeStreamSource(adrv, cfg, astale_store, store=parquet_store)
            acrashed_batch: list[ChangeEvent] = []
            with pytest.raises(RuntimeError, match="mid-batch parquet flush crash before commit"):
                async for evt in astale_src.stream():
                    acrashed_batch.append(evt)
                    if len(acrashed_batch) == 2:
                        raise RuntimeError("mid-batch parquet flush crash before commit")
            assert [e.payload["row"]["ORDER_ID"] for e in acrashed_batch] == [103, 104]
            with pytest.raises(FileNotFoundError):
                parquet_store.head(flushed_paths[1])

            averify_store, averify_sql_drv = await _open_async_store()
            try:
                assert await averify_store.load("APP.ORDERS") == OracleCheckpoint(
                    table_key="APP.ORDERS", scn=12, next_event_id=3, version=1
                )
            finally:
                if averify_sql_drv is not None:
                    await averify_sql_drv.close()

            astore2, asql_drv2 = await _open_async_store()
            try:
                asrc2 = AsyncOracleChangeStreamSource(adrv, cfg, astore2, store=parquet_store)
                abatch2: list[ChangeEvent] = []
                async for evt in asrc2.stream():
                    abatch2.append(evt)
                    if len(abatch2) == 2:
                        asrc2.feed.flush_to_parquet(flushed_paths[1])
                        await asrc2.aclose()
                assert [e.payload["row"]["ORDER_ID"] for e in abatch2] == [103, 104]
                assert asrc2.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=14, next_event_id=5, version=2)
            finally:
                if asql_drv2 is not None:
                    await asql_drv2.close()

            astore3, asql_drv3 = await _open_async_store()
            try:
                asrc3 = AsyncOracleChangeStreamSource(adrv, cfg, astore3, store=parquet_store)
                abatch3: list[ChangeEvent] = []
                async for evt in asrc3.stream():
                    abatch3.append(evt)
                    if len(abatch3) == 2:
                        asrc3.feed.flush_to_parquet(flushed_paths[2])
                        await asrc3.aclose()
                assert [e.payload["row"]["ORDER_ID"] for e in abatch3] == [105, 106]
                assert asrc3.checkpoint == OracleCheckpoint(table_key="APP.ORDERS", scn=16, next_event_id=7, version=3)
            finally:
                if asql_drv3 is not None:
                    await asql_drv3.close()

            with pytest.raises(OracleCheckpointConflictError):
                await astale_src.poll_once()
        finally:
            if astale_sql_drv is not None:
                await astale_sql_drv.close()

    recovered = _read_parquet_rows(parquet_store, flushed_paths)
    order_ids = [row["payload"]["row"]["ORDER_ID"] for row in recovered]
    event_ids = [int(row["event_id"]) for row in recovered]
    assert order_ids == [101, 102, 103, 104, 105, 106]
    assert len(set(order_ids)) == 6
    assert event_ids == [1, 2, 3, 4, 5, 6]


@pytest.mark.parametrize("backend", ["sql", "object_store"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_generic_polling_change_feed_crash_recovery_parquet_flush(
    backend: Literal["sql", "object_store"],
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify generic Sync/AsyncPollingChangeStreamSource + DurableCheckpoint crash recovery across Parquet flushes."""
    pytest.importorskip("pyarrow.parquet")
    parquet_store = SyncObjectStore("memory://")
    source_rows = [
        {"seq": 1, "op": "INSERT", "id": "r1"},
        {"seq": 2, "op": "UPDATE", "id": "r2"},
        {"seq": 3, "op": "INSERT", "id": "r3"},
        {"seq": 4, "op": "DELETE", "id": "r4"},
        {"seq": 5, "op": "INSERT", "id": "r5"},
        {"seq": 6, "op": "UPDATE", "id": "r6"},
    ]
    cfg = _GenericPollConfig(stream_key="generic:orders", batch_size=2)
    flushed_paths = ["cdc/generic/batch-001.parquet", "cdc/generic/batch-002.parquet", "cdc/generic/batch-003.parquet"]

    if mode == "sync":
        db_path = tmp_path / "generic_sync.db"
        cp_obj = SyncObjectStore("memory://")

        def _open_store() -> tuple[
            SyncSQLCheckpointStore[DurableCheckpoint] | SyncObjectStoreCheckpointStore[DurableCheckpoint],
            SyncSQLiteDriver | None,
        ]:
            if backend == "sql":
                sql_drv = SyncSQLiteDriver(SQLiteConfig(path=str(db_path)))
                sql_drv.connect()
                return SyncSQLCheckpointStore(sql_drv), sql_drv
            return SyncObjectStoreCheckpointStore(cp_obj), None

        store1, sql_drv1 = _open_store()
        try:
            src1 = _GenericSyncPollingSource(source_rows, cfg, store1, ChangeFeed(store=parquet_store))
            batch1: list[ChangeEvent] = []
            for evt in src1.stream():
                batch1.append(evt)
                if len(batch1) == 2:
                    src1.feed.flush_to_parquet(flushed_paths[0])
                    src1.close()
            assert [e.payload["id"] for e in batch1] == ["r1", "r2"]
            assert src1.checkpoint == DurableCheckpoint(
                stream_key="generic:orders", cursor={"seq": 2}, next_event_id=3, version=1
            )
        finally:
            if sql_drv1 is not None:
                sql_drv1.close()

        stale_store, stale_sql_drv = _open_store()
        try:
            crashed = _GenericSyncPollingSource(source_rows, cfg, stale_store, ChangeFeed(store=parquet_store))
            crashed_batch: list[ChangeEvent] = []
            with pytest.raises(RuntimeError, match="parquet flush crash before commit"):
                for evt in crashed.stream():
                    crashed_batch.append(evt)
                    if len(crashed_batch) == 2:
                        raise RuntimeError("parquet flush crash before commit")
            assert [e.payload["id"] for e in crashed_batch] == ["r3", "r4"]
            with pytest.raises(FileNotFoundError):
                parquet_store.head(flushed_paths[1])

            verify_store, verify_sql_drv = _open_store()
            try:
                assert verify_store.load("generic:orders") == DurableCheckpoint(
                    stream_key="generic:orders", cursor={"seq": 2}, next_event_id=3, version=1
                )
            finally:
                if verify_sql_drv is not None:
                    verify_sql_drv.close()

            store2, sql_drv2 = _open_store()
            try:
                src2 = _GenericSyncPollingSource(source_rows, cfg, store2, ChangeFeed(store=parquet_store))
                batch2: list[ChangeEvent] = []
                for evt in src2.stream():
                    batch2.append(evt)
                    if len(batch2) == 2:
                        src2.feed.flush_to_parquet(flushed_paths[1])
                        src2.close()
                assert [e.payload["id"] for e in batch2] == ["r3", "r4"]
                assert src2.checkpoint == DurableCheckpoint(
                    stream_key="generic:orders", cursor={"seq": 4}, next_event_id=5, version=2
                )
            finally:
                if sql_drv2 is not None:
                    sql_drv2.close()

            store3, sql_drv3 = _open_store()
            try:
                src3 = _GenericSyncPollingSource(source_rows, cfg, store3, ChangeFeed(store=parquet_store))
                batch3: list[ChangeEvent] = []
                for evt in src3.stream():
                    batch3.append(evt)
                    if len(batch3) == 2:
                        src3.feed.flush_to_parquet(flushed_paths[2])
                        src3.close()
                assert [e.payload["id"] for e in batch3] == ["r5", "r6"]
                assert src3.checkpoint == DurableCheckpoint(
                    stream_key="generic:orders", cursor={"seq": 6}, next_event_id=7, version=3
                )
            finally:
                if sql_drv3 is not None:
                    sql_drv3.close()

            with pytest.raises(CheckpointConflictError):
                crashed.poll_once()
        finally:
            if stale_sql_drv is not None:
                stale_sql_drv.close()
    else:
        adb_path = tmp_path / "generic_async.db"
        acp_obj = AsyncObjectStore("memory://")

        async def _open_astore() -> tuple[
            AsyncSQLCheckpointStore[DurableCheckpoint] | AsyncObjectStoreCheckpointStore[DurableCheckpoint],
            AsyncSQLiteDriver | None,
        ]:
            if backend == "sql":
                asql_drv = AsyncSQLiteDriver(SQLiteConfig(path=str(adb_path)))
                await asql_drv.connect()
                return AsyncSQLCheckpointStore(asql_drv), asql_drv
            return AsyncObjectStoreCheckpointStore(acp_obj), None

        astore1, asql_drv1 = await _open_astore()
        try:
            asrc1 = _GenericAsyncPollingSource(source_rows, cfg, astore1, ChangeFeed(store=parquet_store))
            abatch1: list[ChangeEvent] = []
            async for evt in asrc1.stream():
                abatch1.append(evt)
                if len(abatch1) == 2:
                    asrc1.feed.flush_to_parquet(flushed_paths[0])
                    await asrc1.aclose()
            assert [e.payload["id"] for e in abatch1] == ["r1", "r2"]
            assert asrc1.checkpoint == DurableCheckpoint(
                stream_key="generic:orders", cursor={"seq": 2}, next_event_id=3, version=1
            )
        finally:
            if asql_drv1 is not None:
                await asql_drv1.close()

        astale_store, astale_sql_drv = await _open_astore()
        try:
            acrashed = _GenericAsyncPollingSource(source_rows, cfg, astale_store, ChangeFeed(store=parquet_store))
            acrashed_batch: list[ChangeEvent] = []
            with pytest.raises(RuntimeError, match="parquet flush crash before commit"):
                async for evt in acrashed.stream():
                    acrashed_batch.append(evt)
                    if len(acrashed_batch) == 2:
                        raise RuntimeError("parquet flush crash before commit")
            assert [e.payload["id"] for e in acrashed_batch] == ["r3", "r4"]
            with pytest.raises(FileNotFoundError):
                parquet_store.head(flushed_paths[1])

            averify_store, averify_sql_drv = await _open_astore()
            try:
                assert await averify_store.load("generic:orders") == DurableCheckpoint(
                    stream_key="generic:orders", cursor={"seq": 2}, next_event_id=3, version=1
                )
            finally:
                if averify_sql_drv is not None:
                    await averify_sql_drv.close()

            astore2, asql_drv2 = await _open_astore()
            try:
                asrc2 = _GenericAsyncPollingSource(source_rows, cfg, astore2, ChangeFeed(store=parquet_store))
                abatch2: list[ChangeEvent] = []
                async for evt in asrc2.stream():
                    abatch2.append(evt)
                    if len(abatch2) == 2:
                        asrc2.feed.flush_to_parquet(flushed_paths[1])
                        await asrc2.aclose()
                assert [e.payload["id"] for e in abatch2] == ["r3", "r4"]
                assert asrc2.checkpoint == DurableCheckpoint(
                    stream_key="generic:orders", cursor={"seq": 4}, next_event_id=5, version=2
                )
            finally:
                if asql_drv2 is not None:
                    await asql_drv2.close()

            astore3, asql_drv3 = await _open_astore()
            try:
                asrc3 = _GenericAsyncPollingSource(source_rows, cfg, astore3, ChangeFeed(store=parquet_store))
                abatch3: list[ChangeEvent] = []
                async for evt in asrc3.stream():
                    abatch3.append(evt)
                    if len(abatch3) == 2:
                        asrc3.feed.flush_to_parquet(flushed_paths[2])
                        await asrc3.aclose()
                assert [e.payload["id"] for e in abatch3] == ["r5", "r6"]
                assert asrc3.checkpoint == DurableCheckpoint(
                    stream_key="generic:orders", cursor={"seq": 6}, next_event_id=7, version=3
                )
            finally:
                if asql_drv3 is not None:
                    await asql_drv3.close()

            with pytest.raises(CheckpointConflictError):
                await acrashed.poll_once()
        finally:
            if astale_sql_drv is not None:
                await astale_sql_drv.close()

    recovered = _read_parquet_rows(parquet_store, flushed_paths)
    assert [row["payload"]["id"] for row in recovered] == ["r1", "r2", "r3", "r4", "r5", "r6"]
    assert [int(row["event_id"]) for row in recovered] == [1, 2, 3, 4, 5, 6]
