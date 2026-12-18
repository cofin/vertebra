"""Unit tests for MySQL and MariaDB binary-log change-stream sources, checkpoints, and spill."""

from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import pytest

from vertebra._vertebra import OperationalError, ProgrammingError
from vertebra.db.adapters import mysql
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
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError


class _RecordingSyncMySQLStandIn:
    """Synchronous MySQL driver stand-in recording queries and serving queued responses or errors."""

    def __init__(self, responses: list[list[dict[str, Any]] | BaseException]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]] = []

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]:
        self.calls.append((sql, parameters))
        if not self._responses:
            return []
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class _RecordingAsyncMySQLStandIn:
    """Asynchronous MySQL driver stand-in recording queries and serving queued responses or errors."""

    def __init__(self, responses: list[list[dict[str, Any]] | BaseException]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]] = []

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]:
        self.calls.append((sql, parameters))
        if not self._responses:
            return []
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class _FakeSyncCursor:
    """Minimal sync cursor stand-in backing ``SyncMySQLDriver.open_change_stream``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self._responses = responses
        self.description: tuple[tuple[str, ...], ...] | None = None
        self.lastrowid: int | None = None
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, parameters: Any = ()) -> "_FakeSyncCursor":
        _ = (sql, parameters)
        if self._responses:
            self.description, self._rows = self._responses.pop(0)
        else:
            self.description, self._rows = None, []
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows = []
        return rows


class _FakeSyncClient:
    """Minimal sync client stand-in backing ``SyncMySQLDriver``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self.is_closed = False
        self.in_transaction = False
        self.connection_id = 42
        self._responses = list(responses)
        self.executed_sql: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _FakeSyncCursor:
        _ = lazy_begin
        outer = self

        class _CapturingCursor(_FakeSyncCursor):
            def execute(self, sql: str, parameters: Any = ()) -> "_CapturingCursor":
                outer.executed_sql.append(sql)
                super().execute(sql, parameters)
                return self

        return _CapturingCursor(self._responses)

    def statement_cache_len(self) -> int:
        return 0

    def close(self) -> None:
        self.is_closed = True


class _FakeAsyncCursor:
    """Minimal async cursor stand-in backing ``AsyncMySQLDriver.open_change_stream``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self._responses = responses
        self.description: tuple[tuple[str, ...], ...] | None = None
        self.lastrowid: int | None = None
        self._rows: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, parameters: Any = ()) -> "_FakeAsyncCursor":
        _ = (sql, parameters)
        if self._responses:
            self.description, self._rows = self._responses.pop(0)
        else:
            self.description, self._rows = None, []
        return self

    async def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows = []
        return rows


class _FakeAsyncClient:
    """Minimal async client stand-in backing ``AsyncMySQLDriver``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self.is_closed = False
        self.in_transaction = False
        self.connection_id = 43
        self._responses = list(responses)
        self.executed_sql: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _FakeAsyncCursor:
        _ = lazy_begin
        outer = self

        class _CapturingAsyncCursor(_FakeAsyncCursor):
            async def execute(self, sql: str, parameters: Any = ()) -> "_CapturingAsyncCursor":
                outer.executed_sql.append(sql)
                await super().execute(sql, parameters)
                return self

        return _CapturingAsyncCursor(self._responses)

    def statement_cache_len(self) -> int:
        return 0

    async def close(self) -> None:
        self.is_closed = True


def test_mysql_package_exports_and_protocol_conformance() -> None:
    """Verify lazy package exports and SyncChangeSource/AsyncChangeSource protocol satisfaction."""
    expected_exports = (
        "AsyncMySQLChangeStreamSource",
        "MemoryMySQLCheckpointStore",
        "MySQLChangeConfig",
        "MySQLCheckpoint",
        "MySQLCheckpointStore",
        "SyncMySQLChangeStreamSource",
    )
    for name in expected_exports:
        assert name in mysql.__all__
        assert getattr(mysql, name) is not None

    cfg = MySQLChangeConfig(log_file="mysql-bin.000001")
    store = MemoryMySQLCheckpointStore()
    assert isinstance(store, MySQLCheckpointStore)

    sync_src = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn([]), cfg, checkpoint_store=store)
    async_src = AsyncMySQLChangeStreamSource(_RecordingAsyncMySQLStandIn([]), cfg, checkpoint_store=store)
    assert isinstance(sync_src, SyncChangeSource)
    assert isinstance(async_src, AsyncChangeSource)


@pytest.mark.parametrize(
    "bad_log_file",
    [
        "",
        " ",
        ".",
        "..",
        "../mysql-bin.000001",
        "dir/mysql-bin.000001",
        "mysql-bin.000001'; DROP TABLE users;--",
        "mysql bin.000001",
        "mysql-bin.000001`",
    ],
)
def test_mysql_change_config_rejects_invalid_log_file(bad_log_file: str) -> None:
    """Reject malformed or injection-bearing binlog filenames on config and query builder."""
    with pytest.raises(ImproperConfigurationError):
        MySQLChangeConfig(log_file=bad_log_file)

    src = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn([]), MySQLChangeConfig())
    with pytest.raises(ImproperConfigurationError):
        src.build_binlog_events_query(bad_log_file, 4)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"start_position": 3},
        {"start_position": True},
        {"poll_interval_seconds": -0.1},
        {"poll_interval_seconds": float("nan")},
        {"batch_limit": 0},
        {"batch_limit": False},
        {"stream_key": "   "},
    ],
)
def test_mysql_change_config_validates_bounds(kwargs: dict[str, Any]) -> None:
    """Reject out-of-range offsets, intervals, batch limits, and empty stream keys."""
    with pytest.raises(ImproperConfigurationError):
        MySQLChangeConfig(**kwargs)


def test_memory_mysql_checkpoint_store_cas_and_monotonicity() -> None:
    """Enforce strict optimistic CAS versioning and monotonic (log_file, position) progress."""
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
                stream_key="mysql:other",
                log_file="mysql-bin.000002",
                position=4,
                next_event_id=4,
                version=4,
            ),
            expected=rotated,
        )

    with pytest.raises(ValueError, match="stream_key"):
        MySQLCheckpoint(stream_key="   ", log_file="mysql-bin.000001", position=4, next_event_id=1)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("use_fallback", [False, True])
async def test_mysql_change_stream_status_fallback_event_mapping_and_resume(
    mode: Literal["sync", "async"],
    use_fallback: bool,
) -> None:
    """Verify SHOW BINARY LOG STATUS / SHOW MASTER STATUS resolution, row mapping, and resume."""
    cp_store = MemoryMySQLCheckpointStore()
    cfg = MySQLChangeConfig(poll_interval_seconds=0.0, batch_limit=200, stream_key=f"mysql:{mode}:{use_fallback}")

    status_row = [{"File": "mysql-bin.000003", "Position": 4}]
    binlog_batch_1: list[dict[str, Any]] = [
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 4,
            "Event_type": "Format_desc",
            "Server_id": 1,
            "End_log_pos": 126,
            "Info": "Server ver: 8.4.0",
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
            "Info": "table_id: 99 (app.orders)",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 260,
            "Event_type": "Write_rows",
            "Server_id": 1,
            "End_log_pos": 330,
            "Info": "table_id: 99 flags: STMT_END_F",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 330,
            "Event_type": "Update_rows",
            "Server_id": 1,
            "End_log_pos": 410,
            "Info": "table_id: 99 flags: STMT_END_F",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 410,
            "Event_type": "Delete_rows",
            "Server_id": 1,
            "End_log_pos": 470,
            "Info": "table_id: 99 flags: STMT_END_F",
        },
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 470,
            "Event_type": "Xid",
            "Server_id": 1,
            "End_log_pos": 501,
            "Info": "COMMIT /* xid=7 */",
        },
    ]
    binlog_batch_2: list[dict[str, Any]] = [
        {
            "Log_name": "mysql-bin.000003",
            "Pos": 501,
            "Event_type": "Write_rows",
            "Server_id": 1,
            "End_log_pos": 580,
            "Info": "table_id: 99 flags: STMT_END_F",
        },
    ]

    responses: list[list[dict[str, Any]] | BaseException] = []
    if use_fallback:
        responses.append(ProgrammingError("You have an error in your SQL syntax near 'BINARY LOG STATUS'"))
        responses.append(status_row)
    else:
        responses.append(status_row)
    responses.extend([binlog_batch_1, [], binlog_batch_2])

    if mode == "sync":
        standin = _RecordingSyncMySQLStandIn(responses)
        src = SyncMySQLChangeStreamSource(standin, cfg, checkpoint_store=cp_store)
        events_1 = src.poll_once()
        idle_events = src.poll_once()
        resumed = SyncMySQLChangeStreamSource(standin, cfg, checkpoint_store=cp_store)
        events_2 = resumed.poll_once()
        acked = resumed.acknowledge()
        calls = standin.calls
        replayed = resumed.replay_since(5)
    else:
        standin_async = _RecordingAsyncMySQLStandIn(responses)
        async_src = AsyncMySQLChangeStreamSource(standin_async, cfg, checkpoint_store=cp_store)
        events_1 = await async_src.poll_once()
        idle_events = await async_src.poll_once()
        resumed_async = AsyncMySQLChangeStreamSource(standin_async, cfg, checkpoint_store=cp_store)
        events_2 = await resumed_async.poll_once()
        acked = await resumed_async.acknowledge()
        calls = standin_async.calls
        replayed = resumed_async.replay_since(5)

    assert [evt.operation for evt in events_1] == ["Query", "INSERT", "UPDATE", "DELETE", "Xid"]
    assert [evt.event_id for evt in events_1] == [1, 2, 3, 4, 5]
    assert idle_events == []
    assert len(events_2) == 1
    assert events_2[0].operation == "INSERT"
    assert events_2[0].event_id == 6
    assert replayed == events_2

    expected_cp = MySQLCheckpoint(
        stream_key=cfg.stream_key,
        log_file="mysql-bin.000003",
        position=580,
        next_event_id=7,
        version=2,
    )
    assert cp_store.load(cfg.stream_key) == expected_cp
    assert acked == expected_cp

    sql_calls = [sql for sql, _ in calls]
    if use_fallback:
        assert sql_calls == [
            "SHOW BINARY LOG STATUS",
            "SHOW MASTER STATUS",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000003' FROM 4 LIMIT 200",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000003' FROM 501 LIMIT 200",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000003' FROM 501 LIMIT 200",
        ]
    else:
        assert sql_calls == [
            "SHOW BINARY LOG STATUS",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000003' FROM 4 LIMIT 200",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000003' FROM 501 LIMIT 200",
            "SHOW BINLOG EVENTS IN 'mysql-bin.000003' FROM 501 LIMIT 200",
        ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_change_stream_binlog_rotation_and_invalid_rotate_rejection(
    mode: Literal["sync", "async"],
) -> None:
    """Switch subsequent polls to rotated file at pos=4 and reject invalid rotated filenames."""
    cp_store = MemoryMySQLCheckpointStore()
    cfg = MySQLChangeConfig(log_file="mysql-bin.000001", start_position=120, poll_interval_seconds=0.0)
    responses: list[list[dict[str, Any]] | BaseException] = [
        [
            {
                "Log_name": "mysql-bin.000001",
                "Pos": 120,
                "Event_type": "Write_rows",
                "Server_id": 1,
                "End_log_pos": 210,
                "Info": "row 1",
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
                "Info": "Server ver: 8.4.0",
            },
            {
                "Log_name": "mysql-bin.000002",
                "Pos": 126,
                "Event_type": "Delete_rows",
                "Server_id": 1,
                "End_log_pos": 195,
                "Info": "row 2",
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
            },
        ],
    ]

    if mode == "sync":
        standin = _RecordingSyncMySQLStandIn(responses)
        src = SyncMySQLChangeStreamSource(standin, cfg, checkpoint_store=cp_store)
        first = src.poll_once()
        second = src.poll_once()
        calls = standin.calls
        with pytest.raises(ImproperConfigurationError):
            src.poll_once()
    else:
        standin_async = _RecordingAsyncMySQLStandIn(responses)
        async_src = AsyncMySQLChangeStreamSource(standin_async, cfg, checkpoint_store=cp_store)
        first = await async_src.poll_once()
        second = await async_src.poll_once()
        calls = standin_async.calls
        with pytest.raises(ImproperConfigurationError):
            await async_src.poll_once()

    assert [evt.operation for evt in first] == ["INSERT"]
    assert [evt.operation for evt in second] == ["DELETE"]
    assert calls[0][0] == "SHOW BINLOG EVENTS IN 'mysql-bin.000001' FROM 120 LIMIT 500"
    assert calls[1][0] == "SHOW BINLOG EVENTS IN 'mysql-bin.000002' FROM 4 LIMIT 500"
    assert cp_store.load(cfg.stream_key) == MySQLCheckpoint(
        stream_key=cfg.stream_key,
        log_file="mysql-bin.000002",
        position=195,
        next_event_id=3,
        version=2,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("fallback_status", [False, True])
async def test_mysql_change_stream_raises_when_binary_logging_disabled(
    mode: Literal["sync", "async"],
    fallback_status: bool,
) -> None:
    """Raise OperationalError when SHOW BINARY LOG STATUS / SHOW MASTER STATUS returns empty rows."""
    cfg = MySQLChangeConfig(poll_interval_seconds=0.0)
    responses: list[list[dict[str, Any]] | BaseException] = (
        [ProgrammingError("syntax error"), []] if fallback_status else [[]]
    )

    if mode == "sync":
        src = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn(responses), cfg)
        with pytest.raises(OperationalError, match="binary logging is disabled or unavailable"):
            src.poll_once()
    else:
        async_src = AsyncMySQLChangeStreamSource(_RecordingAsyncMySQLStandIn(responses), cfg)
        with pytest.raises(OperationalError, match="binary logging is disabled or unavailable"):
            await async_src.poll_once()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_change_stream_object_store_spill_and_stream_close(
    mode: Literal["sync", "async"],
) -> None:
    """Verify oversized binlog payloads spill to ObjectStore and stream() halts cleanly on close/aclose."""
    store = SyncObjectStore("memory://")
    cfg = MySQLChangeConfig(
        log_file="mysql-bin.000009",
        start_position=4,
        poll_interval_seconds=0.0,
        cdc_config=CDCConfig(channel="mysql_cdc", spill_threshold_bytes=120, spill_prefix="cdc/mysql/test"),
    )
    large_info = "B" * 512
    responses: list[list[dict[str, Any]] | BaseException] = [
        [
            {
                "Log_name": "mysql-bin.000009",
                "Pos": 4,
                "Event_type": "Write_rows",
                "Server_id": 1,
                "End_log_pos": 600,
                "Info": large_info,
            },
        ],
    ]
    wire_ids: list[str] = []
    feed = ChangeFeed(cfg.cdc_config, store=store)
    feed.add_listener(lambda evt: wire_ids.append(str(evt.event_id)))

    collected: list[ChangeEvent] = []
    if mode == "sync":
        src = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn(responses), cfg, feed=feed)
        for event in src.stream():
            collected.append(event)
            src.close()
        with pytest.raises(OperationalError, match="closed"):
            src.poll_once()
    else:
        async_src = AsyncMySQLChangeStreamSource(_RecordingAsyncMySQLStandIn(responses), cfg, feed=feed)
        async for event in async_src.stream():
            collected.append(event)
            await async_src.aclose()
        with pytest.raises(OperationalError, match="closed"):
            await async_src.poll_once()

    assert len(collected) == 1
    assert collected[0].spilled is True
    assert collected[0].payload["info"] == large_info
    assert store.get("cdc/mysql/test/1.json").decode("utf-8")
    assert wire_ids == ["1"]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_driver_open_change_stream_and_acknowledge(
    mode: Literal["sync", "async"],
) -> None:
    """Verify SyncMySQLDriver.open_change_stream and AsyncMySQLDriver.open_change_stream wiring."""
    status_desc = (("File",), ("Position",))
    events_desc = (("Log_name",), ("Pos",), ("Event_type",), ("Server_id",), ("End_log_pos",), ("Info",))
    raw_responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]] = [
        (status_desc, [("mysql-bin.000010", 4)]),
        (events_desc, [("mysql-bin.000010", 4, "Write_rows", 1, 140, "row insert")]),
    ]
    store = SyncObjectStore("memory://")
    cp_store = MemoryMySQLCheckpointStore()
    cfg = MySQLChangeConfig(
        poll_interval_seconds=0.0,
        stream_key=f"driver:{mode}",
        cdc_config=CDCConfig(channel="driver_cdc", spill_threshold_bytes=64, spill_prefix="cdc/mysql/driver"),
    )

    if mode == "sync":
        client = _FakeSyncClient(raw_responses)
        driver = SyncMySQLDriver(client=cast("Any", client))
        with driver.open_change_stream(cfg, cp_store, store=store) as stream_src:
            events = stream_src.poll_once()
            acked = stream_src.acknowledge(events[0])
        executed_sql = client.executed_sql
    else:
        async_client = _FakeAsyncClient(raw_responses)
        async_driver = AsyncMySQLDriver(client=cast("Any", async_client))
        async with async_driver.open_change_stream(cfg, cp_store, store=store) as async_stream_src:
            events = await async_stream_src.poll_once()
            acked = await async_stream_src.acknowledge(events[0])
        executed_sql = async_client.executed_sql

    assert len(events) == 1
    assert events[0].operation == "INSERT"
    assert events[0].spilled is True
    assert acked == MySQLCheckpoint(
        stream_key=cfg.stream_key,
        log_file="mysql-bin.000010",
        position=140,
        next_event_id=2,
        version=1,
    )
    assert executed_sql == [
        "SHOW BINARY LOG STATUS",
        "SHOW BINLOG EVENTS IN 'mysql-bin.000010' FROM 4 LIMIT 500",
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_acknowledge_earlier_event_in_multievent_and_rotated_batches(
    mode: Literal["sync", "async"],
) -> None:
    """Acknowledging an earlier ChangeEvent never crashes or rewinds across binlog rotation."""
    cfg = MySQLChangeConfig(log_file="mysql-bin.000001", start_position=4, stream_key=f"mysql:ack:{mode}")
    cp_store = MemoryMySQLCheckpointStore()
    responses: list[list[dict[str, Any]] | BaseException] = [
        [
            {
                "Log_name": "mysql-bin.000001",
                "Pos": 4,
                "Event_type": "Write_rows",
                "Server_id": 1,
                "End_log_pos": 100,
                "Info": "row 1",
            },
            {
                "Log_name": "mysql-bin.000001",
                "Pos": 100,
                "Event_type": "Update_rows",
                "Server_id": 1,
                "End_log_pos": 200,
                "Info": "row 2",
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
    if mode == "sync":
        src = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn(responses), cfg, checkpoint_store=cp_store)
        events = src.poll_once()
        cp_after_poll = src.checkpoint
        assert cp_after_poll is not None
        assert cp_after_poll.log_file == "mysql-bin.000002"
        assert cp_after_poll.position == 4
        assert src.acknowledge(events[0]) == cp_after_poll
        assert src.acknowledge(events[1]) == cp_after_poll
        advanced = src.acknowledge(100, position=150)
        assert advanced.position == 150
    else:
        asrc = AsyncMySQLChangeStreamSource(_RecordingAsyncMySQLStandIn(responses), cfg, checkpoint_store=cp_store)
        events = await asrc.poll_once()
        cp_after_poll = asrc.checkpoint
        assert cp_after_poll is not None
        assert cp_after_poll.log_file == "mysql-bin.000002"
        assert cp_after_poll.position == 4
        assert await asrc.acknowledge(events[0]) == cp_after_poll
        assert await asrc.acknowledge(events[1]) == cp_after_poll
        advanced = await asrc.acknowledge(100, position=150)
        assert advanced.position == 150


def test_mysql_mariadb_v1_row_events_captured_under_default_config() -> None:
    """MariaDB Write_rows_v1, Update_rows_v1, and Delete_rows_v1 events are captured under default config."""
    cfg = MySQLChangeConfig(log_file="mariadb-bin.000001", start_position=4)
    responses: list[list[dict[str, Any]] | BaseException] = [
        [
            {
                "Log_name": "mariadb-bin.000001",
                "Pos": 4,
                "Event_type": "Write_rows_v1",
                "Server_id": 1,
                "End_log_pos": 80,
                "Info": "insert",
            },
            {
                "Log_name": "mariadb-bin.000001",
                "Pos": 80,
                "Event_type": "Update_rows_v1",
                "Server_id": 1,
                "End_log_pos": 160,
                "Info": "update",
            },
            {
                "Log_name": "mariadb-bin.000001",
                "Pos": 160,
                "Event_type": "Delete_rows_v1",
                "Server_id": 1,
                "End_log_pos": 240,
                "Info": "delete",
            },
        ]
    ]
    src = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn(responses), cfg)
    events = src.poll_once()
    assert [evt.operation for evt in events] == ["INSERT", "UPDATE", "DELETE"]


def test_mysql_cas_conflict_and_midbatch_error_leave_cursor_and_feed_clean() -> None:
    """CAS conflict must not advance cursor, and mid-batch validation errors publish zero events."""
    cfg = MySQLChangeConfig(log_file="mysql-bin.000001", start_position=4, stream_key="mysql:cas-test")
    cp_store = MemoryMySQLCheckpointStore()
    cp_store.save(
        MySQLCheckpoint(stream_key=cfg.stream_key, log_file="mysql-bin.000001", position=100, next_event_id=1),
        expected=None,
    )
    standin = _RecordingSyncMySQLStandIn(
        [
            [
                {
                    "Log_name": "mysql-bin.000001",
                    "Pos": 100,
                    "Event_type": "Write_rows",
                    "Server_id": 1,
                    "End_log_pos": 200,
                    "Info": "row",
                }
            ],
            [],
        ]
    )
    src = SyncMySQLChangeStreamSource(standin, cfg, checkpoint_store=cp_store)
    src._ensure_initialized()
    cp_store.save(
        MySQLCheckpoint(
            stream_key=cfg.stream_key,
            log_file="mysql-bin.000001",
            position=150,
            next_event_id=2,
            version=2,
        ),
        expected=src.checkpoint,
    )
    with pytest.raises(MySQLCheckpointConflictError):
        src.poll_once()
    assert src._cursor_log_file == "mysql-bin.000001"
    assert src._cursor_position == 100

    bad_standin = _RecordingSyncMySQLStandIn(
        [
            [
                {
                    "Log_name": "mysql-bin.000001",
                    "Pos": 4,
                    "Event_type": "Write_rows",
                    "Server_id": 1,
                    "End_log_pos": 100,
                    "Info": "valid row",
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
    )
    bad_src = SyncMySQLChangeStreamSource(
        bad_standin,
        MySQLChangeConfig(log_file="mysql-bin.000001", start_position=4),
    )
    with pytest.raises(ImproperConfigurationError):
        bad_src.poll_once()
    assert bad_src.replay_since(0) == []
    assert bad_src.checkpoint is None


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_stream_crash_before_ack_preserves_at_least_once_checkpoint(
    mode: Literal["sync", "async"],
) -> None:
    """Consumer exception during stream() must not commit the unconsumed binlog checkpoint."""
    cfg = MySQLChangeConfig(
        log_file="mysql-bin.000001",
        start_position=4,
        poll_interval_seconds=0.0,
        stream_key=f"mysql:crash:{mode}",
    )
    cp_store = MemoryMySQLCheckpointStore()
    row = {
        "Log_name": "mysql-bin.000001",
        "Pos": 4,
        "Event_type": "Write_rows",
        "Server_id": 1,
        "End_log_pos": 150,
        "Info": "row 1",
    }

    if mode == "sync":
        src = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn([[row]]), cfg, checkpoint_store=cp_store)
        with pytest.raises(RuntimeError, match="consumer boom"):
            for _event in src.stream():
                raise RuntimeError("consumer boom")
        assert cp_store.load(cfg.stream_key) is None
        resumed = SyncMySQLChangeStreamSource(_RecordingSyncMySQLStandIn([[row]]), cfg, checkpoint_store=cp_store)
        replayed = resumed.poll_once()
        assert len(replayed) == 1
        saved = cp_store.load(cfg.stream_key)
        assert saved is not None
        assert saved.position == 150
    else:
        asrc = AsyncMySQLChangeStreamSource(_RecordingAsyncMySQLStandIn([[row]]), cfg, checkpoint_store=cp_store)
        with pytest.raises(RuntimeError, match="consumer boom"):
            async for _event in asrc.stream():
                raise RuntimeError("consumer boom")
        assert cp_store.load(cfg.stream_key) is None
        aresumed = AsyncMySQLChangeStreamSource(_RecordingAsyncMySQLStandIn([[row]]), cfg, checkpoint_store=cp_store)
        replayed = await aresumed.poll_once()
        assert len(replayed) == 1
        saved = cp_store.load(cfg.stream_key)
        assert saved is not None
        assert saved.position == 150
