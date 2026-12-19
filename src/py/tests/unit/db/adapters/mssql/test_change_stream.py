"""Unit tests for MSSQL Change Tracking stream sources, checkpoints, and ChangeFeed spill."""

from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import pytest

from vertebra._vertebra import OperationalError
from vertebra.db.adapters import mssql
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
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError


class _RecordingSyncMSSQLStandIn:
    """Synchronous MSSQL driver stand-in recording queries and serving queued Change Tracking rows."""

    def __init__(self, responses: list[list[dict[str, Any]]]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]] = []

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]:
        self.calls.append((sql, parameters))
        return self._responses.pop(0) if self._responses else []

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any | None:
        self.calls.append((sql, parameters))
        rows = self._responses.pop(0) if self._responses else []
        return rows[0] if rows else None


class _RecordingAsyncMSSQLStandIn:
    """Asynchronous MSSQL driver stand-in recording queries and serving queued Change Tracking rows."""

    def __init__(self, responses: list[list[dict[str, Any]]]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, Sequence[Any] | Mapping[str, Any] | None]] = []

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]:
        self.calls.append((sql, parameters))
        return self._responses.pop(0) if self._responses else []

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any | None:
        self.calls.append((sql, parameters))
        rows = self._responses.pop(0) if self._responses else []
        return rows[0] if rows else None


class _FakeSyncCursor:
    """Minimal sync cursor stand-in backing ``SyncMSSQLDriver``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self._responses = responses
        self.description: tuple[tuple[str, ...], ...] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0

    def execute(self, sql: str, parameters: Any = ()) -> "_FakeSyncCursor":
        _ = (sql, parameters)
        if self._responses:
            self.description, self._rows = self._responses.pop(0)
        else:
            self.description, self._rows = None, []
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


class _FakeSyncClient:
    """Minimal sync client stand-in for ``SyncMSSQLDriver.open_change_stream``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self.closed = False
        self.in_transaction = False
        self.routing_destination = None
        self._responses = list(responses)

    def cursor(self, *, lazy_begin: bool = False) -> _FakeSyncCursor:
        _ = lazy_begin
        return _FakeSyncCursor(self._responses)


class _FakeAsyncCursor:
    """Minimal async cursor stand-in backing ``AsyncMSSQLDriver``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self._responses = responses
        self.description: tuple[tuple[str, ...], ...] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0

    async def execute(self, sql: str, parameters: Any = ()) -> "_FakeAsyncCursor":
        _ = (sql, parameters)
        if self._responses:
            self.description, self._rows = self._responses.pop(0)
        else:
            self.description, self._rows = None, []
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


class _FakeAsyncClient:
    """Minimal async client stand-in for ``AsyncMSSQLDriver.open_change_stream``."""

    def __init__(self, responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]]) -> None:
        self.closed = False
        self.in_transaction = False
        self.routing_destination = None
        self._responses = list(responses)

    def cursor(self, *, lazy_begin: bool = False) -> _FakeAsyncCursor:
        _ = lazy_begin
        return _FakeAsyncCursor(self._responses)


def test_mssql_change_stream_exports_and_protocol_conformance() -> None:
    """Verify lazy exports on ``vertebra.db.adapters.mssql`` and ChangeSource protocols."""
    assert mssql.MSSQLChangeConfig is MSSQLChangeConfig
    assert mssql.MSSQLCheckpoint is MSSQLCheckpoint
    assert mssql.MSSQLCheckpointStore is MSSQLCheckpointStore
    assert mssql.MemoryMSSQLCheckpointStore is MemoryMSSQLCheckpointStore
    assert mssql.SyncMSSQLChangeStreamSource is SyncMSSQLChangeStreamSource
    assert mssql.AsyncMSSQLChangeStreamSource is AsyncMSSQLChangeStreamSource

    cfg = MSSQLChangeConfig(table="orders", schema="sales", start_version=4, max_rows_per_poll=250)
    store = MemoryMSSQLCheckpointStore()
    assert isinstance(store, MSSQLCheckpointStore)

    sync_src = SyncMSSQLChangeStreamSource(_RecordingSyncMSSQLStandIn([]), cfg, checkpoint_store=store)
    async_src = AsyncMSSQLChangeStreamSource(_RecordingAsyncMSSQLStandIn([]), cfg, checkpoint_store=store)
    assert isinstance(sync_src, SyncChangeSource)
    assert isinstance(async_src, AsyncChangeSource)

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


@pytest.mark.parametrize(
    ("kwargs", "exc_type"),
    [
        ({"table": ""}, ValueError),
        ({"table": "dbo.orders"}, ValueError),
        ({"table": "orders; DROP TABLE orders"}, ValueError),
        ({"table": "orders", "schema": "sales.east"}, ValueError),
        ({"table": "orders", "schema": "dbo]--"}, ValueError),
        ({"table": "orders", "start_version": -1}, ImproperConfigurationError),
        ({"table": "orders", "poll_interval_seconds": -0.01}, ImproperConfigurationError),
        ({"table": "orders", "max_rows_per_poll": 0}, ImproperConfigurationError),
    ],
)
def test_mssql_change_config_rejects_invalid_identifiers_and_bounds(
    kwargs: dict[str, Any],
    exc_type: type[Exception],
) -> None:
    """Reject dotted or unsafe SQL identifiers and out-of-range numeric bounds."""
    with pytest.raises(exc_type):
        MSSQLChangeConfig(**kwargs)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_change_stream_poll_operations_and_checkpoint_resume(
    mode: Literal["sync", "async"],
) -> None:
    """Verify I/U/D operation mapping, @P1/@P2 queries, and monotonic checkpoint resume."""
    batch_1 = [
        {"SYS_CHANGE_VERSION": 11, "SYS_CHANGE_OPERATION": "I", "order_id": 101},
        {"SYS_CHANGE_VERSION": 12, "SYS_CHANGE_OPERATION": "U", "order_id": 102},
        {"SYS_CHANGE_VERSION": 13, "SYS_CHANGE_OPERATION": "D", "order_id": 103},
    ]
    batch_2 = [
        {"SYS_CHANGE_VERSION": 15, "SYS_CHANGE_OPERATION": "U", "order_id": 104},
    ]
    responses: list[list[dict[str, Any]]] = [
        [{"current_version": 13}],
        [{"min_valid_version": 0}],
        batch_1,
        [{"current_version": 13}],
        [{"current_version": 15}],
        [{"min_valid_version": 10}],
        batch_2,
    ]
    cfg = MSSQLChangeConfig(table="orders", schema="dbo", start_version=10, poll_interval_seconds=0.0)
    cp_store = MemoryMSSQLCheckpointStore()

    if mode == "sync":
        standin = _RecordingSyncMSSQLStandIn(responses)
        source = SyncMSSQLChangeStreamSource(standin, cfg, checkpoint_store=cp_store)
        events_1 = source.poll_once()
        no_change_events = source.poll_once()
        assert [evt.operation for evt in events_1] == ["INSERT", "UPDATE", "DELETE"]
        assert [evt.event_id for evt in events_1] == [1, 2, 3]
        assert [evt.payload["sync_version"] for evt in events_1] == [11, 12, 13]
        assert no_change_events == []
        assert cp_store.load("dbo.orders") == MSSQLCheckpoint(
            table_key="dbo.orders", sync_version=13, next_event_id=4, version=1
        )
        resumed = SyncMSSQLChangeStreamSource(standin, cfg, checkpoint_store=cp_store)
        events_2 = resumed.poll_once()
        calls = standin.calls
        assert resumed.replay_since(3) == events_2
    else:
        standin_async = _RecordingAsyncMSSQLStandIn(responses)
        source_async = AsyncMSSQLChangeStreamSource(standin_async, cfg, checkpoint_store=cp_store)
        events_1 = await source_async.poll_once()
        no_change_events = await source_async.poll_once()
        assert [evt.operation for evt in events_1] == ["INSERT", "UPDATE", "DELETE"]
        assert [evt.event_id for evt in events_1] == [1, 2, 3]
        assert [evt.payload["sync_version"] for evt in events_1] == [11, 12, 13]
        assert no_change_events == []
        assert cp_store.load("dbo.orders") == MSSQLCheckpoint(
            table_key="dbo.orders", sync_version=13, next_event_id=4, version=1
        )
        resumed_async = AsyncMSSQLChangeStreamSource(standin_async, cfg, checkpoint_store=cp_store)
        events_2 = await resumed_async.poll_once()
        calls = standin_async.calls
        assert resumed_async.replay_since(3) == events_2

    assert len(events_2) == 1
    assert events_2[0].operation == "UPDATE"
    assert events_2[0].event_id == 4
    assert cp_store.load("dbo.orders") == MSSQLCheckpoint(
        table_key="dbo.orders",
        sync_version=15,
        next_event_id=5,
        version=2,
    )
    assert calls[2][1] == (10, 13)
    assert calls[6][1] == (13, 15)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_change_stream_raises_when_change_tracking_disabled(
    mode: Literal["sync", "async"],
) -> None:
    """Fail closed with OperationalError when CHANGE_TRACKING_CURRENT_VERSION() returns None."""
    cfg = MSSQLChangeConfig(table="orders", poll_interval_seconds=0.0)
    responses: list[list[dict[str, Any]]] = [[{"current_version": None}]]

    if mode == "sync":
        src = SyncMSSQLChangeStreamSource(_RecordingSyncMSSQLStandIn(responses), cfg)
        with pytest.raises(OperationalError, match="Change Tracking is not enabled"):
            src.poll_once()
    else:
        async_src = AsyncMSSQLChangeStreamSource(_RecordingAsyncMSSQLStandIn(responses), cfg)
        with pytest.raises(OperationalError, match="Change Tracking is not enabled"):
            await async_src.poll_once()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_change_stream_object_store_spill_and_stream_close(
    mode: Literal["sync", "async"],
) -> None:
    """Verify oversized payloads spill to ObjectStore and stream() stops cleanly on close/aclose."""
    store = SyncObjectStore("memory://")
    cfg = MSSQLChangeConfig(
        table="audit_log",
        schema="dbo",
        poll_interval_seconds=0.0,
        cdc_config=CDCConfig(channel="mssql_audit", spill_threshold_bytes=120, spill_prefix="cdc/mssql/test"),
    )
    large_note = "X" * 512
    responses: list[list[dict[str, Any]]] = [
        [{"current_version": 2}],
        [{"min_valid_version": 0}],
        [{"SYS_CHANGE_VERSION": 2, "SYS_CHANGE_OPERATION": "I", "id": 1, "note": large_note}],
    ]

    wire_payloads: list[str] = []
    feed = ChangeFeed(cfg.cdc_config, store=store)
    feed.add_listener(lambda evt: wire_payloads.append(str(evt.event_id)))

    collected: list[ChangeEvent] = []
    if mode == "sync":
        src = SyncMSSQLChangeStreamSource(_RecordingSyncMSSQLStandIn(responses), cfg, feed=feed)
        for event in src.stream():
            collected.append(event)
            src.close()
        with pytest.raises(OperationalError, match="closed"):
            src.poll_once()
    else:
        async_src = AsyncMSSQLChangeStreamSource(_RecordingAsyncMSSQLStandIn(responses), cfg, feed=feed)
        async for event in async_src.stream():
            collected.append(event)
            await async_src.aclose()
        with pytest.raises(OperationalError, match="closed"):
            await async_src.poll_once()

    assert len(collected) == 1
    assert collected[0].spilled is True
    assert collected[0].payload["row"]["note"] == large_note
    assert store.get("cdc/mssql/test/1.json").decode("utf-8")
    assert wire_payloads == ["1"]


def test_mssql_checkpoint_store_enforces_optimistic_cas() -> None:
    """Verify MemoryMSSQLCheckpointStore rejects duplicate initial saves, stale versions, and regressions."""
    store = MemoryMSSQLCheckpointStore()
    cp1 = MSSQLCheckpoint(table_key="dbo.orders", sync_version=10, next_event_id=2, version=1)
    assert store.save(cp1, expected=None) == cp1

    with pytest.raises(MSSQLCheckpointConflictError, match="already exists"):
        store.save(cp1, expected=None)

    cp2 = cp1.advance(sync_version=15, next_event_id=5)
    assert store.save(cp2, expected=cp1) == cp2

    with pytest.raises(MSSQLCheckpointConflictError, match="Stale checkpoint"):
        store.save(cp2.advance(sync_version=16, next_event_id=6), expected=cp1)

    with pytest.raises(MSSQLCheckpointConflictError, match="sync_version cannot regress"):
        store.save(
            MSSQLCheckpoint(table_key="dbo.orders", sync_version=12, next_event_id=6, version=3),
            expected=cp2,
        )

    with pytest.raises(MSSQLCheckpointConflictError, match="table_key does not match"):
        store.save(
            MSSQLCheckpoint(table_key="dbo.other", sync_version=20, next_event_id=6, version=3),
            expected=cp2,
        )

    with pytest.raises(ValueError, match="table_key"):
        MSSQLCheckpoint(table_key="   ", sync_version=1, next_event_id=1)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_driver_open_change_stream_integration(mode: Literal["sync", "async"]) -> None:
    """Verify ``SyncMSSQLDriver.open_change_stream`` and ``AsyncMSSQLDriver.open_change_stream``."""
    responses: list[tuple[tuple[tuple[str, ...], ...], list[tuple[Any, ...]]]] = [
        ((("current_version",),), [(5,)]),
        ((("min_valid_version",),), [(0,)]),
        (
            (("SYS_CHANGE_VERSION",), ("SYS_CHANGE_OPERATION",), ("id",)),
            [(5, "I", 42)],
        ),
    ]
    cfg = MSSQLChangeConfig(table="items", schema="dbo", start_version=1, poll_interval_seconds=0.0)
    if mode == "sync":
        driver = SyncMSSQLDriver(client=cast("Any", _FakeSyncClient(responses)))
        stream_src = driver.open_change_stream(cfg)
        events = stream_src.poll_once()
        stream_src.close()
    else:
        async_driver = AsyncMSSQLDriver(client=cast("Any", _FakeAsyncClient(responses)))
        async_stream_src = async_driver.open_change_stream(cfg)
        events = await async_stream_src.poll_once()
        await async_stream_src.aclose()

    assert len(events) == 1
    assert events[0].operation == "INSERT"
    assert events[0].payload["row"] == {"SYS_CHANGE_VERSION": 5, "SYS_CHANGE_OPERATION": "I", "id": 42}


def test_mssql_change_stream_caps_checkpoint_at_max_row_version_when_batch_full() -> None:
    """When ``max_rows_per_poll`` truncates a batch with WITH TIES, advance checkpoint to max row version read."""
    cfg = MSSQLChangeConfig(table="orders", schema="dbo", start_version=0, max_rows_per_poll=2)
    cp_store = MemoryMSSQLCheckpointStore()
    responses: list[list[dict[str, Any]]] = [
        [{"current_version": 100}],
        [{"min_valid_version": 0}],
        [
            {"SYS_CHANGE_VERSION": 10, "SYS_CHANGE_OPERATION": "I", "id": 1},
            {"SYS_CHANGE_VERSION": 25, "SYS_CHANGE_OPERATION": "U", "id": 2},
            {"SYS_CHANGE_VERSION": 25, "SYS_CHANGE_OPERATION": "U", "id": 3},
        ],
    ]
    src = SyncMSSQLChangeStreamSource(_RecordingSyncMSSQLStandIn(responses), cfg, checkpoint_store=cp_store)
    events = src.poll_once()
    assert len(events) == 3
    cp = cp_store.load("dbo.orders")
    assert cp == MSSQLCheckpoint(table_key="dbo.orders", sync_version=25, next_event_id=4, version=1)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("min_valid_row", "match"),
    [
        ([{"min_valid_version": 12}], "retention gap"),
        ([{"min_valid_version": None}], "not enabled on table"),
    ],
)
async def test_mssql_change_stream_fails_closed_on_retention_gap(
    mode: Literal["sync", "async"],
    min_valid_row: list[dict[str, Any]],
    match: str,
) -> None:
    """Raise OperationalError when CHANGE_TRACKING_MIN_VALID_VERSION exceeds last_version or is NULL."""
    cfg = MSSQLChangeConfig(table="orders", schema="dbo", start_version=10, poll_interval_seconds=0.0)
    responses: list[list[dict[str, Any]]] = [
        [{"current_version": 20}],
        min_valid_row,
    ]
    if mode == "sync":
        src = SyncMSSQLChangeStreamSource(_RecordingSyncMSSQLStandIn(responses), cfg)
        with pytest.raises(OperationalError, match=match):
            src.poll_once()
    else:
        async_src = AsyncMSSQLChangeStreamSource(_RecordingAsyncMSSQLStandIn(responses), cfg)
        with pytest.raises(OperationalError, match=match):
            await async_src.poll_once()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_stream_crash_before_ack_preserves_at_least_once_checkpoint(
    mode: Literal["sync", "async"],
) -> None:
    """Consumer exception during stream() must not commit the unconsumed batch checkpoint."""
    cfg = MSSQLChangeConfig(table="orders", schema="dbo", start_version=10, poll_interval_seconds=0.0)
    cp_store = MemoryMSSQLCheckpointStore()
    batch = [{"SYS_CHANGE_VERSION": 12, "SYS_CHANGE_OPERATION": "I", "order_id": 101}]

    def _responses() -> list[list[dict[str, Any]]]:
        return [[{"current_version": 12}], [{"min_valid_version": 0}], list(batch)]

    if mode == "sync":
        src = SyncMSSQLChangeStreamSource(_RecordingSyncMSSQLStandIn(_responses()), cfg, checkpoint_store=cp_store)
        with pytest.raises(RuntimeError, match="consumer boom"):
            for _event in src.stream():
                raise RuntimeError("consumer boom")
        assert cp_store.load("dbo.orders") is None
        resumed = SyncMSSQLChangeStreamSource(_RecordingSyncMSSQLStandIn(_responses()), cfg, checkpoint_store=cp_store)
        replayed = resumed.poll_once()
        assert len(replayed) == 1
        saved = cp_store.load("dbo.orders")
        assert saved is not None
        assert saved.sync_version == 12
    else:
        asrc = AsyncMSSQLChangeStreamSource(_RecordingAsyncMSSQLStandIn(_responses()), cfg, checkpoint_store=cp_store)
        with pytest.raises(RuntimeError, match="consumer boom"):
            async for _event in asrc.stream():
                raise RuntimeError("consumer boom")
        assert cp_store.load("dbo.orders") is None
        aresumed = AsyncMSSQLChangeStreamSource(
            _RecordingAsyncMSSQLStandIn(_responses()), cfg, checkpoint_store=cp_store
        )
        replayed = await aresumed.poll_once()
        assert len(replayed) == 1
        saved = cp_store.load("dbo.orders")
        assert saved is not None
        assert saved.sync_version == 12
