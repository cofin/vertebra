"""Unit tests for Oracle Flashback change stream sources, SCN checkpoints, and ChangeFeed spill."""

from collections.abc import Mapping, Sequence
from typing import Any

import msgspec
import pytest

from tests.unit.db.adapters.oracle._doubles import _StubAsyncOracleClient, _StubSyncOracleClient
from vertebra.db.adapters import oracle
from vertebra.db.adapters.oracle import (
    AsyncOracleChangeStreamSource,
    AsyncOracleDriver,
    MemoryOracleCheckpointStore,
    OracleChangeConfig,
    OracleCheckpoint,
    OracleCheckpointStore,
    SyncOracleChangeStreamSource,
    SyncOracleDriver,
)
from vertebra.db.adapters.oracle.change_stream import OracleCheckpointConflictError
from vertebra.db.cdc import CDCConfig, ChangeFeed
from vertebra.db.driver import InterfaceError, OperationalError
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json


class _SyncFlashbackDriverStandIn:
    """Synchronous driver stand-in scripting CURRENT_SCN and Flashback VERSIONS queries."""

    def __init__(self, responses: Sequence[list[dict[str, Any]]]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, Mapping[str, Any] | None]] = []

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(parameters) if isinstance(parameters, Mapping) else None))
        if not self._responses:
            return []
        return self._responses.pop(0)


class _AsyncFlashbackDriverStandIn:
    """Asynchronous driver stand-in scripting CURRENT_SCN and Flashback VERSIONS queries."""

    def __init__(self, responses: Sequence[list[dict[str, Any]]]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, Mapping[str, Any] | None]] = []

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(parameters) if isinstance(parameters, Mapping) else None))
        if not self._responses:
            return []
        return self._responses.pop(0)


def test_oracle_change_stream_exports_and_protocols() -> None:
    """Verify lazy package exports, driver factory methods, and capability protocols."""
    for name in (
        "AsyncOracleChangeStreamSource",
        "MemoryOracleCheckpointStore",
        "OracleChangeConfig",
        "OracleCheckpoint",
        "OracleCheckpointStore",
        "SyncOracleChangeStreamSource",
    ):
        assert name in oracle.__all__
        assert getattr(oracle, name) is not None

    cfg = OracleChangeConfig(table="ORDERS", schema="APP")
    store = MemoryOracleCheckpointStore()
    assert isinstance(store, OracleCheckpointStore)

    sync_driver = SyncOracleDriver(client=_StubSyncOracleClient())
    async_driver = AsyncOracleDriver(client=_StubAsyncOracleClient())
    custom_feed = ChangeFeed(CDCConfig(channel="custom_oracle"))
    try:
        sync_src = sync_driver.open_change_stream(cfg, store)
        async_src = async_driver.open_change_stream(cfg, store, feed=custom_feed)
        assert isinstance(sync_src, SyncOracleChangeStreamSource)
        assert isinstance(sync_src, SyncChangeSource)
        assert isinstance(async_src, AsyncOracleChangeStreamSource)
        assert isinstance(async_src, AsyncChangeSource)
        assert sync_src.checkpoint_store is store
        assert async_src.checkpoint_store is store
        assert async_src.feed is custom_feed
    finally:
        sync_driver.close()


@pytest.mark.parametrize(
    ("kwargs", "exc_type"),
    [
        ({"table": "APP.ORDERS"}, ValueError),
        ({"table": "ORDERS; DROP TABLE X"}, ValueError),
        ({"table": "ORDERS", "schema": "APP.SUB"}, ValueError),
        ({"table": "ORDERS", "schema": 'APP"BAD'}, ValueError),
        ({"table": "ORDERS", "start_scn": -1}, ImproperConfigurationError),
        ({"table": "ORDERS", "start_scn": True}, ImproperConfigurationError),
        ({"table": "ORDERS", "poll_interval_seconds": -0.1}, ImproperConfigurationError),
        ({"table": "ORDERS", "poll_interval_seconds": float("nan")}, ImproperConfigurationError),
        ({"table": "ORDERS", "poll_interval_seconds": float("inf")}, ImproperConfigurationError),
        ({"table": "ORDERS", "poll_interval_seconds": False}, ImproperConfigurationError),
        ({"table": "ORDERS", "max_rows_per_poll": 0}, ImproperConfigurationError),
        ({"table": "ORDERS", "max_rows_per_poll": True}, ImproperConfigurationError),
    ],
)
def test_oracle_change_config_rejects_invalid_inputs(
    kwargs: dict[str, Any],
    exc_type: type[Exception],
) -> None:
    """Verify OracleChangeConfig rejects unsafe identifiers and invalid bounds."""
    with pytest.raises(exc_type):
        OracleChangeConfig(**kwargs)


@pytest.mark.parametrize(
    ("schema", "expected_from"),
    [
        ("APP", 'FROM "APP"."ORDERS" VERSIONS BETWEEN SCN :start_scn AND :end_scn t'),
        (None, 'FROM "ORDERS" VERSIONS BETWEEN SCN :start_scn AND :end_scn t'),
    ],
)
def test_oracle_change_stream_sql_builders_and_identifier_guard(
    schema: str | None,
    expected_from: str,
) -> None:
    """Verify CURRENT_SCN and VERSIONS BETWEEN SCN SQL generation and pre-SQL identifier checks."""
    driver = _SyncFlashbackDriverStandIn([])
    source = SyncOracleChangeStreamSource(driver, OracleChangeConfig(table="ORDERS", schema=schema))
    assert source.build_current_scn_query() == "SELECT CURRENT_SCN AS current_scn FROM V$DATABASE"

    versions_sql = source.build_versions_query()
    assert expected_from in versions_sql
    assert (
        "SELECT t.*, VERSIONS_STARTSCN, VERSIONS_ENDSCN, VERSIONS_OPERATION, RAWTOHEX(VERSIONS_XID) AS VERSIONS_XID"
        in versions_sql
    )
    assert "WHERE VERSIONS_OPERATION IS NOT NULL" in versions_sql
    assert "AND VERSIONS_STARTSCN IS NOT NULL" in versions_sql
    assert "AND VERSIONS_STARTSCN >= :start_scn" in versions_sql
    assert "ORDER BY VERSIONS_STARTSCN ASC" in versions_sql
    assert "FETCH FIRST :max_rows ROWS WITH TIES" in versions_sql

    msgspec.structs.force_setattr(source.config, "table", "ORDERS;DROP")
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        source.build_versions_query()


@pytest.mark.parametrize(
    ("op_code", "expected_op", "lowercase_cols"),
    [
        ("I", "INSERT", False),
        ("U", "UPDATE", False),
        ("D", "DELETE", True),
    ],
)
def test_sync_oracle_change_stream_baseline_mapping_and_resume(
    op_code: str,
    expected_op: str,
    lowercase_cols: bool,
) -> None:
    """Verify first-poll SCN baseline, I/U/D mapping, checkpoint advance, and resume."""
    row = (
        {
            "order_id": 42,
            "status": "PAID",
            "versions_startscn": 102,
            "versions_endscn": 103,
            "versions_operation": op_code,
            "versions_xid": "0A001200",
        }
        if lowercase_cols
        else {
            "ORDER_ID": 42,
            "STATUS": "PAID",
            "VERSIONS_STARTSCN": 102,
            "VERSIONS_ENDSCN": 103,
            "VERSIONS_OPERATION": op_code,
            "VERSIONS_XID": "0A001200",
        }
    )
    driver = _SyncFlashbackDriverStandIn(
        [
            [{"current_scn": 100}],
            [{"current_scn": 100}],
            [{"current_scn": 105}],
            [row],
            [{"current_scn": 110}],
            [],
        ]
    )
    store = MemoryOracleCheckpointStore()
    cfg = OracleChangeConfig(table="ORDERS", schema="APP", poll_interval_seconds=0.0, max_rows_per_poll=250)
    source = SyncOracleChangeStreamSource(driver, cfg, store)

    assert source.poll_once() == []
    assert source.checkpoint is not None
    assert source.checkpoint.scn == 100
    assert source.checkpoint.version == 1
    assert len(driver.calls) == 1

    assert source.poll_once() == []
    assert len(driver.calls) == 2

    events = source.poll_once()
    assert len(events) == 1
    evt = events[0]
    assert evt.operation == expected_op
    assert evt.event_id == 1
    assert evt.spilled is False
    assert evt.payload["table_key"] == "APP.ORDERS"
    assert evt.payload["start_scn"] == 102
    assert evt.payload["end_scn"] == 103
    assert evt.payload["xid"] == "0A001200"
    assert source.checkpoint.scn == 105
    assert source.checkpoint.next_event_id == 2
    assert source.checkpoint.version == 2
    assert driver.calls[3][1] == {"start_scn": 101, "end_scn": 105, "max_rows": 250}

    resumed = SyncOracleChangeStreamSource(driver, cfg, store)
    assert resumed.poll_once() == []
    assert resumed.checkpoint is not None
    assert resumed.checkpoint.scn == 110
    assert resumed.checkpoint.next_event_id == 2
    assert resumed.checkpoint.version == 3
    assert driver.calls[5][1] == {"start_scn": 106, "end_scn": 110, "max_rows": 250}
    assert source.replay_since(0) == [evt]
    assert source.replay_since(1) == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("op_code", "expected_op"),
    [
        ("I", "INSERT"),
        ("U", "UPDATE"),
        ("D", "DELETE"),
    ],
)
async def test_async_oracle_change_stream_poll_and_stream_close(
    op_code: str,
    expected_op: str,
) -> None:
    """Verify AsyncOracleChangeStreamSource polling, streaming, and graceful aclose()."""
    driver = _AsyncFlashbackDriverStandIn(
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

    collected = []
    async with AsyncOracleChangeStreamSource(driver, cfg, store) as source:
        async for evt in source.stream():
            collected.append(evt)
            if len(collected) == 2:
                await source.aclose()

    assert source.closed is True
    assert [e.operation for e in collected] == [expected_op, expected_op]
    assert [e.event_id for e in collected] == [1, 2]
    assert driver.calls[1][1] == {"start_scn": 490, "end_scn": 500, "max_rows": 1000}
    assert driver.calls[3][1] == {"start_scn": 501, "end_scn": 505, "max_rows": 1000}
    persisted = store.load("EVENTS")
    assert persisted is not None
    assert persisted.scn == 505
    assert persisted.next_event_id == 3


def test_oracle_change_stream_sync_stream_and_object_store_spill() -> None:
    """Verify ChangeFeed ObjectStore spill hydration and SyncOracleChangeStreamSource.stream()."""
    obj_store = SyncObjectStore("memory://")
    cdc_cfg = CDCConfig(channel="oracle_orders", spill_threshold_bytes=128, spill_prefix="cdc/oracle/orders")
    big_note = "Z" * 512

    driver = _SyncFlashbackDriverStandIn(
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
    )
    cfg = OracleChangeConfig(
        table="ORDERS",
        schema="SALES",
        start_scn=190,
        poll_interval_seconds=0.0,
        cdc_config=cdc_cfg,
    )

    with SyncOracleChangeStreamSource(driver, cfg, store=obj_store) as source:
        streamed = []
        for event in source.stream():
            streamed.append(event)
            source.close()

        assert len(streamed) == 1
        assert streamed[0].spilled is True
        spill_key = f"cdc/oracle/orders/{streamed[0].event_id}.json"
        raw_spilled = obj_store.get(spill_key)
        assert big_note.encode("utf-8") in raw_spilled
        hydrated = source.feed.hydrate_notification(
            encode_json(
                {
                    "event_id": streamed[0].event_id,
                    "channel": "oracle_orders",
                    "operation": streamed[0].operation,
                    "spilled": True,
                    "spill_key": spill_key,
                }
            )
        )
        assert hydrated.spilled is True
        assert hydrated.payload["row"]["NOTES"] == big_note


def test_memory_oracle_checkpoint_store_cas_conflicts_and_invalid_op() -> None:
    """Verify optimistic CAS conflict errors and unsupported Flashback operation handling."""
    store = MemoryOracleCheckpointStore()
    first = OracleCheckpoint(table_key="APP.ORDERS", scn=100, next_event_id=1, version=1)
    assert store.save(first, expected=None) == first

    with pytest.raises(OracleCheckpointConflictError):
        store.save(first, expected=None)

    with pytest.raises(OracleCheckpointConflictError):
        store.save(
            OracleCheckpoint(table_key="APP.ORDERS", scn=110, next_event_id=2, version=1),
            expected=first,
        )

    stale = OracleCheckpoint(table_key="APP.ORDERS", scn=105, next_event_id=2, version=2)
    with pytest.raises(OracleCheckpointConflictError):
        store.save(stale, expected=OracleCheckpoint(table_key="APP.ORDERS", scn=100, next_event_id=1, version=99))

    with pytest.raises(OracleCheckpointConflictError):
        store.save(OracleCheckpoint(table_key="APP.ORDERS", scn=90, next_event_id=2, version=2), expected=first)

    with pytest.raises(OracleCheckpointConflictError):
        store.save(OracleCheckpoint(table_key="APP.ORDERS", scn=110, next_event_id=1, version=1), expected=None)

    with pytest.raises(OracleCheckpointConflictError, match="table_key does not match"):
        store.save(
            OracleCheckpoint(table_key="APP.OTHER", scn=110, next_event_id=2, version=2),
            expected=first,
        )

    bad_driver = _SyncFlashbackDriverStandIn(
        [
            [{"current_scn": 20}],
            [
                {"ID": 1, "VERSIONS_STARTSCN": 14, "VERSIONS_OPERATION": "I"},
                {"ID": 2, "VERSIONS_STARTSCN": 15, "VERSIONS_OPERATION": "X"},
            ],
        ]
    )
    bad_source = SyncOracleChangeStreamSource(bad_driver, OracleChangeConfig(table="ORDERS", start_scn=10))
    with pytest.raises(OperationalError, match="Unsupported Oracle VERSIONS_OPERATION"):
        bad_source.poll_once()
    assert bad_source.checkpoint is None
    assert bad_source.replay_since(0) == []


def test_oracle_change_stream_truncation_preserves_rows_beyond_max_row_scn() -> None:
    """When max_rows_per_poll truncates a window, advance checkpoint to max_row_scn rather than end_scn."""
    driver = _SyncFlashbackDriverStandIn(
        [
            [{"current_scn": 200}],
            [
                {"ID": 1, "VERSIONS_STARTSCN": 110, "VERSIONS_OPERATION": "I"},
                {"ID": 2, "VERSIONS_STARTSCN": 120, "VERSIONS_OPERATION": "U"},
                {"ID": 3, "VERSIONS_STARTSCN": 120, "VERSIONS_OPERATION": "I"},
            ],
            [{"current_scn": 200}],
            [
                {"ID": 4, "VERSIONS_STARTSCN": 180, "VERSIONS_OPERATION": "D"},
            ],
        ]
    )
    store = MemoryOracleCheckpointStore()
    cfg = OracleChangeConfig(table="ORDERS", start_scn=100, max_rows_per_poll=2, poll_interval_seconds=0.0)
    src = SyncOracleChangeStreamSource(driver, cfg, store)

    batch_1 = src.poll_once()
    assert len(batch_1) == 3
    assert src.checkpoint is not None
    assert src.checkpoint.scn == 120
    assert src.checkpoint.next_event_id == 4

    batch_2 = src.poll_once()
    assert len(batch_2) == 1
    assert driver.calls[3][1] == {"start_scn": 121, "end_scn": 200, "max_rows": 2}
    assert src.checkpoint.scn == 200
    assert src.checkpoint.next_event_id == 5


@pytest.mark.anyio
async def test_oracle_closed_driver_and_closed_source_fail_closed() -> None:
    """Closed drivers reject open_change_stream and closed sources reject poll_once."""
    cfg = OracleChangeConfig(table="ORDERS")
    sync_driver = SyncOracleDriver(client=_StubSyncOracleClient())
    sync_driver.close()
    with pytest.raises(InterfaceError, match="closed"):
        sync_driver.open_change_stream(cfg)

    async_driver = AsyncOracleDriver(client=_StubAsyncOracleClient())
    await async_driver.close()
    with pytest.raises(InterfaceError, match="closed"):
        async_driver.open_change_stream(cfg)

    sync_src = SyncOracleChangeStreamSource(_SyncFlashbackDriverStandIn([]), cfg)
    sync_src.close()
    with pytest.raises(OperationalError, match="closed"):
        sync_src.poll_once()

    async_src = AsyncOracleChangeStreamSource(_AsyncFlashbackDriverStandIn([]), cfg)
    await async_src.aclose()
    with pytest.raises(OperationalError, match="closed"):
        await async_src.poll_once()

    with pytest.raises(ValueError, match="table_key"):
        OracleCheckpoint(table_key="   ", scn=1, next_event_id=1)
    with pytest.raises(ValueError, match="scn"):
        OracleCheckpoint(table_key="ORDERS", scn=True, next_event_id=1)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_stream_crash_before_ack_preserves_at_least_once_checkpoint(mode: str) -> None:
    """Consumer exception during stream() must not commit the unconsumed batch checkpoint."""
    row = {
        "ORDER_ID": 7,
        "VERSIONS_STARTSCN": 105,
        "VERSIONS_ENDSCN": None,
        "VERSIONS_OPERATION": "I",
        "VERSIONS_XID": "BEEF",
    }
    cfg = OracleChangeConfig(table="ORDERS", start_scn=100, poll_interval_seconds=0.0)
    store = MemoryOracleCheckpointStore()

    if mode == "sync":
        src = SyncOracleChangeStreamSource(
            _SyncFlashbackDriverStandIn([[{"current_scn": 110}], [row]]),
            cfg,
            store,
        )
        with pytest.raises(RuntimeError, match="consumer boom"):
            for _event in src.stream():
                raise RuntimeError("consumer boom")
        assert store.load("ORDERS") is None
        resumed = SyncOracleChangeStreamSource(
            _SyncFlashbackDriverStandIn([[{"current_scn": 110}], [row]]),
            cfg,
            store,
        )
        replayed_batch = resumed.poll_once()
        assert len(replayed_batch) == 1
        saved_cp = store.load("ORDERS")
        assert saved_cp is not None
        assert saved_cp.scn == 110
    else:
        asrc = AsyncOracleChangeStreamSource(
            _AsyncFlashbackDriverStandIn([[{"current_scn": 110}], [row]]),
            cfg,
            store,
        )
        with pytest.raises(RuntimeError, match="consumer boom"):
            async for _event in asrc.stream():
                raise RuntimeError("consumer boom")
        assert store.load("ORDERS") is None
        aresumed = AsyncOracleChangeStreamSource(
            _AsyncFlashbackDriverStandIn([[{"current_scn": 110}], [row]]),
            cfg,
            store,
        )
        replayed_batch = await aresumed.poll_once()
        assert len(replayed_batch) == 1
        saved_cp = store.load("ORDERS")
        assert saved_cp is not None
        assert saved_cp.scn == 110
