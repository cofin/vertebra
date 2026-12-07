"""Unit tests for SpannerChangeStreamSource, partition polling, and ChangeFeed CDC spill."""

from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any, Literal, cast

import pytest

from tests.unit.db.adapters.spanner._doubles import FakeSpannerClient
from vertebra.db.adapters import spanner
from vertebra.db.adapters.spanner import (
    SpannerConfig,
    SyncSpannerDriver,
)
from vertebra.db.adapters.spanner.change_stream import (
    AsyncSpannerChangeStreamSource,
    SpannerChangeStreamRecord,
    SpannerChildPartition,
    SyncSpannerChangeStreamSource,
)
from vertebra.db.cdc import CDCConfig, ChangeFeed
from vertebra.db.driver.capabilities import (
    AsyncChangeSource,
    SyncChangeSource,
)
from vertebra.framework.channels import ChannelBus
from vertebra.storage import SyncObjectStore
from vertebra.utils.serializers import encode_json


@pytest.mark.anyio
async def test_spanner_change_stream_source_partitions_and_object_store_spill() -> None:
    """Verify SpannerChangeStreamSource GoogleSQL/Spangres queries, child partition scheduling, and ObjectStore spill."""
    driver = SyncSpannerDriver(SpannerConfig(), client=FakeSpannerClient())
    store = SyncObjectStore("memory://")
    feed = ChangeFeed(CDCConfig(channel="orders_cdc", spill_threshold_bytes=400), store=store)
    channel_backend = ChannelBus(change_feed=feed, history=16)
    source = SyncSpannerChangeStreamSource(
        driver,
        "orders_stream",
        channel="orders_cdc",
        change_feed=feed,
        store=store,
        spill_threshold_bytes=400,
    )

    assert "READ_orders_stream" in source.build_read_query("googlesql")
    assert "spanner.read_json_orders_stream" in source.build_read_query("spangres")

    source.schedule_partition("parent-token-1", "2026-11-02T00:00:00Z")
    source.schedule_partition("parent-token-2", "2026-11-02T00:00:00Z")
    assert source.active_partitions == ("parent-token-1", "parent-token-2")

    raw_rows = [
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
        {
            "heartbeat_record": [
                {"timestamp": "2026-11-02T00:02:00Z"},
            ]
        },
        {
            "child_partitions_record": [
                {
                    "start_timestamp": "2026-11-02T00:03:00Z",
                    "record_sequence": "0002",
                    "child_partitions": [
                        {
                            "token": "child-token-merged",
                            "parent_partition_tokens": ["parent-token-1", "parent-token-2"],
                        }
                    ],
                }
            ]
        },
    ]

    parsed = [
        rec
        for row in raw_rows
        for rec in source.parse_raw_row(cast("Mapping[str, Any] | str", row), partition_token="parent-token-1")
    ]
    assert len(parsed) == 3

    emitted = source.ingest_records(parsed, partition_token="parent-token-1")
    assert len(emitted) == 1
    assert emitted[0].operation == "INSERT"
    assert emitted[0].spilled is False
    assert source.watermarks["parent-token-1"] == "2026-11-02T00:03:00Z"

    assert "child-token-merged" not in source.active_partitions
    promoted_first = source.complete_partition("parent-token-1")
    assert promoted_first == []
    assert "child-token-merged" not in source.active_partitions

    promoted_second = source.complete_partition("parent-token-2")
    assert promoted_second == ["child-token-merged"]
    assert "child-token-merged" in source.active_partitions

    large_blob = "X" * 512
    spangres_json_row = {
        "read_json_orders_stream": (
            '{"data_change_record": [{"commit_timestamp": "2026-11-02T00:04:00Z", '
            '"record_sequence": "0003", "server_transaction_id": "tx-101", '
            '"table_name": "orders", "mod_type": "UPDATE", '
            f'"mods": [{{"keys": {{"order_id": "o1"}}, "new_values": {{"notes": "{large_blob}"}}}}]}}]}}'
        )
    }
    spilled_records = source.parse_raw_row(spangres_json_row, partition_token="child-token-merged")
    spilled_events = source.ingest_records(spilled_records, partition_token="child-token-merged")
    assert len(spilled_events) == 1
    assert spilled_events[0].spilled is True

    history = await channel_backend.get_history("orders_cdc")
    assert len(history) == 2
    driver.close()


_START = "2026-11-02T00:00:00Z"


_END = "2026-11-02T01:00:00Z"


class _RecordingSpannerDriver:
    """Spanner driver stand-in that records select calls and returns no rows."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        self.calls.append((sql, parameters))
        return []


class _AsyncRecordingSpannerDriver:
    """Async Spanner driver stand-in that records select calls and returns no rows."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        self.calls.append((sql, parameters))
        return []


_EXPECTED_READ_PARAMS: dict[str, Any] = {
    "spangres": [_START, _END, "tok-1", 10_000],
    "googlesql": {"start_ts": _START, "end_ts": _END, "token": "tok-1", "heartbeat_ms": 10_000},
}


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["spangres", "googlesql"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_change_stream_poll_binds_params_for_dialect(
    dialect: Literal["spangres", "googlesql"],
    mode: str,
) -> None:
    """Spangres polls bind positional $1..$4 values; GoogleSQL polls bind named parameters."""
    driver: Any = _RecordingSpannerDriver() if mode == "sync" else _AsyncRecordingSpannerDriver()
    if mode == "sync":
        source: Any = SyncSpannerChangeStreamSource(driver, "orders_stream", dialect=dialect)
        events = source.poll_partition("tok-1", start_timestamp=_START, end_timestamp=_END)
    else:
        source = AsyncSpannerChangeStreamSource(driver, "orders_stream", dialect=dialect)
        events = await source.poll_partition("tok-1", start_timestamp=_START, end_timestamp=_END)
    assert events == []
    assert driver.calls == [(source.build_read_query(), _EXPECTED_READ_PARAMS[dialect])]
    assert "tok-1" in source.completed_partitions


@pytest.mark.parametrize(
    "symbol",
    [
        SyncSpannerChangeStreamSource,
        AsyncSpannerChangeStreamSource,
        SpannerChildPartition,
        SpannerChangeStreamRecord,
    ],
)
def test_spanner_change_stream_exports_belong_to_adapter(symbol: type[Any]) -> None:
    """Expose reader and wire types through the Spanner adapter."""
    assert getattr(spanner, symbol.__name__) is symbol


@pytest.mark.parametrize("stream_name", ["orders-stream", "orders.stream", "orders; DROP TABLE orders", ""])
@pytest.mark.parametrize("source_type", [SyncSpannerChangeStreamSource, AsyncSpannerChangeStreamSource])
def test_spanner_change_stream_rejects_invalid_identifiers(stream_name: str, source_type: Any) -> None:
    """Reject stream names that cannot safely form the TVF identifier."""
    with pytest.raises(ValueError):
        source_type(_RecordingSpannerDriver(), stream_name)


class _PartitionSpannerDriver(_RecordingSpannerDriver):
    """Return root and child records in the active SQL dialect's row format."""

    def __init__(self, dialect: Literal["googlesql", "spangres"]) -> None:
        super().__init__()
        self.dialect = dialect

    def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        super().select(sql, parameters)
        token = parameters[2] if self.dialect == "spangres" else parameters["token"]
        record: dict[str, Any] = {
            "data_change_record": [{"table_name": "orders", "mod_type": "INSERT", "mods": [{"keys": {"id": token}}]}]
        }
        if token == "root":
            record["child_partitions_record"] = [
                {
                    "start_timestamp": _END,
                    "child_partitions": [{"token": "child", "parent_partition_tokens": ["root"]}],
                }
            ]
        if self.dialect == "spangres":
            return [{"read_json_orders_stream": encode_json(record)}]
        return [{"ChangeRecord": [record]}]


class _AsyncPartitionSpannerDriver:
    """Return partition fixtures through an asynchronous select method."""

    def __init__(self, dialect: Literal["googlesql", "spangres"]) -> None:
        self.recording = _PartitionSpannerDriver(dialect)
        self.dialect = dialect

    async def select(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        return self.recording.select(sql, parameters)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_change_source_stream_uses_constructor_defaults(
    mode: Literal["sync", "async"],
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """A zero-argument capability stream polls the configured root and promotes children."""
    driver_cls: Any = {"sync": _PartitionSpannerDriver, "async": _AsyncPartitionSpannerDriver}[mode]
    source_cls: Any = {"sync": SyncSpannerChangeStreamSource, "async": AsyncSpannerChangeStreamSource}[mode]
    protocol_cls: Any = {"sync": SyncChangeSource, "async": AsyncChangeSource}[mode]
    extra_kwargs: dict[str, Any] = {"poll_interval_seconds": 0} if mode == "async" else {}
    driver = driver_cls(dialect)
    reader = source_cls(
        driver,
        "orders_stream",
        start_timestamp=_START,
        end_timestamp=_END,
        partition_token="root",
        heartbeat_milliseconds=2500,
        **extra_kwargs,
    )
    assert isinstance(reader, protocol_cls)
    events = list(reader.stream()) if mode == "sync" else [event async for event in reader.stream()]
    assert [event.payload["partition_token"] for event in events] == ["root", "child"]
    recorded_calls = driver.calls if mode == "sync" else driver.recording.calls
    params = [call[1] for call in recorded_calls]
    if dialect == "spangres":
        assert params == [[_START, _END, "root", 2500], [_END, _END, "child", 2500]]
    else:
        assert params == [
            {"start_ts": _START, "end_ts": _END, "token": "root", "heartbeat_ms": 2500},
            {"start_ts": _END, "end_ts": _END, "token": "child", "heartbeat_ms": 2500},
        ]
    if mode == "async":
        assert reader.completed_partitions == frozenset({"root", "child"})


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_spanner_poll_constructor_defaults_and_call_overrides(
    dialect: Literal["googlesql", "spangres"],
    mode: str,
) -> None:
    """Direct polls resolve bound defaults and honor explicit timestamp, token, and heartbeat overrides."""
    driver: Any = _RecordingSpannerDriver() if mode == "sync" else _AsyncRecordingSpannerDriver()
    source_type: Any = SyncSpannerChangeStreamSource if mode == "sync" else AsyncSpannerChangeStreamSource
    reader = source_type(
        driver,
        "orders_stream",
        dialect=dialect,
        start_timestamp=_START,
        end_timestamp=_END,
        partition_token="configured",
        heartbeat_milliseconds=2500,
    )
    if mode == "sync":
        assert reader.poll_partition() == []
        assert (
            reader.poll_partition("override", start_timestamp=_END, end_timestamp=_START, heartbeat_milliseconds=5000)
            == []
        )
    else:
        assert await reader.poll_partition() == []
        assert (
            await reader.poll_partition(
                "override",
                start_timestamp=_END,
                end_timestamp=_START,
                heartbeat_milliseconds=5000,
            )
            == []
        )
    params = [call[1] for call in driver.calls]
    if dialect == "spangres":
        assert params == [[_START, _END, "configured", 2500], [_END, _START, "override", 5000]]
    else:
        assert params == [
            {"start_ts": _START, "end_ts": _END, "token": "configured", "heartbeat_ms": 2500},
            {"start_ts": _END, "end_ts": _START, "token": "override", "heartbeat_ms": 5000},
        ]


def test_spanner_change_stream_reschedules_completed_partition_and_tracks_root_watermark() -> None:
    """Bounded-window polling allows partition re-scheduling and records root watermarks under ''."""
    driver = _RecordingSpannerDriver()
    source = SyncSpannerChangeStreamSource(driver, "orders_stream")

    source.poll_partition("tok-window", start_timestamp=_START, end_timestamp=_END)
    assert "tok-window" in source.completed_partitions
    assert "tok-window" not in source.active_partitions

    source.schedule_partition("tok-window", _END)
    assert "tok-window" not in source.completed_partitions
    assert source.active_partitions == ("tok-window",)

    root_records = [
        SpannerChangeStreamRecord(
            record_type="heartbeat",
            watermark_timestamp="2026-11-02T00:05:00Z",
            partition_token=None,
        ),
        SpannerChangeStreamRecord(
            record_type="data_change",
            commit_timestamp="2026-11-02T00:06:00Z",
            table_name="orders",
            mod_type="INSERT",
            mods=({"keys": {"id": 1}},),
            partition_token=None,
        ),
    ]
    emitted = source.ingest_records(root_records, partition_token=None)
    assert len(emitted) == 1
    assert source.watermarks[""] == "2026-11-02T00:06:00Z"


def test_spanner_change_stream_parse_raw_row_json_narrowing_and_flat_record() -> None:
    """Ignore invalid JSON strings on decode while propagating _parse_mapping errors."""
    source = SyncSpannerChangeStreamSource(_RecordingSpannerDriver(), "orders_stream")

    valid_flat_records = source.parse_raw_row(
        {
            "payload": (
                '{"table_name": "orders", "mod_type": "UPDATE", '
                '"commit_timestamp": "2026-11-02T00:07:00Z", "mods": [{"keys": {"id": 2}}]}'
            )
        },
        partition_token="tok-json",
    )
    assert len(valid_flat_records) == 1
    assert valid_flat_records[0].table_name == "orders"
    assert valid_flat_records[0].mod_type == "UPDATE"
    assert valid_flat_records[0].partition_token == "tok-json"

    fallback_records = source.parse_raw_row(
        {
            "broken_json": "{not valid json",
            "table_name": "orders",
            "mod_type": "DELETE",
            "mods": [{"keys": {"id": 3}}],
        },
        partition_token="tok-fallback",
    )
    assert len(fallback_records) == 1
    assert fallback_records[0].table_name == "orders"
    assert fallback_records[0].mod_type == "DELETE"
    assert fallback_records[0].partition_token == "tok-fallback"

    with pytest.raises(TypeError):
        source.parse_raw_row({"payload": '{"data_change_record": [{"mods": 123}]}'})


@pytest.mark.parametrize("spill_threshold_bytes", [8, 4096], ids=["spilled", "inline"])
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
    errors: list[BaseException] = []

    def _worker(worker_id: int) -> None:
        try:
            barrier.wait(timeout=5.0)
            local_results = [
                feed.publish_event("INSERT", {"worker": worker_id, "seq": seq}) for seq in range(events_per_thread)
            ]
            with results_lock:
                published.extend(local_results)
        except BaseException as exc:
            with results_lock:
                errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(idx,)) for idx in range(num_threads)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert not errors
    assert len(published) == total_events
    event_ids = [evt.event_id for _, evt in published]
    assert len(set(event_ids)) == total_events
    assert set(event_ids) == set(range(1, total_events + 1))

    replayed = feed.replay_since(0)
    assert [evt.event_id for evt in replayed] == list(range(1, total_events + 1))

    for wire_envelope, evt in published:
        hydrated = feed.hydrate_notification(wire_envelope)
        assert hydrated == evt
