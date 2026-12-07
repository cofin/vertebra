"""Unit tests for zero-copy Arrow selection, streaming, and binary COPY ingestion."""

from __future__ import annotations

import contextlib
import gc
import os
import uuid
from typing import Any, Literal

import pyarrow as pa
import pytest

from tests.unit.db._doubles import settle
from tests.unit.db.postgres_ports import (
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra.db.adapters.postgres._async import AsyncPostgreSQLDriver
from vertebra.db.adapters.postgres._sync import SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.arrow import ArrowCursor


@pytest.fixture
def anyio_backend() -> str:
    """Restrict async Arrow tests cleanly to asyncio."""
    return "asyncio"


def _seed_metrics_table(cluster: FakePostgresCluster, rows: int = 10) -> None:
    """Create and populate a numeric metrics table in the simulated cluster."""
    with cluster._lock:
        cluster._conn.execute("CREATE TABLE metrics (id INTEGER PRIMARY KEY, label TEXT)")
        cluster._conn.executemany(
            "INSERT INTO metrics (id, label) VALUES (?, ?)",
            [(i, f"metric-{i}") for i in range(rows)],
        )


_POOL_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": FakeSyncPostgresPool,
    "async": FakeAsyncPostgresPool,
}
_DRIVER_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncPostgreSQLDriver,
    "async": AsyncPostgreSQLDriver,
}


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_arrow_select_stream_and_load(mode: Literal["sync", "async"]) -> None:
    """Sync and async drivers expose inline/SHM ArrowCursor, bounded portal streams, and Arrow COPY loads."""
    cluster = FakePostgresCluster()
    _seed_metrics_table(cluster, rows=10)
    pool = _POOL_CLASSES[mode](cluster, max_size=2)
    drv = _DRIVER_CLASSES[mode](PostgreSQLConfig(), pool=pool)

    inline_cursor = await settle(
        mode,
        drv.select_to_arrow("SELECT id, label FROM metrics WHERE id < $1 ORDER BY id", (3,), threshold_rows=256),
    )
    assert inline_cursor.used_shm is False
    assert inline_cursor.to_pylist() == [
        {"id": 0, "label": "metric-0"},
        {"id": 1, "label": "metric-1"},
        {"id": 2, "label": "metric-2"},
    ]

    shm_cursor = await settle(
        mode,
        drv.select_to_arrow("SELECT id, label FROM metrics ORDER BY id", threshold_rows=4),
    )
    assert shm_cursor.used_shm is True
    assert len(shm_cursor) == 10
    assert shm_cursor.to_arrow_table().num_rows == 10
    assert shm_cursor.release() is True

    if mode == "sync":
        streamed = drv.stream_arrow_batches("SELECT id, label FROM metrics ORDER BY id", batch_size=4)
        first_chunk = next(streamed)
        streamed.close()
    else:
        async with contextlib.aclosing(
            drv.stream_arrow_batches("SELECT id, label FROM metrics ORDER BY id", batch_size=4)
        ) as stream:
            first_chunk = await anext(stream)
    assert isinstance(first_chunk, ArrowCursor)
    assert len(first_chunk) == 4
    assert len(pool.active) == 0

    incoming_table = pa.table({"id": [100, 101], "label": ["bulk-100", "bulk-101"]})
    assert await settle(mode, drv.load_from_arrow("metrics", incoming_table)) == 2
    assert await settle(mode, drv.execute_tuples("SELECT COUNT(*) FROM metrics")) == [(12,)]

    incoming_cursor = ArrowCursor.from_rows([(200, "seq-200"), (201, "seq-201")], columns=["id", "label"])
    assert await settle(mode, drv.load_from_arrow("metrics", incoming_cursor)) == 2
    assert await settle(mode, drv.execute_tuples("SELECT id, label FROM metrics WHERE id >= 200 ORDER BY id")) == [
        (200, "seq-200"),
        (201, "seq-201"),
    ]

    with pytest.raises(ValueError):
        await settle(mode, drv.load_from_arrow("metrics; DROP TABLE metrics", incoming_table))

    await settle(mode, drv.close())


def _serialize_ipc_stream(batches: list[pa.RecordBatch], schema: pa.Schema) -> bytes:
    """Serialize Arrow batches and schema into an Arrow IPC stream byte buffer."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
    return bytes(sink.getvalue().to_pybytes())


@pytest.mark.parametrize(
    ("batches", "expected_rows"),
    [
        (
            [
                pa.record_batch({"id": [1, 2], "label": ["alpha", "beta"]}),
                pa.record_batch({"id": [3], "label": ["gamma"]}),
            ],
            [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}, {"id": 3, "label": "gamma"}],
        ),
        (
            [],
            [],
        ),
    ],
    ids=["multi-batch", "empty-stream"],
)
def test_native_arrow_cursor_c_stream_round_trip(
    batches: list[pa.RecordBatch],
    expected_rows: list[dict[str, object]],
) -> None:
    """Native and wrapped ArrowCursor export Arrow C Stream PyCapsules consumed by PyArrow."""
    schema = pa.schema([("id", pa.int64()), ("label", pa.string())])
    payload = _serialize_ipc_stream(batches, schema)
    shm_name = f"vtb-cstream-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    native_cursor = NativeArrowCursor.write_ipc_to_shm(shm_name, payload, len(expected_rows))
    try:
        assert hasattr(native_cursor, "__arrow_c_stream__")

        table = pa.table(native_cursor)
        assert table.schema.equals(schema)
        assert table.to_pylist() == expected_rows

        reader = pa.RecordBatchReader.from_stream(native_cursor)
        stream_table = reader.read_all()
        assert stream_table.schema.equals(schema)
        assert stream_table.to_pylist() == expected_rows

        same_schema_reader = pa.RecordBatchReader.from_stream(native_cursor, schema=schema)
        assert same_schema_reader.read_all().to_pylist() == expected_rows

        unconsumed = native_cursor.__arrow_c_stream__()
        del unconsumed
        gc.collect()

        wrapper = ArrowCursor(native_cursor)
        wrapper_table = pa.table(wrapper)
        assert wrapper_table.schema.equals(schema)
        assert wrapper_table.to_pylist() == expected_rows
        assert wrapper._ipc_table_cache is None
    finally:
        native_cursor.release()


def test_native_arrow_cursor_c_stream_errors() -> None:
    """Released cursors, corrupt IPC payloads, and incompatible schema requests raise cleanly."""
    schema = pa.schema([("id", pa.int64()), ("label", pa.string())])
    payload = _serialize_ipc_stream(
        [pa.record_batch({"id": [1], "label": ["row-1"]})],
        schema,
    )
    shm_name = f"vtb-cstream-err-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    native_cursor = NativeArrowCursor.write_ipc_to_shm(shm_name, payload, 1)
    try:
        incompatible = pa.schema([("id", pa.int32()), ("label", pa.string())])
        with pytest.raises(NotImplementedError):
            pa.RecordBatchReader.from_stream(native_cursor, schema=incompatible)
        with pytest.raises(ValueError, match="arrow_schema"):
            native_cursor.__arrow_c_stream__(requested_schema="invalid")
    finally:
        assert native_cursor.release() is True

    with pytest.raises(ValueError, match="released"):
        native_cursor.__arrow_c_stream__()

    corrupt_name = f"vtb-cstream-bad-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    corrupt_cursor = NativeArrowCursor.write_ipc_to_shm(corrupt_name, payload[: len(payload) // 2], 1)
    try:
        with pytest.raises(ValueError, match="Arrow IPC"):
            corrupt_cursor.__arrow_c_stream__()
    finally:
        corrupt_cursor.release()
