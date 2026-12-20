"""Branch coverage for PostgreSQL Arrow IPC chunkers and sync/async COPY loaders."""

from __future__ import annotations

import array
import ctypes
import datetime as dt
import struct
import uuid
from collections.abc import AsyncIterator, Sequence
from typing import Any, cast

import pytest

import vertebra.db.adapters.postgres.arrow as pg_arrow
from vertebra.db.adapters.postgres.arrow import (
    aiter_arrow_ipc_batches,
    iter_arrow_ipc_batches,
    load_arrow_async,
    load_arrow_sync,
)
from vertebra.db.driver import DataError

pa = pytest.importorskip("pyarrow")


def _make_rich_batch(rows: int = 8) -> Any:
    """Build a RecordBatch spanning primitives, temporal, JSON text, arrays, binary UUID, and nulls."""
    return pa.record_batch(
        {
            "id": pa.array([i if i % 3 != 0 else None for i in range(rows)], type=pa.int64()),
            "flag": pa.array([i % 2 == 0 if i % 4 != 1 else None for i in range(rows)], type=pa.bool_()),
            "created": pa.array(
                [dt.datetime(2026, 1, 1, 0, 0, i, tzinfo=dt.UTC) if i != 2 else None for i in range(rows)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "tags": pa.array(
                [[f"t{i}", "shared"] if i % 2 == 0 else None for i in range(rows)],
                type=pa.list_(pa.string()),
            ),
            "uid": pa.array(
                [uuid.UUID(int=i + 1).bytes if i != 5 else None for i in range(rows)],
                type=pa.binary(16),
            ),
            "payload": pa.array([f'{{"row": {i}, "pad": "{"x" * 24}"}}' for i in range(rows)], type=pa.string()),
        }
    )


def _table_to_ipc_bytes(table: Any) -> bytes:
    """Serialize a PyArrow Table into a self-contained Arrow IPC stream."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return bytes(sink.getvalue().to_pybytes())


def _decode_chunks(chunks: list[bytes]) -> Any:
    """Decode and concatenate self-contained Arrow IPC chunks back into a Table."""
    tables = [pa.ipc.open_stream(pa.py_buffer(chunk)).read_all() for chunk in chunks]
    return pa.concat_tables(tables) if len(tables) > 1 else tables[0]


class _BufferViewSource:
    """Duck-typed ArrowCursor-style object exposing ``buffer_view()``."""

    def __init__(self, payload: bytes | memoryview) -> None:
        self._payload = payload

    def buffer_view(self) -> bytes | memoryview:
        """Return the underlying IPC buffer view."""
        return self._payload


class _CStreamProvider:
    """Wrapper exposing only ``__arrow_c_stream__``."""

    def __init__(self, table: Any, *, fail_with: Exception | None = None) -> None:
        self._table = table
        self._fail_with = fail_with

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        """Export the wrapped table via Arrow C Stream Interface or raise."""
        if self._fail_with is not None:
            raise self._fail_with
        return self._table.__arrow_c_stream__(requested_schema=requested_schema)


class _CArrayProvider:
    """Wrapper exposing only ``__arrow_c_array__``."""

    def __init__(self, batch: Any) -> None:
        self._batch = batch

    def __arrow_c_array__(self, requested_schema: Any = None) -> Any:
        """Export the wrapped batch via Arrow C Array Interface."""
        return self._batch.__arrow_c_array__(requested_schema=requested_schema)


class _AsyncBatchSource:
    """Async iterable yielding scripted Arrow items and recording ``aclose()``."""

    def __init__(self, items: Sequence[Any], *, schema: Any = None) -> None:
        self._items = list(items)
        self.schema = schema
        self.closed = False

    def __aiter__(self) -> _AsyncBatchSource:
        """Return self as an async iterator."""
        self._idx = 0
        return self

    async def __anext__(self) -> Any:
        """Yield the next scripted Arrow item."""
        if self._idx >= len(self._items):
            raise StopAsyncIteration
        item = self._items[self._idx]
        self._idx += 1
        return item

    async def aclose(self) -> None:
        """Mark the async iterator closed."""
        self.closed = True


class _FakeSyncCopyIn:
    """In-memory synchronous COPY handle recording IPC writes, finish, and close."""

    def __init__(
        self,
        first_chunk: Any,
        *,
        row_count: int = 0,
        fail_on_write: Exception | None = None,
        fail_on_finish: Exception | None = None,
    ) -> None:
        self.chunks: list[Any] = [first_chunk]
        self.row_count = row_count
        self.fail_on_write = fail_on_write
        self.fail_on_finish = fail_on_finish
        self.finished = False
        self.closed = False

    def write_arrow_ipc(self, chunk: bytes) -> None:
        """Record an IPC write or raise the configured failure."""
        if self.fail_on_write is not None:
            raise self.fail_on_write
        self.chunks.append(chunk)

    def finish(self) -> int:
        """Finish COPY or raise the configured failure."""
        if self.fail_on_finish is not None:
            raise self.fail_on_finish
        self.finished = True
        return self.row_count

    def close(self) -> None:
        """Record COPY cleanup."""
        self.closed = True


class _FakeSyncClient:
    """Minimal synchronous PostgreSQL client double for ``load_arrow_sync``."""

    def __init__(self, copy_in: _FakeSyncCopyIn | None = None, *, direct_rows: int = 11) -> None:
        self.direct_calls: list[tuple[str, Any, Sequence[str] | None, str | None]] = []
        self.copy_calls: list[tuple[str, Any, Sequence[str] | None, str | None]] = []
        self._copy_in = copy_in
        self._direct_rows = direct_rows

    def load_from_arrow(
        self,
        table_name: str,
        source: Any,
        *,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
    ) -> int:
        """Record a direct C-interface load call."""
        self.direct_calls.append((table_name, source, columns, schema_name))
        return self._direct_rows

    def copy_from_arrow(
        self,
        table_name: str,
        first_chunk: Any,
        *,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
    ) -> _FakeSyncCopyIn:
        """Record an IPC COPY start and return the handle."""
        self.copy_calls.append((table_name, first_chunk, columns, schema_name))
        if self._copy_in is not None:
            self._copy_in.chunks = [first_chunk]
            return self._copy_in
        return _FakeSyncCopyIn(first_chunk, row_count=5)


class _FakeAsyncCopyIn:
    """In-memory asynchronous COPY handle recording Arrow/IPC writes, finish, and aclose."""

    def __init__(
        self,
        first_chunk: Any,
        *,
        row_count: int = 0,
        fail_on_write: Exception | None = None,
        fail_on_finish: Exception | None = None,
    ) -> None:
        self.arrow_writes: list[Any] = []
        self.ipc_writes: list[bytes] = []
        self.first_chunk = first_chunk
        self.row_count = row_count
        self.fail_on_write = fail_on_write
        self.fail_on_finish = fail_on_finish
        self.finished = False
        self.closed = False

    async def write_arrow(self, item: Any) -> None:
        """Record a C-interface write or raise."""
        if self.fail_on_write is not None:
            raise self.fail_on_write
        self.arrow_writes.append(item)

    async def write_arrow_ipc(self, chunk: bytes) -> None:
        """Record an IPC write or raise."""
        if self.fail_on_write is not None:
            raise self.fail_on_write
        self.ipc_writes.append(chunk)

    async def finish(self) -> int:
        """Complete COPY or raise."""
        if self.fail_on_finish is not None:
            raise self.fail_on_finish
        self.finished = True
        return self.row_count

    async def aclose(self) -> None:
        """Record async COPY cleanup."""
        self.closed = True


class _FakeAsyncClient:
    """Minimal asynchronous PostgreSQL client double for ``load_arrow_async``."""

    def __init__(self, copy_in: _FakeAsyncCopyIn | None = None, *, direct_rows: int = 13) -> None:
        self.direct_calls: list[tuple[str, Any, Sequence[str] | None, str | None]] = []
        self.copy_calls: list[tuple[str, Any, Sequence[str] | None, str | None]] = []
        self._copy_in = copy_in
        self._direct_rows = direct_rows
        self.last_copy: _FakeAsyncCopyIn | None = None

    async def load_from_arrow(
        self,
        table_name: str,
        source: Any,
        *,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
    ) -> int:
        """Record an async direct C-interface load."""
        self.direct_calls.append((table_name, source, columns, schema_name))
        return self._direct_rows

    async def copy_from_arrow(
        self,
        table_name: str,
        first_chunk: Any,
        *,
        columns: Sequence[str] | None = None,
        schema_name: str | None = None,
    ) -> _FakeAsyncCopyIn:
        """Record an async COPY start and return the handle."""
        self.copy_calls.append((table_name, first_chunk, columns, schema_name))
        if self._copy_in is not None:
            self._copy_in.first_chunk = first_chunk
            self.last_copy = self._copy_in
            return self._copy_in
        handle = _FakeAsyncCopyIn(first_chunk, row_count=7)
        self.last_copy = handle
        return handle


@pytest.mark.parametrize("bad_rows", [0, -5, True, False, "4"])
def test_validate_limits_rejects_invalid_max_rows(bad_rows: Any) -> None:
    """Invalid max_rows values raise DataError before reading any Arrow source."""
    with pytest.raises(DataError, match="max_rows must be an integer >= 1"):
        list(iter_arrow_ipc_batches(_make_rich_batch(2), max_rows=bad_rows))


@pytest.mark.parametrize("bad_bytes", [0, -1, True, False, 12.5])
def test_validate_limits_rejects_invalid_max_bytes(bad_bytes: Any) -> None:
    """Invalid max_bytes values raise DataError before reading any Arrow source."""
    with pytest.raises(DataError, match="max_bytes must be an integer >= 1"):
        list(iter_arrow_ipc_batches(_make_rich_batch(2), max_bytes=bad_bytes))


def test_iter_arrow_ipc_batches_rich_schema_nulls_and_chunk_halving() -> None:
    """Rich schema with nulls chunks accurately by max_rows and iterative max_bytes halving."""
    batch = _make_rich_batch(10)
    full_table = pa.Table.from_batches([batch])

    row_chunks = list(iter_arrow_ipc_batches(batch, max_rows=3))
    assert len(row_chunks) == 4
    reconstructed = _decode_chunks(row_chunks)
    assert reconstructed.schema.equals(batch.schema)
    assert reconstructed.equals(full_table)
    assert reconstructed.column("id").null_count == batch.column("id").null_count

    single_row_size = len(next(iter_arrow_ipc_batches(batch.slice(0, 1))))
    whole_size = len(next(iter_arrow_ipc_batches(batch)))
    mid_cap = (single_row_size + whole_size) // 2
    byte_chunks = list(iter_arrow_ipc_batches(batch, max_rows=10, max_bytes=mid_cap))
    assert len(byte_chunks) >= 2
    assert all(len(c) <= mid_cap for c in byte_chunks)
    assert _decode_chunks(byte_chunks).equals(full_table)


def test_iter_arrow_ipc_batches_single_row_and_empty_schema_exceed_max_bytes() -> None:
    """Oversized single rows and schema headers fail loudly with DataError."""
    batch = _make_rich_batch(2)
    with pytest.raises(DataError, match="single Arrow row serializes to"):
        list(iter_arrow_ipc_batches(batch, max_bytes=64))

    empty_batch = batch.slice(0, 0)
    with pytest.raises(DataError, match="Arrow schema IPC header"):
        list(iter_arrow_ipc_batches(empty_batch, max_bytes=16))


def test_iter_arrow_ipc_batches_empty_sources_and_reader_skipping() -> None:
    """Empty RecordBatch, empty Table, and RecordBatchReader with empty batches preserve schema."""
    batch = _make_rich_batch(4)
    empty_batch = batch.slice(0, 0)

    empty_batch_chunks = list(iter_arrow_ipc_batches(empty_batch))
    assert len(empty_batch_chunks) == 1
    decoded_empty = _decode_chunks(empty_batch_chunks)
    assert decoded_empty.num_rows == 0
    assert decoded_empty.schema.equals(batch.schema)

    empty_table = pa.Table.from_batches([], schema=batch.schema)
    empty_table_chunks = list(iter_arrow_ipc_batches(empty_table))
    assert len(empty_table_chunks) == 1
    assert _decode_chunks(empty_table_chunks).num_rows == 0

    reader_mixed = pa.RecordBatchReader.from_batches(batch.schema, [empty_batch, batch.slice(0, 2), empty_batch])
    mixed_chunks = list(iter_arrow_ipc_batches(reader_mixed))
    assert _decode_chunks(mixed_chunks).num_rows == 2

    reader_empty = pa.RecordBatchReader.from_batches(batch.schema, [empty_batch])
    reader_empty_chunks = list(iter_arrow_ipc_batches(reader_empty))
    assert len(reader_empty_chunks) == 1
    assert _decode_chunks(reader_empty_chunks).num_rows == 0


def test_iter_arrow_ipc_batches_ipc_buffers_vtbarrow_and_errors() -> None:
    """Raw IPC bytes, bytearray, non-byte memoryview, and VTBARROW frames decode or fail cleanly."""
    table = pa.Table.from_batches([_make_rich_batch(3)])
    raw_ipc = _table_to_ipc_bytes(table)

    for source in (raw_ipc, bytearray(raw_ipc), memoryview(raw_ipc), _BufferViewSource(raw_ipc)):
        decoded = _decode_chunks(list(iter_arrow_ipc_batches(source)))
        assert decoded.equals(table)

    padded = raw_ipc + (b"\x00" * ((4 - (len(raw_ipc) % 4)) % 4))
    u32_arr = array.array("I")
    u32_arr.frombytes(padded)
    framed = b"VTBARROW" + struct.pack("<Q", len(raw_ipc)) + raw_ipc + b"TRAILING"
    assert _decode_chunks(list(iter_arrow_ipc_batches(_BufferViewSource(framed)))).equals(table)

    padded_framed = framed + (b"\x00" * ((4 - (len(framed) % 4)) % 4))
    framed_u32 = array.array("I")
    framed_u32.frombytes(padded_framed)
    assert _decode_chunks(list(iter_arrow_ipc_batches(_BufferViewSource(memoryview(framed_u32))))).equals(table)
    assert len(u32_arr) > 0

    with pytest.raises(DataError, match="truncated"):
        list(iter_arrow_ipc_batches(b"VTBARROW\x01\x02"))
    with pytest.raises(DataError, match="declares"):
        list(iter_arrow_ipc_batches(b"VTBARROW" + struct.pack("<Q", 9999) + b"short"))
    with pytest.raises(DataError, match="empty and contains no schema message"):
        list(iter_arrow_ipc_batches(b""))
    with pytest.raises(DataError, match="invalid Arrow IPC stream payload"):
        list(iter_arrow_ipc_batches(b"not-valid-arrow-ipc-data"))


def test_iter_arrow_ipc_batches_c_stream_and_unsupported_source() -> None:
    """__arrow_c_stream__ providers succeed or translate failures to DataError; unsupported types fail."""
    table = pa.Table.from_batches([_make_rich_batch(3)])
    provider = _CStreamProvider(table)
    assert _decode_chunks(list(iter_arrow_ipc_batches(provider))).equals(table)

    bad_provider = _CStreamProvider(table, fail_with=ValueError("broken stream"))
    with pytest.raises(DataError, match="failed to open Arrow C stream source"):
        list(iter_arrow_ipc_batches(bad_provider))

    with pytest.raises(DataError, match="unsupported Arrow source type"):
        list(iter_arrow_ipc_batches({"not": "arrow"}))


async def test_aiter_arrow_ipc_batches_sync_async_and_empty_branches() -> None:
    """aiter_arrow_ipc_batches handles sync sources, async iterables, empty schemas, and missing schema errors."""
    batch = _make_rich_batch(4)
    table = pa.Table.from_batches([batch])
    empty_batch = batch.slice(0, 0)

    sync_chunks = [chunk async for chunk in aiter_arrow_ipc_batches(table, max_rows=2)]
    assert len(sync_chunks) == 2
    assert _decode_chunks(sync_chunks).equals(table)

    async_mixed = _AsyncBatchSource(
        [empty_batch, batch.slice(0, 2), _table_to_ipc_bytes(pa.Table.from_batches([batch.slice(2, 2)]))]
    )
    mixed_chunks = [chunk async for chunk in aiter_arrow_ipc_batches(async_mixed)]
    assert async_mixed.closed is True
    assert _decode_chunks(mixed_chunks).equals(table)

    async_only_empty = _AsyncBatchSource([empty_batch])
    only_empty_chunks = [chunk async for chunk in aiter_arrow_ipc_batches(async_only_empty)]
    assert async_only_empty.closed is True
    assert len(only_empty_chunks) == 1
    assert _decode_chunks(only_empty_chunks).num_rows == 0

    async_empty_with_schema = _AsyncBatchSource([], schema=batch.schema)
    schema_chunks = [chunk async for chunk in aiter_arrow_ipc_batches(async_empty_with_schema)]
    assert len(schema_chunks) == 1
    assert _decode_chunks(schema_chunks).schema.equals(batch.schema)

    async_empty_no_schema = _AsyncBatchSource([])
    with pytest.raises(DataError, match="does not expose a pyarrow.Schema"):
        _ = [chunk async for chunk in aiter_arrow_ipc_batches(async_empty_no_schema)]
    assert async_empty_no_schema.closed is True


def test_load_arrow_sync_c_interface_ipc_and_error_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    """load_arrow_sync dispatches C-interface fast path, IPC multi-chunk path, empty error, and close on failure."""
    batch = _make_rich_batch(4)
    table = pa.Table.from_batches([batch])

    client = _FakeSyncClient(direct_rows=42)
    assert (
        load_arrow_sync(cast("Any", client), "events", _CStreamProvider(table), columns=("id",), schema_name="public")
        == 42
    )
    assert load_arrow_sync(cast("Any", client), "events", _CArrayProvider(batch)) == 42
    assert len(client.direct_calls) == 2

    cap = ctypes.pythonapi.PyCapsule_New
    cap.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p]
    cap.restype = ctypes.py_object
    capsule = cap(ctypes.c_void_p(1), b"arrow_array_stream", None)
    assert pg_arrow._supports_arrow_c_interface(capsule) is True
    assert pg_arrow._supports_arrow_c_interface((capsule, capsule)) is True
    assert pg_arrow._supports_arrow_c_interface(("not", "capsule")) is False

    def _gen_two(_src: Any) -> Any:
        yield raw_ipc
        yield raw_ipc

    def _gen_empty(_src: Any) -> Any:
        empty: tuple[bytes, ...] = ()
        yield from empty

    raw_ipc = _table_to_ipc_bytes(table)
    multi_copy = _FakeSyncCopyIn(b"", row_count=4)
    ipc_client = _FakeSyncClient(copy_in=multi_copy)
    monkeypatch.setattr(pg_arrow, "iter_arrow_ipc_batches", _gen_two)
    assert load_arrow_sync(cast("Any", ipc_client), "events", raw_ipc) == 4
    assert multi_copy.finished is True
    assert len(multi_copy.chunks) == 2

    failing_copy = _FakeSyncCopyIn(b"", fail_on_write=RuntimeError("copy write failed"))
    fail_client = _FakeSyncClient(copy_in=failing_copy)
    monkeypatch.setattr(pg_arrow, "iter_arrow_ipc_batches", _gen_two)
    with pytest.raises(RuntimeError, match="copy write failed"):
        load_arrow_sync(cast("Any", fail_client), "events", raw_ipc)
    assert failing_copy.closed is True

    monkeypatch.setattr(pg_arrow, "iter_arrow_ipc_batches", _gen_empty)
    with pytest.raises(DataError, match="produced no schema payload"):
        load_arrow_sync(cast("Any", ipc_client), "events", raw_ipc)


async def test_load_arrow_async_c_interface_ipc_and_async_iterables(monkeypatch: pytest.MonkeyPatch) -> None:
    """load_arrow_async covers C-interface fast path, IPC fallback, async iterables, and error cleanup."""
    batch = _make_rich_batch(4)
    table = pa.Table.from_batches([batch])
    empty_batch = batch.slice(0, 0)
    raw_ipc = _table_to_ipc_bytes(table)

    client = _FakeAsyncClient(direct_rows=99)
    assert await load_arrow_async(cast("Any", client), "events", _CStreamProvider(table), schema_name="app") == 99
    assert len(client.direct_calls) == 1

    async_c_src = _AsyncBatchSource([empty_batch, batch.slice(0, 2), batch.slice(2, 2)])
    c_iter_client = _FakeAsyncClient()
    assert await load_arrow_async(cast("Any", c_iter_client), "events", async_c_src) == 7
    assert async_c_src.closed is True
    assert c_iter_client.last_copy is not None
    assert c_iter_client.last_copy.finished is True
    assert len(c_iter_client.last_copy.arrow_writes) == 1

    async_only_empty = _AsyncBatchSource([empty_batch])
    empty_c_client = _FakeAsyncClient()
    assert await load_arrow_async(cast("Any", empty_c_client), "events", async_only_empty) == 7
    assert empty_c_client.last_copy is not None
    assert empty_c_client.last_copy.first_chunk is empty_batch

    async_ipc_src = _AsyncBatchSource([raw_ipc, raw_ipc])
    ipc_iter_client = _FakeAsyncClient()
    assert await load_arrow_async(cast("Any", ipc_iter_client), "events", async_ipc_src) == 7
    assert ipc_iter_client.last_copy is not None
    assert len(ipc_iter_client.last_copy.ipc_writes) == 1

    async_schema_only = _AsyncBatchSource([], schema=batch.schema)
    schema_client = _FakeAsyncClient()
    assert await load_arrow_async(cast("Any", schema_client), "events", async_schema_only) == 7
    assert schema_client.last_copy is not None
    assert isinstance(schema_client.last_copy.first_chunk, bytes)

    with pytest.raises(DataError, match="does not expose a pyarrow.Schema"):
        await load_arrow_async(cast("Any", schema_client), "events", _AsyncBatchSource([]))

    failing_async_copy = _FakeAsyncCopyIn(b"", fail_on_write=RuntimeError("async write boom"))
    fail_iter_client = _FakeAsyncClient(copy_in=failing_async_copy)
    fail_src = _AsyncBatchSource([batch.slice(0, 2), batch.slice(2, 2)])
    with pytest.raises(RuntimeError, match="async write boom"):
        await load_arrow_async(cast("Any", fail_iter_client), "events", fail_src)
    assert failing_async_copy.closed is True
    assert fail_src.closed is True

    async def _two_chunks(_src: Any) -> AsyncIterator[bytes]:
        yield raw_ipc
        yield raw_ipc

    non_iter_copy = _FakeAsyncCopyIn(b"", row_count=8)
    non_iter_client = _FakeAsyncClient(copy_in=non_iter_copy)
    monkeypatch.setattr(pg_arrow, "aiter_arrow_ipc_batches", _two_chunks)
    assert await load_arrow_async(cast("Any", non_iter_client), "events", raw_ipc) == 8
    assert non_iter_copy.finished is True
    assert len(non_iter_copy.ipc_writes) == 1

    fail_non_iter_copy = _FakeAsyncCopyIn(b"", fail_on_finish=RuntimeError("finish boom"))
    fail_non_iter_client = _FakeAsyncClient(copy_in=fail_non_iter_copy)
    with pytest.raises(RuntimeError, match="finish boom"):
        await load_arrow_async(cast("Any", fail_non_iter_client), "events", raw_ipc)
    assert fail_non_iter_copy.closed is True

    async def _empty_chunks(_src: Any) -> AsyncIterator[bytes]:
        empty: tuple[bytes, ...] = ()
        for chunk in empty:
            yield chunk

    monkeypatch.setattr(pg_arrow, "aiter_arrow_ipc_batches", _empty_chunks)
    with pytest.raises(DataError, match="produced no schema payload"):
        await load_arrow_async(cast("Any", non_iter_client), "events", raw_ipc)
