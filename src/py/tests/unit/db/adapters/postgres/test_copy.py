"""Unit tests for PostgreSQL native COPY protocol, Arrow loading, cancellation, and buffers."""

import asyncio
import datetime
import decimal
import struct
import sys
import threading
import time
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest

import vertebra.db.adapters.postgres._native as native_pg
from tests.unit.db.adapters.postgres._doubles.data_peers import (
    _INT4_OID,
    _PGCOPY_HEADER,
    _PGCOPY_TRAILER,
    _TEXT_OID,
    _as_coro,
    _AsyncBatchStream,
    _build_arrow_source,
    _CopyPeerState,
    _CStreamProvider,
    _expected_six_binary_tuples,
    _forbid_row_materialization,
    _large_arrow_ipc_batch,
    _running_copy_peer,
    _single_row_arrow_ipc,
    _three_arrow_batches,
    _wrap_ipc_buffer,
)
from vertebra.db.adapters.postgres._native import (
    AsyncPostgresClient,
    AsyncPostgresPool,
    SyncPostgresClient,
    SyncPostgresPool,
)
from vertebra.db.adapters.postgres.arrow import (
    aiter_arrow_ipc_batches,
    iter_arrow_ipc_batches,
    load_arrow_async,
    load_arrow_sync,
)
from vertebra.db.adapters.postgres.core import PGCOPY_BINARY_SIGNATURE, PostgreSQLCore
from vertebra.db.driver import DataError, InterfaceError, OperationalError
from vertebra.typing import MissingDependencyError, reset_dependency_cache

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator


@pytest.mark.parametrize("shape", ["table", "record_batch", "reader", "c_stream", "arrow_cursor"])
def test_load_arrow_sync_all_five_shapes_zero_row_materialization(
    shape: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify load_arrow_sync streams all 5 input shapes with 1 PGCOPY header and zero row materialization."""
    source = _build_arrow_source(shape)
    with _forbid_row_materialization(monkeypatch), _running_copy_peer() as (port, state):
        client = SyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        client.connect()
        try:
            copied = load_arrow_sync(client, "items", source)
            assert copied == 6
        finally:
            client.close()

    assert len(state.completed_copies) == 1
    copy_sql, wire_bytes, was_ambient = state.completed_copies[0]
    assert copy_sql == 'COPY "public"."items" ("id", "label") FROM STDIN (FORMAT binary)'
    assert was_ambient is True
    assert wire_bytes.startswith(_PGCOPY_HEADER)
    assert wire_bytes.endswith(_PGCOPY_TRAILER)
    assert wire_bytes.count(PGCOPY_BINARY_SIGNATURE) == 1
    assert PostgreSQLCore.decode_pgcopy_rows(wire_bytes) == _expected_six_binary_tuples()
    assert "Q:BEGIN" in state.events
    assert "Q:COMMIT" in state.events


@pytest.mark.parametrize("shape", ["table", "record_batch", "reader", "c_stream", "arrow_cursor", "async_batches"])
def test_load_arrow_async_all_shapes_zero_row_materialization(
    shape: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify load_arrow_async streams all Arrow shapes with 1 PGCOPY header and zero row materialization."""
    source = _build_arrow_source(shape)

    async def _run(port: int) -> int:
        client = AsyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        await client.connect()
        try:
            return await load_arrow_async(client, "items", source)
        finally:
            await client.close()

    with _forbid_row_materialization(monkeypatch), _running_copy_peer() as (port, state):
        copied = asyncio.run(_run(port))

    assert copied == 6
    if isinstance(source, _AsyncBatchStream):
        assert source.closed is True
    assert len(state.completed_copies) == 1
    copy_sql, wire_bytes, _ = state.completed_copies[0]
    assert copy_sql == 'COPY "public"."items" ("id", "label") FROM STDIN (FORMAT binary)'
    assert wire_bytes.count(PGCOPY_BINARY_SIGNATURE) == 1
    assert PostgreSQLCore.decode_pgcopy_rows(wire_bytes) == _expected_six_binary_tuples()
    assert "Q:BEGIN" in state.events
    assert "Q:COMMIT" in state.events


@pytest.mark.parametrize("shape", ["reader", "c_stream"])
def test_load_arrow_second_batch_streaming_barrier_and_reader_close(shape: str) -> None:
    """Verify batch 1 arrives on TCP wire before batch 2 is pulled and readers close on completion."""
    schema, batches = _three_arrow_batches()

    def _make_barrier_source(wire_evt: threading.Event, closed_evt: threading.Event) -> object:
        def _gen() -> "Iterator[pa.RecordBatch]":
            try:
                yield batches[0]
                assert wire_evt.wait(timeout=3.0), "batch 1 did not arrive over TCP before batch 2 pull"
                yield batches[1]
                yield batches[2]
            finally:
                closed_evt.set()

        if shape == "reader":
            return pa.RecordBatchReader.from_batches(schema, _gen())
        return _CStreamProvider(lambda: pa.RecordBatchReader.from_batches(schema, _gen()))

    sync_closed = threading.Event()
    with _running_copy_peer() as (port, sync_state):
        sync_src = _make_barrier_source(sync_state.first_tuple_on_wire, sync_closed)
        client = SyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        client.connect()
        try:
            assert load_arrow_sync(client, "items", sync_src) == 6
        finally:
            client.close()
    assert sync_closed.is_set()
    assert PostgreSQLCore.decode_pgcopy_rows(sync_state.completed_copies[0][1]) == _expected_six_binary_tuples()

    async_closed = threading.Event()

    async def _run_async(port: int, astate: _CopyPeerState) -> int:
        async_src = _make_barrier_source(astate.first_tuple_on_wire, async_closed)
        aclient = AsyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        await aclient.connect()
        try:
            return await load_arrow_async(aclient, "items", async_src)
        finally:
            await aclient.close()

    with _running_copy_peer() as (port, async_state):
        assert asyncio.run(_run_async(port, async_state)) == 6
    assert async_closed.is_set()
    assert PostgreSQLCore.decode_pgcopy_rows(async_state.completed_copies[0][1]) == _expected_six_binary_tuples()


@pytest.mark.parametrize("is_async", [False, True])
def test_load_arrow_empty_schema_columns_schema_name_and_ambient_transaction(is_async: bool) -> None:
    """Verify 0-row Table forwards columns + schema_name on dotted table and joins ambient transactions."""
    state = _CopyPeerState(
        catalog_rows=[
            ("analytics", "51001", "a", _INT4_OID, -1, 1),
            ("analytics", "51001", "b", _TEXT_OID, -1, 2),
            ("analytics", "51001", "ignored", _TEXT_OID, -1, 3),
        ]
    )
    empty_table = pa.table(
        {"b": pa.array([], type=pa.string()), "a": pa.array([], type=pa.int32())},
    )

    with _running_copy_peer(state) as (port, peer):
        if not is_async:
            client = SyncPostgresClient(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            client.connect()
            try:
                client.begin()
                count = load_arrow_sync(
                    client,
                    "odd.table",
                    empty_table,
                    columns=["b", "a"],
                    schema_name="analytics",
                )
                assert count == 0
                assert peer.events.count("Q:COMMIT") == 0
                assert peer.events.count("Q:BEGIN") == 1
                client.commit()
            finally:
                client.close()
        else:

            async def _run_async() -> int:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    await aclient.begin()
                    res = await load_arrow_async(
                        aclient,
                        "odd.table",
                        empty_table,
                        columns=["b", "a"],
                        schema_name="analytics",
                    )
                    assert peer.events.count("Q:COMMIT") == 0
                    assert peer.events.count("Q:BEGIN") == 1
                    await aclient.commit()
                    return res
                finally:
                    await aclient.close()

            assert asyncio.run(_run_async()) == 0

    assert state.catalog_binds == [("analytics", "odd.table")]
    assert len(state.completed_copies) == 1
    copy_sql, wire_bytes, _ = state.completed_copies[0]
    assert copy_sql == 'COPY "analytics"."odd.table" ("b", "a") FROM STDIN (FORMAT binary)'
    assert wire_bytes == _PGCOPY_HEADER + _PGCOPY_TRAILER
    assert PostgreSQLCore.decode_pgcopy_rows(wire_bytes) == []
    assert state.events.count("Q:BEGIN") == 1
    assert state.events.count("Q:COMMIT") == 1


@pytest.mark.parametrize("is_async", [False, True])
def test_load_arrow_missing_pyarrow_c_stream_succeeds_and_ipc_chunker_fails_fast(
    is_async: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify C-stream loading works with pyarrow blocked while IPC chunkers still raise MissingDependencyError."""
    schema, batches = _three_arrow_batches()
    tbl = pa.Table.from_batches(batches[:1], schema=schema)

    with _running_copy_peer() as (port, state):
        if not is_async:
            client = SyncPostgresClient(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            client.connect()
            try:
                monkeypatch.setitem(sys.modules, "pyarrow", None)
                reset_dependency_cache("pyarrow")
                try:
                    with pytest.raises(MissingDependencyError):
                        list(iter_arrow_ipc_batches(tbl))
                    assert load_arrow_sync(client, "items", tbl) == 2
                finally:
                    monkeypatch.undo()
                    reset_dependency_cache("pyarrow")
            finally:
                client.close()
        else:

            async def _run_async() -> None:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    monkeypatch.setitem(sys.modules, "pyarrow", None)
                    reset_dependency_cache("pyarrow")
                    try:
                        with pytest.raises(MissingDependencyError):
                            _ = [chunk async for chunk in aiter_arrow_ipc_batches(tbl)]
                        assert await load_arrow_async(aclient, "items", tbl) == 2
                    finally:
                        monkeypatch.undo()
                        reset_dependency_cache("pyarrow")
                finally:
                    await aclient.close()

            asyncio.run(_run_async())

    assert len(state.completed_copies) == 1


@pytest.mark.parametrize(
    "shape",
    ["table", "record_batch", "reader", "c_stream", "capsule", "async_batches"],
)
def test_load_arrow_c_data_interface_skips_pyarrow_ipc_serialization(
    shape: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Arrow C Data Interface sources never invoke pa.ipc.new_stream during sync or async COPY."""
    schema, batches = _three_arrow_batches()

    def _forbid_new_stream(*args: object, **kwargs: object) -> object:
        msg = "pa.ipc.new_stream must not be invoked for Arrow C Data Interface sources"
        raise AssertionError(msg)

    def _make_source() -> object:
        if shape == "capsule":
            return pa.Table.from_batches(batches, schema=schema).__arrow_c_stream__()
        return _build_arrow_source(shape)

    monkeypatch.setattr(pa.ipc, "new_stream", _forbid_new_stream)
    with _running_copy_peer() as (port, state):
        if shape == "async_batches":

            async def _run_async_only() -> int:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    return await load_arrow_async(aclient, "items", _make_source())
                finally:
                    await aclient.close()

            assert asyncio.run(_run_async_only()) == 6
        else:
            client = SyncPostgresClient(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            client.connect()
            try:
                assert load_arrow_sync(client, "items", _make_source()) == 6
            finally:
                client.close()

            async def _run_async() -> int:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    return await load_arrow_async(aclient, "items", _make_source())
                finally:
                    await aclient.close()

            assert asyncio.run(_run_async()) == 6

    expected_copies = 1 if shape == "async_batches" else 2
    assert len(state.completed_copies) == expected_copies
    for _, wire_bytes, _ in state.completed_copies:
        assert PostgreSQLCore.decode_pgcopy_rows(wire_bytes) == _expected_six_binary_tuples()


@pytest.mark.parametrize("is_async", [False, True])
def test_native_copy_arrow_ipc_rejects_malformed_oversize_and_accepts_buffers(is_async: bool) -> None:
    """Verify malformed and 17 MiB IPC raise DataError while memoryview/bytearray/pa.Buffer succeed."""
    schema, batches = _three_arrow_batches()
    sink1 = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink1, schema) as w1:
        w1.write_batch(batches[0])
    ipc1 = bytes(sink1.getvalue())
    sink2 = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink2, schema) as w2:
        w2.write_batch(batches[1])
    ipc2 = bytes(sink2.getvalue())

    oversize_buf = bytearray(17 * 1024 * 1024)
    oversize_view = memoryview(oversize_buf)

    with _running_copy_peer() as (port, state):
        if not is_async:
            client = SyncPostgresClient(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            client.connect()
            try:
                with pytest.raises(DataError):
                    client.copy_from_arrow("items", b"not-arrow")
                with pytest.raises(DataError):
                    client.copy_from_arrow("items", oversize_view)
                with pytest.raises((BufferError, TypeError)):
                    client.copy_from_arrow("items", memoryview(bytearray(32))[::2])
                assert state.catalog_binds == []

                with (
                    client.copy_from_arrow("items", memoryview(ipc1)) as bad_malformed,
                    pytest.raises(DataError),
                ):
                    bad_malformed.write_arrow_ipc(b"not-arrow")

                with (
                    client.copy_from_arrow("items", bytearray(ipc1)) as bad_oversize,
                    pytest.raises(DataError),
                ):
                    bad_oversize.write_arrow_ipc(oversize_view)

                with client.copy_from_arrow("items", pa.py_buffer(ipc1)) as good:
                    assert isinstance(good, native_pg.SyncPostgresCopyIn)
                    good.write_arrow_ipc(memoryview(bytearray(ipc2)))
                    inserted = good.finish()
                    assert inserted == 4
            finally:
                client.close()
        else:

            async def _run_async() -> None:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    with pytest.raises(DataError):
                        await aclient.copy_from_arrow("items", b"not-arrow")
                    with pytest.raises(DataError):
                        await aclient.copy_from_arrow("items", oversize_view)
                    with pytest.raises((BufferError, TypeError)):
                        await aclient.copy_from_arrow("items", memoryview(bytearray(32))[::2])
                    assert state.catalog_binds == []

                    async with await aclient.copy_from_arrow("items", memoryview(ipc1)) as bad_malformed:
                        with pytest.raises(DataError):
                            await bad_malformed.write_arrow_ipc(b"not-arrow")

                    async with await aclient.copy_from_arrow("items", bytearray(ipc1)) as bad_oversize:
                        with pytest.raises(DataError):
                            await bad_oversize.write_arrow_ipc(oversize_view)

                    async with await aclient.copy_from_arrow("items", pa.py_buffer(ipc1)) as good:
                        assert isinstance(good, native_pg.AsyncPostgresCopyIn)
                        await good.write_arrow_ipc(memoryview(bytearray(ipc2)))
                        inserted = await good.finish()
                        assert inserted == 4
                finally:
                    await aclient.close()

            asyncio.run(_run_async())

    assert len(state.aborted_copies) == 2
    assert len(state.completed_copies) == 1
    assert len(PostgreSQLCore.decode_pgcopy_rows(state.completed_copies[0][1])) == 4


@pytest.mark.parametrize("is_async", [False, True])
def test_load_arrow_producer_exception_aborts_and_recovers_pool(is_async: bool) -> None:
    """Verify producer exception after batch 1 sends CopyFail + ROLLBACK and recovers max_size=1 pool."""
    schema, batches = _three_arrow_batches()
    closed_evt = threading.Event()

    def _failing_gen() -> "Iterator[pa.RecordBatch]":
        try:
            yield batches[0]
            msg = "boom"
            raise RuntimeError(msg)
        finally:
            closed_evt.set()

    reader = pa.RecordBatchReader.from_batches(schema, _failing_gen())

    with _running_copy_peer() as (port, state):
        if not is_async:
            pool = SyncPostgresPool(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
                min_size=0,
                max_size=1,
            )
            try:
                c1 = pool.acquire()
                try:
                    with pytest.raises((RuntimeError, OSError), match="boom"):
                        load_arrow_sync(c1, "items", reader)
                finally:
                    c1.close()

                c2 = pool.acquire()
                try:
                    assert c2.query("SELECT 1").rows == ((1,),)
                finally:
                    c2.close()
            finally:
                pool.close()
        else:

            async def _failing_async_gen() -> "AsyncIterator[pa.RecordBatch]":
                try:
                    yield batches[0]
                    msg = "boom"
                    raise RuntimeError(msg)
                finally:
                    closed_evt.set()

            class _FailingAsyncSource:
                def __init__(self) -> None:
                    self.schema = schema

                def __aiter__(self) -> "AsyncIterator[pa.RecordBatch]":
                    return _failing_async_gen()

            async def _run_async() -> None:
                apool = AsyncPostgresPool(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                    min_size=0,
                    max_size=1,
                )
                try:
                    ac1 = await apool.acquire()
                    try:
                        with pytest.raises(RuntimeError, match="boom"):
                            await load_arrow_async(ac1, "items", _FailingAsyncSource())
                    finally:
                        await ac1.close()

                    ac2 = await apool.acquire()
                    try:
                        res = await ac2.query("SELECT 1")
                        assert res.rows == ((1,),)
                    finally:
                        await ac2.close()
                finally:
                    await apool.close()

            asyncio.run(_run_async())

    assert closed_evt.is_set()
    assert state.completed_copies == []
    assert len(state.aborted_copies) == 1
    assert "Q:ROLLBACK" in state.events
    assert "Q:COMMIT" not in state.events


def test_native_copy_to_binary_rows_early_break_and_cancel_recover_pool() -> None:
    """Verify binary copy_to yields tuple[bytes | None, ...] and early break/cancel recovers max_size=1 pool."""
    expected_rows: list[tuple[bytes | None, ...]] = [
        (struct.pack("!i", 10), b"alpha"),
        (struct.pack("!i", 20), None),
        (struct.pack("!i", 30), b""),
    ]

    full_state = _CopyPeerState(copy_out_rows=expected_rows)
    with _running_copy_peer(full_state) as (port, _):
        client = SyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        client.connect()
        try:
            with client.copy_to("COPY items TO STDOUT (FORMAT binary)") as copy_out:
                assert isinstance(copy_out, native_pg.SyncPostgresCopyOut)
                rows = list(copy_out)
            copy_out.close()
            assert rows == expected_rows
            assert client.query("SELECT 1").rows == ((1,),)
        finally:
            client.close()

    break_state = _CopyPeerState(copy_out_rows=expected_rows, stall_copy_out_after_row1=True)
    with _running_copy_peer(break_state) as (port, peer):
        pool = SyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            min_size=0,
            max_size=1,
        )
        try:
            c1 = pool.acquire()
            try:
                with c1.copy_to("COPY items TO STDOUT (FORMAT binary)") as copy_out:
                    first = next(copy_out)
                    assert first == expected_rows[0]
            finally:
                c1.close()
            assert len(peer.cancels) == 1

            c2 = pool.acquire()
            try:
                assert c2.query("SELECT 1").rows == ((1,),)
            finally:
                c2.close()
        finally:
            pool.close()

    async_cancel_state = _CopyPeerState(copy_out_rows=expected_rows, stall_copy_out_after_row1=True)

    async def _exercise_async_copy_to(port: int) -> None:
        apool = AsyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            min_size=0,
            max_size=1,
        )
        try:
            ac1 = await apool.acquire()
            try:
                async with await ac1.copy_to("COPY items TO STDOUT (FORMAT binary)") as copy_out:
                    assert isinstance(copy_out, native_pg.AsyncPostgresCopyOut)
                    row1 = await anext(copy_out)
                    assert row1 == expected_rows[0]
                    row2_task = asyncio.create_task(_as_coro(anext(copy_out)))
                    await asyncio.sleep(0)
                    row2_task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await row2_task
            finally:
                await ac1.close()

            ac2 = await apool.acquire()
            try:
                res = await ac2.query("SELECT 1")
                assert res.rows == ((1,),)
            finally:
                await ac2.close()
        finally:
            await apool.close()

    with _running_copy_peer(async_cancel_state) as (port, apeer):
        asyncio.run(_exercise_async_copy_to(port))
    assert len(apeer.cancels) >= 1


@pytest.mark.parametrize("stage", ["preflight", "start_copy_in"])
def test_native_copy_from_arrow_async_cancel_mid_preflight_and_mid_start_recovers_pool(stage: str) -> None:
    """Verify cancelling copy_from_arrow(..., schema_name='analytics') mid-preflight or mid-start recovers pool."""
    schema, batches = _three_arrow_batches()
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_batch(batches[0])
    first_ipc = bytes(sink.getvalue())

    state = _CopyPeerState(
        catalog_rows=[
            ("analytics", "61001", "id", _INT4_OID, -1, 1),
            ("analytics", "61001", "label", _TEXT_OID, -1, 2),
        ],
        stall_first_preflight=(stage == "preflight"),
        stall_first_copy_in=(stage == "start_copy_in"),
    )
    trigger_evt = state.preflight_entered if stage == "preflight" else state.copy_in_entered

    async def _run_cancel(port: int) -> None:
        apool = AsyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            min_size=0,
            max_size=1,
        )
        try:
            ac1 = await apool.acquire()
            try:
                task = asyncio.create_task(
                    _as_coro(ac1.copy_from_arrow("items", first_ipc, schema_name="analytics")),
                )
                await asyncio.sleep(0)
                entered = await asyncio.to_thread(trigger_evt.wait, 3.0)
                assert entered
                task.cancel()
                with pytest.raises((asyncio.CancelledError, OperationalError)):
                    await task
            finally:
                await ac1.close()

            ac2 = await apool.acquire()
            try:
                res = await ac2.query("SELECT 1")
                assert res.rows == ((1,),)
            finally:
                await ac2.close()
        finally:
            await apool.close()

    with _running_copy_peer(state) as (port, peer):
        asyncio.run(_run_cancel(port))

    assert peer.completed_copies == []
    assert len(peer.cancels) >= 1
    if stage == "preflight":
        assert not any(ev.startswith("Q:COPY ") for ev in peer.events)


@pytest.mark.parametrize("is_async", [False, True])
def test_native_copy_from_binary_write_rows_and_unhandled_exit_abort(is_async: bool) -> None:
    """Verify SyncPostgresCopyIn/AsyncPostgresCopyIn write(rows, oids), finish(), and abort on unhandled exit."""
    copy_sql = 'COPY "public"."items" ("id", "label") FROM STDIN (FORMAT binary)'
    rows: list[tuple[int, str | None]] = [(1, "one"), (2, None), (3, "three")]
    oids = [_INT4_OID, _TEXT_OID]

    with _running_copy_peer() as (port, state):
        if not is_async:
            client = SyncPostgresClient(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            client.connect()
            try:
                with client.copy_from(copy_sql) as copy_in:
                    assert isinstance(copy_in, native_pg.SyncPostgresCopyIn)
                    copy_in.write(rows[:2], oids)
                    copy_in.write(rows[2:], oids)
                    assert copy_in.finish() == 3
                copy_in.close()

                with pytest.raises(RuntimeError, match="abort-sync"), client.copy_from(copy_sql) as aborted:
                    aborted.write([(99, "discard")], oids)
                    raise RuntimeError("abort-sync")

                assert client.query("SELECT 1").rows == ((1,),)
            finally:
                client.close()
        else:

            async def _run_async() -> None:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    async with await aclient.copy_from(copy_sql) as copy_in:
                        assert isinstance(copy_in, native_pg.AsyncPostgresCopyIn)
                        await copy_in.write(rows[:2], oids)
                        await copy_in.write(rows[2:], oids)
                        assert await copy_in.finish() == 3
                    await copy_in.aclose()

                    with pytest.raises(RuntimeError, match="abort-async"):
                        async with await aclient.copy_from(copy_sql) as aborted:
                            await aborted.write([(99, "discard")], oids)
                            raise RuntimeError("abort-async")

                    res = await aclient.query("SELECT 1")
                    assert res.rows == ((1,),)
                finally:
                    await aclient.close()

            asyncio.run(_run_async())

    assert len(state.completed_copies) == 1
    assert PostgreSQLCore.decode_pgcopy_rows(state.completed_copies[0][1]) == [
        (struct.pack("!i", 1), b"one"),
        (struct.pack("!i", 2), None),
        (struct.pack("!i", 3), b"three"),
    ]
    assert len(state.aborted_copies) == 1
    assert "Q:ROLLBACK" in state.events


def test_native_copy_overlapping_and_post_close_raise_interface_error() -> None:
    """Verify overlapping async handle calls and post-close/finish calls raise InterfaceError immediately."""
    state = _CopyPeerState(
        copy_out_rows=[(struct.pack("!i", 1), b"a"), (struct.pack("!i", 2), b"b")],
        stall_copy_out_after_row1=True,
        hold_finish_until_released=True,
    )
    copy_in_sql = 'COPY "public"."items" ("id", "label") FROM STDIN (FORMAT binary)'

    async def _exercise(port: int) -> None:
        c_in = AsyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        await c_in.connect()
        try:
            copy_in = await c_in.copy_from(copy_in_sql)
            await copy_in.write([(1, "ok")], [_INT4_OID, _TEXT_OID])
            finish_fut = asyncio.create_task(_as_coro(copy_in.finish()))
            await asyncio.sleep(0)
            assert await asyncio.to_thread(state.finish_entered.wait, 3.0)
            with pytest.raises(InterfaceError):
                await copy_in.write([(2, "overlap")], [_INT4_OID, _TEXT_OID])
            with pytest.raises(InterfaceError):
                await copy_in.write_arrow_ipc(b"overlap")
            with pytest.raises(InterfaceError):
                await copy_in.finish()
            state.signal_release_finish()
            assert await finish_fut == 1

            await copy_in.aclose()
            with pytest.raises(InterfaceError):
                await copy_in.write([(3, "closed")], [_INT4_OID, _TEXT_OID])
            with pytest.raises(InterfaceError):
                await copy_in.write_arrow_ipc(b"closed")
            with pytest.raises(InterfaceError):
                await copy_in.finish()
        finally:
            await c_in.close()

        c_out = AsyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        await c_out.connect()
        try:
            copy_out = await c_out.copy_to("COPY items TO STDOUT (FORMAT binary)")
            assert await anext(copy_out) == (struct.pack("!i", 1), b"a")
            next_task = asyncio.create_task(_as_coro(anext(copy_out)))
            await asyncio.sleep(0)
            with pytest.raises(InterfaceError):
                await anext(copy_out)
            next_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await next_task
            await copy_out.aclose()
            await copy_out.aclose()
            with pytest.raises(InterfaceError):
                await anext(copy_out)
        finally:
            await c_out.close()

    with _running_copy_peer(state) as (port, _):
        asyncio.run(_exercise(port))


@pytest.mark.parametrize("op_kind", ["finish", "write_arrow_ipc"])
def test_native_copy_async_cancel_finish_and_write_recovers_pool(op_kind: str) -> None:
    """Verify cancelling copy_in.finish() or write_arrow_ipc() recovers a max_size=1 pool without aclose."""
    schema, batches = _three_arrow_batches()
    sink1 = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink1, schema) as w1:
        w1.write_batch(batches[0])
    ipc1 = bytes(sink1.getvalue())
    ipc2 = _large_arrow_ipc_batch() if op_kind == "write_arrow_ipc" else b""

    state = _CopyPeerState(
        hold_finish_until_released=(op_kind == "finish"),
        stall_copy_data_after_frames=2 if op_kind == "write_arrow_ipc" else None,
    )

    async def _exercise(port: int) -> None:
        apool = AsyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            connect_timeout=0.35,
            min_size=0,
            max_size=1,
        )
        try:
            ac1 = await apool.acquire()
            try:
                copy_in = await ac1.copy_from_arrow("items", ipc1)
                if op_kind == "finish":
                    fut = asyncio.create_task(_as_coro(copy_in.finish()))
                    await asyncio.sleep(0)
                    assert await asyncio.to_thread(state.finish_entered.wait, 3.0)
                    fut.cancel()
                    with pytest.raises((asyncio.CancelledError, OperationalError)):
                        await fut
                else:
                    started_ev = asyncio.Event()
                    fut = asyncio.create_task(_as_coro(copy_in.write_arrow_ipc(ipc2), started_ev))
                    await asyncio.wait_for(started_ev.wait(), timeout=2.0)
                    assert await asyncio.to_thread(state.copy_data_stalled.wait, 2.0)
                    await asyncio.sleep(0)
                    assert not fut.done()
                    fut.cancel()
                    with pytest.raises((asyncio.CancelledError, OperationalError)):
                        await fut
                    del copy_in
            finally:
                await ac1.close()

            ac2 = await apool.acquire()
            try:
                res = await ac2.query("SELECT 1")
                assert res.rows == ((1,),)
            finally:
                await ac2.close()
        finally:
            state.signal_release_finish()
            await apool.close()

    with _running_copy_peer(state) as (port, peer):
        asyncio.run(_exercise(port))

    assert peer.completed_copies == []


@pytest.mark.parametrize(
    "blocked_step",
    ["write_arrow_ipc", "write_rows", "finish_copy_done", "finish_commit"],
)
def test_async_copy_from_unresponsive_cancel_retains_pool_slot_until_close(
    blocked_step: str,
) -> None:
    """Verify unresponsive CancelRequest during async CopyIn retires socket cleanly while retaining max_size=1 pool permit until close()."""
    first_ipc = _single_row_arrow_ipc()
    large_ipc = _large_arrow_ipc_batch() if blocked_step == "write_arrow_ipc" else b""
    large_rows = [(idx, "r" * 32768) for idx in range(384)] if blocked_step == "write_rows" else []
    stall_frames: int | None = None
    if blocked_step == "write_arrow_ipc":
        stall_frames = 2
    elif blocked_step == "write_rows":
        stall_frames = 0

    peer_state = _CopyPeerState(
        ignore_cancel_request=True,
        stall_copy_data_after_frames=stall_frames,
        hold_finish_until_released=(blocked_step == "finish_copy_done"),
        hold_commit_until_released=(blocked_step == "finish_commit"),
    )

    async def _run(port: int, state: _CopyPeerState) -> None:
        pool = AsyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            connect_timeout=0.25,
            acquire_timeout=0.2,
            min_size=0,
            max_size=1,
        )
        try:
            ac1 = await pool.acquire()
            try:
                if blocked_step == "write_rows":
                    copy_in = await ac1.copy_from('COPY "public"."items" ("id", "label") FROM STDIN (FORMAT binary)')
                    started_ev = asyncio.Event()
                    blocked_task: asyncio.Task[Any] = asyncio.create_task(
                        _as_coro(copy_in.write(large_rows, [_INT4_OID, _TEXT_OID]), started_ev),
                    )
                    await asyncio.wait_for(started_ev.wait(), timeout=2.0)
                    assert await asyncio.to_thread(state.copy_data_stalled.wait, 2.0)
                    await asyncio.sleep(0)
                    assert not blocked_task.done()
                elif blocked_step == "write_arrow_ipc":
                    copy_in = await ac1.copy_from_arrow("items", first_ipc)
                    started_ev = asyncio.Event()
                    blocked_task = asyncio.create_task(
                        _as_coro(copy_in.write_arrow_ipc(large_ipc), started_ev),
                    )
                    await asyncio.wait_for(started_ev.wait(), timeout=2.0)
                    assert await asyncio.to_thread(state.copy_data_stalled.wait, 2.0)
                    await asyncio.sleep(0)
                    assert not blocked_task.done()
                elif blocked_step == "finish_copy_done":
                    copy_in = await ac1.copy_from_arrow("items", first_ipc)
                    blocked_task = asyncio.create_task(_as_coro(copy_in.finish()))
                    await asyncio.sleep(0)
                    assert await asyncio.to_thread(state.finish_entered.wait, 2.0)
                else:
                    copy_in = await ac1.copy_from_arrow("items", first_ipc)
                    blocked_task = asyncio.create_task(_as_coro(copy_in.finish()))
                    await asyncio.sleep(0)
                    assert await asyncio.to_thread(state.commit_entered.wait, 2.0)

                blocked_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await blocked_task
                assert await asyncio.to_thread(state.cancel_received.wait, 3.0)
                await asyncio.sleep(0)

                with pytest.raises(InterfaceError):
                    await copy_in.finish()
                with pytest.raises(OperationalError):
                    await pool.acquire()
            finally:
                await ac1.close()

            ac2 = await pool.acquire()
            try:
                assert (await ac2.query("SELECT 1")).rows == ((1,),)
            finally:
                await ac2.close()
        finally:
            state.signal_release_finish()
            await pool.close()

    with _running_copy_peer(peer_state) as (port, state):
        asyncio.run(_run(port, state))

    assert len(state.cancels) == 1
    assert state.aborted_copies == []
    assert state.startup_connections == 2


@pytest.mark.parametrize(
    ("blocked_step", "recovery"),
    [
        ("finish", "rollback_then_close"),
        ("finish", "close_directly"),
        ("write_arrow_ipc", "rollback_then_close"),
    ],
)
def test_async_copy_from_ambient_tx_unresponsive_cancel_marks_ambient_failed(
    blocked_step: str,
    recovery: str,
) -> None:
    """Verify cancelled CopyIn inside ambient begin() with ignored CancelRequest enforces ambient_cancel_failed until rollback/close."""
    first_ipc = _single_row_arrow_ipc()
    large_ipc = _large_arrow_ipc_batch() if blocked_step == "write_arrow_ipc" else b""
    peer_state = _CopyPeerState(
        ignore_cancel_request=True,
        stall_copy_data_after_frames=2 if blocked_step == "write_arrow_ipc" else None,
        hold_finish_until_released=(blocked_step == "finish"),
    )

    async def _run(port: int, state: _CopyPeerState) -> None:
        pool = AsyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            connect_timeout=0.25,
            acquire_timeout=0.2,
            min_size=0,
            max_size=1,
        )
        try:
            ac1 = await pool.acquire()
            try:
                await ac1.begin()
                copy_in = await ac1.copy_from_arrow("items", first_ipc)
                if blocked_step == "finish":
                    task: asyncio.Task[Any] = asyncio.create_task(_as_coro(copy_in.finish()))
                    await asyncio.sleep(0)
                    assert await asyncio.to_thread(state.finish_entered.wait, 2.0)
                else:
                    started_ev = asyncio.Event()
                    task = asyncio.create_task(_as_coro(copy_in.write_arrow_ipc(large_ipc), started_ev))
                    await asyncio.wait_for(started_ev.wait(), timeout=2.0)
                    assert await asyncio.to_thread(state.copy_data_stalled.wait, 2.0)
                    await asyncio.sleep(0)
                    assert not task.done()

                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

                with pytest.raises(InterfaceError, match="ambient transaction failed"):
                    await ac1.commit()
                with pytest.raises(InterfaceError, match="ambient transaction failed"):
                    await ac1.query("SELECT 1")
                with pytest.raises(OperationalError):
                    await pool.acquire()

                if recovery == "rollback_then_close":
                    await ac1.rollback()
                    with pytest.raises(OperationalError):
                        await pool.acquire()
            finally:
                await ac1.close()

            ac2 = await pool.acquire()
            try:
                assert (await ac2.query("SELECT 1")).rows == ((1,),)
            finally:
                await ac2.close()
        finally:
            state.signal_release_finish()
            await pool.close()

    with _running_copy_peer(peer_state) as (port, state):
        asyncio.run(_run(port, state))

    assert len(state.cancels) == 1
    assert state.aborted_copies == []
    assert "Q:COMMIT" not in state.events
    assert state.startup_connections == 2


@pytest.mark.parametrize(
    ("blocked_step", "ambient_tx"),
    [
        ("finish_copy_done", False),
        ("finish_copy_done", True),
        ("finish_commit", False),
        ("write_arrow_ipc", False),
    ],
)
def test_sync_copy_from_out_of_band_cancel_unresponsive_peer_bounds_and_retires(
    blocked_step: str,
    ambient_tx: bool,
) -> None:
    """Verify SyncPostgresClient.cancel() unblocks SyncPostgresCopyIn within connect_timeout when peer ignores CancelRequest."""
    first_ipc = _single_row_arrow_ipc()
    large_ipc = _large_arrow_ipc_batch() if blocked_step == "write_arrow_ipc" else b""
    peer_state = _CopyPeerState(
        ignore_cancel_request=True,
        stall_copy_data_after_frames=2 if blocked_step == "write_arrow_ipc" else None,
        hold_finish_until_released=(blocked_step == "finish_copy_done"),
        hold_commit_until_released=(blocked_step == "finish_commit"),
    )

    with _running_copy_peer(peer_state) as (port, state):
        pool = SyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            connect_timeout=0.25,
            acquire_timeout=0.2,
            min_size=0,
            max_size=1,
        )
        try:
            c1 = pool.acquire()
            canceller: threading.Thread | None = None
            try:
                if ambient_tx:
                    c1.begin()
                copy_in = c1.copy_from_arrow("items", first_ipc)

                def _cancel_when_blocked() -> None:
                    if blocked_step == "finish_copy_done":
                        assert state.finish_entered.wait(timeout=2.0)
                    elif blocked_step == "finish_commit":
                        assert state.commit_entered.wait(timeout=2.0)
                    else:
                        assert state.copy_data_stalled.wait(timeout=2.0)
                    c1.cancel()

                canceller = threading.Thread(target=_cancel_when_blocked, daemon=True)
                canceller.start()
                started = time.monotonic()
                with pytest.raises(OperationalError):
                    if blocked_step == "write_arrow_ipc":
                        copy_in.write_arrow_ipc(large_ipc)
                    else:
                        copy_in.finish()
                elapsed = time.monotonic() - started
                assert elapsed < 3.0
                canceller.join(timeout=2.0)

                with pytest.raises(OperationalError):
                    pool.acquire()

                if ambient_tx:
                    with pytest.raises(InterfaceError, match="ambient transaction failed"):
                        c1.commit()
                    with pytest.raises(InterfaceError, match="ambient transaction failed"):
                        c1.query("SELECT 1")
                    c1.rollback()
            finally:
                c1.close()
                if canceller is not None:
                    canceller.join(timeout=2.0)

            c2 = pool.acquire()
            try:
                assert c2.query("SELECT 1").rows == ((1,),)
            finally:
                c2.close()
        finally:
            state.signal_release_finish()
            pool.close()

    assert len(state.cancels) == 1
    assert state.aborted_copies == []
    assert state.startup_connections == 2


@pytest.mark.parametrize(
    "scenario",
    [
        "copy_in_aclose",
        "copy_in_aexit",
        "copy_out_aclose",
        "unawaited_bad_ipc_bytes",
        "unawaited_bad_ipc_type",
        "unawaited_bad_write_rows",
    ],
)
def test_async_copy_cancelled_aclose_and_unawaited_bad_write_sync_with_client_close(
    scenario: str,
) -> None:
    """Verify cancelled CopyIn/CopyOut aclose/__aexit__ and dropped unawaited bad write awaitables do not abort cleanup before client.close()."""
    first_ipc = _single_row_arrow_ipc()
    copy_out_rows: list[tuple[bytes | None, ...]] = [
        (struct.pack("!i", 1), b"a"),
        (struct.pack("!i", 2), b"b"),
    ]
    peer_state = _CopyPeerState(
        copy_out_rows=copy_out_rows,
        hold_copy_fail_until_cancel=scenario in ("copy_in_aclose", "copy_in_aexit"),
        wait_for_abort_sync=scenario in ("copy_in_aclose", "copy_in_aexit"),
        stall_copy_out_after_row1=(scenario == "copy_out_aclose"),
        hold_copy_out_cancel_reply=(scenario == "copy_out_aclose"),
    )

    async def _run(port: int, state: _CopyPeerState) -> None:
        pool = AsyncPostgresPool(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
            connect_timeout=5.0,
            acquire_timeout=1.0,
            min_size=0,
            max_size=1,
        )
        try:
            ac1 = await pool.acquire()
            try:
                if scenario == "copy_in_aclose":
                    copy_in = await ac1.copy_from_arrow("items", first_ipc)
                    t_close = asyncio.create_task(_as_coro(copy_in.aclose()))
                    await asyncio.sleep(0)
                    assert await asyncio.to_thread(state.copy_fail_entered.wait, 2.0)
                    t_close.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await t_close
                    state.abort_sync.set()
                elif scenario == "copy_in_aexit":
                    copy_in = await ac1.copy_from_arrow("items", first_ipc)

                    async def _exit_scope() -> None:
                        async with copy_in:
                            pass

                    t_exit = asyncio.create_task(_exit_scope())
                    await asyncio.sleep(0)
                    assert await asyncio.to_thread(state.copy_fail_entered.wait, 2.0)
                    t_exit.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await t_exit
                    state.abort_sync.set()
                elif scenario == "copy_out_aclose":
                    copy_out = await ac1.copy_to("COPY items TO STDOUT (FORMAT binary)")
                    row1 = await anext(copy_out)
                    assert row1 == copy_out_rows[0]
                    started_ev = asyncio.Event()
                    t_out_close = asyncio.create_task(_as_coro(copy_out.aclose(), started_ev))
                    await asyncio.wait_for(started_ev.wait(), timeout=2.0)
                    assert await asyncio.to_thread(state.cancel_received.wait, 2.0)
                    t_out_close.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await t_out_close
                    state.allow_cancel_reply.set()
                elif scenario == "unawaited_bad_ipc_bytes":
                    copy_in = await ac1.copy_from_arrow("items", first_ipc)
                    unawaited_ipc = copy_in.write_arrow_ipc(b"bad")
                    del unawaited_ipc
                elif scenario == "unawaited_bad_ipc_type":
                    copy_in = await ac1.copy_from_arrow("items", first_ipc)
                    bad_arg: Any = 12345
                    unawaited_type = copy_in.write_arrow_ipc(bad_arg)
                    del unawaited_type
                else:
                    copy_in = await ac1.copy_from('COPY "public"."items" ("id", "label") FROM STDIN (FORMAT binary)')
                    bad_rows: Any = "not_rows"
                    unawaited_rows = copy_in.write(bad_rows, [_INT4_OID, _TEXT_OID])
                    del unawaited_rows
            finally:
                state.abort_sync.set()
                state.allow_cancel_reply.set()
                await ac1.close()

            ac2 = await pool.acquire()
            try:
                assert (await ac2.query("SELECT 1")).rows == ((1,),)
            finally:
                await ac2.close()
        finally:
            await pool.close()

    with _running_copy_peer(peer_state) as (port, state):
        asyncio.run(_run(port, state))

    if scenario == "copy_out_aclose":
        assert len(state.cancels) >= 1
        assert state.startup_connections == 2
    else:
        assert len(state.aborted_copies) == 1
        assert ("Q:ROLLBACK" in state.events) or (state.startup_connections == 2)


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(
    "buf_kind",
    ["bytes", "bytearray", "writable_mv", "sliced_writable_mv", "readonly_mv", "writable_pa_buffer"],
)
def test_copy_from_arrow_writable_and_readonly_buffers_roundtrip(
    is_async: bool,
    buf_kind: str,
) -> None:
    """Verify copy_from_arrow and write_arrow_ipc safely extract bytes, bytearray, read-only, and writable buffer views."""
    schema, batches = _three_arrow_batches()
    sink1 = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink1, schema) as w1:
        w1.write_batch(batches[0])
    sink2 = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink2, schema) as w2:
        w2.write_batch(batches[1])
        w2.write_batch(batches[2])
    raw1 = bytes(sink1.getvalue())
    raw2 = bytes(sink2.getvalue())

    anchor1, buf1 = _wrap_ipc_buffer(raw1, buf_kind)
    anchor2, buf2 = _wrap_ipc_buffer(raw2, buf_kind)

    with _running_copy_peer() as (port, state):
        if not is_async:
            client = SyncPostgresClient(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            client.connect()
            try:
                copy_in = client.copy_from_arrow("items", buf1)
                copy_in.write_arrow_ipc(buf2)
                assert copy_in.finish() == 6
            finally:
                client.close()
        else:

            async def _run_async() -> int:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    acopy = await aclient.copy_from_arrow("items", buf1)
                    await acopy.write_arrow_ipc(buf2)
                    return await acopy.finish()
                finally:
                    await aclient.close()

            assert asyncio.run(_run_async()) == 6

    _ = (anchor1, anchor2)
    assert len(state.completed_copies) == 1
    assert PostgreSQLCore.decode_pgcopy_rows(state.completed_copies[0][1]) == _expected_six_binary_tuples()


@pytest.mark.parametrize(
    ("bad_kind", "expected_exc"),
    [
        ("oversized_bytearray", DataError),
        ("oversized_writable_mv", DataError),
        ("oversized_writable_pa_buffer", DataError),
        ("strided_writable_mv", BufferError),
    ],
)
def test_copy_from_arrow_writable_buffer_size_cap_and_strided_rejection(
    bad_kind: str,
    expected_exc: type[BaseException],
) -> None:
    """Verify >16 MiB bytearray/writable buffer views raise DataError and strided writable views raise BufferError with zero initial frames."""
    first_ipc = _single_row_arrow_ipc()
    oversized_len = 16 * 1024 * 1024 + 1
    if bad_kind == "oversized_bytearray":
        anchor: Any = bytearray(oversized_len)
        bad_buf: Any = anchor
    elif bad_kind == "oversized_writable_mv":
        anchor = bytearray(oversized_len)
        bad_buf = memoryview(anchor)
    elif bad_kind == "oversized_writable_pa_buffer":
        anchor = bytearray(oversized_len)
        bad_buf = pa.py_buffer(anchor)
    else:
        anchor = bytearray(b"abcdefgh")
        bad_buf = memoryview(anchor)[::2]

    with _running_copy_peer() as (port, state):
        client = SyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        client.connect()
        try:
            with pytest.raises(expected_exc):
                client.copy_from_arrow("items", bad_buf)
            assert state.post_ready_frames == 0

            copy_in = client.copy_from_arrow("items", first_ipc)
            with pytest.raises(expected_exc):
                copy_in.write_arrow_ipc(bad_buf)
            assert client.query("SELECT 1").rows == ((1,),)
        finally:
            client.close()

    _ = anchor
    assert len(state.aborted_copies) == 1


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("tz_name", ["America/New_York", "+05:30"])
@pytest.mark.parametrize("container_kind", ["list_large", "large_list_view"])
def test_load_arrow_pgcopy_numeric_temporal_u32_and_large_view_arrays_roundtrip(
    is_async: bool,
    tz_name: str,
    container_kind: str,
) -> None:
    """Verify binary COPY round-trip across NUMERIC, TIMESTAMPTZ/TIMESTAMP/TIME, OID/XID/CID/REGPROC, and Large/View arrays."""
    catalog_rows = [
        ("public", "41002", "num_utf8", 1700, -1, 1),
        ("public", "41002", "num_d128", 1700, -1, 2),
        ("public", "41002", "num_d256", 1700, -1, 3),
        ("public", "41002", "num_arr", 1231, -1, 4),
        ("public", "41002", "tstz", 1184, -1, 5),
        ("public", "41002", "ts_naive", 1114, -1, 6),
        ("public", "41002", "tod", 1083, -1, 7),
        ("public", "41002", "u_oid", 26, -1, 8),
        ("public", "41002", "u_xid", 28, -1, 9),
        ("public", "41002", "u_cid", 29, -1, 10),
        ("public", "41002", "u_regproc", 24, -1, 11),
        ("public", "41002", "txt_arr", 1009, -1, 12),
        ("public", "41002", "bin_arr", 1001, -1, 13),
        ("public", "41002", "oid_arr", 1028, -1, 14),
    ]
    if container_kind == "list_large":
        num_arr_type = pa.list_(pa.large_string())
        txt_arr_type = pa.list_(pa.large_string())
        bin_arr_type = pa.list_(pa.large_binary())
        oid_arr_type = pa.list_(pa.uint32())
        num_utf8_type = pa.large_string()
    else:
        num_arr_type = pa.large_list(pa.string_view())
        txt_arr_type = pa.large_list(pa.string_view())
        bin_arr_type = pa.large_list(pa.binary_view())
        oid_arr_type = pa.large_list(pa.uint32())
        num_utf8_type = pa.string_view()

    schema = pa.schema(
        [
            pa.field("num_utf8", num_utf8_type, nullable=True),
            pa.field("num_d128", pa.decimal128(18, 4), nullable=True),
            pa.field("num_d256", pa.decimal256(42, 3), nullable=True),
            pa.field("num_arr", num_arr_type, nullable=True),
            pa.field("tstz", pa.timestamp("us", tz=tz_name), nullable=True),
            pa.field("ts_naive", pa.timestamp("us", tz=None), nullable=True),
            pa.field("tod", pa.time64("us"), nullable=True),
            pa.field("u_oid", pa.uint32(), nullable=True),
            pa.field("u_xid", pa.uint32(), nullable=True),
            pa.field("u_cid", pa.uint32(), nullable=True),
            pa.field("u_regproc", pa.uint32(), nullable=True),
            pa.field("txt_arr", txt_arr_type, nullable=True),
            pa.field("bin_arr", bin_arr_type, nullable=True),
            pa.field("oid_arr", oid_arr_type, nullable=True),
        ]
    )

    dt_utc = datetime.datetime(2026, 5, 1, 12, 30, 45, 123456, tzinfo=datetime.UTC)
    dt_naive = datetime.datetime(2026, 5, 1, 12, 30, 45, 654321)
    empty_batch = pa.RecordBatch.from_pylist([], schema=schema)
    all_null_batch = pa.RecordBatch.from_arrays(
        [pa.array([None, None], type=field.type) for field in schema],
        schema=schema,
    )
    data_batch = pa.record_batch(
        {
            "num_utf8": pa.array(["123.4500", "NaN"], type=num_utf8_type),
            "num_d128": pa.array(
                [decimal.Decimal("12.3450"), decimal.Decimal("-0.0005")],
                type=pa.decimal128(18, 4),
            ),
            "num_d256": pa.array(
                [decimal.Decimal("12345678901234567890.125"), None],
                type=pa.decimal256(42, 3),
            ),
            "num_arr": pa.array([["1.25", None], []], type=num_arr_type),
            "tstz": pa.array([dt_utc, None], type=pa.timestamp("us", tz=tz_name)),
            "ts_naive": pa.array([dt_naive, None], type=pa.timestamp("us", tz=None)),
            "tod": pa.array([datetime.time(14, 30, 5, 123456), None], type=pa.time64("us")),
            "u_oid": pa.array([4_294_967_295, 0], type=pa.uint32()),
            "u_xid": pa.array([4_000_000_000, 1], type=pa.uint32()),
            "u_cid": pa.array([7, None], type=pa.uint32()),
            "u_regproc": pa.array([1247, None], type=pa.uint32()),
            "txt_arr": pa.array([["alpha", None], []], type=txt_arr_type),
            "bin_arr": pa.array([[b"\x00\x01", b""], []], type=bin_arr_type),
            "oid_arr": pa.array([[4_294_967_295, 42], []], type=oid_arr_type),
        },
        schema=schema,
    )
    reader = pa.RecordBatchReader.from_batches(schema, [empty_batch, all_null_batch, data_batch])

    peer_state = _CopyPeerState(catalog_rows=catalog_rows)
    with _running_copy_peer(peer_state) as (port, state):
        if not is_async:
            client = SyncPostgresClient(
                host="127.0.0.1",
                port=port,
                user="postgres",
                database="appdb",
                sslmode="disable",
                channel_binding="disable",
            )
            client.connect()
            try:
                copied = load_arrow_sync(client, "items", reader)
            finally:
                client.close()
        else:

            async def _run_async() -> int:
                aclient = AsyncPostgresClient(
                    host="127.0.0.1",
                    port=port,
                    user="postgres",
                    database="appdb",
                    sslmode="disable",
                    channel_binding="disable",
                )
                await aclient.connect()
                try:
                    return await load_arrow_async(aclient, "items", reader)
                finally:
                    await aclient.close()

            copied = asyncio.run(_run_async())

    assert copied == 4
    assert len(state.completed_copies) == 1
    _, wire_bytes, _ = state.completed_copies[0]
    assert wire_bytes.count(PGCOPY_BINARY_SIGNATURE) == 1
    decoded = PostgreSQLCore.decode_pgcopy_rows(wire_bytes)
    assert len(decoded) == 4
    assert decoded[0] == (None,) * 14
    assert decoded[1] == (None,) * 14
    assert decoded[2][7] == struct.pack("!I", 4_294_967_295)
    assert decoded[2][8] == struct.pack("!I", 4_000_000_000)
    assert decoded[2][9] == struct.pack("!I", 7)
    assert decoded[2][10] == struct.pack("!I", 1247)
    pg_epoch = datetime.datetime(2000, 1, 1, 0, 0, 0, tzinfo=datetime.UTC)
    expected_tstz_us = int((dt_utc - pg_epoch).total_seconds() * 1_000_000)
    expected_ts_us = int((dt_naive - pg_epoch.replace(tzinfo=None)).total_seconds() * 1_000_000)
    expected_tod_us = (14 * 3600 + 30 * 60 + 5) * 1_000_000 + 123456
    assert decoded[2][4] == struct.pack("!q", expected_tstz_us)
    assert decoded[2][5] == struct.pack("!q", expected_ts_us)
    assert decoded[2][6] == struct.pack("!q", expected_tod_us)
    assert decoded[3][11] == struct.pack("!iii", 0, 0, 25)
    assert decoded[3][12] == struct.pack("!iii", 0, 0, 17)
    assert decoded[3][13] == struct.pack("!iii", 0, 0, 26)


@pytest.mark.parametrize(
    ("target_oid", "field_type", "values"),
    [
        (2249, pa.string(), ["anon"]),
        (603, pa.string(), ["(1,2),(3,4)"]),
        (1184, pa.timestamp("ns", tz="UTC"), [1_700_000_000_000_000_123]),
        (1114, pa.timestamp("us", tz="UTC"), [datetime.datetime(2026, 5, 1, tzinfo=datetime.UTC)]),
        (1184, pa.timestamp("us", tz=None), [datetime.datetime(2026, 5, 1)]),
    ],
    ids=[
        "binary-record-oid",
        "binary-box-oid",
        "submicrosecond-nanosecond-ts",
        "tz-aware-into-naive-timestamp",
        "naive-into-timestamptz",
    ],
)
def test_copy_from_arrow_rejects_unsupported_oids_and_precision_loss(
    target_oid: int,
    field_type: pa.DataType,
    values: list[Any],
) -> None:
    """Verify binary COPY rejects record (2249), box (603), sub-microsecond ns, and tz mismatches."""
    schema = pa.schema([pa.field("col", field_type, nullable=True)])
    batch = pa.RecordBatch.from_arrays([pa.array(values, type=field_type)], schema=schema)
    peer_state = _CopyPeerState(catalog_rows=[("public", "41003", "col", target_oid, -1, 1)])
    with _running_copy_peer(peer_state) as (port, state):
        client = SyncPostgresClient(
            host="127.0.0.1",
            port=port,
            user="postgres",
            database="appdb",
            sslmode="disable",
            channel_binding="disable",
        )
        client.connect()
        try:
            with pytest.raises(DataError):
                load_arrow_sync(client, "items", batch)
        finally:
            client.close()
    assert state.completed_copies == []
